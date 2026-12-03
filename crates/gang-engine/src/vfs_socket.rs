//! Fixed-size private socket transport for the VFS port.

use std::io::{self, IoSlice, IoSliceMut};
use std::mem::MaybeUninit;
use std::os::fd::{BorrowedFd, OwnedFd};

use rustix::io::FdFlags;
use rustix::net::{self, AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags};
use rustix::net::{ReturnFlags, SendAncillaryBuffer, SendAncillaryMessage, SendFlags};
use rustix::net::{SocketFlags, SocketType};
use tokio::io::Interest;
use unix_ready::AsyncDescriptor;

pub(crate) const PACKET_BYTES: usize = 56;

pub(crate) struct Packet {
    pub(crate) bytes: [u8; PACKET_BYTES],
    pub(crate) fd: Option<OwnedFd>,
}

pub(crate) struct PacketSocket(AsyncDescriptor);

impl PacketSocket {
    pub(crate) fn pair() -> io::Result<(OwnedFd, OwnedFd)> {
        net::socketpair(
            AddressFamily::UNIX,
            SocketType::SEQPACKET,
            SocketFlags::CLOEXEC,
            None,
        )
        .map_err(Into::into)
    }

    pub(crate) fn new(fd: OwnedFd) -> io::Result<Self> {
        if !rustix::io::fcntl_getfd(&fd)?.contains(FdFlags::CLOEXEC) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "socket must be close-on-exec",
            ));
        }
        if net::sockopt::socket_type(&fd)? != SocketType::SEQPACKET {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "socket must be sequenced-packet",
            ));
        }
        if net::sockopt::socket_domain(&fd)? != AddressFamily::UNIX {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "socket must be Unix",
            ));
        }
        net::getpeername(&fd)?;
        AsyncDescriptor::new(fd).map(Self)
    }

    pub(crate) async fn recv(&self) -> io::Result<Option<Packet>> {
        self.0
            .io(Interest::READABLE, |socket| {
                let mut bytes = [0; PACKET_BYTES];
                let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(2))];
                let mut control = RecvAncillaryBuffer::new(&mut space);
                let mut iov = [IoSliceMut::new(&mut bytes)];
                let message =
                    net::recvmsg(socket, &mut iov, &mut control, RecvFlags::CMSG_CLOEXEC)?;
                let mut received_fd = None;
                let mut ancillary = false;
                let mut invalid = message
                    .flags
                    .intersects(ReturnFlags::TRUNC | ReturnFlags::CTRUNC);
                for item in control.drain() {
                    ancillary = true;
                    match item {
                        RecvAncillaryMessage::ScmRights(fds) => {
                            for fd in fds {
                                if received_fd.is_some() {
                                    invalid = true;
                                } else {
                                    received_fd = Some(fd);
                                }
                            }
                        }
                        _ => invalid = true,
                    }
                }
                if invalid {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid socket ancillary data or truncated packet",
                    ));
                }
                if message.bytes == 0 && !ancillary {
                    return Ok(None);
                }
                if message.bytes != PACKET_BYTES {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid socket packet length",
                    ));
                }
                Ok(Some(Packet {
                    bytes,
                    fd: received_fd,
                }))
            })
            .await
    }

    pub(crate) async fn send(
        &self,
        bytes: &[u8; PACKET_BYTES],
        fd: Option<BorrowedFd<'_>>,
    ) -> io::Result<()> {
        self.0
            .io(Interest::WRITABLE, |socket| {
                let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
                let mut control = SendAncillaryBuffer::new(&mut space);
                if fd.is_some() && !control.push(SendAncillaryMessage::ScmRights(fd.as_slice())) {
                    return Err(io::Error::other("socket ancillary buffer too small"));
                }
                match net::sendmsg(
                    socket,
                    &[IoSlice::new(bytes)],
                    &mut control,
                    SendFlags::NOSIGNAL,
                ) {
                    Err(error) => Err(error.into()),
                    Ok(PACKET_BYTES) => Ok(()),
                    Ok(_) => Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "incomplete socket packet",
                    )),
                }
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::os::fd::AsFd;
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn transfers_packet_and_descriptor() -> io::Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let (left, right) = PacketSocket::pair()?;
            let sender = PacketSocket::new(left)?;
            let receiver = PacketSocket::new(right)?;
            let bytes = [42; PACKET_BYTES];
            sender.send(&bytes, None).await?;
            let packet = receiver.recv().await?.expect("packet expected");
            assert_eq!(packet.bytes, bytes);
            assert!(packet.fd.is_none());

            let mut file = tempfile::NamedTempFile::new()?;
            file.write_all(b"content")?;
            let read_only = std::fs::File::open(file.path())?;
            sender.send(&bytes, Some(read_only.as_fd())).await?;
            let packet = receiver.recv().await?.expect("packet expected");
            assert_eq!(packet.bytes, bytes);
            let fd = packet.fd.expect("descriptor expected");
            assert!(rustix::io::fcntl_getfd(&fd)?.contains(FdFlags::CLOEXEC));
            let mut contents = String::new();
            std::fs::File::from(fd).read_to_string(&mut contents)?;
            assert_eq!(contents, "content");
            Ok(())
        })
        .await
        .expect("socket test timed out")
    }

    #[tokio::test]
    async fn rejects_invalid_packets_and_observes_eof() -> io::Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let (left, right) = PacketSocket::pair()?;
            let receiver = PacketSocket::new(right)?;
            net::send(&left, &[1], SendFlags::NOSIGNAL)?;
            assert_eq!(
                receiver
                    .recv()
                    .await
                    .err()
                    .expect("short packet rejected")
                    .kind(),
                io::ErrorKind::InvalidData
            );

            let first = tempfile::tempfile()?;
            let second = tempfile::tempfile()?;
            let fds = [first.as_fd(), second.as_fd()];
            let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(2))];
            let mut control = SendAncillaryBuffer::new(&mut space);
            assert!(control.push(SendAncillaryMessage::ScmRights(&fds)));
            net::sendmsg(
                &left,
                &[IoSlice::new(&[0; PACKET_BYTES])],
                &mut control,
                SendFlags::NOSIGNAL,
            )?;
            assert_eq!(
                receiver
                    .recv()
                    .await
                    .err()
                    .expect("multiple descriptors rejected")
                    .kind(),
                io::ErrorKind::InvalidData
            );

            net::send(&left, &[0; PACKET_BYTES + 1], SendFlags::NOSIGNAL)?;
            assert_eq!(
                receiver
                    .recv()
                    .await
                    .err()
                    .expect("oversized packet rejected")
                    .kind(),
                io::ErrorKind::InvalidData
            );
            drop(left);
            assert!(receiver.recv().await?.is_none());
            Ok(())
        })
        .await
        .expect("socket test timed out")
    }
}
