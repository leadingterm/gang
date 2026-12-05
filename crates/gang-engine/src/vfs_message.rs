//! Typed messages on the private VFS socket.

use std::io;
use std::num::NonZeroUsize;
use std::os::fd::{BorrowedFd, OwnedFd};

use gang_config::WorkerVfsConfig;
use gang_types::{Bytes, Digest, NonZeroBytes};

use crate::vfs_socket::{PACKET_BYTES, Packet, PacketSocket};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    Isolation,
    Fuse,
    Manifest,
    Overlay,
    PrepareDirectories,
    Confinement,
    Serve,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MountSettings {
    pub(crate) requests: NonZeroUsize,
    pub(crate) input_tree_nodes: NonZeroUsize,
    pub(crate) handle_memory: NonZeroBytes,
    pub(crate) caller_tasks: NonZeroUsize,
}

impl MountSettings {
    pub(crate) fn new(
        config: &WorkerVfsConfig,
        input_tree_nodes: NonZeroUsize,
        caller_tasks: NonZeroUsize,
    ) -> Self {
        Self {
            requests: config.max_requests,
            input_tree_nodes,
            handle_memory: config.handle_memory,
            caller_tasks,
        }
    }

    pub(crate) const fn manifest_entries(self) -> usize {
        self.input_tree_nodes.get() - 1
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Message {
    Manifest(MountSettings),
    Ready,
    Acquire {
        digest: Digest,
        executable: bool,
    },
    Lease,
    Denied,
    Interrupted,
    Backing,
    Finish,
    Finished {
        read_bytes: u64,
        demand_nodes: u64,
        executable_acquisitions: u64,
        shed_requests: u64,
    },
    Fault {
        phase: Phase,
        errno: i32,
    },
}

impl Message {
    pub(crate) fn encode(self) -> [u8; PACKET_BYTES] {
        let mut bytes = [0; PACKET_BYTES];
        bytes[0] = 1;
        bytes[1] = match self {
            Self::Manifest(settings) => {
                bytes[8..16].copy_from_slice(&(settings.requests.get() as u64).to_le_bytes());
                bytes[16..24]
                    .copy_from_slice(&(settings.input_tree_nodes.get() as u64).to_le_bytes());
                bytes[24..32].copy_from_slice(&settings.handle_memory.as_u64().to_le_bytes());
                bytes[32..40].copy_from_slice(&(settings.caller_tasks.get() as u64).to_le_bytes());
                1
            }
            Self::Ready => 2,
            Self::Acquire { digest, executable } => {
                bytes[2] = u8::from(executable);
                bytes[8..16].copy_from_slice(&digest.size().to_le_bytes());
                bytes[16..48].copy_from_slice(digest.hash());
                3
            }
            Self::Lease => 4,
            Self::Denied => 5,
            Self::Interrupted => 6,
            Self::Backing => 7,
            Self::Finish => 8,
            Self::Finished {
                read_bytes,
                demand_nodes,
                executable_acquisitions,
                shed_requests,
            } => {
                bytes[8..16].copy_from_slice(&read_bytes.to_le_bytes());
                bytes[16..24].copy_from_slice(&demand_nodes.to_le_bytes());
                bytes[24..32].copy_from_slice(&executable_acquisitions.to_le_bytes());
                bytes[32..40].copy_from_slice(&shed_requests.to_le_bytes());
                9
            }
            Self::Fault { phase, errno } => {
                bytes[2] = match phase {
                    Phase::Isolation => 1,
                    Phase::Fuse => 2,
                    Phase::Manifest => 3,
                    Phase::Overlay => 4,
                    Phase::PrepareDirectories => 5,
                    Phase::Confinement => 6,
                    Phase::Serve => 7,
                };
                bytes[8..12].copy_from_slice(&errno.to_le_bytes());
                10
            }
        };
        bytes
    }

    pub(crate) fn decode(bytes: &[u8; PACKET_BYTES]) -> io::Result<Self> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid VFS message");
        if bytes[0] != 1 {
            return Err(invalid());
        }
        let read_u64 = |start: usize| {
            let mut value = [0; 8];
            value.copy_from_slice(&bytes[start..start + 8]);
            u64::from_le_bytes(value)
        };
        let message = match bytes[1] {
            1 => {
                let read_count = |start| {
                    usize::try_from(read_u64(start))
                        .ok()
                        .and_then(NonZeroUsize::new)
                        .ok_or_else(invalid)
                };
                Self::Manifest(MountSettings {
                    requests: read_count(8)?,
                    input_tree_nodes: read_count(16)?,
                    handle_memory: NonZeroBytes::new(Bytes::new(read_u64(24)))
                        .ok_or_else(invalid)?,
                    caller_tasks: read_count(32)?,
                })
            }
            2 => Self::Ready,
            3 => {
                let executable = match bytes[2] {
                    0 => false,
                    1 => true,
                    _ => return Err(invalid()),
                };
                let mut hash = [0; 32];
                hash.copy_from_slice(&bytes[16..48]);
                Self::Acquire {
                    digest: Digest::new(hash, read_u64(8)),
                    executable,
                }
            }
            4 => Self::Lease,
            5 => Self::Denied,
            6 => Self::Interrupted,
            7 => Self::Backing,
            8 => Self::Finish,
            9 => Self::Finished {
                read_bytes: read_u64(8),
                demand_nodes: read_u64(16),
                executable_acquisitions: read_u64(24),
                shed_requests: read_u64(32),
            },
            10 => {
                let phase = match bytes[2] {
                    1 => Phase::Isolation,
                    2 => Phase::Fuse,
                    3 => Phase::Manifest,
                    4 => Phase::Overlay,
                    5 => Phase::PrepareDirectories,
                    6 => Phase::Confinement,
                    7 => Phase::Serve,
                    _ => return Err(invalid()),
                };
                let mut value = [0; 4];
                value.copy_from_slice(&bytes[8..12]);
                let errno = i32::from_le_bytes(value);
                if errno < 0 {
                    return Err(invalid());
                }
                Self::Fault { phase, errno }
            }
            _ => return Err(invalid()),
        };
        if message.encode() != *bytes {
            return Err(invalid());
        }
        Ok(message)
    }

    fn requires_fd(self) -> bool {
        matches!(
            self,
            Self::Manifest(_) | Self::Ready | Self::Acquire { .. } | Self::Lease
        )
    }

    pub(crate) async fn send(
        self,
        socket: &PacketSocket,
        fd: Option<BorrowedFd<'_>>,
    ) -> io::Result<()> {
        if self.requires_fd() != fd.is_some()
            || matches!(self, Self::Fault { errno, .. } if errno < 0)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid VFS message or descriptor",
            ));
        }
        socket.send(&self.encode(), fd).await
    }

    pub(crate) fn receive(packet: Packet) -> io::Result<(Self, Option<OwnedFd>)> {
        let message = Self::decode(&packet.bytes)?;
        if message.requires_fd() != packet.fd.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid VFS descriptor count",
            ));
        }
        Ok((message, packet.fd))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MOUNT: MountSettings = MountSettings {
        requests: NonZeroUsize::new(4).unwrap(),
        input_tree_nodes: NonZeroUsize::new(9).unwrap(),
        handle_memory: NonZeroBytes::mib(16),
        caller_tasks: NonZeroUsize::new(12).unwrap(),
    };

    #[test]
    fn round_trips_all_messages() {
        let mut messages = vec![
            Message::Manifest(MOUNT),
            Message::Ready,
            Message::Acquire {
                digest: Digest::new([0xab; 32], u64::MAX),
                executable: false,
            },
            Message::Acquire {
                digest: Digest::EMPTY,
                executable: true,
            },
            Message::Lease,
            Message::Denied,
            Message::Interrupted,
            Message::Backing,
            Message::Finish,
            Message::Finished {
                read_bytes: 1,
                demand_nodes: 2,
                executable_acquisitions: u64::MAX,
                shed_requests: 0x0123_4567_89ab_cdef,
            },
        ];
        for phase in [
            Phase::Isolation,
            Phase::Fuse,
            Phase::Manifest,
            Phase::Overlay,
            Phase::PrepareDirectories,
            Phase::Confinement,
            Phase::Serve,
        ] {
            messages.push(Message::Fault { phase, errno: 0 });
            messages.push(Message::Fault {
                phase,
                errno: i32::MAX,
            });
        }
        for message in messages {
            assert_eq!(Message::decode(&message.encode()).unwrap(), message);
        }
    }

    #[test]
    fn wire_layout_is_stable() {
        let message = Message::Acquire {
            digest: Digest::new([0x5a; 32], 0x0102),
            executable: true,
        };
        let mut expected = [0; PACKET_BYTES];
        expected[0..3].copy_from_slice(&[1, 3, 1]);
        expected[8..16].copy_from_slice(&0x0102_u64.to_le_bytes());
        expected[16..48].fill(0x5a);
        assert_eq!(message.encode(), expected);
        let mut mount = [0; PACKET_BYTES];
        mount[0..2].copy_from_slice(&[1, 1]);
        mount[8..16].copy_from_slice(&4_u64.to_le_bytes());
        mount[16..24].copy_from_slice(&9_u64.to_le_bytes());
        mount[24..32].copy_from_slice(&MOUNT.handle_memory.as_u64().to_le_bytes());
        mount[32..40].copy_from_slice(&12_u64.to_le_bytes());
        assert_eq!(Message::Manifest(MOUNT).encode(), mount);
        for field in [8, 16, 24, 32] {
            let mut invalid = mount;
            invalid[field..field + 8].fill(0);
            assert!(Message::decode(&invalid).is_err());
        }
        let opcodes = [
            Message::Ready,
            Message::Lease,
            Message::Denied,
            Message::Interrupted,
            Message::Backing,
            Message::Finish,
        ];
        for (message, opcode) in opcodes.into_iter().zip([2, 4, 5, 6, 7, 8]) {
            let mut expected = [0; PACKET_BYTES];
            expected[0] = 1;
            expected[1] = opcode;
            assert_eq!(message.encode(), expected);
        }
        let mut expected = [0; PACKET_BYTES];
        expected[0..2].copy_from_slice(&[1, 9]);
        expected[8..16].copy_from_slice(&1_u64.to_le_bytes());
        expected[16..24].copy_from_slice(&2_u64.to_le_bytes());
        expected[24..32].copy_from_slice(&3_u64.to_le_bytes());
        expected[32..40].copy_from_slice(&4_u64.to_le_bytes());
        assert_eq!(
            Message::Finished {
                read_bytes: 1,
                demand_nodes: 2,
                executable_acquisitions: 3,
                shed_requests: 4,
            }
            .encode(),
            expected
        );
        let mut expected = [0; PACKET_BYTES];
        expected[0..3].copy_from_slice(&[1, 10, 7]);
        expected[8..12].copy_from_slice(&258_i32.to_le_bytes());
        assert_eq!(
            Message::Fault {
                phase: Phase::Serve,
                errno: 258
            }
            .encode(),
            expected
        );
    }

    #[test]
    fn rejects_noncanonical_messages() {
        let acquire = Message::Acquire {
            digest: Digest::EMPTY,
            executable: false,
        }
        .encode();
        let fault = Message::Fault {
            phase: Phase::Isolation,
            errno: 0,
        }
        .encode();
        for (mut bytes, index, value) in [
            (acquire, 0, 2),
            (acquire, 1, 0),
            (acquire, 2, 2),
            (acquire, 3, 1),
            (acquire, 48, 1),
            (fault, 2, 0),
            (fault, 2, 8),
            (fault, 11, 128),
            (Message::Finish.encode(), 8, 1),
            (
                Message::Finished {
                    read_bytes: 1,
                    demand_nodes: 2,
                    executable_acquisitions: 3,
                    shed_requests: 4,
                }
                .encode(),
                40,
                1,
            ),
        ] {
            bytes[index] = value;
            assert_eq!(
                Message::decode(&bytes).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
    }

    #[test]
    fn enforces_descriptor_count() -> io::Result<()> {
        for message in [
            Message::Manifest(MOUNT),
            Message::Ready,
            Message::Acquire {
                digest: Digest::EMPTY,
                executable: false,
            },
            Message::Lease,
            Message::Denied,
            Message::Interrupted,
            Message::Backing,
            Message::Finish,
            Message::Finished {
                read_bytes: 0,
                demand_nodes: 0,
                executable_acquisitions: 0,
                shed_requests: 0,
            },
            Message::Fault {
                phase: Phase::Serve,
                errno: 0,
            },
        ] {
            for with_fd in [false, true] {
                let fd = if with_fd {
                    Some(OwnedFd::from(tempfile::tempfile()?))
                } else {
                    None
                };
                let result = Message::receive(Packet {
                    bytes: message.encode(),
                    fd,
                });
                assert_eq!(
                    result.is_ok(),
                    message.requires_fd() == with_fd,
                    "{message:?}"
                );
            }
        }
        Ok(())
    }
}
