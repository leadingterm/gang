#![expect(
    unsafe_code,
    reason = "Tokio registration requires the descriptor to remain open and unchanged until deregistration"
)]

use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};

use tokio::io::Interest;
use tokio::io::unix::AsyncFd;

/// An owned nonblocking Unix descriptor registered with the Tokio reactor.
pub struct AsyncDescriptor(AsyncFd<OwnedFd>);

impl AsyncDescriptor {
    /// Registers an owned descriptor without allowing it to be replaced while registered.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if configuring or registering the descriptor fails.
    pub fn new(fd: OwnedFd) -> io::Result<Self> {
        let flags = rustix::fs::fcntl_getfl(&fd)?;
        rustix::fs::fcntl_setfl(&fd, flags | rustix::fs::OFlags::NONBLOCK)?;
        // SAFETY: The owned descriptor remains open and unchanged until AsyncFd deregisters
        // on drop. It never escapes this type, and neither get_mut nor into_inner is used.
        let fd = unsafe { AsyncFd::register(fd) }?;
        Ok(Self(fd))
    }

    /// Waits for a single readiness interest and performs a nonblocking operation.
    ///
    /// # Errors
    ///
    /// Returns errors from readiness or the operation, retrying interruption and would-block.
    pub async fn io<T>(
        &self,
        interest: Interest,
        mut operation: impl FnMut(BorrowedFd<'_>) -> io::Result<T>,
    ) -> io::Result<T> {
        loop {
            match self.0.async_io(interest, |fd| operation(fd.as_fd())).await {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                result => return result,
            }
        }
    }
}

impl AsFd for AsyncDescriptor {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.get_ref().as_fd()
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::os::unix::net::UnixStream;
    use std::task::Poll;
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn waits_for_bytes_on_a_unix_socket() -> io::Result<()> {
        let (receiver, sender) = UnixStream::pair()?;
        let descriptor = AsyncDescriptor::new(receiver.into())?;
        assert!(rustix::fs::fcntl_getfl(&descriptor)?.contains(rustix::fs::OFlags::NONBLOCK));
        let mut buffer = [0; 1];
        let count = {
            let mut read = std::pin::pin!(descriptor.io(Interest::READABLE, |fd| {
                rustix::io::read(fd, &mut buffer[..]).map_err(Into::into)
            }));
            let first_poll = poll_fn(|context| Poll::Ready(read.as_mut().poll(context))).await;
            assert!(
                first_poll.is_pending(),
                "an empty socket must not complete the read"
            );
            assert_eq!(rustix::io::write(&sender, b"x")?, 1);
            tokio::time::timeout(Duration::from_secs(5), read).await??
        };
        assert_eq!(count, 1);
        assert_eq!(&buffer, b"x");
        Ok(())
    }
}
