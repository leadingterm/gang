//! The client's two locks, exclusive `flock`s on files in the client directory.
//!
//! The client lock serializes the operations that rewrite the identity files, across processes,
//! and is held only while they are written. The renewal lock allows one token exchange at a
//! time and is held during its network, however long that takes: nothing but another exchange
//! waits for it.

use std::io;

use gang_os::{FileLock, PathIo};

use crate::ClientError;
use crate::home::{ClientHome, LOCK_FILE, RENEWAL_LOCK_FILE};
use crate::session::Session;

/// Holds the client lock. The lock is released when this value is dropped.
#[derive(Debug)]
pub(crate) struct ClientLock {
    _lock: FileLock,
}

impl ClientLock {
    fn recover(home: &ClientHome, lock: FileLock) -> Result<Self, ClientError> {
        Session::recover(home)?;
        Ok(Self { _lock: lock })
    }
}

/// Holds the renewal lock. The lock is released when this value is dropped, and by the death
/// of the process that holds it.
#[derive(Debug)]
pub(crate) struct RenewalLock {
    _lock: FileLock,
}

impl ClientHome {
    /// Takes the renewal lock when no exchange holds it.
    pub(crate) fn try_lock_renewal(&self) -> Result<Option<RenewalLock>, ClientError> {
        Ok(self
            .ensure_dir()?
            .try_lock(RENEWAL_LOCK_FILE)?
            .map(|lock| RenewalLock { _lock: lock }))
    }

    /// Takes the renewal lock, waiting for the exchange that holds it; the wait is a blocking
    /// thread's, so it does not stall the async runtime, and it is the caller's to bound.
    pub(crate) async fn lock_renewal(&self) -> Result<RenewalLock, ClientError> {
        let dir = self.ensure_dir()?;
        let path = self.dir().join(RENEWAL_LOCK_FILE);
        let lock = tokio::task::spawn_blocking(move || dir.lock(RENEWAL_LOCK_FILE))
            .await
            .map_err(|join| PathIo::new("lock", &path, io::Error::other(join)))??;
        Ok(RenewalLock { _lock: lock })
    }

    /// Whether an exchange holds the renewal lock now. A record that says an exchange is under
    /// way is true only while this is.
    pub(crate) fn renewal_running(&self) -> Result<bool, ClientError> {
        Ok(FileLock::is_held(&self.dir().join(RENEWAL_LOCK_FILE))?)
    }

    /// Takes the client lock, creating the client directory and the lock file when absent.
    ///
    /// Serializes the client operations that rewrite the identity files, across processes:
    /// waits while another process holds the lock. The lock file is locked on a blocking
    /// thread, so the wait does not stall the async runtime.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::Io`] when the directory fails its private-directory checks, the
    /// lock file cannot be opened without following links or locked, or the blocking task fails.
    pub(crate) async fn lock(&self) -> Result<ClientLock, ClientError> {
        let dir = self.ensure_dir()?;
        let path = self.lock_file();
        let lock = tokio::task::spawn_blocking(move || dir.lock(LOCK_FILE))
            .await
            .map_err(|join| PathIo::new("lock", &path, io::Error::other(join)))??;
        ClientLock::recover(self, lock)
    }
}

#[cfg(test)]
mod tests {
    use std::future::{Future, poll_fn};
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::pin::pin;
    use std::task::Poll;

    use tempfile::TempDir;

    use crate::test_support::{home_in, mode};

    #[tokio::test]
    async fn lock_creates_the_directory_and_the_lock_file() {
        let tmp = TempDir::new().expect("temp dir");
        let home = home_in(&tmp);
        let lock = home.lock().await.expect("lock is taken");
        assert_eq!(mode(home.dir()), 0o700);
        assert_eq!(mode(&home.lock_file()), 0o600);
        drop(lock);
    }

    /// A lock file link is refused without creating its target.
    #[tokio::test]
    async fn lock_refuses_a_symbolic_link() {
        let tmp = TempDir::new().expect("temp dir");
        let home = home_in(&tmp);
        std::fs::create_dir_all(home.dir()).expect("home directory is created");
        std::fs::set_permissions(home.dir(), std::fs::Permissions::from_mode(0o700))
            .expect("home directory permissions are set");
        let elsewhere = tmp.path().join("elsewhere");
        symlink(&elsewhere, home.lock_file()).expect("lock link is created");

        home.lock()
            .await
            .expect_err("a lock file that is a link must be refused");
        assert!(!elsewhere.exists(), "the link target must not be created");
    }

    #[tokio::test]
    async fn lock_can_be_taken_again_after_the_first_is_dropped() {
        let tmp = TempDir::new().expect("temp dir");
        let home = home_in(&tmp);
        let first = home.lock().await.expect("first lock is taken");
        drop(first);
        let second = home.lock().await.expect("second lock is taken");
        drop(second);
    }

    #[tokio::test]
    async fn second_lock_waits_while_the_first_is_held() {
        let tmp = TempDir::new().expect("temp dir");
        let home = home_in(&tmp);
        let first = home.lock().await.expect("first lock is taken");
        let mut second = pin!(home.lock());
        // The acquisition blocks on the file lock, so one poll must come back pending. The
        // blocking thread cannot finish while `first` is held, so this does not depend on timing.
        let polled = poll_fn(|cx| Poll::Ready(second.as_mut().poll(cx))).await;
        assert!(
            polled.is_pending(),
            "second lock must wait while the first is held"
        );
        drop(first);
        // Completion is driven by the blocking thread acquiring the released lock, not by a timer.
        second
            .await
            .expect("second lock is taken once the first is dropped");
    }
}
