//! Durable filesystem upload prefixes, serialized across processes by bounded shard locks.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::stream;
use gang_clock::{Clock, Timestamp};
use gang_os::{FileLock, PathIo};
use gang_spi::{BlobStream, PortError, UPLOAD_SESSION_TTL, UploadAppend, UploadSessionStore};
use gang_types::Digest;
use parking_lot::Mutex;
use tokio::io::AsyncReadExt as _;

const HEADER_BYTES: u64 = 8;
const READ_CHUNK: usize = 64 * 1024;
const SWEEP_INTERVAL: Duration = Duration::from_hours(1);

/// Filesystem staging whose independently opened handles share durable offsets.
#[derive(Clone)]
pub struct FilesystemUploadSessionStore {
    root: Arc<PathBuf>,
    clock: Arc<dyn Clock>,
    next_sweep: Arc<Mutex<Option<Timestamp>>>,
}

impl std::fmt::Debug for FilesystemUploadSessionStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FilesystemUploadSessionStore")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl FilesystemUploadSessionStore {
    /// Opens private staging under `root` with an explicit expiry clock.
    ///
    /// # Errors
    /// Returns an error if the directory cannot be prepared.
    pub fn new(root: PathBuf, clock: Arc<dyn Clock>) -> Result<Self, PortError> {
        gang_os::fs::ensure_private_dir(&root).map_err(PortError::unavailable)?;
        Ok(Self {
            root: Arc::new(root),
            clock,
            next_sweep: Arc::default(),
        })
    }

    fn path(&self, session: Digest) -> PathBuf {
        self.root.join(format!("{}.upload", session.hex()))
    }

    fn lock(&self, session: Digest) -> Result<FileLock, PortError> {
        self.lock_hash(&session.hex())
    }

    fn lock_hash(&self, hash: &str) -> Result<FileLock, PortError> {
        // A fixed set of 256 lock files avoids unlink/recreate races and per-session lock residue.
        FileLock::exclusive_blocking(&self.root.join(format!("{}.lock", &hash[..2])))
            .map_err(PortError::unavailable)
    }

    fn reap_expired(&self) -> Result<(), PortError> {
        let Some(mut next) = self.next_sweep.try_lock() else {
            return Ok(());
        };
        let now = self.clock.wall();
        if next.is_some_and(|deadline| now < deadline) {
            return Ok(());
        }
        let entries = fs::read_dir(self.root.as_path())
            .map_err(|error| io_error("scan uploads", &self.root, error))?;
        for entry in entries {
            let entry = entry.map_err(|error| io_error("scan upload entry", &self.root, error))?;
            let name = entry.file_name();
            let Some(hash) = name.to_str().and_then(|name| name.strip_suffix(".upload")) else {
                continue;
            };
            if hash.len() != 64 || !hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                continue;
            }
            let _lock = self.lock_hash(hash)?;
            self.open_live(&entry.path())?;
        }
        *next = Some(now + SWEEP_INTERVAL);
        Ok(())
    }

    fn remove_files(&self, path: &Path) -> Result<(), PortError> {
        gang_os::fs::remove_optional(&path.with_extension("head"))
            .map_err(PortError::unavailable)?;
        gang_os::fs::remove_optional(path).map_err(PortError::unavailable)?;
        File::open(self.root.as_path())
            .and_then(|directory| directory.sync_all())
            .map_err(|error| io_error("sync upload directory", &self.root, error))
    }

    fn publish_size(path: &Path, size: u64) -> Result<(), PortError> {
        gang_os::fs::write_atomic(
            &path.with_extension("head"),
            &size.to_le_bytes(),
            gang_os::fs::PRIVATE_FILE,
        )
        .map_err(PortError::unavailable)
    }

    fn create(&self, path: &Path) -> Result<Opened, PortError> {
        gang_os::fs::write_atomic(
            path,
            &self.clock.wall().as_unix_millis().to_le_bytes(),
            gang_os::fs::PRIVATE_FILE,
        )
        .map_err(PortError::unavailable)?;
        Self::publish_size(path, 0)?;
        self.open_live(path)?
            .ok_or_else(|| io_error("create upload", path, io::ErrorKind::NotFound.into()))
    }

    fn open_live(&self, path: &Path) -> Result<Option<Opened>, PortError> {
        let mut file = match OpenOptions::new().read(true).write(true).open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(io_error("open upload", path, error)),
        };
        let mut stamp = [0; 8];
        file.read_exact(&mut stamp)
            .map_err(|error| io_error("read upload timestamp", path, error))?;
        let created = Timestamp::from_unix_millis(u64::from_le_bytes(stamp));
        if self.clock.wall().saturating_duration_since(created) >= UPLOAD_SESSION_TTL {
            self.remove_files(path)?;
            return Ok(None);
        }
        let mut head = match File::open(path.with_extension("head")) {
            Ok(head) => head,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.remove_files(path)?;
                return Ok(None);
            }
            Err(error) => return Err(io_error("open upload head", path, error)),
        };
        let mut committed = [0; 8];
        head.read_exact(&mut committed)
            .map_err(|error| io_error("read upload head", path, error))?;
        let size = u64::from_le_bytes(committed);
        let file_size = file
            .metadata()
            .map_err(|error| io_error("stat upload", path, error))?
            .len();
        if file_size
            .checked_sub(HEADER_BYTES)
            .is_none_or(|length| length < size)
        {
            return Err(io_error(
                "read committed upload",
                path,
                io::ErrorKind::UnexpectedEof.into(),
            ));
        }
        Ok(Some(Opened { file, size }))
    }
}

struct Opened {
    file: File,
    size: u64,
}

fn io_error(action: &'static str, path: &Path, error: io::Error) -> PortError {
    PortError::unavailable(PathIo::new(action, path, error))
}

impl UploadSessionStore for FilesystemUploadSessionStore {
    async fn load(&self, session: Digest) -> Result<Option<BlobStream>, PortError> {
        let store = self.clone();

        let opened = tokio::task::spawn_blocking(move || {
            store.reap_expired()?;
            let _lock = store.lock(session)?;
            let path = store.path(session);
            let Some(opened) = store.open_live(&path)? else {
                return Ok(None);
            };
            Ok::<_, PortError>(Some(opened))
        })
        .await
        .map_err(PortError::unavailable)??;
        let Some(Opened { file, size }) = opened else {
            return Ok(None);
        };
        let chunks = stream::try_unfold(
            (tokio::fs::File::from_std(file), size),
            |(mut file, remaining)| async move {
                if remaining == 0 {
                    return Ok(None);
                }
                let length =
                    usize::try_from(remaining.min(READ_CHUNK as u64)).unwrap_or(READ_CHUNK);
                let mut bytes = vec![0; length];
                file.read_exact(&mut bytes)
                    .await
                    .map_err(PortError::unavailable)?;
                Ok(Some((
                    Bytes::from(bytes),
                    (file, remaining - u64::try_from(length).unwrap_or(0)),
                )))
            },
        );
        Ok(Some(BlobStream {
            size,
            chunks: Box::pin(chunks),
        }))
    }

    async fn append(
        &self,
        session: Digest,
        offset: u64,
        bytes: Bytes,
    ) -> Result<UploadAppend, PortError> {
        let store = self.clone();

        tokio::task::spawn_blocking(move || {
            store.reap_expired()?;
            let _lock = store.lock(session)?;
            let path = store.path(session);
            let existing = store.open_live(&path)?;
            if existing.is_none() && offset != 0 {
                return Ok(UploadAppend::Conflict);
            }
            let Opened { mut file, size } = if let Some(opened) = existing {
                opened
            } else {
                store.create(&path)?
            };
            if size != offset {
                return Ok(UploadAppend::Conflict);
            }
            let end = HEADER_BYTES.checked_add(offset).ok_or_else(|| {
                io_error("append upload", &path, io::ErrorKind::InvalidInput.into())
            })?;
            // Discard a tail left by a process that stopped before publishing its offset.
            file.set_len(end)
                .map_err(|error| io_error("truncate unpublished upload", &path, error))?;
            file.seek(SeekFrom::End(0))
                .map_err(|error| io_error("seek upload", &path, error))?;
            file.write_all(&bytes)
                .map_err(|error| io_error("append upload", &path, error))?;
            file.sync_all()
                .map_err(|error| io_error("sync upload", &path, error))?;
            let size = offset
                .checked_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX))
                .ok_or_else(|| {
                    io_error("append upload", &path, io::ErrorKind::InvalidInput.into())
                })?;
            Self::publish_size(&path, size)?;
            Ok(UploadAppend::Appended)
        })
        .await
        .map_err(PortError::unavailable)?
    }

    async fn remove(&self, session: Digest) -> Result<(), PortError> {
        let store = self.clone();

        tokio::task::spawn_blocking(move || {
            let _lock = store.lock(session)?;
            let path = store.path(session);
            store.remove_files(&path)
        })
        .await
        .map_err(PortError::unavailable)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gang_clock::TestClock;

    #[tokio::test]
    async fn filesystem_upload_ignores_unpublished_tail_after_reopen() -> gang_testkit::TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::TempDir::new()?;
            let clock = Arc::new(TestClock::new(Timestamp::UNIX_EPOCH));
            let store = FilesystemUploadSessionStore::new(root.path().to_owned(), clock.clone())?;
            let key = Digest::from_bytes(b"interrupted-append");
            store.append(key, 0, Bytes::from_static(b"prefix")).await?;
            // A process can die after extending the data file but before publishing its offset.
            let mut file = OpenOptions::new().append(true).open(store.path(key))?;
            file.write_all(b"unpublished")?;
            file.sync_all()?;
            let reopened = FilesystemUploadSessionStore::new(root.path().to_owned(), clock)?;
            let prefix = reopened
                .load(key)
                .await?
                .ok_or("missing committed prefix")?;
            assert_eq!(
                prefix.size, 6,
                "unpublished file tail must not advance committed offset"
            );
            assert_eq!(prefix.collect().await?, b"prefix".as_slice());
            reopened
                .append(key, 6, Bytes::from_static(b"-resumed"))
                .await?;
            assert_eq!(
                reopened
                    .load(key)
                    .await?
                    .ok_or("missing resumed prefix")?
                    .collect()
                    .await?,
                b"prefix-resumed".as_slice()
            );
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn filesystem_upload_contract_reopen_and_expiry() -> gang_testkit::TestResult {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let root = tempfile::TempDir::new()?;
            let clock = Arc::new(TestClock::new(Timestamp::UNIX_EPOCH));
            let store =
                FilesystemUploadSessionStore::new(root.path().join("uploads"), clock.clone())?;
            gang_testkit::upload_session_contract(&store).await?;
            let key = Digest::from_bytes(b"reopen");
            store
                .append(key, 0, Bytes::from_static(b"persisted"))
                .await?;
            let reopened =
                FilesystemUploadSessionStore::new(root.path().join("uploads"), clock.clone())?;
            assert_eq!(
                reopened
                    .load(key)
                    .await?
                    .ok_or("missing reopened upload")?
                    .collect()
                    .await?,
                b"persisted".as_slice()
            );
            clock.advance(UPLOAD_SESSION_TTL / 2);
            reopened.append(key, 9, Bytes::from_static(b"tail")).await?;
            clock.advance(UPLOAD_SESSION_TTL / 2);
            reopened
                .append(
                    Digest::from_bytes(b"new-upload"),
                    0,
                    Bytes::from_static(b"new"),
                )
                .await?;
            assert!(!store.path(key).exists());
            assert!(reopened.load(key).await?.is_none());
            Ok(())
        })
        .await?
    }
}
