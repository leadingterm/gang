//! Durable filesystem upload prefixes with cross-process capacity reservations.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::stream;
use gang_clock::{Clock, Timestamp};
use gang_os::{FileLock, PathIo};
use gang_spi::{
    BlobStream, PortError, Rejection, UPLOAD_SESSION_TTL, UploadAppend, UploadSessionStore,
};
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
    budget_bytes: u64,
    allocation_unit: u64,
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
    /// Opens private staging under `root`, capped at `budget_bytes` including allocation overhead,
    /// with an explicit expiry clock. Independent handles share reservations through the directory.
    ///
    /// # Errors
    /// Returns an error if the directory cannot be prepared.
    pub fn new(root: PathBuf, clock: Arc<dyn Clock>, budget_bytes: u64) -> Result<Self, PortError> {
        gang_os::fs::ensure_private_dir(&root).map_err(PortError::unavailable)?;
        let allocation_unit = rustix::fs::statvfs(&root)
            .map_err(|error| io_error("inspect upload allocation unit", &root, error.into()))?
            .f_frsize
            .max(1);
        Ok(Self {
            root: Arc::new(root),
            clock,
            next_sweep: Arc::default(),
            budget_bytes,
            allocation_unit,
        })
    }

    fn path(&self, session: Digest) -> PathBuf {
        self.root.join(format!("{}.upload", session.hex()))
    }

    fn lock(&self) -> Result<FileLock, PortError> {
        // One cross-process lock orders both capacity reservations and session publication.
        FileLock::exclusive_blocking(&self.root.join("budget.lock")).map_err(PortError::unavailable)
    }

    fn charge(&self, file_bytes: u64) -> Result<u64, PortError> {
        // Include the data allocation, durable head and temporary replacement head. Empty
        // sessions consume capacity too, so UUID churn cannot create unlimited staging files.
        file_bytes
            .div_ceil(self.allocation_unit)
            .checked_add(2)
            .and_then(|blocks| blocks.checked_mul(self.allocation_unit))
            .ok_or_else(|| PortError::refused(Rejection::ResourceExhausted))
    }

    fn write_usage(&self, bytes: u64) -> Result<(), PortError> {
        gang_os::fs::write_atomic(
            &self.root.join("usage"),
            &bytes.to_le_bytes(),
            gang_os::fs::PRIVATE_FILE,
        )
        .map_err(PortError::unavailable)
    }

    fn usage(&self, now: Timestamp) -> Result<u64, PortError> {
        let path = self.root.join("usage");
        let mut file = match File::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return self.rebuild_usage(now);
            }
            Err(error) => return Err(io_error("read upload capacity", &path, error)),
        };
        let mut bytes = [0; 8];
        file.read_exact(&mut bytes)
            .map_err(|error| io_error("read upload capacity", &path, error))?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn rebuild_usage(&self, now: Timestamp) -> Result<u64, PortError> {
        let entries = fs::read_dir(self.root.as_path())
            .map_err(|error| io_error("scan uploads", &self.root, error))?;
        let mut total = 0_u64;
        for entry in entries {
            let entry = entry.map_err(|error| io_error("scan upload entry", &self.root, error))?;
            let name = entry.file_name();
            // All atomic publishers in this directory hold the staging lock. Any temporary
            // remaining here therefore belongs to an interrupted publication.
            if name.to_str().is_some_and(|name| name.starts_with(".gang-")) {
                gang_os::fs::remove_optional(&entry.path()).map_err(PortError::unavailable)?;
                continue;
            }
            let Some(hash) = name.to_str().and_then(|name| name.strip_suffix(".upload")) else {
                continue;
            };
            if hash.len() != 64 || !hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                continue;
            }
            if let Some(opened) = self.open_live(&entry.path(), now)? {
                let size = opened
                    .file
                    .metadata()
                    .map_err(|error| io_error("stat upload allocation", &entry.path(), error))?
                    .len();
                let committed = HEADER_BYTES + opened.size;
                if size != committed {
                    opened.file.set_len(committed).map_err(|error| {
                        io_error("truncate unpublished upload", &entry.path(), error)
                    })?;
                    opened
                        .file
                        .sync_all()
                        .map_err(|error| io_error("sync recovered upload", &entry.path(), error))?;
                }
                total = total
                    .checked_add(self.charge(committed)?)
                    .ok_or_else(|| PortError::refused(Rejection::ResourceExhausted))?;
            }
        }
        self.write_usage(total)?;
        Ok(total)
    }

    fn reserve(&self, additional: u64, now: Timestamp) -> Result<(), PortError> {
        let mut used = self.usage(now)?;
        if used
            .checked_add(additional)
            .is_none_or(|next| next > self.budget_bytes)
        {
            // Reclaim expired files and reservations left by interrupted writes before refusal.
            used = self.rebuild_usage(now)?;
        }
        let next = used
            .checked_add(additional)
            .filter(|next| *next <= self.budget_bytes)
            .ok_or_else(|| PortError::refused(Rejection::ResourceExhausted))?;
        // Reserve durably before growing files. A crash can only over-reserve; reconstruction
        // on startup, sweep or pressure restores capacity from the retained files.
        self.write_usage(next)
    }

    fn release(&self, bytes: u64, now: Timestamp) -> Result<(), PortError> {
        if let Some(next) = self.usage(now)?.checked_sub(bytes) {
            self.write_usage(next)
        } else {
            self.rebuild_usage(now).map(|_| ())
        }
    }

    fn remove_session(&self, session: Digest, offset: Option<u64>) -> Result<(), PortError> {
        let _lock = self.lock()?;
        let now = self.clock.wall();
        self.usage(now)?;
        let path = self.path(session);
        let Some(opened) = self.open_live(&path, now)? else {
            return Ok(());
        };
        if offset.is_some_and(|offset| opened.size != offset) {
            return Ok(());
        }
        let bytes = opened
            .file
            .metadata()
            .map_err(|error| io_error("stat removed upload", &path, error))?
            .len();
        self.remove_files(&path)?;
        self.release(self.charge(bytes)?, now)
    }

    fn reap_expired(&self, now: Timestamp) -> Result<(), PortError> {
        let Some(mut next) = self.next_sweep.try_lock() else {
            return Ok(());
        };
        if next.is_some_and(|deadline| now < deadline) {
            return Ok(());
        }
        self.rebuild_usage(now)?;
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

    fn create(&self, path: &Path, now: Timestamp) -> Result<Opened, PortError> {
        gang_os::fs::write_atomic(
            path,
            &now.as_unix_millis().to_le_bytes(),
            gang_os::fs::PRIVATE_FILE,
        )
        .map_err(PortError::unavailable)?;
        Self::publish_size(path, 0)?;
        self.open_live(path, now)?
            .ok_or_else(|| io_error("create upload", path, io::ErrorKind::NotFound.into()))
    }

    fn open_live(&self, path: &Path, now: Timestamp) -> Result<Option<Opened>, PortError> {
        let mut file = match OpenOptions::new().read(true).write(true).open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(io_error("open upload", path, error)),
        };
        let mut stamp = [0; 8];
        file.read_exact(&mut stamp)
            .map_err(|error| io_error("read upload timestamp", path, error))?;
        let created = Timestamp::from_unix_millis(u64::from_le_bytes(stamp));
        if now.saturating_duration_since(created) >= UPLOAD_SESSION_TTL {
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
    async fn load(
        &self,
        session: Digest,
        max_chunk: NonZeroUsize,
    ) -> Result<Option<BlobStream>, PortError> {
        let store = self.clone();

        let opened = tokio::task::spawn_blocking(move || {
            let _lock = store.lock()?;
            let now = store.clock.wall();
            store.reap_expired(now)?;
            let path = store.path(session);
            let Some(opened) = store.open_live(&path, now)? else {
                return Ok(None);
            };
            Ok::<_, PortError>(Some(opened))
        })
        .await
        .map_err(PortError::unavailable)??;
        let Some(Opened { file, size }) = opened else {
            return Ok(None);
        };
        let limit = READ_CHUNK.min(max_chunk.get());
        let chunks = stream::try_unfold(
            (tokio::fs::File::from_std(file), size),
            move |(mut file, remaining)| async move {
                if remaining == 0 {
                    return Ok(None);
                }
                let length = usize::try_from(remaining).unwrap_or(usize::MAX).min(limit);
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
            let _lock = store.lock()?;
            let now = store.clock.wall();
            store.reap_expired(now)?;
            let path = store.path(session);
            let existing = store.open_live(&path, now)?;
            if existing.is_none() && offset != 0 {
                return Ok(UploadAppend::Conflict);
            }
            if existing
                .as_ref()
                .is_some_and(|opened| opened.size != offset)
            {
                return Ok(UploadAppend::Conflict);
            }
            let old_charge = if let Some(opened) = &existing {
                let committed = HEADER_BYTES + opened.size;
                if opened
                    .file
                    .metadata()
                    .map_err(|error| io_error("stat upload", &path, error))?
                    .len()
                    != committed
                {
                    // Normalize before calculating growth: a pressure rebuild may truncate
                    // this same file, so its pre-recovery allocation cannot be the baseline.
                    store.rebuild_usage(now)?;
                }
                store.charge(committed)?
            } else {
                0
            };
            let size = offset
                .checked_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX))
                .ok_or_else(|| PortError::refused(Rejection::ResourceExhausted))?;
            let target = store.charge(
                HEADER_BYTES
                    .checked_add(size)
                    .ok_or_else(|| PortError::refused(Rejection::ResourceExhausted))?,
            )?;
            store.reserve(target.saturating_sub(old_charge), now)?;
            let Opened { mut file, .. } = if let Some(opened) = existing {
                opened
            } else {
                store.create(&path, now)?
            };
            file.seek(SeekFrom::End(0))
                .map_err(|error| io_error("seek upload", &path, error))?;
            file.write_all(&bytes)
                .map_err(|error| io_error("append upload", &path, error))?;
            file.sync_all()
                .map_err(|error| io_error("sync upload", &path, error))?;
            Self::publish_size(&path, size)?;
            Ok(UploadAppend::Appended)
        })
        .await
        .map_err(PortError::unavailable)?
    }

    async fn remove(&self, session: Digest) -> Result<(), PortError> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.remove_session(session, None))
            .await
            .map_err(PortError::unavailable)?
    }

    async fn remove_if_unchanged(&self, session: Digest, offset: u64) -> Result<(), PortError> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.remove_session(session, Some(offset)))
            .await
            .map_err(PortError::unavailable)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gang_clock::TestClock;

    fn interrupt_append(
        store: &FilesystemUploadSessionStore,
        key: Digest,
        bytes: &[u8],
    ) -> gang_testkit::TestResult {
        let _lock = store.lock()?;
        let path = store.path(key);
        let mut file = OpenOptions::new().append(true).open(&path)?;
        let old_size = file.metadata()?.len();
        let new_size = old_size + u64::try_from(bytes.len())?;
        store.reserve(
            store.charge(new_size)? - store.charge(old_size)?,
            store.clock.wall(),
        )?;
        file.write_all(bytes)?;
        file.sync_all()?;
        // Simulate process death before publish_size: bytes and reservation are durable.
        Ok(())
    }

    #[tokio::test]
    async fn filesystem_upload_reads_obey_a_small_requested_bound() -> gang_testkit::TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::TempDir::new()?;
            let store = FilesystemUploadSessionStore::new(
                root.path().to_owned(),
                Arc::new(TestClock::new(Timestamp::UNIX_EPOCH)),
                u64::MAX,
            )?;
            let payload = Bytes::from(vec![23; 64 * 1024]);
            let session = Digest::from_bytes(&payload);
            store.append(session, 0, payload.clone()).await?;
            let bound = NonZeroUsize::new(32).ok_or("nonzero bound")?;
            let mut prefix = store.load(session, bound).await?.ok_or("prefix missing")?;
            let mut actual = Vec::new();
            use futures::StreamExt as _;
            while let Some(bytes) = prefix.chunks.next().await {
                let bytes = bytes?;
                assert!(
                    bytes.len() <= bound.get(),
                    "filesystem read exceeds reservation"
                );
                actual.extend_from_slice(&bytes);
            }
            assert_eq!(actual.as_slice(), payload.as_ref());
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn filesystem_recovery_reclaims_unpublished_tails_before_admission()
    -> gang_testkit::TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::TempDir::new()?;
            let clock = Arc::new(TestClock::new(Timestamp::UNIX_EPOCH));
            let mut store =
                FilesystemUploadSessionStore::new(root.path().to_owned(), clock, u64::MAX)?;
            store.budget_bytes = store.charge(HEADER_BYTES + 6)? * 2;
            let key = Digest::from_bytes(b"interrupted-tail");
            store.append(key, 0, Bytes::from_static(b"prefix")).await?;
            interrupt_append(
                &store,
                key,
                &vec![0x44; usize::try_from(store.allocation_unit * 2)?],
            )?;
            store
                .append(
                    Digest::from_bytes(b"new-session"),
                    0,
                    Bytes::from_static(b"next"),
                )
                .await
                .expect("unpublished data must be reclaimed before quota rejection");
            assert_eq!(fs::metadata(store.path(key))?.len(), HEADER_BYTES + 6);
            assert_eq!(
                store
                    .load(
                        key,
                        NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                    )
                    .await?
                    .ok_or("durable prefix lost")?
                    .collect()
                    .await?,
                b"prefix".as_slice()
            );
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn filesystem_recovery_preserves_resuming_session_accounting() -> gang_testkit::TestResult
    {
        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::TempDir::new()?;
            let clock = Arc::new(TestClock::new(Timestamp::UNIX_EPOCH));
            let mut store =
                FilesystemUploadSessionStore::new(root.path().to_owned(), clock, u64::MAX)?;
            store.budget_bytes = store.allocation_unit * 8;
            let key = Digest::from_bytes(b"resuming-tail");
            store.append(key, 0, Bytes::from_static(b"prefix")).await?;
            store
                .append(
                    Digest::from_bytes(b"other-session"),
                    0,
                    Bytes::from_static(b"other"),
                )
                .await?;
            interrupt_append(
                &store,
                key,
                &vec![0x44; usize::try_from(store.allocation_unit * 2)?],
            )?;
            let growth = Bytes::from(vec![0x45; usize::try_from(store.allocation_unit * 3)?]);
            assert!(
                matches!(
                    store.append(key, 6, growth).await,
                    Err(PortError::Rejected {
                        reason: Rejection::ResourceExhausted,
                        ..
                    })
                ),
                "reconciliation must not subtract a stale pre-truncation charge"
            );
            assert_eq!(
                fs::metadata(store.path(key))?.len(),
                HEADER_BYTES + 6,
                "even a refused append must discard its unpublished tail"
            );
            assert_eq!(
                store
                    .load(
                        key,
                        NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                    )
                    .await?
                    .ok_or("durable prefix lost")?
                    .collect()
                    .await?,
                b"prefix".as_slice()
            );
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn filesystem_recovery_removes_atomic_temps_and_orphan_uploads()
    -> gang_testkit::TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::TempDir::new()?;
            let clock = Arc::new(TestClock::new(Timestamp::UNIX_EPOCH));
            let store = FilesystemUploadSessionStore::new(
                root.path().to_owned(),
                clock.clone(),
                1024 * 1024,
            )?;
            let key = Digest::from_bytes(b"valid-prefix");
            store.append(key, 0, Bytes::from_static(b"prefix")).await?;
            let temporary = root.path().join(".gang-123-456");
            let orphan = store.path(Digest::from_bytes(b"orphan"));
            let unrelated = root.path().join("keep");
            {
                let _lock = store.lock()?;
                fs::write(&temporary, [0; 8])?;
                fs::write(
                    &orphan,
                    Timestamp::UNIX_EPOCH.as_unix_millis().to_le_bytes(),
                )?;
                fs::write(&unrelated, b"keep")?;
                store.rebuild_usage(clock.wall())?;
                assert!(
                    !temporary.exists(),
                    "crashed atomic-write temp must be removed"
                );
                assert!(
                    !orphan.exists(),
                    "upload without a durable head must be removed"
                );
                assert!(
                    FileLock::try_exclusive(&root.path().join("budget.lock"))?.is_none(),
                    "recovery must preserve the locked inode"
                );
            }
            assert_eq!(fs::read(&unrelated)?, b"keep");
            assert_eq!(
                store
                    .load(
                        key,
                        NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                    )
                    .await?
                    .ok_or("durable prefix lost")?
                    .collect()
                    .await?,
                b"prefix".as_slice()
            );
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn filesystem_upload_budget_is_shared_and_recovers_reservations()
    -> gang_testkit::TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::TempDir::new()?;
            let clock = Arc::new(TestClock::new(Timestamp::UNIX_EPOCH));
            let probe =
                FilesystemUploadSessionStore::new(root.path().to_owned(), clock.clone(), u64::MAX)?;
            let budget = probe.charge(HEADER_BYTES + 32)?;
            let first =
                FilesystemUploadSessionStore::new(root.path().to_owned(), clock.clone(), budget)?;
            let second =
                FilesystemUploadSessionStore::new(root.path().to_owned(), clock.clone(), budget)?;
            let a = Digest::from_bytes(b"quota-a");
            let b = Digest::from_bytes(b"quota-b");
            let bytes = Bytes::from(vec![0x42; 32]);
            let (a_result, b_result) = tokio::join!(
                first.append(a, 0, bytes.clone()),
                second.append(b, 0, bytes)
            );
            let (winner, loser) = match (a_result, b_result) {
                (
                    Ok(UploadAppend::Appended),
                    Err(PortError::Rejected {
                        reason: Rejection::ResourceExhausted,
                        ..
                    }),
                ) => (a, b),
                (
                    Err(PortError::Rejected {
                        reason: Rejection::ResourceExhausted,
                        ..
                    }),
                    Ok(UploadAppend::Appended),
                ) => (b, a),
                outcomes => {
                    panic!("exactly one independently opened handle must fit: {outcomes:?}")
                }
            };
            assert_eq!(
                second
                    .load(
                        winner,
                        NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                    )
                    .await?
                    .ok_or("winning prefix missing")?
                    .size,
                32
            );
            first.remove(winner).await?;
            second.append(loser, 0, Bytes::new()).await?;
            assert!(
                matches!(
                    first.append(winner, 0, Bytes::new()).await,
                    Err(PortError::Rejected {
                        reason: Rejection::ResourceExhausted,
                        ..
                    })
                ),
                "empty sessions must consume capacity too"
            );
            second.remove(loser).await?;
            // Simulate a process stopping after capacity was reserved but before files grew.
            {
                let _lock = first.lock()?;
                first.reserve(budget, clock.wall())?;
            }
            first.append(a, 0, Bytes::from_static(b"recovered")).await?;
            assert_eq!(
                first
                    .load(
                        a,
                        NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                    )
                    .await?
                    .ok_or("recovered prefix missing")?
                    .collect()
                    .await?,
                b"recovered".as_slice()
            );
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn filesystem_upload_ignores_unpublished_tail_after_reopen() -> gang_testkit::TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::TempDir::new()?;
            let clock = Arc::new(TestClock::new(Timestamp::UNIX_EPOCH));
            let store = FilesystemUploadSessionStore::new(
                root.path().to_owned(),
                clock.clone(),
                1024 * 1024,
            )?;
            let key = Digest::from_bytes(b"interrupted-append");
            store.append(key, 0, Bytes::from_static(b"prefix")).await?;
            // A process can die after extending the data file but before publishing its offset.
            let mut file = OpenOptions::new().append(true).open(store.path(key))?;
            file.write_all(b"unpublished")?;
            file.sync_all()?;
            let reopened =
                FilesystemUploadSessionStore::new(root.path().to_owned(), clock, 1024 * 1024)?;
            let prefix = reopened
                .load(
                    key,
                    NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1),
                )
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
                    .load(
                        key,
                        NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                    )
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
            let store = FilesystemUploadSessionStore::new(
                root.path().join("uploads"),
                clock.clone(),
                1024 * 1024,
            )?;
            gang_testkit::upload_session_contract(&store).await?;
            let key = Digest::from_bytes(b"reopen");
            store
                .append(key, 0, Bytes::from_static(b"persisted"))
                .await?;
            let reopened = FilesystemUploadSessionStore::new(
                root.path().join("uploads"),
                clock.clone(),
                1024 * 1024,
            )?;
            assert_eq!(
                reopened
                    .load(
                        key,
                        NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                    )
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
            assert!(
                reopened
                    .load(
                        key,
                        NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                    )
                    .await?
                    .is_none()
            );
            Ok(())
        })
        .await?
    }
}
