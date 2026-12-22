//! Local `NVMe` content-addressed disk store (`DiskCas`) implementing [`ContentStore`].

use std::io::{self, Read as _, Seek as _, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt as _;
use futures::stream::{self, BoxStream};
use gang_os::DirectoryLock;
use gang_spi::EngineStore;
use gang_spi::StoreKind;
use gang_spi::WorkerCacheStats;
use gang_spi::{BlobStream, ByteRange, ContentStore, PortError, Rejection};
use gang_types::Digest;
use vfs_store::{
    BlockingScope, Capacity, ObjectStream, OwnedCharge, Quota, ResidentAdmissionMetrics, Store,
};

use crate::layout::{self, GangLayout};
use crate::lru::{BlobMode, CacheKey, PinKind, ShardedLru};
use crate::pins::CasPin;
use crate::scratch::ScratchLedger;
use crate::stats::CasStats;
use crate::tiered::{SharedPortError, map_store_error};

const READ_CHUNK_SIZE: usize = 64 * 1024;
const READ_CHUNK_SIZE_U64: u64 = 64 * 1024;

pub(crate) type Charge = Box<dyn vfs_store::QuotaCharge>;
pub(crate) type VerifiedStore = Store<GangLayout, SharedPortError, Charge>;

struct ErasedQuota<Q>(Q);

impl<Q: Quota> Quota for ErasedQuota<Q> {
    type Charge = Charge;

    fn reserve(&self, bytes: u64) -> Result<Self::Charge, Capacity> {
        self.0
            .reserve(bytes)
            .map(|charge| Box::new(charge) as Charge)
    }

    fn space_changed(&self) -> Option<&tokio::sync::Notify> {
        self.0.space_changed()
    }

    fn scratch_deadline(&self) -> futures::future::BoxFuture<'_, ()> {
        self.0.scratch_deadline()
    }
}

/// Outcome of writing a verified blob to [`DiskCas`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOutcome {
    /// The blob was admitted into `DiskCas` (or was already resident).
    Cached,
    /// Evicting every unpinned entry still could not fit the blob within `budget_bytes`.
    ///
    /// Existing warm entries were left untouched; callers needing the bytes on disk should stream
    /// directly to the action directory via [`crate::Tiered::fetch_direct_to`].
    Bypassed,
}

/// Fast local `NVMe` content-addressed store backed by a 256-way sharded directory tree and a
/// 16-way sharded O(1) LRU index.
#[derive(Debug, Clone)]
pub struct DiskCas {
    inner: Arc<DiskCasInner>,
}

struct DiskCasInner {
    root: PathBuf,
    budget_bytes: u64,
    lru: Arc<ShardedLru>,
    verified: VerifiedStore,
    stats: CasStats,
    scratch: ScratchLedger,
}

impl std::fmt::Debug for DiskCasInner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DiskCasInner")
            .field("root", &self.root)
            .field("budget_bytes", &self.budget_bytes)
            .finish_non_exhaustive()
    }
}

impl DiskCas {
    /// Opens or initializes a [`DiskCas`] rooted at `root` with eviction budget `budget_bytes`.
    ///
    /// Performs a parallel startup scan over existing shard directories, cleans stale temporary
    /// and malformed files, verifies file sizes against their digest suffixes, reconstructs the
    /// sharded LRU from `atime`/`ctime`, and evicts any excess above `budget_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`PortError`] if `root` cannot be scanned or created.
    pub async fn open(
        root: impl AsRef<Path>,
        budget_bytes: u64,
        ledger: ScratchLedger,
    ) -> Result<Self, PortError> {
        Self::open_with_admission_metrics(
            root,
            budget_bytes,
            ledger,
            ResidentAdmissionMetrics::default(),
        )
        .await
    }

    /// Opens the cache with process-lifetime admission counters, taking the exclusive directory
    /// lock on `root` without waiting.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Rejected`] with [`Rejection::CacheDirectoryLocked`] (and source
    /// [`gang_spi::CacheDirectoryLocked`]) immediately when another live holder owns `root`'s
    /// directory lock, or [`PortError::Backend`] if `root` cannot be created or scanned.
    pub async fn open_with_admission_metrics(
        root: impl AsRef<Path>,
        budget_bytes: u64,
        ledger: ScratchLedger,
        metrics: ResidentAdmissionMetrics,
    ) -> Result<Self, PortError> {
        let root_path = root.as_ref().to_path_buf();
        let lock = tokio::task::spawn_blocking(move || {
            DirectoryLock::try_exclusive(&root_path)
                .map_err(PortError::backend)?
                .ok_or_else(|| PortError::cache_directory_locked(root_path))
        })
        .await
        .map_err(PortError::backend)??;
        Self::open_locked(lock, budget_bytes, ledger, metrics).await
    }

    /// Opens the cache by adopting a [`DirectoryLock`] that the caller already holds, without
    /// releasing or re-acquiring the lock.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Backend`] if the locked directory cannot be scanned or initialized.
    pub async fn open_locked(
        lock: DirectoryLock,
        budget_bytes: u64,
        ledger: ScratchLedger,
        metrics: ResidentAdmissionMetrics,
    ) -> Result<Self, PortError> {
        let quota = ledger.store_quota();
        let (root_path, lru, verified) = tokio::task::spawn_blocking(move || {
            let (root_path, directory) = lock.into_parts();
            let scan = layout::scan_cas_root(&root_path)?;
            let lru = Arc::new(ShardedLru::new());
            for entry in scan.entries {
                lru.insert_with_stamp(entry.key, entry.size, entry.stamp);
            }
            lru.rebuild_startup_order();
            let verified = Store::open_indexed_with_metrics(
                directory,
                GangLayout,
                budget_bytes,
                Arc::clone(&lru),
                ErasedQuota(quota),
                metrics,
            )?;
            Ok::<_, io::Error>((root_path, lru, verified))
        })
        .await
        .map_err(PortError::backend)?
        .map_err(PortError::backend)?;

        let stats = CasStats::new(budget_bytes, Arc::clone(&lru));

        let cas = Self {
            inner: Arc::new(DiskCasInner {
                root: root_path,
                budget_bytes,
                lru,
                verified,
                stats,
                scratch: ledger,
            }),
        };

        if cas.inner.lru.size_bytes() > budget_bytes {
            let owner = cas.clone();
            tokio::task::spawn_blocking(move || owner.inner.verified.evict_to(budget_bytes))
                .await
                .map_err(PortError::backend)?
                .map_err(PortError::backend)?;
        }
        Ok(cas)
    }

    /// Waits for all in-flight verified store filesystem tasks to finish.
    pub async fn drain(&self) {
        self.inner.verified.drain().await;
    }

    pub(crate) fn verified(&self) -> &VerifiedStore {
        &self.inner.verified
    }

    pub(crate) fn scratch(&self) -> &ScratchLedger {
        &self.inner.scratch
    }

    /// Returns the filesystem root directory of this store.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.inner.root
    }

    /// Returns the configured byte budget of this store.
    #[must_use]
    pub fn budget_bytes(&self) -> u64 {
        self.inner.budget_bytes
    }

    /// Returns the atomic [`CasStats`] for this store.
    #[must_use]
    pub fn stats(&self) -> &CasStats {
        &self.inner.stats
    }

    /// Returns a [`WorkerCacheStats`] snapshot of this store's metrics.
    #[must_use]
    pub fn worker_cache_stats(&self) -> WorkerCacheStats {
        self.inner.stats.worker_cache_stats()
    }

    /// Returns a read-only handle to logical resident admission metrics.
    #[must_use]
    pub fn resident_admission_metrics(&self) -> ResidentAdmissionMetrics {
        self.inner.verified.resident_admission_metrics()
    }

    /// Returns the number of corrupt local objects removed.
    #[must_use]
    pub fn local_corruptions(&self) -> u64 {
        self.inner.verified.local_corruptions()
    }

    /// Returns the number of warm objects verified on first use.
    #[must_use]
    pub fn warm_verifications(&self) -> u64 {
        self.inner.verified.warm_verifications()
    }

    /// Returns the bytes checked during warm verification.
    #[must_use]
    pub fn warm_verified_bytes(&self) -> u64 {
        self.inner.verified.warm_verified_bytes()
    }

    /// Returns the number of resident objects with at least one lease or tree pin.
    #[must_use]
    pub fn pinned_objects(&self) -> u64 {
        self.inner.lru.pinned_objects()
    }

    /// Returns distinct bytes currently held by [`PinKind::Tree`] pins.
    #[must_use]
    pub fn tree_pinned_bytes(&self) -> u64 {
        self.inner.lru.tree_pinned_bytes()
    }

    /// Acquires an RAII [`PinKind::Lease`] pin for `(digest, executable)` if resident.
    ///
    /// [`Digest::EMPTY`] is always considered resident and returns an inert pin.
    #[must_use]
    pub fn pin_attempt(&self, digest: Digest, executable: bool) -> Option<CasPin> {
        let key = CacheKey::new(digest, BlobMode::from_executable(executable));
        if digest.is_empty() {
            return Some(CasPin::inert(key, PinKind::Lease, 0));
        }
        self.inner
            .verified
            .pin_verified(key)
            .map(|pin| CasPin::from_verified(key, pin))
    }

    pub(crate) async fn verify_for_pin(
        &self,
        digest: Digest,
        executable: bool,
        scope: &BlockingScope,
    ) -> Result<Option<CasPin>, PortError> {
        if let Some(pin) = self.pin_attempt(digest, executable) {
            return Ok(Some(pin));
        }
        let key = CacheKey::new(digest, BlobMode::from_executable(executable));
        if !self.inner.lru.contains(key) {
            return Ok(None);
        }
        let disk = self.clone();
        scope
            .run(move |_| disk.inner.verified.open_local(key))
            .await
            .map_err(PortError::backend)?
            .map_err(|error| map_store_error(digest, error))?;
        Ok(self.pin_attempt(digest, executable))
    }

    /// Acquires an RAII [`PinKind::Tree`] pin for `(digest, executable)` if resident and within
    /// `max_tree_pinned_bytes`.
    ///
    /// [`Digest::EMPTY`] always returns an inert pin.
    #[must_use]
    pub fn pin_tree(
        &self,
        digest: Digest,
        executable: bool,
        max_tree_pinned_bytes: u64,
    ) -> Option<CasPin> {
        let key = CacheKey::new(digest, BlobMode::from_executable(executable));
        if digest.is_empty() {
            return Some(CasPin::inert(key, PinKind::Tree, 0));
        }
        let verified = self.inner.verified.pin_verified(key)?;
        self.inner
            .lru
            .pin_tree_within_cap_generation(key, max_tree_pinned_bytes)
            .map(|generation| {
                CasPin::new(
                    Arc::clone(&self.inner.lru),
                    key,
                    PinKind::Tree,
                    digest.size(),
                    Some(generation),
                )
                .with_verified(verified)
            })
    }

    /// Streams, verifies, and either stores `body` in `DiskCas` (for `executable` mode) or reports
    /// [`WriteOutcome::Bypassed`] when unpinned eviction cannot make room within `budget_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Rejected`] with [`Rejection::DigestMismatch`] if `body` does not match
    /// `digest`, or [`PortError::Backend`] on filesystem or stream failure.
    pub async fn write_with_mode(
        &self,
        digest: Digest,
        body: BlobStream,
        executable: bool,
    ) -> Result<WriteOutcome, PortError> {
        self.write_with_mode_inner(digest, body, executable, None)
            .await
    }

    /// Writes a verified blob while retaining all filesystem tasks in `scope` through shutdown.
    ///
    /// # Errors
    ///
    /// Returns [`PortError`] on cancellation, digest mismatch, filesystem, or stream failure.
    pub async fn write_with_mode_scoped(
        &self,
        digest: Digest,
        body: BlobStream,
        executable: bool,
        scope: &BlockingScope,
    ) -> Result<WriteOutcome, PortError> {
        self.write_with_mode_inner(digest, body, executable, Some(scope))
            .await
    }

    async fn write_with_mode_inner(
        &self,
        digest: Digest,
        body: BlobStream,
        executable: bool,
        scope: Option<&BlockingScope>,
    ) -> Result<WriteOutcome, PortError> {
        if scope.is_some_and(BlockingScope::is_cancelled) {
            return Err(PortError::unavailable("cache write cancelled"));
        }
        if body.size != digest.size() {
            return Err(PortError::refused(Rejection::DigestMismatch));
        }
        if digest.is_empty() {
            verify_empty_stream(body, scope).await?;
            return Ok(WriteOutcome::Cached);
        }
        let key = CacheKey::new(digest, BlobMode::from_executable(executable));
        let stream = ObjectStream::new(
            body.size,
            body.chunks.map(|chunk| chunk.map_err(SharedPortError::new)),
        );
        let admitted = self
            .inner
            .verified
            .write_resident(key, stream, scope)
            .await
            .map_err(|error| map_store_error(digest, error))?;
        Ok(if admitted {
            WriteOutcome::Cached
        } else {
            WriteOutcome::Bypassed
        })
    }

    pub(crate) fn materialize_input<Q: Quota>(
        &self,
        digest: Digest,
        executable: bool,
        dest: &Path,
        quota: &Q,
        cancelled: &std::sync::atomic::AtomicBool,
    ) -> Result<Option<OwnedCharge<Q::Charge>>, PortError> {
        let key = CacheKey::new(digest, BlobMode::from_executable(executable));
        self.inner
            .verified
            .materialize_resident(key, dest, quota, cancelled)
            .map(|file| file.map(vfs_store::OwnedFile::adopt))
            .map_err(|error| map_store_error(digest, error))
    }

    pub(crate) async fn read_mode(
        &self,
        digest: Digest,
        range: ByteRange,
        executable: bool,
    ) -> Result<Option<BlobStream>, PortError> {
        if digest.is_empty() {
            if range.offset > 0 {
                return Err(PortError::refused(Rejection::OutOfRange));
            }
            return Ok(Some(BlobStream::empty()));
        }
        let owner = self.clone();
        let key = CacheKey::new(digest, BlobMode::from_executable(executable));
        let opened = tokio::task::spawn_blocking(move || owner.inner.verified.open_local(key))
            .await
            .map_err(PortError::backend)?
            .map_err(|error| map_store_error(digest, error))?;
        let Some(mut file) = opened else {
            return Ok(None);
        };
        let total = digest.size();
        if range.offset > total {
            return Err(PortError::refused(Rejection::OutOfRange));
        }
        if range.offset == total {
            return Ok(Some(BlobStream::empty()));
        }

        let available = total - range.offset;
        let len = match range.limit {
            Some(limit) => available.min(limit.get()),
            None => available,
        };

        let offset = range.offset;
        let file = tokio::task::spawn_blocking(move || {
            file.seek(SeekFrom::Start(offset))?;
            Ok::<_, io::Error>(file)
        })
        .await
        .map_err(PortError::backend)?
        .map_err(PortError::backend)?;

        let chunks: BoxStream<'static, Result<Bytes, PortError>> =
            Box::pin(stream::unfold(Some((file, len)), |state| async move {
                let (mut file, remaining) = state?;
                if remaining == 0 {
                    return None;
                }
                let to_read =
                    usize::try_from(remaining.min(READ_CHUNK_SIZE_U64)).unwrap_or(READ_CHUNK_SIZE);

                let step = tokio::task::spawn_blocking(move || {
                    let mut buf = vec![0_u8; to_read];
                    let read = file.read(&mut buf)?;
                    buf.truncate(read);
                    Ok::<_, io::Error>((file, Bytes::from(buf)))
                })
                .await;

                match step {
                    Ok(Ok((file, bytes))) => {
                        if bytes.is_empty() {
                            Some((
                                Err(PortError::backend(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "cached blob truncated on disk",
                                ))),
                                None,
                            ))
                        } else {
                            let read_len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
                            let next_remaining = remaining.saturating_sub(read_len);
                            Some((Ok(bytes), Some((file, next_remaining))))
                        }
                    }
                    Ok(Err(error)) => Some((Err(PortError::backend(error)), None)),
                    Err(join_err) => Some((Err(PortError::backend(join_err)), None)),
                }
            }));

        Ok(Some(BlobStream { size: len, chunks }))
    }
}

impl ContentStore for DiskCas {
    async fn find_missing(
        &self,
        digests: &[Digest],
        missing: &mut Vec<Digest>,
    ) -> Result<(), PortError> {
        missing.clear();
        for &digest in digests {
            if digest.is_empty() {
                continue;
            }
            if !self
                .inner
                .lru
                .contains(CacheKey::new(digest, BlobMode::Plain))
                && !self
                    .inner
                    .lru
                    .contains(CacheKey::new(digest, BlobMode::Executable))
            {
                missing.push(digest);
            }
        }
        Ok(())
    }

    async fn read(
        &self,
        digest: Digest,
        range: ByteRange,
    ) -> Result<Option<BlobStream>, PortError> {
        let result = match self.read_mode(digest, range, false).await? {
            Some(stream) => Some(stream),
            None => self.read_mode(digest, range, true).await?,
        };
        if let Some(stream) = &result {
            self.inner.stats.record_local_read(stream.size);
        }
        Ok(result)
    }

    async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
        match self.write_with_mode(digest, body, false).await? {
            WriteOutcome::Cached => Ok(()),
            WriteOutcome::Bypassed => Err(PortError::rejected(
                Rejection::ResourceExhausted,
                io::Error::other("content store capacity cannot admit the verified blob"),
            )),
        }
    }

    fn usage(&self) -> Option<EngineStore> {
        Some(self.inner.stats.engine_store(StoreKind::Content))
    }
}

async fn next_chunk(
    body: &mut BlobStream,
    scope: Option<&BlockingScope>,
) -> Result<Option<Result<Bytes, PortError>>, PortError> {
    if let Some(scope) = scope {
        tokio::select! {
            biased;
            () = scope.cancelled() => Err(PortError::unavailable("cache write cancelled")),
            next = body.chunks.next() => Ok(next),
        }
    } else {
        Ok(body.chunks.next().await)
    }
}

async fn verify_empty_stream(
    mut body: BlobStream,
    scope: Option<&BlockingScope>,
) -> Result<(), PortError> {
    while let Some(chunk) = next_chunk(&mut body, scope).await? {
        let chunk = chunk?;
        if !chunk.is_empty() {
            return Err(PortError::refused(Rejection::DigestMismatch));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::fs::{self, File};
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
    use std::path::Path;
    use std::sync::Arc;

    use bytes::Bytes;
    use futures::{StreamExt as _, stream};
    use gang_os::DirectoryLock;
    use gang_spi::EngineStore;
    use gang_spi::StoreKind;
    use gang_spi::{
        BlobStream, ByteRange, CacheDirectoryLocked, ContentStore, PortError, Rejection,
    };
    use gang_testkit::{TestResult, content_store_contract};
    use gang_types::{Digest, Fix as _};
    use rustix::fs::{FlockOperation, flock};
    use vfs_store::ResidentAdmissionMetrics;

    use super::{DiskCas, WriteOutcome};
    use crate::layout::{DETERMINISTIC_MTIME_SECS, blob_path};
    use crate::lru::{BlobMode, CacheKey};
    use crate::scratch::ScratchLedger;
    use vfs_store::BlockingScope;

    struct TempDir {
        directory: tempfile::TempDir,
    }

    impl TempDir {
        fn new() -> Result<Self, std::io::Error> {
            Ok(Self {
                directory: tempfile::tempdir()?,
            })
        }

        fn path(&self) -> &Path {
            self.directory.path()
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = gang_os::fs::remove_dir_optional(self.path());
        }
    }

    /// Runs `future` while no test forks a child: a lock dropped by one of these tests would
    /// otherwise stay held for an instant in the copy of its descriptor that a child forked by
    /// another test shares until `exec` (`gang_testkit::fork_gate`).
    fn locking<F>(future: F) -> TestResult
    where
        F: std::future::Future<Output = TestResult>,
    {
        let _lock_user = gang_testkit::fork_gate::lock_user();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(future)
    }

    #[test]
    fn a_second_cache_cannot_share_a_live_cache_directory() -> TestResult {
        locking(async {
            let dir = TempDir::new()?;
            let ledger = ScratchLedger::new(dir.path().to_path_buf());
            let live = DiskCas::open(dir.path(), 4, ledger.clone()).await?;
            let error = DiskCas::open(dir.path(), 4, ledger.clone())
                .await
                .err()
                .ok_or("a live cache's directory was opened twice")?;
            assert!(
                matches!(
                    error,
                    PortError::Rejected {
                        reason: Rejection::CacheDirectoryLocked,
                        ..
                    }
                ),
                "expected CacheDirectoryLocked rejection, got {error:?}"
            );
            let locked = error
                .source()
                .and_then(|source| source.downcast_ref::<CacheDirectoryLocked>())
                .ok_or("expected typed CacheDirectoryLocked source")?;
            assert_eq!(locked.path, dir.path());
            assert_eq!(error.fix(), locked.fix());
            let fix = error.fix().ok_or("expected actionable Fix line")?;
            assert!(!fix.is_empty() && !fix.contains('\n'));

            // Releasing the first holder frees the directory lock immediately.
            drop(live);
            let _reopened = DiskCas::open(dir.path(), 4, ledger).await?;
            Ok(())
        })
    }

    #[test]
    fn an_externally_locked_cache_directory_is_refused_immediately() -> TestResult {
        locking(async {
            let dir = TempDir::new()?;
            let holder = File::open(dir.path())?;
            flock(&holder, FlockOperation::NonBlockingLockExclusive)?;
            let ledger = ScratchLedger::new(dir.path().to_path_buf());
            let error = DiskCas::open(dir.path(), 4, ledger.clone())
                .await
                .err()
                .ok_or("a locked cache directory was opened")?;
            assert!(matches!(
                error,
                PortError::Rejected {
                    reason: Rejection::CacheDirectoryLocked,
                    ..
                }
            ));
            assert!(error.fix().is_some());
            drop(holder);
            let _opened = DiskCas::open(dir.path(), 4, ledger).await?;
            Ok(())
        })
    }

    #[test]
    fn open_locked_adopts_directory_lock_without_releasing_exclusivity() -> TestResult {
        locking(async {
            let dir = TempDir::new()?;
            let lock = DirectoryLock::try_exclusive(dir.path())?
                .ok_or("initial directory lock was busy")?;
            let ledger = ScratchLedger::new(dir.path().to_path_buf());
            let live =
                DiskCas::open_locked(lock, 4, ledger.clone(), ResidentAdmissionMetrics::default())
                    .await?;
            let second = DiskCas::open(dir.path(), 4, ledger.clone())
                .await
                .err()
                .ok_or("adopted lock failed to exclude second holder")?;
            assert!(matches!(
                second,
                PortError::Rejected {
                    reason: Rejection::CacheDirectoryLocked,
                    ..
                }
            ));
            live.drain().await;
            drop(live);
            let _reopened = DiskCas::open(dir.path(), 4, ledger).await?;
            Ok(())
        })
    }

    #[tokio::test]
    async fn scoped_verifiers_cancel_without_waiting_for_stream_eof() -> TestResult {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let dir = TempDir::new()?;
            let cas =
                DiskCas::open(dir.path(), 4, ScratchLedger::new(dir.path().to_path_buf())).await?;
            let resident = Bytes::from_static(b"warm");
            let resident_digest = Digest::from_bytes(&resident);
            cas.write(resident_digest, BlobStream::from_bytes(resident.clone()))
                .await?;
            let bypassed = Digest::from_bytes(b"too large");
            for digest in [Digest::EMPTY, resident_digest, bypassed] {
                let scope = BlockingScope::new();
                let body = BlobStream {
                    size: digest.size(),
                    chunks: Box::pin(stream::pending()),
                };
                let mut write = Box::pin(cas.write_with_mode_scoped(digest, body, false, &scope));
                assert!(futures::poll!(write.as_mut()).is_pending());
                scope.cancel();
                assert!(matches!(
                    write.await,
                    Err(gang_spi::PortError::Unavailable(_))
                ));
                scope.cancel_and_join().await;
            }
            assert_eq!(
                cas.read(resident_digest, ByteRange::FULL)
                    .await?
                    .ok_or("resident")?
                    .collect()
                    .await?,
                resident
            );
            assert!(cas.read(bypassed, ByteRange::FULL).await?.is_none());
            assert_eq!(
                fs::read_dir(cas.root().join(crate::TMP_DIR_NAME))?.count(),
                0
            );
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn cancelled_drain_retains_unfinished_blocking_task() -> TestResult {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let scope = BlockingScope::new();
            let entered = Arc::new(tokio::sync::Notify::new());
            let latch = TestLatch::new();
            let _guard = LatchGuard(Arc::clone(&latch));
            let worker_latch = Arc::clone(&latch);
            let worker_entered = Arc::clone(&entered);
            let mut work = Box::pin(scope.run(move |_| {
                worker_entered.notify_one();
                worker_latch.wait();
            }));
            assert!(futures::poll!(work.as_mut()).is_pending());
            entered.notified().await;
            drop(work);
            let mut first = Box::pin(scope.cancel_and_join());
            let first_pending = futures::poll!(first.as_mut()).is_pending();
            drop(first);
            let mut second = Box::pin(scope.cancel_and_join());
            let second_pending = futures::poll!(second.as_mut()).is_pending();
            latch.release();
            second.await;
            assert!(
                first_pending,
                "first drain released an unfinished blocking task"
            );
            assert!(
                second_pending,
                "dropping a drain detached its unfinished blocking task"
            );
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn disk_cas_passes_content_store_contract() -> TestResult {
        let dir = TempDir::new()?;
        let cas = DiskCas::open(
            dir.path(),
            1024 * 1024,
            ScratchLedger::new(dir.path().to_path_buf()),
        )
        .await?;
        content_store_contract(&cas).await
    }

    #[tokio::test]
    async fn authoritative_write_refuses_capacity_bypass() -> TestResult {
        let dir = TempDir::new()?;
        let cas =
            DiskCas::open(dir.path(), 4, ScratchLedger::new(dir.path().to_path_buf())).await?;
        let payload = Bytes::from_static(b"too large");
        let digest = Digest::from_bytes(&payload);
        assert!(matches!(
            cas.write(digest, BlobStream::from_bytes(payload.clone()))
                .await,
            Err(gang_spi::PortError::Rejected {
                reason: gang_spi::Rejection::ResourceExhausted,
                ..
            })
        ));
        assert_eq!(
            cas.write_with_mode(digest, BlobStream::from_bytes(payload), false)
                .await?,
            WriteOutcome::Bypassed
        );
        Ok(())
    }

    #[tokio::test]
    async fn authoritative_write_refuses_pinned_capacity() -> TestResult {
        let dir = TempDir::new()?;
        let resident = Bytes::from_static(b"resident");
        let replacement = Bytes::from_static(b"replaced");
        let digest = Digest::from_bytes(&resident);
        let cas = DiskCas::open(
            dir.path(),
            digest.size(),
            ScratchLedger::new(dir.path().to_path_buf()),
        )
        .await?;
        cas.write(digest, BlobStream::from_bytes(resident.clone()))
            .await?;
        let _pin = cas.pin_attempt(digest, false).ok_or("resident pin")?;
        let replacement_digest = Digest::from_bytes(&replacement);
        assert!(matches!(
            cas.write(
                replacement_digest,
                BlobStream::from_bytes(replacement.clone())
            )
            .await,
            Err(gang_spi::PortError::Rejected {
                reason: gang_spi::Rejection::ResourceExhausted,
                ..
            })
        ));
        assert_eq!(
            cas.write_with_mode(
                replacement_digest,
                BlobStream::from_bytes(replacement),
                false
            )
            .await?,
            WriteOutcome::Bypassed
        );
        assert_eq!(
            cas.read(digest, ByteRange::FULL)
                .await?
                .ok_or("resident survives")?
                .collect()
                .await?,
            resident
        );
        Ok(())
    }

    #[tokio::test]
    async fn duplicate_write_pins_residency_until_stream_verified() -> TestResult {
        let dir = TempDir::new()?;
        let payload = Bytes::from_static(b"resident");
        let digest = Digest::from_bytes(&payload);
        let cas = DiskCas::open(
            dir.path(),
            digest.size(),
            ScratchLedger::new(dir.path().to_path_buf()),
        )
        .await?;
        cas.write(digest, BlobStream::from_bytes(payload.clone()))
            .await?;

        let (resume, resumed) = tokio::sync::oneshot::channel();
        let prefix = payload.slice(..4);
        let suffix = payload.slice(4..);
        let chunks = stream::once(async move { Ok(prefix) }).chain(stream::once(async move {
            resumed.await.expect("resume duplicate stream");
            Ok(suffix)
        }));
        let duplicate = cas.write(
            digest,
            BlobStream {
                size: digest.size(),
                chunks: Box::pin(chunks),
            },
        );
        tokio::pin!(duplicate);
        assert!(futures::poll!(duplicate.as_mut()).is_pending());

        cas.inner.verified.evict_to(0)?;
        let pressure = Bytes::from_static(b"pressure");
        assert_eq!(
            cas.write_with_mode(
                Digest::from_bytes(&pressure),
                BlobStream::from_bytes(pressure),
                false,
            )
            .await?,
            WriteOutcome::Bypassed
        );
        assert_eq!(cas.inner.lru.pinned_bytes(), digest.size());
        resume.send(()).expect("duplicate stream still waiting");
        duplicate.await?;

        assert_eq!(cas.inner.lru.pinned_bytes(), 0);
        assert_eq!(
            cas.read(digest, ByteRange::FULL)
                .await?
                .ok_or("verified duplicate must remain resident")?
                .collect()
                .await?,
            payload
        );
        cas.inner.verified.evict_to(0)?;
        assert!(cas.read(digest, ByteRange::FULL).await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn open_reader_survives_eviction_and_republication() -> TestResult {
        let dir = TempDir::new()?;
        let payload = Bytes::from_static(b"republished");
        let digest = Digest::from_bytes(&payload);
        let cas = DiskCas::open(
            dir.path(),
            digest.size(),
            ScratchLedger::new(dir.path().to_path_buf()),
        )
        .await?;
        cas.write(digest, BlobStream::from_bytes(payload.clone()))
            .await?;
        let stream = cas.read(digest, ByteRange::FULL).await?.ok_or("resident")?;
        cas.inner.verified.evict_to(0)?;
        assert!(cas.read(digest, ByteRange::FULL).await?.is_none());
        cas.write(digest, BlobStream::from_bytes(payload.clone()))
            .await?;
        assert_eq!(stream.collect().await?, payload);
        assert_eq!(
            cas.read(digest, ByteRange::FULL)
                .await?
                .ok_or("republished")?
                .collect()
                .await?,
            payload
        );
        Ok(())
    }

    #[tokio::test]
    async fn insert_sets_deterministic_mtime_and_separate_mode_inodes() -> TestResult {
        let dir = TempDir::new()?;
        let cas = DiskCas::open(
            dir.path(),
            1024 * 1024,
            ScratchLedger::new(dir.path().to_path_buf()),
        )
        .await?;
        let payload = b"#!/bin/sh\necho hi\n";
        let digest = Digest::from_bytes(payload);

        assert_eq!(
            cas.write_with_mode(
                digest,
                BlobStream::from_bytes(Bytes::from_static(payload)),
                false
            )
            .await?,
            WriteOutcome::Cached
        );
        assert_eq!(
            cas.write_with_mode(
                digest,
                BlobStream::from_bytes(Bytes::from_static(payload)),
                true
            )
            .await?,
            WriteOutcome::Cached
        );

        let plain_path = blob_path(dir.path(), CacheKey::new(digest, BlobMode::Plain));
        let exec_path = blob_path(dir.path(), CacheKey::new(digest, BlobMode::Executable));
        let plain_meta = fs::metadata(&plain_path)?;
        let exec_meta = fs::metadata(&exec_path)?;

        assert_ne!(plain_meta.ino(), exec_meta.ino());
        assert_eq!(plain_meta.permissions().mode() & 0o777, 0o444);
        assert_eq!(exec_meta.permissions().mode() & 0o777, 0o555);
        assert_eq!(
            u64::try_from(plain_meta.mtime()).unwrap_or(0),
            DETERMINISTIC_MTIME_SECS
        );
        assert_eq!(
            u64::try_from(exec_meta.mtime()).unwrap_or(0),
            DETERMINISTIC_MTIME_SECS
        );
        Ok(())
    }

    #[test]
    fn startup_scan_cleans_tmp_malformed_and_evicts_excess() -> TestResult {
        locking(async {
            let dir = TempDir::new()?;
            let payload_a = b"startup-payload-aaaa";
            let payload_b = b"startup-payload-bbbb";
            let digest_a = Digest::from_bytes(payload_a);
            let digest_b = Digest::from_bytes(payload_b);

            {
                let cas = DiskCas::open(
                    dir.path(),
                    1024,
                    ScratchLedger::new(dir.path().to_path_buf()),
                )
                .await?;
                cas.write(
                    digest_a,
                    BlobStream::from_bytes(Bytes::from_static(payload_a)),
                )
                .await?;
                cas.write(
                    digest_b,
                    BlobStream::from_bytes(Bytes::from_static(payload_b)),
                )
                .await?;
            }

            // Plant stale `.tmp`, `tmp/orphan`, malformed file, and size-mismatched file.
            fs::create_dir_all(dir.path().join(".tmp"))?;
            fs::write(dir.path().join(".tmp/stale"), b"leftover")?;
            fs::write(dir.path().join("tmp/orphan"), b"leftover")?;
            let bad_digest = Digest::from_bytes(b"corrupt-size");
            let bad_path = blob_path(dir.path(), CacheKey::new(bad_digest, BlobMode::Plain));
            fs::create_dir_all(bad_path.parent().ok_or("missing parent")?)?;
            fs::write(&bad_path, b"wrong")?;
            fs::create_dir_all(dir.path().join("00"))?;
            fs::write(dir.path().join("00/garbage"), b"junk")?;

            // Reopen with budget only big enough for one of the two 20-byte blobs.
            let cas = DiskCas::open(
                dir.path(),
                digest_a.size(),
                ScratchLedger::new(dir.path().to_path_buf()),
            )
            .await?;
            assert!(!dir.path().join(".tmp").exists());
            assert!(!dir.path().join("tmp/orphan").exists());
            assert!(!bad_path.exists());
            assert!(!dir.path().join("00/garbage").exists());
            assert_eq!(
                cas.usage(),
                Some(EngineStore {
                    store: StoreKind::Content,
                    used: digest_a.size(),
                    budget: digest_a.size(),
                    evicted: digest_b.size(),
                })
            );
            Ok(())
        })
    }

    #[test]
    fn warm_corruption_is_removed_and_counted() -> TestResult {
        locking(async {
            let dir = TempDir::new()?;
            let payload = Bytes::from_static(b"warm-data");
            let digest = Digest::from_bytes(&payload);
            {
                let cas = DiskCas::open(
                    dir.path(),
                    1024,
                    ScratchLedger::new(dir.path().to_path_buf()),
                )
                .await?;
                cas.write(digest, BlobStream::from_bytes(payload)).await?;
            }
            let path = blob_path(dir.path(), CacheKey::new(digest, BlobMode::Plain));
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
            fs::write(&path, b"bad--data")?;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o444))?;
            let cas = DiskCas::open(
                dir.path(),
                1024,
                ScratchLedger::new(dir.path().to_path_buf()),
            )
            .await?;
            let absent = Digest::from_bytes(b"not indexed");
            let mut missing = Vec::new();
            cas.find_missing(&[digest, absent, Digest::EMPTY], &mut missing)
                .await?;
            assert_eq!(missing, [absent]);
            assert_eq!(
                cas.warm_verifications(),
                0,
                "missing scan must not hash a warm entry"
            );
            assert!(cas.read(digest, ByteRange::FULL).await?.is_none());
            assert_eq!(cas.local_corruptions(), 1);
            assert_eq!(cas.warm_verifications(), 1);
            assert_eq!(cas.warm_verified_bytes(), digest.size());
            assert_eq!(cas.stats().size_bytes(), 0);
            Ok(())
        })
    }

    #[tokio::test]
    async fn bypass_when_pinned_or_oversized_preserves_warm_entries() -> TestResult {
        let dir = TempDir::new()?;
        let small = b"warm-small";
        let small_digest = Digest::from_bytes(small);
        let big = b"this-blob-exceeds-remaining-budget";
        let big_digest = Digest::from_bytes(big);

        let budget = small_digest.size() + 10;
        let cas = DiskCas::open(
            dir.path(),
            budget,
            ScratchLedger::new(dir.path().to_path_buf()),
        )
        .await?;
        cas.write(
            small_digest,
            BlobStream::from_bytes(Bytes::from_static(small)),
        )
        .await?;
        let _pin = cas.pin_attempt(small_digest, false).ok_or("missing pin")?;

        // `small_digest` is pinned (10 bytes), `big` (34 bytes) cannot fit even after eviction.
        let outcome = cas
            .write_with_mode(
                big_digest,
                BlobStream::from_bytes(Bytes::from_static(big)),
                false,
            )
            .await?;
        assert_eq!(outcome, WriteOutcome::Bypassed);
        assert!(cas.read(small_digest, ByteRange::FULL).await?.is_some());
        assert!(cas.read(big_digest, ByteRange::FULL).await?.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn staged_plain_and_executable_files_have_private_inodes() -> TestResult {
        let dir = TempDir::new()?;
        let cas = DiskCas::open(
            dir.path().join("cas"),
            1024 * 1024,
            ScratchLedger::new(dir.path().to_path_buf()),
        )
        .await?;
        let payload = b"staged-content";
        let digest = Digest::from_bytes(payload);
        cas.write(digest, BlobStream::from_bytes(Bytes::from_static(payload)))
            .await?;

        let plain_dest = dir.path().join("work/plain");
        let exec_dest = dir.path().join("work/exec");
        let reservation = cas.scratch().try_admit(0).map_err(|_| "no scratch space")?;
        let quota = reservation.quota();
        let cancelled = std::sync::atomic::AtomicBool::new(false);

        let _plain = cas
            .materialize_input(digest, false, &plain_dest, &quota, &cancelled)?
            .ok_or("missing plain blob")?;
        assert!(
            cas.materialize_input(digest, true, &exec_dest, &quota, &cancelled)?
                .is_none()
        );
        cas.write_with_mode(
            digest,
            BlobStream::from_bytes(Bytes::from_static(payload)),
            true,
        )
        .await?;
        let _exec = cas
            .materialize_input(digest, true, &exec_dest, &quota, &cancelled)?
            .ok_or("missing executable blob")?;

        assert_eq!(fs::read(&plain_dest)?, payload);
        assert_eq!(fs::read(&exec_dest)?, payload);
        assert_eq!(
            fs::metadata(&plain_dest)?.permissions().mode() & 0o777,
            0o444
        );
        assert_eq!(
            fs::metadata(&exec_dest)?.permissions().mode() & 0o777,
            0o555
        );
        fs::set_permissions(&plain_dest, fs::Permissions::from_mode(0o600))?;
        fs::write(&plain_dest, b"modified by action")?;
        let source = blob_path(cas.root(), CacheKey::new(digest, BlobMode::Plain));
        assert_eq!(fs::metadata(&source)?.permissions().mode() & 0o777, 0o444);
        assert_eq!(fs::read(&source)?, payload);
        let next = dir.path().join("next/plain");
        let _next = cas
            .materialize_input(digest, false, &next, &quota, &cancelled)?
            .ok_or("missing plain blob on second attempt")?;
        assert_eq!(fs::read(next)?, payload);
        Ok(())
    }

    struct TestLatch {
        done: parking_lot::Mutex<bool>,
        cv: parking_lot::Condvar,
    }

    impl TestLatch {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                done: parking_lot::Mutex::new(false),
                cv: parking_lot::Condvar::new(),
            })
        }

        fn wait(&self) {
            let mut guard = self.done.lock();
            while !*guard {
                self.cv.wait(&mut guard);
            }
        }

        fn release(&self) {
            *self.done.lock() = true;
            self.cv.notify_all();
        }
    }

    struct LatchGuard(Arc<TestLatch>);

    impl Drop for LatchGuard {
        fn drop(&mut self) {
            self.0.release();
        }
    }
}
