//! Tiered fast/slow [`ContentStore`] composition with verified local and owned publication.

use std::borrow::Borrow;
use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt as _;
use futures::stream::{self, BoxStream};
use gang_clock::{Clock, SystemClock};
use gang_spi::EngineStore;
use gang_spi::{BlobStream, ByteRange, ContentStore, PortError, Rejection};
use gang_types::Digest;
use parking_lot::Mutex;
use sha2::{Digest as _, Sha256};
use tokio::sync::mpsc;
use vfs_mount::{ContentLeases, ViewError};
use vfs_store::{
    BlockingScope, Capacity, FileLease, ObjectSource, ObjectStream, OwnedCharge, Quota, StoreError,
    WorkScope,
};

use crate::disk::{Charge, DiskCas, WriteOutcome};
use crate::lru::{BlobMode, CacheKey};
use crate::pins::CasPin;
use crate::relay::{Relay, Route};

const READ_CHUNK_SIZE: usize = 64 * 1024;
const READ_CHUNK_SIZE_U64: u64 = 64 * 1024;
const TEE_CHANNEL_CAPACITY: usize = 8;

/// Outcome of staging a blob into the local fast [`DiskCas`] via [`Tiered::fetch_to_local`].
#[derive(Debug)]
pub enum FetchOutcome {
    /// [`Digest::EMPTY`] was short-circuited in memory with no CAS entry needed.
    Empty,
    /// The blob is resident in [`DiskCas`] and protected against eviction by an RAII [`CasPin`].
    Cached(CasPin),
    /// The blob could not fit in [`DiskCas`] even after evicting all unpinned entries.
    ///
    /// Callers can adopt a verified transient file via [`Tiered::fetch_direct_to`].
    Bypassed,
    /// A concurrent caller already fetched a transient backing. Keep the lease until adoption.
    Transient(FileLease),
    /// The blob was absent from both [`DiskCas`] and the slow store.
    Missing,
}

/// The most blobs one attempt asks the controller for; its later reads go to the store, whether the
/// controller answered the earlier ones or not.
/// The relay exists for the serial chain of a tree's directory levels and the few new files at its
/// end, where one trip per blob is the cost. An attempt that reads many more blobs is moving
/// bytes, which the store scales out and a controller does not: production hydrations read 10
/// blobs at the median, 45 at the 95th percentile and 2,000 to 23,000 for a cold C++ tree (1,204
/// such attempts in a week, averaging 103 KB a blob). This covers the 95th percentile.
pub const RELAYED_READS_PER_ATTEMPT: u64 = 64;

/// Fills the relay served whose receiving attempt has not yet been credited, keyed like the fills
/// themselves (digest and mode). A fill the store serves removes its key, so a stale entry cannot
/// credit a later store read. Bounded, cleared when full (the credit then falls to `remote`).
const RELAYED_FILLS_BOUND: usize = 4096;

/// Which tier served a completed blob read through [`Tiered::read_with_source`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadSource {
    /// Served from local [`DiskCas`] (including empty digests and coalesced local reuse).
    Local,
    /// Served from the controller's small-blob cache through the relay.
    Relayed,
    /// Served directly from the slow store (including reads overtaken by the store).
    Remote,
}

/// Read activity attributed to one staging attempt. `local_*`, `remote_*`, and `relayed_*`
/// exclude directory and tree cache hits; `dir_*` counts input directory resolutions including
/// `DirectoryCache` hits.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadStats {
    /// Resident blob hits, including reuse of another attempt's fill.
    pub local_blobs: u64,
    /// Logical bytes represented by those hits.
    pub local_bytes: u64,
    /// Remote blob reads issued by the attempt against the store, including directory reads.
    pub remote_blobs: u64,
    /// Logical bytes represented by those reads, before storage or transport compression.
    pub remote_bytes: u64,
    /// Blobs the controller served through the relay instead; counted in neither `remote_blobs`
    /// nor `local_blobs`.
    pub relayed_blobs: u64,
    /// Logical bytes represented by the relayed reads.
    pub relayed_bytes: u64,
    /// Levels of the input directory tree that waited for at least one non-disk fetch.
    pub tree_levels: u64,
    /// Time the attempt spent waiting in those levels.
    pub tree_wait: Duration,
    /// Input directories served from the worker's in-memory `DirectoryCache`.
    pub dir_cache_hits: u64,
    /// Input directories served from local `DiskCas` (or coalesced local reuse).
    pub dir_disk_hits: u64,
    /// Input directories served from the controller's small-blob cache through the relay.
    pub dir_relayed: u64,
    /// Input directories served directly from the slow store (including overtaken reads).
    pub dir_s3: u64,
}

/// An attempt's read tally and the relay slots it has reserved.
#[derive(Debug, Default)]
struct Tally {
    stats: Mutex<ReadStats>,
    /// Reads the controller was asked for, at most [`RELAYED_READS_PER_ATTEMPT`].
    relay_reserved: AtomicU64,
}

/// A [`PortError`] shared by the callers of one failed operation.
#[derive(Debug, Clone)]
pub struct SharedPortError(Arc<PortError>);

impl SharedPortError {
    /// Shares `error` among the callers of one failed operation.
    #[must_use]
    pub fn new(error: PortError) -> Self {
        Self(Arc::new(error))
    }

    /// An error of the same kind for one caller; the last caller gets the original.
    #[must_use]
    pub fn into_port_error(self) -> PortError {
        match Arc::try_unwrap(self.0) {
            Ok(owned) => owned,
            Err(shared) => {
                let cloned = Self(shared);
                match &*cloned.0 {
                    PortError::Config(_) => PortError::config(cloned),
                    PortError::NotFound(subject) => PortError::NotFound(subject.clone()),
                    PortError::Rejected {
                        reason,
                        source: Some(_),
                    } => PortError::rejected(*reason, cloned),
                    PortError::Rejected {
                        reason,
                        source: None,
                    } => PortError::refused(*reason),
                    PortError::Unsupported { operation } => PortError::Unsupported { operation },
                    PortError::Unavailable(_) => PortError::unavailable(cloned),
                    PortError::Backend(_) => PortError::backend(cloned),
                }
            }
        }
    }
}

impl fmt::Display for SharedPortError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&*self.0, formatter)
    }
}

impl std::error::Error for SharedPortError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

/// The scratch charge backing a verified file adopted into an eager attempt directory.
pub struct OwnedInput {
    _charge: Option<OwnedCharge<Charge>>,
}

impl fmt::Debug for OwnedInput {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("OwnedInput").finish_non_exhaustive()
    }
}

#[derive(Clone)]
struct AttemptFetch {
    reserve: Arc<dyn Fn(u64) -> Result<Charge, Capacity> + Send + Sync>,
    work: WorkScope,
    failure: Arc<OnceLock<Arc<PortError>>>,
}

impl fmt::Debug for AttemptFetch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AttemptFetch")
            .finish_non_exhaustive()
    }
}

impl Quota for AttemptFetch {
    type Charge = Charge;

    fn reserve(&self, bytes: u64) -> Result<Self::Charge, Capacity> {
        (self.reserve)(bytes)
    }
}

/// Composes a fast local [`DiskCas`] with a slow [`ContentStore`].
#[derive(Debug)]
pub struct Tiered<F, S> {
    inner: Arc<TieredInner<F, S>>,
    reads: Option<Arc<Tally>>,
    attempt: Option<AttemptFetch>,
}

impl<F, S> Clone for Tiered<F, S> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            reads: self.reads.clone(),
            attempt: self.attempt.clone(),
        }
    }
}

struct TieredInner<F, S> {
    fast: F,
    slow: S,
    scope: BlockingScope,
    /// The controller's relay for small blobs, when the slow store is read directly.
    relay: Option<Arc<Relay>>,
    /// Digests whose current fill the relay served, until the attempt that receives it is credited.
    relayed_fills: Mutex<HashSet<CacheKey>>,
    /// Times what an attempt waits for in its input tree.
    clock: Arc<dyn Clock>,
}

impl<F: fmt::Debug, S: fmt::Debug> fmt::Debug for TieredInner<F, S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TieredInner")
            .field("fast", &self.fast)
            .field("slow", &self.slow)
            .field("relay", &self.relay)
            .finish_non_exhaustive()
    }
}

impl<F, S> Tiered<F, S> {
    /// Creates a [`Tiered`] store composing `fast` (`DiskCas`) over `slow` (`ContentStore`).
    #[must_use]
    pub fn new(fast: F, slow: S) -> Self {
        Self::with_relay(fast, slow, None)
    }

    /// Creates a [`Tiered`] whose slow reads of small blobs go through `relay` first, for the
    /// attempts that track their reads.
    #[must_use]
    pub fn with_relay(fast: F, slow: S, relay: Option<Arc<Relay>>) -> Self {
        Self::with_clock(fast, slow, relay, Arc::new(SystemClock::new()))
    }

    /// Creates a [`Tiered`] like [`Self::with_relay`] whose attempts time their waits for the
    /// input tree on `clock`.
    #[must_use]
    pub fn with_clock(fast: F, slow: S, relay: Option<Arc<Relay>>, clock: Arc<dyn Clock>) -> Self {
        Self {
            inner: Arc::new(TieredInner {
                fast,
                slow,
                scope: BlockingScope::new(),
                relay,
                relayed_fills: Mutex::new(HashSet::new()),
                clock,
            }),
            reads: None,
            attempt: None,
        }
    }

    /// Returns a reference to the fast store handle.
    #[must_use]
    pub fn fast(&self) -> &F {
        &self.inner.fast
    }

    /// Returns a reference to the slow store.
    #[must_use]
    pub fn slow(&self) -> &S {
        &self.inner.slow
    }

    /// Returns the controller relay handle when direct-store small-blob relaying is enabled.
    #[must_use]
    pub fn relay(&self) -> Option<&Arc<Relay>> {
        self.inner.relay.as_ref()
    }

    /// Opens an attempt-local read tally while retaining the worker's shared cache and flights.
    #[must_use]
    pub fn track_reads(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            reads: Some(Arc::default()),
            attempt: self.attempt.clone(),
        }
    }

    /// Binds staging's verified transfers to the attempt's scratch reservation.
    #[must_use]
    pub fn for_attempt<Q: Quota + Send + 'static>(&self, quota: Q) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            reads: self.reads.clone(),
            attempt: Some(AttemptFetch {
                reserve: Arc::new(move |bytes| {
                    quota
                        .reserve(bytes)
                        .map(|charge| Box::new(charge) as Charge)
                }),
                work: WorkScope::default(),
                failure: Arc::default(),
            }),
        }
    }

    /// Joins abandoned transfers and transient cleanup after the attempt drops its waiters and leases.
    pub async fn drain_attempt(&self) {
        if let Some(attempt) = &self.attempt {
            attempt.work.drain().await;
        }
    }

    /// Returns the first terminal backing failure from this attempt's demanded content.
    #[must_use]
    pub fn infrastructure_failure(&self) -> Option<Arc<PortError>> {
        self.attempt.as_ref()?.failure.get().cloned()
    }

    /// Returns the tracked read counts, or zeros for a handle without a tally.
    #[must_use]
    pub fn read_stats(&self) -> ReadStats {
        self.reads
            .as_deref()
            .map_or_else(ReadStats::default, |reads| *reads.stats.lock())
    }

    /// Waits for `level`, the blobs of one level of the input directory tree, and counts it and
    /// its wait in the attempt's tally only when `missed_disk(&answer)` reports that at least one
    /// blob missed local disk.
    pub async fn tree_level<T>(
        &self,
        level: impl Future<Output = T>,
        missed_disk: impl FnOnce(&T) -> bool,
    ) -> T {
        let started = self.inner.clock.monotonic();
        let answer = level.await;
        if let Some(reads) = &self.reads
            && missed_disk(&answer)
        {
            let waited = self
                .inner
                .clock
                .monotonic()
                .saturating_duration_since(started);
            let mut stats = reads.stats.lock();
            stats.tree_levels += 1;
            stats.tree_wait += waited;
        }
        answer
    }

    /// Accounts for an input directory served from the worker's in-memory `DirectoryCache`.
    pub fn record_dir_cache_hit(&self) {
        if let Some(reads) = &self.reads {
            reads.stats.lock().dir_cache_hits += 1;
        }
    }

    /// Accounts for one completed input directory read from `source`.
    pub fn record_dir_read(&self, source: ReadSource) {
        if let Some(reads) = &self.reads {
            let mut stats = reads.stats.lock();
            match source {
                ReadSource::Local => stats.dir_disk_hits += 1,
                ReadSource::Relayed => stats.dir_relayed += 1,
                ReadSource::Remote => stats.dir_s3 += 1,
            }
        }
    }

    /// Accounts for a directory received outside the store through REAPI `GetTree`.
    pub fn record_remote_directory(&self, bytes: u64) {
        if let Some(reads) = &self.reads {
            let mut stats = reads.stats.lock();
            stats.remote_blobs += 1;
            stats.remote_bytes += bytes;
        }
    }

    /// Accounts for `dir_count` input directories (totaling `dir_bytes`) accepted from a single
    /// `ResolveInputTree` RPC that took `elapsed`. Always adds `elapsed` to `tree_wait`, even when
    /// `dir_count == 0` (overtaken, errored, empty, or rejected), without incrementing `tree_levels`.
    pub fn record_tree_resolve(&self, dir_count: usize, dir_bytes: u64, elapsed: Duration) {
        if let Some(reads) = &self.reads {
            let mut stats = reads.stats.lock();
            stats.tree_wait += elapsed;
            if dir_count == 0 {
                return;
            }
            let count = u64::try_from(dir_count).unwrap_or(u64::MAX);
            stats.relayed_blobs += count;
            stats.relayed_bytes += dir_bytes;
            stats.dir_relayed += count;
            stats.tree_levels += 1;
        }
    }

    /// Credits the attempt that received the fill of `key` with a read from the store, or from the
    /// controller when the relay served that fill. Returns `true` when the relay served it.
    fn record_remote_read(&self, key: CacheKey) -> bool {
        let Some(reads) = &self.reads else {
            return false;
        };
        let digest = key.digest;
        let relayed = self.inner.relayed_fills.lock().remove(&key);
        let mut stats = reads.stats.lock();
        if relayed {
            stats.relayed_blobs += 1;
            stats.relayed_bytes += digest.size();
        } else {
            stats.remote_blobs += 1;
            stats.remote_bytes += digest.size();
        }
        relayed
    }

    fn record_local_hit(&self, bytes: u64) {
        if let Some(reads) = &self.reads {
            let mut reads = reads.stats.lock();
            reads.local_blobs += 1;
            reads.local_bytes += bytes;
        }
    }

    /// Signals cache-owned network and filesystem cancellation without stopping the shared store.
    pub fn cancel_inflight(&self) {
        self.inner.scope.cancel();
    }
}

impl<F, S> Tiered<F, S>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    /// Returns a reference to the underlying fast [`DiskCas`].
    #[must_use]
    pub fn disk(&self) -> &DiskCas {
        self.inner.fast.borrow()
    }

    /// Returns the scratch ledger shared by the worker and its verified store.
    #[must_use]
    pub fn scratch(&self) -> &crate::ScratchLedger {
        self.disk().scratch()
    }

    /// Stops new acquisitions and joins filesystem tasks after callers detach their waiters.
    pub async fn shutdown_inflight(&self) {
        self.cancel_inflight();
        self.disk().verified().drain().await;
    }

    fn attempt(&self) -> Result<&AttemptFetch, PortError> {
        self.attempt
            .as_ref()
            .ok_or_else(|| PortError::backend("missing attempt scratch reservation"))
    }

    /// Ensures `(digest, executable)` is staged in [`DiskCas`] and protected by an RAII
    /// [`CasPin`], coalescing concurrent verified resident fetches.
    ///
    /// - [`Digest::EMPTY`] is short-circuited in memory as [`FetchOutcome::Empty`].
    /// - Fast hits record a local read on [`DiskCas`] and return [`FetchOutcome::Cached`].
    /// - Slow misses coalesce: one physical slow fetch populates [`DiskCas`]
    ///   and records a slow read, while waiting followers acquire local pins and record local
    ///   reads.
    /// - If the blob cannot fit in [`DiskCas`] even after evicting all unpinned entries, returns
    ///   [`FetchOutcome::Bypassed`] before downloading, or [`FetchOutcome::Transient`] if a
    ///   concurrent caller already started a transient fetch.
    ///
    /// # Errors
    ///
    /// Returns [`PortError`] if reading from the slow store or writing/verifying into [`DiskCas`]
    /// fails.
    pub async fn fetch_to_local(
        &self,
        digest: Digest,
        executable: bool,
    ) -> Result<FetchOutcome, PortError> {
        let disk = self.disk();
        if digest.is_empty() {
            disk.stats().record_local_read(0);
            return Ok(FetchOutcome::Empty);
        }

        let key = CacheKey::new(digest, BlobMode::from_executable(executable));
        if let Some(pin) = disk.verified().pin_verified(key) {
            self.record_cached_read(digest.size());
            return Ok(FetchOutcome::Cached(CasPin::from_verified(key, pin)));
        }
        match self.acquire_resident(key).await {
            Ok(Some(lease)) if lease.is_resident() => {
                self.record_delivery(&lease, key);
                let pin = lease.into_resident_pin().ok_or_else(|| {
                    PortError::unavailable("resident acquisition returned a transient lease")
                })?;
                Ok(FetchOutcome::Cached(CasPin::from_verified(key, pin)))
            }
            Ok(Some(lease)) => Ok(FetchOutcome::Transient(lease)),
            Ok(None) => Ok(FetchOutcome::Bypassed),
            Err(error) if matches!(&error, PortError::NotFound(_)) => Ok(FetchOutcome::Missing),
            Err(error) => Err(error),
        }
    }

    /// Adopts a verified backing after resident admission is refused.
    ///
    /// Returns a charge to hold until the file's attempt is retired, or `None` if absent upstream.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Rejected`] with [`Rejection::DigestMismatch`] if the slow stream does
    /// not match `digest`, or [`PortError`] on slow-store or filesystem failure.
    pub async fn fetch_direct_to(
        &self,
        digest: Digest,
        dest: &Path,
        executable: bool,
    ) -> Result<Option<OwnedInput>, PortError> {
        match self
            .fetch_direct_to_many(digest, vec![dest.to_owned()], executable)
            .await
        {
            Ok(mut owned) => Ok(owned.pop()),
            Err(PortError::NotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Adopts one verified backing into all attempt paths for this digest and mode.
    ///
    /// # Errors
    /// Returns storage, verification or acquisition failures, including a missing backing.
    pub async fn fetch_direct_to_many(
        &self,
        digest: Digest,
        destinations: Vec<PathBuf>,
        executable: bool,
    ) -> Result<Vec<OwnedInput>, PortError> {
        let attempt = self.attempt()?;
        let key = CacheKey::new(digest, BlobMode::from_executable(executable));
        let store = self.disk().verified();
        let result = tokio::select! {
            biased;
            () = self.inner.scope.cancelled() => return Err(PortError::unavailable("cache fetch cancelled")),
            result = store.fetch_owned_many(key, destinations, attempt.clone(), TierSource::new(self), &attempt.work) => result,
        };
        let owned = result.map_err(|error| map_store_error(digest, error))?;
        if let Some(first) = owned.first() {
            if first.supplied_source() {
                self.record_remote_read(key);
            } else {
                self.record_cached_read(digest.size());
            }
        }
        Ok(owned
            .into_iter()
            .map(|file| OwnedInput {
                _charge: Some(file.adopt()),
            })
            .collect())
    }

    /// Stages a resident object into a private action inode without fetching it again.
    /// Returns `None` if the object is absent from the resident cache.
    ///
    /// # Errors
    /// Returns storage, capacity, or cancellation errors.
    pub fn materialize_input(
        &self,
        digest: Digest,
        destination: &Path,
        executable: bool,
        cancelled: &std::sync::atomic::AtomicBool,
    ) -> Result<Option<OwnedInput>, PortError> {
        if digest.is_empty() {
            crate::layout::create_empty_file(destination, BlobMode::from_executable(executable))
                .map_err(PortError::backend)?;
            self.disk().stats().record_local_read(0);
            return Ok(Some(OwnedInput { _charge: None }));
        }
        self.disk()
            .materialize_input(digest, executable, destination, self.attempt()?, cancelled)
            .map(|charge| {
                charge.map(|charge| OwnedInput {
                    _charge: Some(charge),
                })
            })
    }

    async fn acquire_resident(&self, key: CacheKey) -> Result<Option<FileLease>, PortError> {
        let scope = self
            .attempt
            .as_ref()
            .map_or(self.inner.scope.work(), |attempt| &attempt.work);
        tokio::select! {
            biased;
            () = self.inner.scope.cancelled() => Err(PortError::unavailable("cache fetch cancelled")),
            result = self.disk().verified().acquire_resident(
                key, TierSource::new(self), scope,
            ) => result.map_err(|error| map_store_error(key.digest, error)),
        }
    }

    async fn acquire_verified(&self, key: CacheKey) -> Result<FileLease, PortError> {
        let scope = self
            .attempt
            .as_ref()
            .map_or(self.inner.scope.work(), |attempt| &attempt.work);
        tokio::select! {
            biased;
            () = self.inner.scope.cancelled() => Err(PortError::unavailable("cache fetch cancelled")),
            result = self.disk().verified().acquire(key, TierSource::new(self), scope) => {
                result.map_err(|error| map_store_error(key.digest, error))
            }
        }
    }

    /// Reads `digest` like [`ContentStore::read`] and reports which tier served it.
    ///
    /// # Errors
    ///
    /// Returns [`PortError`] if reading from local disk, the slow store, or the range check fails.
    pub async fn read_with_source(
        &self,
        digest: Digest,
        range: ByteRange,
    ) -> Result<Option<(BlobStream, ReadSource)>, PortError> {
        let disk = self.disk();
        if digest.is_empty() {
            if range.offset > 0 {
                return Err(PortError::refused(Rejection::OutOfRange));
            }
            disk.stats().record_local_read(0);
            return Ok(Some((BlobStream::empty(), ReadSource::Local)));
        }

        if let Some(stream) = disk.read(digest, range).await? {
            self.record_local_hit(stream.size);
            return Ok(Some((stream, ReadSource::Local)));
        }

        if range.offset > digest.size() {
            return Err(PortError::refused(Rejection::OutOfRange));
        }
        let key = CacheKey::new(digest, BlobMode::Plain);
        match self.acquire_verified(key).await {
            Ok(lease) => {
                let remote = lease.supplied_source();
                let stream = lease_stream(lease, digest, range)?;
                let source = if remote {
                    if self.record_remote_read(key) {
                        ReadSource::Relayed
                    } else {
                        ReadSource::Remote
                    }
                } else {
                    self.record_cached_read(stream.size);
                    ReadSource::Local
                };
                Ok(Some((stream, source)))
            }
            Err(PortError::NotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Acquires a whole verified backing for a previously authorized lower-view content key.
    ///
    /// # Errors
    ///
    /// Returns typed capacity, upstream, cancellation, verification, or filesystem failure.
    pub async fn acquire_lease(
        &self,
        digest: Digest,
        executable: bool,
    ) -> Result<FileLease, PortError> {
        self.attempt()?;
        let key = CacheKey::new(digest, BlobMode::from_executable(executable));
        let result = self.acquire_verified(key).await?;
        self.record_delivery(&result, key);
        Ok(result)
    }

    fn record_cached_read(&self, bytes: u64) {
        self.disk().stats().record_local_read(bytes);
        self.record_local_hit(bytes);
    }

    fn record_delivery(&self, lease: &FileLease, key: CacheKey) {
        if lease.supplied_source() {
            self.record_remote_read(key);
        } else {
            self.record_cached_read(key.digest.size());
        }
    }
}

impl<F, S> ContentLeases for Tiered<F, S>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    type ContentId = Digest;
    type Lease = FileLease;
    type Failure = Arc<PortError>;

    async fn acquire(
        &self,
        content: &Digest,
        executable: bool,
    ) -> Result<FileLease, ViewError<Self::Failure>> {
        match self.acquire_lease(*content, executable).await {
            Ok(lease) => Ok(lease),
            Err(_) if self.inner.scope.is_cancelled() => Err(ViewError::Interrupted),
            Err(error) => {
                let error = Arc::new(error);
                if let Some(attempt) = &self.attempt {
                    let _ = attempt.failure.set(Arc::clone(&error));
                }
                if matches!(
                    &*error,
                    PortError::Rejected {
                        reason: Rejection::PolicyDenied | Rejection::PrincipalRevoked,
                        ..
                    }
                ) {
                    Err(ViewError::Denied)
                } else {
                    Err(ViewError::Backing(error))
                }
            }
        }
    }
}

/// The slow tier as a fill source. A fill is shared by every waiter and belongs to the attempt that
/// initiates it: that attempt's tally holds the relay slots the fill reserves.
struct TierSource<F, S> {
    tiered: Tiered<F, S>,
    initiator: Option<Arc<Tally>>,
}

impl<F, S> TierSource<F, S> {
    fn new(tiered: &Tiered<F, S>) -> Self {
        Self {
            tiered: Tiered {
                inner: Arc::clone(&tiered.inner),
                reads: None,
                attempt: None,
            },
            initiator: tiered.reads.clone(),
        }
    }
}

impl<F, S> TierSource<F, S>
where
    S: ContentStore,
{
    /// Reads `key` from the slow store, through the controller's relay when the initiating attempt
    /// tracks its reads, has relay budget left, and the relay takes the blob.
    async fn read_slow(&self, key: CacheKey) -> Result<Option<(BlobStream, Route)>, PortError> {
        let digest = key.digest;
        let inner = &self.tiered.inner;
        let store = inner.slow.read(digest, ByteRange::FULL);
        let (Some(relay), Some(tally)) = (&inner.relay, &self.initiator) else {
            return Ok(store.await?.map(|stream| (stream, Route::Store)));
        };
        let Some(slot) = relay.slot(digest) else {
            return Ok(relay
                .direct(digest, store)
                .await?
                .map(|stream| (stream, Route::Store)));
        };
        // Asking is what uses a slot of the budget, not being answered: a controller that fails is
        // asked about at most this many blobs of one attempt.
        let Some(_budget) = RelayBudget::reserve(tally) else {
            return Ok(relay
                .direct(digest, store)
                .await?
                .map(|stream| (stream, Route::Store)));
        };
        let (answer, route) = relay.read(slot, digest, store).await;
        let mut fills = inner.relayed_fills.lock();
        if route == Route::Relay {
            if fills.len() >= RELAYED_FILLS_BOUND {
                fills.clear();
            }
            fills.insert(key);
        } else {
            fills.remove(&key);
        }
        drop(fills);
        Ok(answer?.map(|stream| (stream, route)))
    }
}

/// One of an attempt's [`RELAYED_READS_PER_ATTEMPT`] relay slots, reserved before the read and
/// never returned.
struct RelayBudget;

impl RelayBudget {
    fn reserve(tally: &Tally) -> Option<Self> {
        if tally.relay_reserved.fetch_add(1, Ordering::AcqRel) >= RELAYED_READS_PER_ATTEMPT {
            tally.relay_reserved.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        Some(Self)
    }
}

impl<F, S> ObjectSource<CacheKey> for TierSource<F, S>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    type Failure = SharedPortError;

    async fn read(
        &self,
        key: &CacheKey,
    ) -> Result<Option<ObjectStream<Self::Failure>>, Self::Failure> {
        let disk = self.tiered.disk();
        let digest = key.digest;
        let convert = |stream: BlobStream| {
            ObjectStream::new(
                stream.size,
                stream
                    .chunks
                    .map(|chunk| chunk.map_err(SharedPortError::new)),
            )
        };
        if digest.is_empty() {
            return Ok(Some(convert(BlobStream::empty())));
        }
        if let Some(stream) = disk
            .read_mode(digest, ByteRange::FULL, !key.mode.is_executable())
            .await
            .map_err(SharedPortError::new)?
        {
            return Ok(Some(convert(stream).from_local_cache()));
        }
        let read = self.read_slow(*key).await.map_err(SharedPortError::new)?;
        let Some((stream, route)) = read else {
            return Ok(None);
        };
        if route == Route::Store {
            disk.stats().record_slow_read(stream.size);
        }
        Ok(Some(convert(stream)))
    }
}

pub(crate) fn map_store_error(digest: Digest, error: StoreError<SharedPortError>) -> PortError {
    match error {
        StoreError::Upstream(source) => (*source).clone().into_port_error(),
        StoreError::Missing => PortError::NotFound(gang_spi::Subject::Blob(digest)),
        StoreError::Corrupt => PortError::rejected(Rejection::DigestMismatch, error),
        // Non-retryable at the worker/VFS boundary (`ViewError::Denied`); if a future Gang
        // controller caller invokes `Store::purge`, map `Purged` to a terminal controller code.
        StoreError::Purged { .. } => PortError::rejected(Rejection::PolicyDenied, error),
        StoreError::Interrupted => PortError::unavailable(error),
        StoreError::Capacity(Capacity::Reservation { required }) => PortError::rejected(
            Rejection::AttemptScratchQuota {
                required_bytes: required,
            },
            error,
        ),
        StoreError::Capacity(Capacity::Volume { .. }) => {
            PortError::rejected(Rejection::DiskShortage, error)
        }
        StoreError::Io(ref cause) if cause.kind() == io::ErrorKind::StorageFull => {
            PortError::rejected(Rejection::DiskShortage, error)
        }
        StoreError::Io(_) => PortError::backend(error),
    }
}

impl<F, S> ContentStore for Tiered<F, S>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    fn invalidate_existence(&self, digests: &[Digest]) {
        self.inner.slow.invalidate_existence(digests);
    }

    async fn find_missing(
        &self,
        digests: &[Digest],
        missing: &mut Vec<Digest>,
    ) -> Result<(), PortError> {
        let mut fast_missing = Vec::new();
        self.disk().find_missing(digests, &mut fast_missing).await?;
        if fast_missing.is_empty() {
            missing.clear();
            return Ok(());
        }
        self.inner.slow.find_missing(&fast_missing, missing).await
    }

    async fn read(
        &self,
        digest: Digest,
        range: ByteRange,
    ) -> Result<Option<BlobStream>, PortError> {
        Ok(self
            .read_with_source(digest, range)
            .await?
            .map(|(stream, _source)| stream))
    }

    async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
        if body.size != digest.size() {
            return Err(PortError::refused(Rejection::DigestMismatch));
        }

        if digest.is_empty() {
            return verify_empty_stream(body).await;
        }

        let (fast_tx, fast_rx) = mpsc::channel::<Result<Bytes, PortError>>(TEE_CHANNEL_CAPACITY);
        let (slow_tx, slow_rx) = mpsc::channel::<Result<Bytes, PortError>>(TEE_CHANNEL_CAPACITY);

        let fast_stream = BlobStream {
            size: body.size,
            chunks: channel_to_stream(fast_rx),
        };
        let slow_stream = BlobStream {
            size: body.size,
            chunks: channel_to_stream(slow_rx),
        };

        let disk = self.disk();
        let ((), fast_res, slow_res) = tokio::join!(
            pump_verified_tee(digest, body, fast_tx, slow_tx),
            disk.write_with_mode(digest, fast_stream, false),
            self.inner.slow.write(digest, slow_stream),
        );

        let fast_res = fast_res.map(|outcome| match outcome {
            WriteOutcome::Cached | WriteOutcome::Bypassed => (),
        });
        match (fast_res, slow_res) {
            (Err(err @ PortError::Rejected { .. }), _)
            | (_, Err(err @ PortError::Rejected { .. })) => Err(err),
            (fast_res, slow_res) => fast_res.and(slow_res),
        }
    }

    fn usage(&self) -> Option<EngineStore> {
        self.disk().usage()
    }

    async fn shutdown(&self) {
        self.shutdown_inflight().await;
        self.inner.slow.shutdown().await;
    }
}

fn lease_stream(
    lease: FileLease,
    digest: Digest,
    range: ByteRange,
) -> Result<BlobStream, PortError> {
    let available = digest
        .size()
        .checked_sub(range.offset)
        .ok_or_else(|| PortError::refused(Rejection::OutOfRange))?;
    let size = range
        .limit
        .map_or(available, |limit| available.min(limit.get()));
    let chunks = stream::unfold(Some((lease, range.offset, size)), |state| async move {
        let (lease, offset, remaining) = state?;
        if remaining == 0 {
            return None;
        }
        let count = usize::try_from(remaining.min(READ_CHUNK_SIZE_U64)).unwrap_or(READ_CHUNK_SIZE);
        let read = tokio::task::spawn_blocking(move || {
            let mut bytes = vec![0; count];
            lease.read_exact_at(&mut bytes, offset)?;
            Ok::<_, io::Error>((Bytes::from(bytes), lease))
        })
        .await;
        match read {
            Ok(Ok((bytes, lease))) => Some((
                Ok(bytes),
                Some((lease, offset + count as u64, remaining - count as u64)),
            )),
            Ok(Err(error)) => Some((Err(PortError::backend(error)), None)),
            Err(error) => Some((Err(PortError::backend(error)), None)),
        }
    });
    Ok(BlobStream {
        size,
        chunks: Box::pin(chunks),
    })
}

fn channel_to_stream(
    rx: mpsc::Receiver<Result<Bytes, PortError>>,
) -> BoxStream<'static, Result<Bytes, PortError>> {
    Box::pin(stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    }))
}

async fn pump_verified_tee(
    digest: Digest,
    mut body: BlobStream,
    fast_tx: mpsc::Sender<Result<Bytes, PortError>>,
    slow_tx: mpsc::Sender<Result<Bytes, PortError>>,
) {
    let mut hasher = Sha256::new();
    let mut seen = 0_u64;
    let mut fast_open = true;
    let mut slow_open = true;

    while let Some(next) = body.chunks.next().await {
        let chunk = match next {
            Ok(chunk) => chunk,
            Err(err) => {
                let shared = SharedPortError::new(err);
                if fast_open {
                    let _ = fast_tx.send(Err(shared.clone().into_port_error())).await;
                }
                if slow_open {
                    let _ = slow_tx.send(Err(shared.into_port_error())).await;
                }
                return;
            }
        };

        if chunk.is_empty() {
            continue;
        }

        let chunk_len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
        let Some(next_seen) = seen.checked_add(chunk_len) else {
            send_mismatch(fast_open.then_some(&fast_tx), slow_open.then_some(&slow_tx)).await;
            return;
        };
        if next_seen > digest.size() {
            send_mismatch(fast_open.then_some(&fast_tx), slow_open.then_some(&slow_tx)).await;
            return;
        }
        seen = next_seen;
        hasher.update(&chunk);

        if fast_open && fast_tx.send(Ok(chunk.clone())).await.is_err() {
            fast_open = false;
        }
        if slow_open && slow_tx.send(Ok(chunk)).await.is_err() {
            slow_open = false;
        }
        if !fast_open && !slow_open {
            return;
        }
    }

    if seen != digest.size() {
        send_mismatch(fast_open.then_some(&fast_tx), slow_open.then_some(&slow_tx)).await;
        return;
    }
    let actual_hash: [u8; 32] = hasher.finalize().into();
    if actual_hash != *digest.hash() {
        send_mismatch(fast_open.then_some(&fast_tx), slow_open.then_some(&slow_tx)).await;
    }
}

async fn send_mismatch(
    fast_tx: Option<&mpsc::Sender<Result<Bytes, PortError>>>,
    slow_tx: Option<&mpsc::Sender<Result<Bytes, PortError>>>,
) {
    if let Some(tx) = fast_tx {
        let _ = tx
            .send(Err(PortError::refused(Rejection::DigestMismatch)))
            .await;
    }
    if let Some(tx) = slow_tx {
        let _ = tx
            .send(Err(PortError::refused(Rejection::DigestMismatch)))
            .await;
    }
}

async fn verify_empty_stream(mut body: BlobStream) -> Result<(), PortError> {
    while let Some(chunk) = body.chunks.next().await {
        let chunk = chunk?;
        if !chunk.is_empty() {
            return Err(PortError::refused(Rejection::DigestMismatch));
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) struct TestQuota;

#[cfg(test)]
impl Quota for TestQuota {
    type Charge = ();

    fn reserve(&self, _bytes: u64) -> Result<Self::Charge, Capacity> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use futures::{StreamExt as _, stream};
    use gang_spi::EngineStore;
    use gang_spi::{BlobStream, ByteRange, ContentStore, PortError, Rejection};
    use gang_testkit::{ChildTest, TestResult, content_store_contract};
    use gang_types::Digest;
    use parking_lot::Mutex;
    use tokio::sync::Notify;

    use super::{
        FetchOutcome, RELAYED_READS_PER_ATTEMPT, ReadSource, ReadStats, TestQuota, Tiered,
    };
    use crate::disk::{DiskCas, WriteOutcome};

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

    #[derive(Debug, Default)]
    struct MockSlowStore {
        blobs: Mutex<HashMap<Digest, Bytes>>,
        read_calls: AtomicUsize,
        write_calls: AtomicUsize,
        find_missing_calls: AtomicUsize,
        shutdown_calls: AtomicUsize,
        gate: Mutex<Option<(Arc<Notify>, Arc<Notify>)>>,
        stalled_stream: Mutex<Option<Arc<Notify>>>,
    }

    impl MockSlowStore {
        fn insert(&self, bytes: &[u8]) -> Digest {
            let digest = Digest::from_bytes(bytes);
            self.blobs
                .lock()
                .insert(digest, Bytes::copy_from_slice(bytes));
            digest
        }

        fn set_read_gate(&self, entered: Arc<Notify>, release: Arc<Notify>) {
            *self.gate.lock() = Some((entered, release));
        }

        fn clear_read_gate(&self) {
            *self.gate.lock() = None;
        }
    }

    impl ContentStore for MockSlowStore {
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            self.find_missing_calls.fetch_add(1, Ordering::SeqCst);
            missing.clear();
            let map = self.blobs.lock();
            for &digest in digests {
                if !digest.is_empty() && !map.contains_key(&digest) {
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
            self.read_calls.fetch_add(1, Ordering::SeqCst);
            let gate = self.gate.lock().clone();
            if let Some((entered, release)) = gate {
                entered.notify_one();
                release.notified().await;
            }

            if digest.is_empty() {
                if range.offset > 0 {
                    return Err(PortError::refused(Rejection::OutOfRange));
                }
                return Ok(Some(BlobStream::empty()));
            }

            let data = {
                let map = self.blobs.lock();
                map.get(&digest).cloned()
            };
            let Some(data) = data else {
                return Ok(None);
            };

            let total = u64::try_from(data.len()).unwrap_or(u64::MAX);
            if range.offset > total {
                return Err(PortError::refused(Rejection::OutOfRange));
            }
            let start = usize::try_from(range.offset).unwrap_or(data.len());
            let available = total - range.offset;
            let len = match range.limit {
                Some(limit) => available.min(limit.get()),
                None => available,
            };
            let end = start.saturating_add(usize::try_from(len).unwrap_or(data.len()));
            let stalled = self.stalled_stream.lock().clone();
            if let Some(stalled) = stalled {
                let first = data.slice(start..start.saturating_add(1).min(end));
                let chunks =
                    stream::once(std::future::ready(Ok(first))).chain(stream::poll_fn(move |_| {
                        stalled.notify_one();
                        std::task::Poll::Pending
                    }));
                return Ok(Some(BlobStream {
                    size: len,
                    chunks: Box::pin(chunks),
                }));
            }
            Ok(Some(BlobStream::from_bytes(data.slice(start..end))))
        }

        async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
            self.write_calls.fetch_add(1, Ordering::SeqCst);
            if body.size != digest.size() {
                return Err(PortError::refused(Rejection::DigestMismatch));
            }
            let bytes = body.collect().await?;
            let actual_size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            if actual_size != digest.size() || Digest::from_bytes(&bytes) != digest {
                return Err(PortError::refused(Rejection::DigestMismatch));
            }
            if !digest.is_empty() {
                self.blobs.lock().insert(digest, bytes);
            }
            Ok(())
        }

        fn usage(&self) -> Option<EngineStore> {
            None
        }

        async fn shutdown(&self) {
            self.shutdown_calls.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn shutdown_drains_cancelled_fetch_before_stopping_slow_store() -> TestResult {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let dir = TempDir::new()?;
            let fast = DiskCas::open(
                dir.path(),
                1024,
                crate::ScratchLedger::new(dir.path().to_owned()),
            )
            .await?;
            let slow = Arc::new(MockSlowStore::default());
            let payload = b"fetch must finish before shutdown";
            let digest = slow.insert(payload);
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            slow.set_read_gate(Arc::clone(&entered), Arc::clone(&release));
            let tiered = Tiered::new(fast.clone(), Arc::clone(&slow)).for_attempt(TestQuota);

            let mut fetch = Box::pin(tiered.fetch_to_local(digest, false));
            tokio::select! {
                () = entered.notified() => {}
                result = &mut fetch => panic!("slow read must be gated, got {result:?}"),
            }
            drop(fetch);
            tiered.drain_attempt().await;
            tiered.shutdown().await;

            assert_eq!(slow.shutdown_calls.load(Ordering::SeqCst), 1);
            assert!(fast.read(digest, ByteRange::FULL).await?.is_none());
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn cancelled_stream_releases_staging_before_attempt_drain() -> TestResult {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let dir = TempDir::new()?;
            let ledger = crate::ScratchLedger::new(dir.path().to_owned());
            let fast = DiskCas::open(dir.path(), 1024, ledger.clone()).await?;
            let slow = Arc::new(MockSlowStore::default());
            let digest = slow.insert(b"unfinished-stream");
            let stalled = Arc::new(Notify::new());
            *slow.stalled_stream.lock() = Some(Arc::clone(&stalled));
            let tiered = Tiered::new(fast.clone(), Arc::clone(&slow)).for_attempt(TestQuota);

            let mut fetch = Box::pin(tiered.fetch_to_local(digest, false));
            tokio::select! {
                () = stalled.notified() => {}
                result = &mut fetch => panic!("stream must stall, got {result:?}"),
            }
            assert_eq!(ledger.store_usage().promised, digest.size());
            drop(fetch);
            tiered.drain_attempt().await;

            assert_eq!(
                ledger.store_usage().promised + ledger.store_usage().owned,
                0
            );
            assert!(fast.pin_attempt(digest, false).is_none());
            assert!(fast.read(digest, ByteRange::FULL).await?.is_none());
            assert_eq!(fast.usage().ok_or("cache usage")?.used, 0);
            assert_eq!(
                fs::read_dir(fast.root().join(crate::TMP_DIR_NAME))?.count(),
                0
            );
            assert_eq!(slow.read_calls.load(Ordering::SeqCst), 1);
            assert_eq!(slow.shutdown_calls.load(Ordering::SeqCst), 0);
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn cancelled_fetch_keeps_coalescing_until_cache_shutdown() -> TestResult {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let dir = TempDir::new()?;
            let fast = DiskCas::open(
                dir.path(),
                1024,
                crate::ScratchLedger::new(dir.path().to_owned()),
            )
            .await?;
            let slow = Arc::new(MockSlowStore::default());
            let digest = slow.insert(b"shared-fetch");
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            slow.set_read_gate(Arc::clone(&entered), Arc::clone(&release));
            let tiered = Tiered::new(fast.clone(), Arc::clone(&slow)).for_attempt(TestQuota);
            let mut leader = Box::pin(tiered.fetch_to_local(digest, false));
            tokio::select! {
                () = entered.notified() => {}
                result = &mut leader => panic!("slow read must be gated, got {result:?}"),
            }
            let mut follower = Box::pin(tiered.fetch_to_local(digest, false));
            assert!(futures::poll!(follower.as_mut()).is_pending());
            drop(leader);
            release.notify_one();
            assert!(matches!(follower.await?, FetchOutcome::Cached(_)));
            assert_eq!(slow.read_calls.load(Ordering::SeqCst), 1);
            assert_eq!(fast.worker_cache_stats().slow_read_requests, 1);
            tiered.shutdown_inflight().await;
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn authoritative_slow_write_survives_optional_fast_bypass() -> TestResult {
        let dir = TempDir::new()?;
        let fast = DiskCas::open(
            dir.path(),
            4,
            crate::ScratchLedger::new(dir.path().to_owned()),
        )
        .await?;
        let slow = Arc::new(MockSlowStore::default());
        let tiered = Tiered::new(fast.clone(), Arc::clone(&slow)).for_attempt(TestQuota);
        let payload = Bytes::from_static(b"larger than fast capacity");
        let digest = Digest::from_bytes(&payload);
        tiered
            .write(digest, BlobStream::from_bytes(payload.clone()))
            .await?;
        assert!(fast.read(digest, ByteRange::FULL).await?.is_none());
        assert_eq!(
            slow.read(digest, ByteRange::FULL)
                .await?
                .ok_or("authoritative upload")?
                .collect()
                .await?,
            payload
        );
        Ok(())
    }

    #[tokio::test]
    async fn tiered_passes_content_store_contract() -> TestResult {
        let dir = TempDir::new()?;
        let fast = DiskCas::open(
            dir.path(),
            1024 * 1024,
            crate::ScratchLedger::new(dir.path().to_owned()),
        )
        .await?;
        let slow = Arc::new(MockSlowStore::default());
        let tiered = Tiered::new(fast, slow).for_attempt(TestQuota);
        content_store_contract(&tiered).await
    }

    #[tokio::test]
    async fn fast_hit_slow_miss_write_through_and_empty_short_circuit() -> TestResult {
        let dir = TempDir::new()?;
        let fast = DiskCas::open(
            dir.path(),
            1024 * 1024,
            crate::ScratchLedger::new(dir.path().to_owned()),
        )
        .await?;
        let slow = Arc::new(MockSlowStore::default());
        let tiered = Tiered::new(fast.clone(), Arc::clone(&slow)).for_attempt(TestQuota);

        // Empty digest short-circuits without touching slow store.
        assert!(matches!(
            tiered.fetch_to_local(Digest::EMPTY, false).await?,
            FetchOutcome::Empty
        ));
        assert_eq!(slow.read_calls.load(Ordering::SeqCst), 0);

        // Write-through populates both fast and slow stores.
        let payload = b"write-through-blob";
        let digest = Digest::from_bytes(payload);
        tiered
            .write(digest, BlobStream::from_bytes(Bytes::from_static(payload)))
            .await?;
        assert_eq!(slow.write_calls.load(Ordering::SeqCst), 1);

        // Fast hit does not hit slow store and records local read.
        let outcome = tiered.fetch_to_local(digest, false).await?;
        let FetchOutcome::Cached(pin) = outcome else {
            return Err("expected cached outcome on fast hit".into());
        };
        assert_eq!(pin.digest(), digest);
        assert_eq!(slow.read_calls.load(Ordering::SeqCst), 0);
        assert_eq!(fast.worker_cache_stats().local_read_requests, 2);
        drop(pin);

        // Fast miss pulls through from slow store and caches locally.
        let slow_only = b"slow-only-executable";
        let slow_digest = slow.insert(slow_only);
        let missing_digest = Digest::from_bytes(b"never-written");

        let mut missing = Vec::new();
        tiered
            .find_missing(
                &[Digest::EMPTY, digest, slow_digest, missing_digest],
                &mut missing,
            )
            .await?;
        assert_eq!(missing, vec![missing_digest]);
        assert_eq!(slow.find_missing_calls.load(Ordering::SeqCst), 1);

        let fetched = tiered.fetch_to_local(slow_digest, true).await?;
        let FetchOutcome::Cached(exec_pin) = fetched else {
            return Err("expected cached outcome after slow pull".into());
        };
        assert!(exec_pin.mode().is_executable());
        assert_eq!(slow.read_calls.load(Ordering::SeqCst), 1);
        assert_eq!(fast.worker_cache_stats().slow_read_requests, 1);
        assert_eq!(
            fast.worker_cache_stats().slow_read_bytes,
            slow_digest.size()
        );

        // Subsequent fetch hits fast store.
        let second = tiered.fetch_to_local(slow_digest, true).await?;
        assert!(matches!(second, FetchOutcome::Cached(_)));
        assert_eq!(slow.read_calls.load(Ordering::SeqCst), 1);
        assert!(matches!(
            tiered.fetch_to_local(missing_digest, false).await?,
            FetchOutcome::Missing
        ));
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_misses_coalesce_via_single_flight_and_count_follower_local_reads()
    -> TestResult {
        let dir = TempDir::new()?;
        let fast = DiskCas::open(
            dir.path(),
            1024 * 1024,
            crate::ScratchLedger::new(dir.path().to_owned()),
        )
        .await?;
        let slow = Arc::new(MockSlowStore::default());
        let payload = b"coalesced-payload-1234567890";
        let digest = slow.insert(payload);

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        slow.set_read_gate(Arc::clone(&entered), Arc::clone(&release));

        let tiered = Tiered::new(fast.clone(), Arc::clone(&slow)).for_attempt(TestQuota);
        let leader_store = tiered.track_reads();
        let follower_store = tiered.track_reads();

        let mut leader = Box::pin(leader_store.fetch_to_local(digest, false));
        tokio::select! {
            biased;
            () = entered.notified() => {}
            result = &mut leader => panic!("slow read must be gated, got {result:?}"),
        }

        let mut followers = Vec::new();
        for _ in 0..4 {
            let mut follower = Box::pin(follower_store.fetch_to_local(digest, false));
            assert!(futures::poll!(follower.as_mut()).is_pending());
            followers.push(follower);
        }
        slow.clear_read_gate();
        release.notify_waiters();

        assert!(matches!(leader.await?, FetchOutcome::Cached(_)));
        for follower in followers {
            assert!(matches!(follower.await?, FetchOutcome::Cached(_)));
        }

        assert_eq!(slow.read_calls.load(Ordering::SeqCst), 1);
        let stats = fast.worker_cache_stats();
        assert_eq!(stats.slow_read_requests, 1);
        assert_eq!(stats.slow_read_bytes, digest.size());
        assert_eq!(stats.local_read_requests, 4);
        assert_eq!(stats.local_read_bytes, digest.size() * 4);
        assert_eq!(
            leader_store.read_stats(),
            ReadStats {
                remote_blobs: 1,
                remote_bytes: digest.size(),
                ..ReadStats::default()
            }
        );
        assert_eq!(
            follower_store.read_stats(),
            ReadStats {
                local_blobs: 4,
                local_bytes: digest.size() * 4,
                ..ReadStats::default()
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn competing_eager_streams_do_not_refetch_the_reserved_object() -> TestResult {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let root = TempDir::new()?;
            let slow = Arc::new(MockSlowStore::default());
            let first = slow.insert(b"first object");
            let second = slow.insert(b"second object");
            let disk = DiskCas::open(
                root.path(),
                second.size(),
                crate::ScratchLedger::new(root.path().to_owned()),
            )
            .await?;
            let tiered = Tiered::new(disk.clone(), Arc::clone(&slow));
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            slow.set_read_gate(Arc::clone(&entered), Arc::clone(&release));
            let mut first_read = Box::pin(tiered.read(first, ByteRange::FULL));
            tokio::select! {
                () = entered.notified() => {},
                _ = &mut first_read => panic!("first GET escaped its gate"),
            }
            assert_eq!(slow.read_calls.load(Ordering::SeqCst), 1);
            slow.clear_read_gate();
            let mut second_body = tiered
                .read(second, ByteRange::FULL)
                .await?
                .ok_or("second object was missing")?;
            assert_eq!(slow.read_calls.load(Ordering::SeqCst), 2);
            release.notify_one();
            let mut first_body = first_read.await?.ok_or("first object was missing")?;

            assert_eq!(slow.read_calls.load(Ordering::SeqCst), 2);
            assert!(disk.pin_attempt(first, false).is_some());
            assert!(disk.pin_attempt(second, false).is_none());
            assert_eq!(
                first_body.chunks.next().await.transpose()?.as_deref(),
                Some(&b"first object"[..])
            );
            assert_eq!(
                second_body.chunks.next().await.transpose()?.as_deref(),
                Some(&b"second object"[..])
            );
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn eager_read_streams_from_verified_transient_storage() -> TestResult {
        let dir = TempDir::new()?;
        let ledger = crate::ScratchLedger::new(dir.path().to_owned());
        let fast = DiskCas::open(dir.path(), 4, ledger.clone()).await?;
        let slow = Arc::new(MockSlowStore::default());
        let digest = slow.insert(b"larger than the resident budget");
        let tiered = Tiered::new(fast.clone(), Arc::clone(&slow))
            .for_attempt(TestQuota)
            .track_reads();
        let mut body = tiered
            .read(digest, ByteRange::FULL)
            .await?
            .ok_or("oversized slow object missing")?;
        assert_eq!(ledger.store_usage().peak, digest.size());
        assert_eq!(
            body.chunks.next().await.transpose()?.as_deref(),
            Some(&b"larger than the resident budget"[..])
        );
        assert_eq!(slow.read_calls.load(Ordering::SeqCst), 1);
        assert_eq!(tiered.read_stats().remote_blobs, 1);
        assert!(fast.pin_attempt(digest, false).is_none());
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_initializer_does_not_own_the_shared_read_tally() -> TestResult {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let dir = TempDir::new()?;
            let fast = DiskCas::open(
                dir.path(),
                1024,
                crate::ScratchLedger::new(dir.path().to_owned()),
            )
            .await?;
            let slow = Arc::new(MockSlowStore::default());
            let digest = slow.insert(b"one GET, one receiving attempt");
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            slow.set_read_gate(Arc::clone(&entered), Arc::clone(&release));
            let tiered = Tiered::new(fast.clone(), Arc::clone(&slow));
            let first = tiered.for_attempt(TestQuota).track_reads();
            let second = tiered.for_attempt(TestQuota).track_reads();

            let mut leader = Box::pin(first.fetch_to_local(digest, false));
            tokio::select! {
                () = entered.notified() => {},
                result = &mut leader => panic!("GET escaped barrier: {result:?}"),
            }
            let mut follower = Box::pin(second.fetch_to_local(digest, false));
            assert!(futures::poll!(follower.as_mut()).is_pending());
            drop(leader);
            first.drain_attempt().await;
            release.notify_one();

            assert!(matches!(follower.await?, FetchOutcome::Cached(_)));
            assert_eq!(first.read_stats(), ReadStats::default());
            assert_eq!(second.read_stats().remote_blobs, 1);
            assert_eq!(second.read_stats().remote_bytes, digest.size());
            assert_eq!(slow.read_calls.load(Ordering::SeqCst), 1);
            assert_eq!(fast.worker_cache_stats().slow_read_requests, 1);
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn eager_and_lazy_reads_share_admitted_fetch() -> TestResult {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let dir = TempDir::new()?;
            let fast = DiskCas::open(
                dir.path(),
                1024,
                crate::ScratchLedger::new(dir.path().to_owned()),
            )
            .await?;
            let slow = Arc::new(MockSlowStore::default());
            let payload = b"eager and lazy input";
            let digest = slow.insert(payload);
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            slow.set_read_gate(Arc::clone(&entered), Arc::clone(&release));
            let tiered = Tiered::new(fast, Arc::clone(&slow)).for_attempt(TestQuota);

            let mut eager = Box::pin(tiered.fetch_to_local(digest, false));
            tokio::select! {
                () = entered.notified() => {}
                result = &mut eager => panic!("slow read must be gated, got {result:?}"),
            }
            let mut lazy = Box::pin(tiered.acquire_lease(digest, false));
            assert!(futures::poll!(lazy.as_mut()).is_pending());
            release.notify_one();
            assert!(matches!(eager.await?, FetchOutcome::Cached(_)));
            let mut contents = [0; b"eager and lazy input".len()];
            lazy.await?.read_exact_at(&mut contents, 0)?;
            assert_eq!(&contents, payload);
            assert_eq!(slow.read_calls.load(Ordering::SeqCst), 1);
            Ok(())
        })
        .await?
    }

    const RESTRICTIVE_UMASK_CHILD: ChildTest =
        ChildTest::new("tiered::tests::restrictive_umask_child");

    #[test]
    fn legacy_writer_and_startup_share_the_verified_shard_mode() -> TestResult {
        let _spawn = gang_testkit::fork_gate::spawner();
        RESTRICTIVE_UMASK_CHILD.assert_completed(&RESTRICTIVE_UMASK_CHILD.command()?.output()?);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "child test isolates the process-wide umask"]
    async fn restrictive_umask_child() -> TestResult {
        use rustix::fs::Mode;

        rustix::process::umask(Mode::RWXG | Mode::RWXO);
        let root = TempDir::new()?;
        let data = Bytes::from_static(b"written through DiskCas");
        let digest = Digest::from_bytes(&data);
        let shard = root.path().join(crate::shard_dir_name(&digest));
        let slow = Arc::new(MockSlowStore::default());
        let disk = DiskCas::open(
            root.path(),
            1024,
            crate::ScratchLedger::new(root.path().to_owned()),
        )
        .await?;
        disk.write_with_mode(digest, BlobStream::from_bytes(data.clone()), false)
            .await?;
        let tiered = Tiered::new(disk, Arc::clone(&slow)).for_attempt(TestQuota);
        assert!(matches!(
            tiered.fetch_to_local(digest, false).await?,
            FetchOutcome::Cached(_)
        ));
        assert_eq!(fs::metadata(&shard)?.mode() & 0o777, 0o755);
        drop(tiered);

        let legacy = TempDir::new()?;
        let shard = legacy.path().join(crate::shard_dir_name(&digest));
        fs::create_dir(&shard)?;
        assert_eq!(fs::metadata(&shard)?.mode() & 0o777, 0o700);
        let key = crate::CacheKey::new(digest, crate::BlobMode::Plain);
        let entry = crate::blob_path(legacy.path(), key);
        fs::write(&entry, data)?;
        fs::set_permissions(&entry, fs::Permissions::from_mode(0o444))?;
        let disk = DiskCas::open(
            legacy.path(),
            1024,
            crate::ScratchLedger::new(legacy.path().to_owned()),
        )
        .await?;
        assert_eq!(fs::metadata(&shard)?.mode() & 0o777, 0o755);
        let tiered = Tiered::new(disk, Arc::clone(&slow)).for_attempt(TestQuota);
        assert!(matches!(
            tiered.fetch_to_local(digest, false).await?,
            FetchOutcome::Cached(_)
        ));
        assert_eq!(fs::metadata(&shard)?.mode() & 0o777, 0o755);
        assert_eq!(slow.read_calls.load(Ordering::SeqCst), 0);
        RESTRICTIVE_UMASK_CHILD.complete();
        Ok(())
    }

    #[tokio::test]
    async fn same_key_upload_leaves_an_in_flight_fetch_to_publish() -> TestResult {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            use vfs_mount::ContentLease as _;

            let root = TempDir::new()?;
            let ledger = crate::ScratchLedger::new(root.path().to_owned());
            let disk = DiskCas::open(root.path(), 1024, ledger.clone()).await?;
            let slow = Arc::new(MockSlowStore::default());
            let data = b"one published inode";
            let digest = slow.insert(data);
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            slow.set_read_gate(Arc::clone(&entered), Arc::clone(&release));
            let tiered = Tiered::new(disk.clone(), Arc::clone(&slow)).for_attempt(TestQuota);

            let mut fetch = Box::pin(tiered.acquire_lease(digest, false));
            tokio::select! {
                () = entered.notified() => {},
                result = &mut fetch => panic!("fetch escaped gate: {result:?}"),
            }
            assert_eq!(ledger.store_usage().promised, digest.size());
            assert_eq!(
                disk.write_with_mode(
                    digest,
                    BlobStream::from_bytes(Bytes::from_static(data)),
                    false,
                )
                .await?,
                WriteOutcome::Bypassed
            );
            assert_eq!(disk.resident_admission_metrics().sample().key_reserved, 1);
            let path = crate::blob_path(
                disk.root(),
                crate::CacheKey::new(digest, crate::BlobMode::Plain),
            );
            assert!(!path.exists());
            release.notify_one();

            let lease = fetch.await?;
            assert!(lease.is_resident());
            let published = fs::metadata(path)?.ino();
            assert_eq!(
                fs::File::from(lease.fd().try_clone_to_owned()?)
                    .metadata()?
                    .ino(),
                published
            );
            assert_eq!(slow.read_calls.load(Ordering::SeqCst), 1);
            drop(lease);
            assert_eq!(
                ledger.store_usage().promised + ledger.store_usage().owned,
                0
            );
            assert_eq!(
                fs::read_dir(root.path().join(crate::TMP_DIR_NAME))?.count(),
                0
            );
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn lease_without_attempt_reservation_reports_backend_failure() -> TestResult {
        let dir = TempDir::new()?;
        let ledger = crate::ScratchLedger::new(dir.path().to_owned());
        let fast = DiskCas::open(dir.path(), 4, ledger).await?;
        let slow = Arc::new(MockSlowStore::default());
        let digest = slow.insert(b"hold");
        let tiered = Tiered::new(fast, slow);
        let result = tiered.acquire_lease(digest, false).await;
        assert!(
            matches!(&result, Err(PortError::Backend(_))),
            "expected a backend failure, got {:?}",
            result.err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn disk_cas_never_evicts_a_live_content_lease() -> TestResult {
        let dir = TempDir::new()?;
        let ledger = crate::ScratchLedger::new(dir.path().to_owned());
        let fast = DiskCas::open(dir.path(), 4, ledger.clone()).await?;
        let slow = Arc::new(MockSlowStore::default());
        let first = slow.insert(b"hold");
        let second = slow.insert(b"next");
        let tiered = Tiered::new(fast.clone(), Arc::clone(&slow)).for_attempt(TestQuota);
        let lease = tiered.acquire_lease(first, false).await?;
        assert!(lease.is_resident());
        assert!(matches!(
            tiered.fetch_to_local(second, false).await?,
            FetchOutcome::Bypassed
        ));
        let mut bytes = [0; 4];
        lease.read_exact_at(&mut bytes, 0)?;
        assert_eq!(&bytes, b"hold");
        assert_eq!(ledger.store_usage().owned, 4);
        assert_eq!(slow.read_calls.load(Ordering::SeqCst), 1);

        drop(lease);
        assert_eq!(
            ledger.store_usage().promised + ledger.store_usage().owned,
            0
        );
        let FetchOutcome::Cached(pin) = tiered.fetch_to_local(second, false).await? else {
            return Err("released lease should make room for new resident".into());
        };
        assert!(fast.pin_attempt(first, false).is_none());
        assert_eq!(ledger.store_usage().owned, 4);
        assert_eq!(slow.read_calls.load(Ordering::SeqCst), 2);
        drop(pin);
        tiered.shutdown().await;
        assert_eq!(
            ledger.store_usage().promised + ledger.store_usage().owned,
            0
        );
        assert_eq!(fast.verified().pinned_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn oversized_or_pinned_budget_bypasses_and_streams_direct_to_action_dir() -> TestResult {
        let dir = TempDir::new()?;
        let small = b"pinned-ok";
        let small_digest = Digest::from_bytes(small);
        let big = b"this-oversized-binary-exceeds-fast-cas-budget";
        let big_digest = Digest::from_bytes(big);

        let fast = DiskCas::open(
            dir.path().join("cas"),
            small_digest.size() + 8,
            crate::ScratchLedger::new(dir.path().to_owned()),
        )
        .await?;
        let slow = Arc::new(MockSlowStore::default());
        slow.insert(big);

        let tiered = Tiered::new(fast.clone(), Arc::clone(&slow)).for_attempt(TestQuota);
        tiered
            .write(
                small_digest,
                BlobStream::from_bytes(Bytes::from_static(small)),
            )
            .await?;
        let _pin = fast.pin_attempt(small_digest, false).ok_or("pin small")?;

        // `big_digest` cannot fit; `fetch_to_local` returns `Bypassed` without wasting a slow read.
        assert!(matches!(
            tiered.fetch_to_local(big_digest, true).await?,
            FetchOutcome::Bypassed
        ));
        assert_eq!(slow.read_calls.load(Ordering::SeqCst), 0);

        // A verified backing is linked into the action directory with executable permissions.
        let action_bin = dir.path().join("work/attempt-1/bin/tool");
        let owned = tiered
            .fetch_direct_to(big_digest, &action_bin, true)
            .await?
            .ok_or("direct input")?;
        assert_eq!(fs::read(&action_bin)?, big);
        assert_eq!(
            fs::metadata(&action_bin)?.permissions().mode() & 0o777,
            0o555
        );
        assert_eq!(slow.read_calls.load(Ordering::SeqCst), 1);
        assert_eq!(fast.worker_cache_stats().slow_read_requests, 1);
        assert_eq!(fast.worker_cache_stats().slow_read_bytes, big_digest.size());

        // Fast `small_digest` remained untouched in `DiskCas`.
        assert!(fast.read(small_digest, ByteRange::FULL).await?.is_some());

        // `ContentStore::read` also supports a transient backing.
        let read_back = tiered
            .read(big_digest, ByteRange::FULL)
            .await?
            .ok_or("oversized blob readable via slow fallback")?;
        assert_eq!(read_back.collect().await?.as_ref(), big);
        fs::remove_file(&action_bin)?;
        drop(owned);
        Ok(())
    }

    #[test]
    fn purged_store_error_maps_to_non_retryable_policy_denied() {
        let digest = Digest::from_bytes(b"purged");
        let purged =
            super::map_store_error(digest, vfs_store::StoreError::Purged { generation: 42 });
        assert!(matches!(
            purged,
            PortError::Rejected {
                reason: Rejection::PolicyDenied,
                ..
            }
        ));
        let interrupted = super::map_store_error(digest, vfs_store::StoreError::Interrupted);
        assert!(matches!(interrupted, PortError::Unavailable { .. }));
    }

    /// A tiered store over `slow` whose small blobs the controller `server` also holds.
    async fn relayed_tiered(
        dir: &TempDir,
        slow: &Arc<MockSlowStore>,
        server: &crate::testing::BlobServer,
        clock: &Arc<gang_clock::TestClock>,
    ) -> TestResult<(DiskCas, Tiered<DiskCas, Arc<MockSlowStore>>)> {
        relayed_tiered_by(
            dir,
            slow,
            server,
            Arc::new(crate::Relay::new(String::new(), clock.clone())),
        )
        .await
    }

    /// Like [`relayed_tiered`], with the relay of the caller's making.
    async fn relayed_tiered_by(
        dir: &TempDir,
        slow: &Arc<MockSlowStore>,
        server: &crate::testing::BlobServer,
        relay: Arc<crate::Relay>,
    ) -> TestResult<(DiskCas, Tiered<DiskCas, Arc<MockSlowStore>>)> {
        let fast = DiskCas::open(
            dir.path(),
            1024 * 1024,
            crate::ScratchLedger::new(dir.path().to_owned()),
        )
        .await?;
        relay.set_channel(Some(server.channel()));
        relay.adopt(256 * 1024);
        let tiered =
            Tiered::with_relay(fast.clone(), Arc::clone(slow), Some(relay)).for_attempt(TestQuota);
        Ok((fast, tiered))
    }

    fn held_by_both(
        slow: &MockSlowStore,
        server: &crate::testing::BlobServer,
        payload: &[u8],
    ) -> Digest {
        let digest = slow.insert(payload);
        assert_eq!(server.insert(Bytes::copy_from_slice(payload)), digest);
        digest
    }

    #[tokio::test]
    async fn an_attempt_counts_the_tree_levels_it_waited_for_and_for_how_long() -> TestResult {
        let dir = TempDir::new()?;
        let clock = Arc::new(gang_clock::TestClock::default());
        let fast = DiskCas::open(
            dir.path(),
            1024 * 1024,
            crate::ScratchLedger::new(dir.path().to_owned()),
        )
        .await?;
        let shared = Tiered::with_clock(
            fast,
            Arc::new(MockSlowStore::default()),
            None,
            clock.clone(),
        );
        let attempt = shared.track_reads();
        let level = |millis| {
            let clock = Arc::clone(&clock);
            async move { clock.advance(Duration::from_millis(millis)) }
        };

        attempt.tree_level(level(8), |()| true).await;
        attempt.tree_level(level(5), |()| false).await;
        attempt.tree_level(level(9), |()| true).await;
        shared.tree_level(level(50), |()| true).await;

        let reads = attempt.read_stats();
        assert_eq!(reads.tree_levels, 2);
        assert_eq!(
            reads.tree_wait,
            Duration::from_millis(17),
            "only the attempt's two levels that missed disk, not the disk-only level or untracked handle"
        );
        assert_eq!(shared.read_stats(), ReadStats::default());
        Ok(())
    }

    #[tokio::test]
    async fn read_with_source_distinguishes_disk_relayed_and_remote_reads() -> TestResult {
        let dir = TempDir::new()?;
        let slow = Arc::new(MockSlowStore::default());
        let server = crate::testing::BlobServer::start().await?;
        let clock = Arc::new(gang_clock::TestClock::default());
        let (_fast, tiered) = relayed_tiered(&dir, &slow, &server, &clock).await?;
        let relayed_digest = held_by_both(&slow, &server, b"relayed dir proto");
        let remote_digest = slow.insert(b"store only dir proto");
        let attempt = tiered.track_reads();

        let (stream, source) = attempt
            .read_with_source(relayed_digest, ByteRange::FULL)
            .await?
            .ok_or("relayed blob missing")?;
        assert_eq!(source, ReadSource::Relayed);
        let _ = stream.collect().await?;
        attempt.record_dir_read(source);

        let (stream, source) = attempt
            .read_with_source(relayed_digest, ByteRange::FULL)
            .await?
            .ok_or("cached blob missing")?;
        assert_eq!(source, ReadSource::Local);
        let _ = stream.collect().await?;
        attempt.record_dir_read(source);

        let (stream, source) = attempt
            .read_with_source(remote_digest, ByteRange::FULL)
            .await?
            .ok_or("remote blob missing")?;
        assert_eq!(source, ReadSource::Remote);
        let _ = stream.collect().await?;
        attempt.record_dir_read(source);

        attempt.record_dir_cache_hit();
        let reads = attempt.read_stats();
        assert_eq!(
            (
                reads.dir_cache_hits,
                reads.dir_disk_hits,
                reads.dir_relayed,
                reads.dir_s3
            ),
            (1, 1, 1, 1)
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_blob_the_controller_served_is_credited_as_relayed_and_not_as_a_store_read()
    -> TestResult {
        let dir = TempDir::new()?;
        let slow = Arc::new(MockSlowStore::default());
        let server = crate::testing::BlobServer::start().await?;
        let clock = Arc::new(gang_clock::TestClock::default());
        let (fast, tiered) = relayed_tiered(&dir, &slow, &server, &clock).await?;
        let digest = held_by_both(&slow, &server, b"a small directory listing");
        let attempt = tiered.track_reads();

        assert!(matches!(
            attempt.fetch_to_local(digest, false).await?,
            FetchOutcome::Cached(_)
        ));

        assert_eq!(
            slow.read_calls.load(Ordering::SeqCst),
            0,
            "the store was not read"
        );
        assert_eq!(fast.worker_cache_stats().slow_read_requests, 0);
        assert_eq!(
            attempt.read_stats(),
            ReadStats {
                relayed_blobs: 1,
                relayed_bytes: digest.size(),
                ..ReadStats::default()
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_reader_without_a_tally_never_uses_the_relay() -> TestResult {
        let dir = TempDir::new()?;
        let slow = Arc::new(MockSlowStore::default());
        let server = crate::testing::BlobServer::start().await?;
        let clock = Arc::new(gang_clock::TestClock::default());
        let (_, tiered) = relayed_tiered(&dir, &slow, &server, &clock).await?;
        let digest = held_by_both(&slow, &server, b"read for an upload, not for staging");

        assert!(matches!(
            tiered.fetch_to_local(digest, false).await?,
            FetchOutcome::Cached(_)
        ));

        assert_eq!(server.reads(), 0);
        assert_eq!(slow.read_calls.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn small_reads_the_controller_was_not_asked_about_are_timed_as_direct() -> TestResult {
        let dir = TempDir::new()?;
        let slow = Arc::new(MockSlowStore::default());
        let server = crate::testing::BlobServer::start().await?;
        let clock = Arc::new(gang_clock::TestClock::default());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let relay = Arc::new(crate::Relay::new(String::new(), clock.clone()).observing({
            let seen = Arc::clone(&seen);
            move |result, _| seen.lock().push(result)
        }));
        let (_, tiered) = relayed_tiered_by(&dir, &slow, &server, relay).await?;
        let attempt = tiered.track_reads();
        let total = RELAYED_READS_PER_ATTEMPT + 3;
        let digests: Vec<Digest> = (0..total)
            .map(|index| held_by_both(&slow, &server, format!("blob {index}").as_bytes()))
            .collect();
        let large = slow.insert(&vec![7_u8; 512 * 1024]);

        for batch in digests.chunks(16) {
            for read in futures::future::join_all(
                batch
                    .iter()
                    .map(|digest| attempt.fetch_to_local(*digest, false)),
            )
            .await
            {
                read?;
            }
        }
        attempt.fetch_to_local(large, false).await?;

        let seen = seen.lock();
        let count = |wanted| seen.iter().filter(|result| **result == wanted).count();
        assert_eq!(count(crate::RelayResult::Served), 64, "asked, and answered");
        assert_eq!(
            count(crate::RelayResult::Direct),
            3,
            "the three past the attempt's budget; a blob over the limit is not a small read"
        );
        assert_eq!(seen.len(), 67);
        Ok(())
    }

    #[tokio::test]
    async fn a_small_read_that_finds_every_slot_taken_is_timed_as_direct() -> TestResult {
        let dir = TempDir::new()?;
        let slow = Arc::new(MockSlowStore::default());
        let server = crate::testing::BlobServer::start().await?;
        let clock = Arc::new(gang_clock::TestClock::default());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let relay = Arc::new(crate::Relay::new(String::new(), clock.clone()).observing({
            let seen = Arc::clone(&seen);
            move |result, _| seen.lock().push(result)
        }));
        let (_, tiered) = relayed_tiered_by(&dir, &slow, &server, Arc::clone(&relay)).await?;
        let digest = held_by_both(&slow, &server, b"a small directory listing");
        let slots: Vec<_> = (0..crate::RELAY_MAX_IN_FLIGHT)
            .filter_map(|_| relay.slot(digest))
            .collect();
        assert_eq!(
            slots.len(),
            crate::RELAY_MAX_IN_FLIGHT,
            "every slot is taken"
        );

        tiered.track_reads().fetch_to_local(digest, false).await?;

        assert_eq!(*seen.lock(), [crate::RelayResult::Direct]);
        assert_eq!(server.reads(), 0, "the controller was not asked");
        drop(slots);
        Ok(())
    }

    #[tokio::test]
    async fn an_attempt_relays_exactly_its_budget_and_reads_the_rest_from_the_store() -> TestResult
    {
        let dir = TempDir::new()?;
        let slow = Arc::new(MockSlowStore::default());
        let server = crate::testing::BlobServer::start().await?;
        let clock = Arc::new(gang_clock::TestClock::default());
        let (_, tiered) = relayed_tiered(&dir, &slow, &server, &clock).await?;
        let attempt = tiered.track_reads();
        let total = RELAYED_READS_PER_ATTEMPT + 36;
        let mut digests = Vec::new();
        for index in 0..total {
            digests.push(held_by_both(
                &slow,
                &server,
                format!("blob {index}").as_bytes(),
            ));
        }

        // Sixteen at a time, the most relay slots a worker has.
        for batch in digests.chunks(16) {
            for read in futures::future::join_all(
                batch
                    .iter()
                    .map(|digest| attempt.fetch_to_local(*digest, false)),
            )
            .await
            {
                read?;
            }
        }

        let reads = attempt.read_stats();
        assert_eq!(
            reads.relayed_blobs, RELAYED_READS_PER_ATTEMPT,
            "64 means 64"
        );
        assert_eq!(reads.remote_blobs, total - RELAYED_READS_PER_ATTEMPT);
        assert_eq!(
            server.reads(),
            usize::try_from(RELAYED_READS_PER_ATTEMPT)?,
            "the controller is not asked about the rest"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_failing_controller_is_asked_about_no_more_blobs_than_the_budget() -> TestResult {
        let dir = TempDir::new()?;
        let slow = Arc::new(MockSlowStore::default());
        let server = crate::testing::BlobServer::start().await?;
        let clock = Arc::new(gang_clock::TestClock::default());
        let (_, tiered) = relayed_tiered(&dir, &slow, &server, &clock).await?;
        server.set_mode(crate::testing::BlobServerMode::Refuse);
        let attempt = tiered.track_reads();
        let total = RELAYED_READS_PER_ATTEMPT + 36;

        for index in 0..total {
            let digest = held_by_both(&slow, &server, format!("blob {index}").as_bytes());
            attempt.fetch_to_local(digest, false).await?;
        }

        let reads = attempt.read_stats();
        assert_eq!((reads.relayed_blobs, reads.remote_blobs), (0, total));
        assert_eq!(
            server.reads(),
            usize::try_from(RELAYED_READS_PER_ATTEMPT)?,
            "asking uses the budget, answered or not"
        );
        Ok(())
    }

    #[tokio::test]
    async fn the_store_answers_when_the_controller_holds_its_reply_past_the_hedge_delay()
    -> TestResult {
        let dir = TempDir::new()?;
        let slow = Arc::new(MockSlowStore::default());
        let server = crate::testing::BlobServer::start().await?;
        let clock = Arc::new(gang_clock::TestClock::default());
        let (fast, tiered) = relayed_tiered(&dir, &slow, &server, &clock).await?;
        let digest = held_by_both(&slow, &server, b"a blob the controller is slow with");
        server.set_mode(crate::testing::BlobServerMode::Hold);
        let attempt = tiered.track_reads();

        let advance = async {
            server.reads_reach(1).await;
            clock.advance(crate::RELAY_HEDGE_DELAY);
        };
        let (fetched, ()) = tokio::join!(attempt.fetch_to_local(digest, false), advance);

        assert!(matches!(fetched?, FetchOutcome::Cached(_)));
        assert_eq!(
            attempt.read_stats(),
            ReadStats {
                remote_blobs: 1,
                remote_bytes: digest.size(),
                ..ReadStats::default()
            }
        );
        assert_eq!(fast.worker_cache_stats().slow_read_requests, 1);
        Ok(())
    }

    #[tokio::test]
    async fn a_fill_two_attempts_share_is_credited_once_across_them() -> TestResult {
        let dir = TempDir::new()?;
        let slow = Arc::new(MockSlowStore::default());
        let server = crate::testing::BlobServer::start().await?;
        let clock = Arc::new(gang_clock::TestClock::default());
        let (_, tiered) = relayed_tiered(&dir, &slow, &server, &clock).await?;
        let digest = held_by_both(&slow, &server, b"wanted by two attempts at once");
        server.set_mode(crate::testing::BlobServerMode::Hold);
        let first = tiered.track_reads();
        let second = tiered.track_reads();

        let mut leader = Box::pin(first.fetch_to_local(digest, false));
        assert!(futures::poll!(leader.as_mut()).is_pending());
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while server.reads() == 0 {
                tokio::task::yield_now().await;
                let _ = futures::poll!(leader.as_mut());
            }
        })
        .await
        .expect("the controller received the read");
        let mut follower = Box::pin(second.fetch_to_local(digest, false));
        assert!(futures::poll!(follower.as_mut()).is_pending());
        server.release();
        let (first_fetched, second_fetched) = tokio::join!(leader, follower);
        first_fetched?;
        second_fetched?;

        let (from_first, from_second) = (first.read_stats(), second.read_stats());
        assert_eq!(
            from_first.relayed_blobs + from_second.relayed_blobs,
            1,
            "one relayed read: {from_first:?} {from_second:?}"
        );
        assert_eq!(from_first.remote_blobs + from_second.remote_blobs, 0);
        assert_eq!(
            from_first.local_blobs + from_second.local_blobs,
            1,
            "the other attempt reuses it"
        );
        Ok(())
    }
}
