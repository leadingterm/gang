use std::error::Error;
use std::fmt;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt as _;
use parking_lot::Mutex;
use tokio::sync::mpsc;

use crate::admission::{Admission, ResidentAdmissionMetrics, ResidentReservation};
use crate::errors::StoreError;
use crate::files::{
    Files, ObjectPath, OpenFile, OwnedCharge, OwnedFile, PartitionLayout, Staging, TempName,
};
use crate::flight::{FlightTable, Waiter};
use crate::jobs::{BlockingJobs, BlockingScope, WorkScope};
use crate::lease::{FileLease, FilePin};
use crate::lru::{IndexKey, InsertOutcome, ResidencyPin, ShardedLru, SharedCharge};
use crate::object::{ObjectKey, ObjectSource, ObjectStream, ObjectVerifier};
use crate::purge::{PurgeFence, PurgeGuard};
use crate::quota::{Quota, QuotaCharge};

const WRITER_QUEUE: usize = 4;
const VERIFY_CHUNK: usize = 64 * 1024;
const OPEN: u8 = 0;
const SEALED: u8 = 1;
const CANCELLED: u8 = 2;
const SCRATCH_RETRY: Duration = Duration::from_millis(25);
const SCRATCH_RETRIES: usize = 4;

enum Message {
    Chunk(Bytes),
    Finish,
}

#[derive(Clone, Copy)]
enum LoadPolicy {
    ResidentOnly,
    PreferResident,
    Transient,
}

struct CancelOnDrop(Arc<AtomicU8>);

struct CancelJobs(Arc<BlockingJobs>);

impl Drop for CancelJobs {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        let _ = self
            .0
            .compare_exchange(OPEN, CANCELLED, Ordering::AcqRel, Ordering::Acquire);
    }
}

enum Holding<Key: IndexKey, Charge> {
    Resident {
        _pin: ResidencyPin<Key>,
        _charge: std::marker::PhantomData<Charge>,
    },
    Transient {
        _charge: Arc<SharedCharge>,
        _marker: std::marker::PhantomData<Charge>,
    },
}

struct BackingHolding<Key: IndexKey, Charge> {
    kind: Holding<Key, Charge>,
    _files: Arc<Files>,
}

struct Backing<Key: IndexKey, Charge> {
    temporary: Option<TempName>,
    file: Arc<File>,
    holding: Arc<BackingHolding<Key, Charge>>,
    fetched: bool,
}

type LoadResult<Key, Charge, Failure> =
    Result<Option<Arc<Backing<Key, Charge>>>, Arc<StoreError<Failure>>>;
type LayoutKey<Layout> = <Layout as PartitionLayout>::Key;
type LayoutBacking<Layout, Charge> = Backing<LayoutKey<Layout>, Charge>;
type Loads<Layout, Failure, Charge> =
    FlightTable<LayoutKey<Layout>, LoadResult<LayoutKey<Layout>, Charge, Failure>>;
type LoadWaiter<Layout, Failure, Charge> =
    Waiter<LayoutKey<Layout>, LoadResult<LayoutKey<Layout>, Charge, Failure>>;

struct Acquired<Layout: PartitionLayout, Failure, Charge> {
    backing: Arc<LayoutBacking<Layout, Charge>>,
    waiter: LoadWaiter<Layout, Failure, Charge>,
}

type Acquisition<Layout, Failure, Charge> =
    Result<Option<Acquired<Layout, Failure, Charge>>, Arc<StoreError<Failure>>>;
type Adoptions<Charge, Failure> = Result<Vec<OwnedFile<OwnedCharge<Charge>>>, StoreError<Failure>>;

enum Publication<Key: IndexKey, Charge> {
    Existing(Backing<Key, Charge>),
    Inserted(ResidencyPin<Key>),
}

type PublishResult<Layout, Failure, Charge> =
    Result<Publication<LayoutKey<Layout>, Charge>, StoreError<Failure>>;

struct ResidentSpace<Key: IndexKey, Charge> {
    reservation: ResidentReservation<Key>,
    volume: Charge,
}

/// One store and cache index for one preauthorized partition.
pub struct Store<Layout: PartitionLayout, Failure, Charge> {
    inner: Arc<Inner<Layout, Failure, Charge>>,
}

struct Inner<Layout: PartitionLayout, Failure, Charge> {
    layout: Layout,
    files: Arc<Files>,
    resident_bytes: u64,
    quota: Box<dyn Quota<Charge = Charge> + Send>,
    lru: Arc<ShardedLru<Layout::Key>>,
    admission: Arc<Mutex<Admission<Layout::Key>>>,
    metrics: ResidentAdmissionMetrics,
    eviction: Mutex<()>,
    purge: Arc<PurgeFence<Layout::Key>>,
    loads: Loads<Layout, Failure, Charge>,
    blocking: Arc<BlockingJobs>,
    local_corruptions: AtomicU64,
    warm_verifications: AtomicU64,
    warm_verified_bytes: AtomicU64,
}

impl<Layout: PartitionLayout, Failure, Charge> fmt::Debug for Store<Layout, Failure, Charge> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Store")
            .field("resident_bytes", &self.inner.resident_bytes)
            .finish_non_exhaustive()
    }
}

impl<Layout, Failure, Charge> Store<Layout, Failure, Charge>
where
    Layout: PartitionLayout,
    Failure: Error + Send + Sync + 'static,
    Charge: QuotaCharge,
{
    /// Opens a store over an already authorized, anchored partition directory.
    ///
    /// # Errors
    ///
    /// Returns I/O errors if the partition or its temporary directory is unusable.
    pub fn open(
        root: File,
        layout: Layout,
        resident_bytes: u64,
        quota: impl Quota<Charge = Charge> + Send + 'static,
    ) -> io::Result<Self> {
        let files = Files::new(root, layout.directory_mode(), layout.group())?;
        let lru = Arc::new(ShardedLru::new());
        files.scan(&layout, |key, size, stamp| {
            lru.insert_with_stamp(key, size, stamp);
        })?;
        lru.rebuild_startup_order();
        lru.try_evict_unpinned_until(resident_bytes, &mut |key| {
            files.unlink(&layout.object_path(&key)?)
        })?;
        Ok(Self::from_files(
            layout,
            files,
            resident_bytes,
            lru,
            quota,
            ResidentAdmissionMetrics::default(),
        ))
    }

    /// Opens a store using a partition index already rebuilt by its owning adapter.
    /// All other cache operations in that adapter must use this same index.
    ///
    /// # Errors
    ///
    /// Returns I/O errors if the partition or its temporary directory is unusable.
    pub fn open_indexed(
        root: File,
        layout: Layout,
        resident_bytes: u64,
        index: Arc<ShardedLru<Layout::Key>>,
        quota: impl Quota<Charge = Charge> + Send + 'static,
    ) -> io::Result<Self> {
        Self::open_indexed_with_metrics(
            root,
            layout,
            resident_bytes,
            index,
            quota,
            ResidentAdmissionMetrics::default(),
        )
    }

    /// Opens an indexed store with admission counters that survive reopening the partition.
    /// The handle may span sequential openings, but not distinct live stores.
    ///
    /// # Errors
    /// Returns I/O errors if the partition or its temporary directory is unusable.
    pub fn open_indexed_with_metrics(
        root: File,
        layout: Layout,
        resident_bytes: u64,
        index: Arc<ShardedLru<Layout::Key>>,
        quota: impl Quota<Charge = Charge> + Send + 'static,
        metrics: ResidentAdmissionMetrics,
    ) -> io::Result<Self> {
        let files = Files::new(root, layout.directory_mode(), layout.group())?;
        Ok(Self::from_files(
            layout,
            files,
            resident_bytes,
            index,
            quota,
            metrics,
        ))
    }

    fn from_files(
        layout: Layout,
        files: Files,
        resident_bytes: u64,
        lru: Arc<ShardedLru<Layout::Key>>,
        quota: impl Quota<Charge = Charge> + Send + 'static,
        metrics: ResidentAdmissionMetrics,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                layout,
                files: Arc::new(files),
                resident_bytes,
                quota: Box::new(quota),
                lru,
                admission: Arc::new(Mutex::new(Admission::new(metrics.clone()))),
                metrics,
                eviction: Mutex::new(()),
                purge: PurgeFence::new(),
                loads: FlightTable::new(),
                blocking: Arc::new(BlockingJobs::default()),
                local_corruptions: AtomicU64::new(0),
                warm_verifications: AtomicU64::new(0),
                warm_verified_bytes: AtomicU64::new(0),
            }),
        }
    }

    /// Acquires a verified lease, coalescing work across authorized callers in this partition.
    ///
    /// # Errors
    ///
    /// Returns a typed source, capacity, verification or local filesystem failure.
    pub async fn acquire<Source>(
        &self,
        key: Layout::Key,
        source: Source,
        scope: &WorkScope,
    ) -> Result<FileLease, Arc<StoreError<Failure>>>
    where
        Source: ObjectSource<Layout::Key, Failure = Failure>,
    {
        self.acquire_for(
            key,
            source,
            scope,
            LoadPolicy::PreferResident,
            &Arc::new(self.inner.purge.enter(key)),
        )
        .await?
        .map(|acquired| Self::lease(acquired, true))
        .ok_or_else(|| Arc::new(StoreError::Interrupted))
    }

    /// Acquires a resident backing, or joins an existing transient fetch for the key.
    /// Returns `None` if no transfer exists and resident admission is refused before any GET.
    /// Callers that require residency must check [`FileLease::is_resident`].
    ///
    /// # Errors
    ///
    /// Returns a typed source, verification or local filesystem failure.
    pub async fn acquire_resident<Source>(
        &self,
        key: Layout::Key,
        source: Source,
        scope: &WorkScope,
    ) -> Result<Option<FileLease>, Arc<StoreError<Failure>>>
    where
        Source: ObjectSource<Layout::Key, Failure = Failure>,
    {
        Ok(self
            .acquire_for(
                key,
                source,
                scope,
                LoadPolicy::ResidentOnly,
                &Arc::new(self.inner.purge.enter(key)),
            )
            .await?
            .map(|acquired| Self::lease(acquired, false)))
    }

    async fn acquire_for<Source>(
        &self,
        key: Layout::Key,
        source: Source,
        scope: &WorkScope,
        mut policy: LoadPolicy,
        fence: &Arc<PurgeGuard<Layout::Key>>,
    ) -> Acquisition<Layout, Failure, Charge>
    where
        Source: ObjectSource<Layout::Key, Failure = Failure>,
    {
        let source = Arc::new(source);
        loop {
            let inner = Arc::clone(&self.inner);
            let task_fence = Arc::clone(fence);
            let source = Arc::clone(&source);
            let Some((waiter, _)) = self.inner.loads.join_if(
                key,
                &self.inner.blocking,
                scope.clone(),
                || fence.purged_generation().is_none(),
                move |jobs| async move {
                    inner
                        .load(key, &*source, policy, jobs, task_fence)
                        .await
                        .map(|value| value.map(Arc::new))
                        .map_err(Arc::new)
                },
            ) else {
                let generation = fence
                    .purged_generation()
                    .unwrap_or_else(|| self.inner.purge.generation());
                return Err(Arc::new(StoreError::Purged { generation }));
            };
            let result = waiter.result().await;
            if let Some(generation) = waiter
                .poisoned_generation()
                .or_else(|| fence.purged_generation())
            {
                return Err(Arc::new(StoreError::Purged { generation }));
            }
            if let Some(backing) = result.as_ref().as_ref().map_err(Arc::clone)? {
                return Ok(Some(Acquired {
                    backing: Arc::clone(backing),
                    waiter,
                }));
            }
            waiter.close_completed();
            if matches!(policy, LoadPolicy::ResidentOnly) {
                return Ok(None);
            }
            policy = LoadPolicy::Transient;
        }
    }

    fn lease(
        Acquired { backing, waiter }: Acquired<Layout, Failure, Charge>,
        read_transient: bool,
    ) -> FileLease {
        let file = Arc::clone(&backing.file);
        match &backing.holding.kind {
            Holding::Resident { .. } => {
                let holding: Arc<dyn Send + Sync> = backing.holding.clone();
                let fetched = backing.fetched && waiter.claim_delivery();
                FileLease::new(file, holding, true, fetched)
            }
            Holding::Transient { .. } => {
                let fetched = read_transient && backing.fetched && waiter.claim_delivery();
                FileLease::new(file, waiter.retain(), false, fetched)
            }
        }
    }

    /// Adopts a shared verified object, copying only if its backing is on another filesystem.
    /// The destination is trusted caller-owned space and must not already exist.
    /// The caller must hold the returned charge for as long as it owns the file.
    ///
    /// # Errors
    ///
    /// Returns a typed source, capacity, verification or local filesystem failure. No destination
    /// is published before verification succeeds.
    pub async fn fetch_owned<RequestQuota, Source>(
        &self,
        key: Layout::Key,
        destination: &Path,
        quota: RequestQuota,
        source: Source,
        scope: &WorkScope,
    ) -> Result<OwnedFile<OwnedCharge<RequestQuota::Charge>>, Arc<StoreError<Failure>>>
    where
        RequestQuota: Quota + Send + 'static,
        Source: ObjectSource<Layout::Key, Failure = Failure>,
    {
        self.fetch_owned_many(key, vec![destination.to_owned()], quota, source, scope)
            .await?
            .pop()
            .ok_or_else(|| Arc::new(StoreError::Interrupted))
    }

    /// Adopts one verified backing into every destination for this key.
    /// The caller must keep the returned charges until the files retire.
    ///
    /// # Errors
    /// Returns the shared verification or source error, or an adoption error. On failure any
    /// destinations published by this request are removed.
    pub async fn fetch_owned_many<RequestQuota, Source>(
        &self,
        key: Layout::Key,
        destinations: Vec<PathBuf>,
        quota: RequestQuota,
        source: Source,
        scope: &WorkScope,
    ) -> Result<Vec<OwnedFile<OwnedCharge<RequestQuota::Charge>>>, Arc<StoreError<Failure>>>
    where
        RequestQuota: Quota + Send + 'static,
        Source: ObjectSource<Layout::Key, Failure = Failure>,
    {
        if destinations.is_empty() {
            return Ok(Vec::new());
        }
        let fence = Arc::new(self.inner.purge.enter(key));
        let acquired = self
            .acquire_for(key, source, scope, LoadPolicy::Transient, &fence)
            .await?
            .ok_or_else(|| Arc::new(StoreError::Interrupted))?;
        let supplied_source = acquired.backing.fetched && acquired.waiter.claim_delivery();
        let blocking = self.inner.blocking.child();
        let owner = Arc::clone(&self.inner);
        let jobs = Arc::clone(&blocking);
        let task = blocking.spawn(move || -> Adoptions<RequestQuota::Charge, Failure> {
            let result = destinations
                .iter()
                .enumerate()
                .map(|(index, destination)| {
                    owner
                        .adopt_owned(key, destination, &quota, &acquired.backing, &fence, &jobs)
                        .map(|owned| owned.with_source(supplied_source && index == 0))
                })
                .collect();
            drop(acquired);
            result
        });
        scope.track(Arc::clone(&blocking));
        let cancel = CancelJobs(blocking);
        let result = task.await;
        drop(cancel);
        result
            .map_err(|error| Arc::new(StoreError::Io(io::Error::other(error))))?
            .map_err(Arc::new)
    }

    /// Waits for filesystem tasks after callers have stopped submitting or polling acquisitions.
    pub async fn drain(&self) {
        self.inner.blocking.drain().await;
    }

    /// Pins an already verified resident object without opening it.
    #[must_use]
    pub fn pin_verified(&self, key: Layout::Key) -> Option<FilePin> {
        let pin = self.inner.lru.pin_resident(key)?;
        if !pin.verified() || !pin.touch() {
            return None;
        }
        let holding = BackingHolding {
            kind: Holding::<Layout::Key, Charge>::Resident {
                _pin: pin,
                _charge: std::marker::PhantomData,
            },
            _files: Arc::clone(&self.inner.files),
        };
        Some(FilePin::new(Arc::new(holding)))
    }

    /// Opens and verifies an indexed local object without contacting a source.
    ///
    /// # Errors
    /// Returns local filesystem errors.
    pub fn open_local(&self, key: Layout::Key) -> Result<Option<File>, StoreError<Failure>> {
        let path = self.inner.layout.object_path(&key)?;
        self.inner
            .open_resident(key, &path)?
            .map(|backing| backing.file.try_clone().map_err(StoreError::from))
            .transpose()
    }

    /// Verifies an uploaded object and admits it to the resident store when possible.
    ///
    /// # Errors
    /// Returns stream, integrity, or local filesystem errors.
    pub async fn write_resident(
        &self,
        key: Layout::Key,
        body: ObjectStream<Failure>,
        scope: Option<&BlockingScope>,
    ) -> Result<bool, StoreError<Failure>> {
        let work = self.write_resident_inner(key, body, scope.map(BlockingScope::work));
        if let Some(scope) = scope {
            tokio::select! { result = work => result, () = scope.cancelled() => Err(StoreError::Interrupted) }
        } else {
            work.await
        }
    }

    async fn write_resident_inner(
        &self,
        key: Layout::Key,
        body: ObjectStream<Failure>,
        scope: Option<&WorkScope>,
    ) -> Result<bool, StoreError<Failure>> {
        if body.size != key.byte_len() {
            return Err(StoreError::Corrupt);
        }
        let fence = Arc::new(self.inner.purge.enter(key));
        let blocking = self.inner.blocking.child();
        let existing = if let Some(pin) = self.pin_verified(key) {
            Some(pin)
        } else if self.inner.lru.contains(key) {
            let owner = Arc::clone(&self.inner);
            let check = blocking.spawn(move || {
                let path = owner.layout.object_path(&key)?;
                owner.open_resident(key, &path)
            });
            if let Some(scope) = scope {
                scope.track(Arc::clone(&blocking));
            }
            check
                .await
                .map_err(io::Error::other)??
                .map(|backing| FilePin::new(backing.holding))
        } else {
            None
        };
        let space = if existing.is_some() {
            None
        } else {
            match self
                .inner
                .reserve_resident_load(key, &blocking, &fence, scope)
                .await
            {
                Ok(charge) => charge,
                Err(StoreError::Capacity(_)) => None,
                Err(error) => return Err(error),
            }
        };
        let owner = Arc::clone(&self.inner);
        let writer_blocking = Arc::clone(&blocking);
        write(&blocking, body, scope, move |chunks, state| {
            let mut staging = if space.is_some() {
                Some(owner.files.stage()?)
            } else {
                None
            };
            receive_verified(&key, chunks, state, staging.as_mut())?;
            let (Some(staging), Some(mut space)) = (staging, space) else {
                check_fenced(&fence, &writer_blocking)?;
                return Ok(existing.is_some());
            };
            let _file = owner
                .files
                .finish(&staging, owner.layout.file_policy(&key))?;
            space.volume.mark_allocated();
            let charge = SharedCharge::new(space.volume);
            let path = owner.layout.object_path(&key)?;
            owner.publish(
                key,
                &charge,
                &mut space.reservation,
                &fence,
                &writer_blocking,
                || owner.files.publish(&staging, &path),
            )?;
            Ok(true)
        })
        .await
    }

    /// Returns logical bytes with a live resident pin.
    #[must_use]
    pub fn pinned_bytes(&self) -> u64 {
        self.inner.lru.pinned_bytes()
    }

    /// Returns a read-only handle to resident admission metrics.
    #[must_use]
    pub fn resident_admission_metrics(&self) -> ResidentAdmissionMetrics {
        self.inner.metrics.clone()
    }

    /// Returns the number of locally invalid objects removed.
    #[must_use]
    pub fn local_corruptions(&self) -> u64 {
        self.inner.local_corruptions.load(Ordering::Relaxed)
    }

    /// Returns the number of warm object verifications.
    #[must_use]
    pub fn warm_verifications(&self) -> u64 {
        self.inner.warm_verifications.load(Ordering::Relaxed)
    }

    /// Returns the bytes checked during warm object verification.
    #[must_use]
    pub fn warm_verified_bytes(&self) -> u64 {
        self.inner.warm_verified_bytes.load(Ordering::Relaxed)
    }

    /// Evicts unpinned objects until the target or the pinned floor is reached.
    ///
    /// # Errors
    /// Returns an error if removing an object fails.
    pub fn evict_to(&self, target_bytes: u64) -> io::Result<()> {
        self.inner.evict_until(target_bytes)?;
        Ok(())
    }

    /// Returns the current monotonic purge generation of this store partition.
    #[must_use]
    pub fn purge_generation(&self) -> u64 {
        self.inner.purge.generation()
    }

    /// Purges a key from this partition, advancing the monotonic purge generation.
    ///
    /// Removes any resident entry from the cache index first (even when pinned) and unlinks it
    /// on disk (quarantining into `tmp/` on unlink failure) before advancing the purge
    /// generation and poisoning matching active and retained flights. That ordering guarantees
    /// that:
    /// - even a failed unlink leaves the object immediately unservable;
    /// - no replacement flight registered during a purge can observe or cache the pre-purge
    ///   resident inode;
    /// - matching in-flight `acquire`, `write_resident`, and `fetch_owned` operations fail with
    ///   non-retryable [`StoreError::Purged`] without publishing or adopting stale bytes;
    /// - readers already holding open [`FileLease`] descriptors remain unaffected.
    ///
    /// # Caller ordering contract
    ///
    /// Callers must revoke authority — the affected view generation and the upstream grant or
    /// blob — **before or together with** calling `purge`. `Store` intentionally does not retain
    /// indefinite digest tombstones across restarts or unrelated authorized paths; without prior
    /// or atomic authority revocation, a brand-new post-purge request can legitimately re-fetch
    /// the object from an upstream that still serves it. Non-retryable [`StoreError::Purged`]
    /// prevents in-flight callers from retrying a purged load.
    ///
    /// Returns the new monotonic purge generation.
    ///
    /// # Errors
    /// Returns an error if the partition path is invalid, unlinking fails, or the generation
    /// counter is exhausted.
    pub fn purge(&self, key: Layout::Key) -> io::Result<u64> {
        self.purge_inner(key, || {})
    }

    fn purge_inner(&self, key: Layout::Key, before_poison: impl FnOnce()) -> io::Result<u64> {
        let path = self.inner.layout.object_path(&key)?;
        let mut admission = self.inner.admission.lock();
        self.inner.lru.remove(key);
        let unlink_result = self.inner.files.purge_unlink(&path);
        // Poisoning can drop the last reservation, whose Drop would try to lock admission again.
        admission.revoke(key);
        let generation = match self.inner.purge.advance(key) {
            Ok(generation) => generation,
            Err(error) => {
                self.inner.loads.poison(&key, u64::MAX);
                return Err(error);
            }
        };
        before_poison();
        self.inner.loads.poison(&key, generation);
        unlink_result?;
        Ok(generation)
    }
}

impl<Layout, Failure, Charge> Inner<Layout, Failure, Charge>
where
    Layout: PartitionLayout,
    Failure: Error + Send + Sync + 'static,
    Charge: QuotaCharge,
{
    fn adopt_owned<RequestQuota: Quota>(
        &self,
        key: Layout::Key,
        destination: &Path,
        quota: &RequestQuota,
        backing: &LayoutBacking<Layout, Charge>,
        fence: &PurgeGuard<Layout::Key>,
        blocking: &BlockingJobs,
    ) -> Result<OwnedFile<OwnedCharge<RequestQuota::Charge>>, StoreError<Failure>> {
        let parent = destination
            .parent()
            .filter(|path| !path.as_os_str().is_empty());
        let (Some(parent), Some(name)) = (parent, destination.file_name()) else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid destination").into());
        };
        check_fenced(fence, blocking)?;
        fs::create_dir_all(parent)?;
        let directory = File::open(parent)?;
        let path = self.layout.object_path(&key)?;
        let policy = self.layout.file_policy(&key);
        let name_path = Path::new(name);
        let linked = {
            let _admission = self.admission.lock();
            check_fenced(fence, blocking)?;
            if let Some(temporary) = &backing.temporary {
                temporary.link(&directory, name_path)
            } else {
                self.files.link_resident(&path, &directory, name_path)
            }
        };
        let charge = match linked {
            Ok(()) => OwnedCharge::linked(backing.holding.clone()),
            Err(error) if error.kind() == io::ErrorKind::CrossesDevices => {
                let mut charge = quota.reserve(key.byte_len())?;
                let mut staging = self.files.stage_at(&directory)?;
                copy_verified(&backing.file, &mut staging, key.byte_len(), fence, blocking)?;
                staging.set_policy(policy, None)?;
                {
                    let _admission = self.admission.lock();
                    check_fenced(fence, blocking)?;
                    staging.link(&directory, name_path)?;
                }
                charge.mark_allocated();
                OwnedCharge::copied(charge)
            }
            Err(error) => return Err(error.into()),
        };
        Ok(OwnedFile::new(directory, name.to_owned(), charge))
    }

    async fn load<Source>(
        self: Arc<Self>,
        key: Layout::Key,
        source: &Source,
        policy: LoadPolicy,
        blocking: Arc<BlockingJobs>,
        fence: Arc<PurgeGuard<Layout::Key>>,
    ) -> Result<Option<LayoutBacking<Layout, Charge>>, StoreError<Failure>>
    where
        Source: ObjectSource<Layout::Key, Failure = Failure>,
    {
        check_fenced(&fence, &blocking)?;
        let path = self.layout.object_path(&key)?;
        let owner = Arc::clone(&self);
        let (path, resident) = blocking
            .run(move || {
                let resident = owner.open_resident(key, &path);
                (path, resident)
            })
            .await?;
        check_fenced(&fence, &blocking)?;
        if let Some(resident) = resident? {
            return Ok(Some(resident));
        }
        let reservation = if matches!(policy, LoadPolicy::Transient) {
            None
        } else {
            let owner = Arc::clone(&self);
            let reserve_fence = Arc::clone(&fence);
            let reserve_jobs = Arc::clone(&blocking);
            blocking
                .run(move || owner.reserve_resident(key, &reserve_fence, &reserve_jobs))
                .await??
        };
        if matches!(policy, LoadPolicy::ResidentOnly) && reservation.is_none() {
            return Ok(None);
        }
        let mut volume = self
            .reserve_scratch(key.byte_len(), &blocking, &fence)
            .await?;
        let body = read_fenced(source, &key, &fence, &blocking).await?;
        let fetched = !body.is_local_cache();
        let owner = Arc::clone(&self);
        let writer_blocking = Arc::clone(&blocking);
        write(&blocking, body, None, move |chunks, state| {
            let mut staging = owner.files.stage()?;
            receive_verified(&key, chunks, state, Some(&mut staging))?;
            let file = Arc::new(
                owner
                    .files
                    .finish(&staging, owner.layout.file_policy(&key))?,
            );
            volume.mark_allocated();
            let charge = SharedCharge::new(volume);
            let pin = if let Some(mut resident) = reservation {
                match owner.publish(
                    key,
                    &charge,
                    &mut resident,
                    &fence,
                    &writer_blocking,
                    || owner.files.publish(&staging, &path),
                )? {
                    Publication::Existing(mut existing) => {
                        drop(file);
                        staging.unlink()?;
                        existing.fetched = fetched;
                        return Ok(Some(existing));
                    }
                    Publication::Inserted(pin) => Some(pin),
                }
            } else {
                let _admission = owner.admission.lock();
                check_fenced(&fence, &writer_blocking)?;
                None
            };
            let (holding, temporary) = match pin {
                Some(pin) => {
                    staging.unlink()?;
                    (
                        Holding::Resident {
                            _pin: pin,
                            _charge: std::marker::PhantomData,
                        },
                        None,
                    )
                }
                None => (
                    Holding::Transient {
                        _charge: charge,
                        _marker: std::marker::PhantomData,
                    },
                    Some(staging.retain(Arc::clone(&owner.files))),
                ),
            };
            Ok(Some(Backing {
                temporary,
                file,
                holding: Arc::new(BackingHolding {
                    kind: holding,
                    _files: Arc::clone(&owner.files),
                }),
                fetched,
            }))
        })
        .await
    }

    async fn reserve_resident_load(
        self: &Arc<Self>,
        key: Layout::Key,
        blocking: &Arc<BlockingJobs>,
        fence: &Arc<PurgeGuard<Layout::Key>>,
        scope: Option<&WorkScope>,
    ) -> Result<Option<ResidentSpace<Layout::Key, Charge>>, StoreError<Failure>> {
        let owner = Arc::clone(self);
        let jobs = Arc::clone(blocking);
        let fence = Arc::clone(fence);
        let reservation = blocking.spawn(move || {
            let Some(reservation) = owner.reserve_resident(key, &fence, &jobs)? else {
                return Ok(None);
            };
            let volume = owner.reserve_volume(key.byte_len()).inspect_err(|error| {
                if matches!(error, StoreError::Capacity(_)) {
                    owner.metrics.scratch_full();
                }
            })?;
            Ok(Some(ResidentSpace {
                reservation,
                volume,
            }))
        });
        if let Some(scope) = scope {
            scope.track(Arc::clone(blocking));
        }
        reservation.await.map_err(io::Error::other)?
    }

    fn reserve_volume(&self, bytes: u64) -> Result<Charge, StoreError<Failure>> {
        let error = match self.quota.reserve(bytes) {
            Ok(charge) => return Ok(charge),
            Err(error) => error,
        };
        if !self.evict_until(self.lru.size_bytes().saturating_sub(bytes))? {
            return Err(error.into());
        }
        Ok(self.quota.reserve(bytes)?)
    }

    async fn reserve_scratch(
        self: &Arc<Self>,
        bytes: u64,
        blocking: &Arc<BlockingJobs>,
        fence: &PurgeGuard<Layout::Key>,
    ) -> Result<Charge, StoreError<Failure>> {
        let mut remaining = SCRATCH_RETRIES;
        loop {
            check_fenced(fence, blocking)?;
            let owner = Arc::clone(self);
            let result = blocking.run(move || owner.reserve_volume(bytes)).await?;
            check_fenced(fence, blocking)?;
            match result {
                Err(StoreError::Capacity(_)) if remaining > 0 => {
                    remaining -= 1;
                    tokio::select! {
                        () = blocking.cancelled() => {},
                        () = tokio::time::sleep(SCRATCH_RETRY) => {},
                    }
                }
                Err(error @ StoreError::Capacity(_)) => {
                    self.metrics.scratch_full();
                    return Err(error);
                }
                result => return result,
            }
        }
    }

    fn reserve_resident(
        &self,
        key: Layout::Key,
        fence: &PurgeGuard<Layout::Key>,
        blocking: &BlockingJobs,
    ) -> Result<Option<ResidentReservation<Layout::Key>>, StoreError<Failure>> {
        let bytes = key.byte_len();
        let mut admission = self.admission.lock();
        check_fenced(fence, blocking)?;
        let Some(mut target) = self.resident_target(&key, &admission) else {
            return Ok(None);
        };
        if self.lru.size_bytes() > target {
            drop(admission);
            self.evict_until(target)?;
            admission = self.admission.lock();
            check_fenced(fence, blocking)?;
            let Some(remaining) = self.resident_target(&key, &admission) else {
                return Ok(None);
            };
            target = remaining;
        }
        if self.lru.size_bytes() <= target {
            return Ok(Some(admission.reserve(&self.admission, key, bytes)));
        }
        self.metrics.resident_full();
        Ok(None)
    }

    fn resident_target(
        &self,
        key: &Layout::Key,
        admission: &Admission<Layout::Key>,
    ) -> Option<u64> {
        if admission.contains(key) {
            self.metrics.key_reserved();
            return None;
        }
        let Some(budget) = self.resident_bytes.checked_sub(key.byte_len()) else {
            self.metrics.oversized();
            return None;
        };
        let target = budget
            .checked_sub(admission.reserved_bytes())
            .filter(|target| self.lru.pinned_bytes() <= *target);
        if target.is_none() {
            self.metrics.resident_full();
        }
        target
    }

    fn open_resident(
        &self,
        key: Layout::Key,
        path: &ObjectPath,
    ) -> Result<Option<LayoutBacking<Layout, Charge>>, StoreError<Failure>> {
        let Some(pin) = self.lru.pin_resident(key) else {
            return Ok(None);
        };
        self.open_pinned(key, path, pin)
    }

    fn open_pinned(
        &self,
        key: Layout::Key,
        path: &ObjectPath,
        pin: ResidencyPin<Layout::Key>,
    ) -> Result<Option<LayoutBacking<Layout, Charge>>, StoreError<Failure>> {
        let file = match self.files.open(path, self.layout.file_policy(&key))? {
            OpenFile::Missing => {
                pin.remove_missing();
                return Ok(None);
            }
            OpenFile::Invalid => {
                self.invalidate(&pin, path)?;
                return Ok(None);
            }
            OpenFile::Valid(file) => file,
        };
        if file.metadata()?.len() != key.byte_len() {
            self.invalidate(&pin, path)?;
            return Ok(None);
        }
        if !pin.verified() {
            self.warm_verifications.fetch_add(1, Ordering::Relaxed);
            self.warm_verified_bytes
                .fetch_add(key.byte_len(), Ordering::Relaxed);
            if !verify_existing(&file, &key)? {
                self.invalidate(&pin, path)?;
                return Ok(None);
            }
            if !pin.mark_verified() {
                return Ok(None);
            }
        }
        if !pin.touch() {
            return Ok(None);
        }
        Ok(Some(Backing {
            temporary: None,
            file: Arc::new(file),
            holding: Arc::new(BackingHolding {
                kind: Holding::Resident {
                    _pin: pin,
                    _charge: std::marker::PhantomData,
                },
                _files: Arc::clone(&self.files),
            }),
            fetched: false,
        }))
    }

    fn invalidate(&self, pin: &ResidencyPin<Layout::Key>, path: &ObjectPath) -> io::Result<()> {
        if pin.remove_with(|| self.files.unlink(path))?.is_some() {
            self.local_corruptions.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    fn publish(
        &self,
        key: Layout::Key,
        charge: &Arc<SharedCharge>,
        reservation: &mut ResidentReservation<Layout::Key>,
        fence: &PurgeGuard<Layout::Key>,
        blocking: &BlockingJobs,
        commit: impl Fn() -> io::Result<()>,
    ) -> PublishResult<Layout, Failure, Charge> {
        let path = self.layout.object_path(&key)?;
        loop {
            let mut admission = self.admission.lock();
            check_fenced(fence, blocking)?;
            let (outcome, pin) =
                self.lru
                    .publish_charged(key, key.byte_len(), Some(Arc::clone(charge)), &commit)?;
            if matches!(outcome, InsertOutcome::Inserted { .. }) {
                reservation.release(&mut admission);
                return Ok(Publication::Inserted(pin));
            }
            drop(admission);
            if let Some(existing) = self.open_pinned(key, &path, pin)? {
                check_fenced(fence, blocking)?;
                return Ok(Publication::Existing(existing));
            }
        }
    }

    fn evict_until(&self, target: u64) -> io::Result<bool> {
        let _eviction = self.eviction.lock();
        let evicted = self.lru.try_evict_unpinned_until(target, &mut |victim| {
            let victim_path = self.layout.object_path(&victim)?;
            self.files.unlink(&victim_path)
        })?;
        Ok(!evicted.is_empty())
    }
}

async fn read_fenced<Key: ObjectKey + IndexKey, Source: ObjectSource<Key>>(
    source: &Source,
    key: &Key,
    fence: &PurgeGuard<Key>,
    blocking: &BlockingJobs,
) -> Result<ObjectStream<Source::Failure>, StoreError<Source::Failure>> {
    let body = tokio::select! {
        biased;
        () = blocking.cancelled() => {
            check_fenced(fence, blocking)?;
            return Err(StoreError::Interrupted);
        }
        result = source.read(key) => result,
    };
    check_fenced(fence, blocking)?;
    let body = body
        .map_err(StoreError::Upstream)?
        .ok_or(StoreError::Missing)?;
    if body.size != key.byte_len() {
        return Err(StoreError::Corrupt);
    }
    Ok(body)
}

async fn write<Output: Send + 'static, Failure: Send + 'static>(
    blocking: &Arc<BlockingJobs>,
    mut body: ObjectStream<Failure>,
    scope: Option<&WorkScope>,
    run: impl FnOnce(mpsc::Receiver<Message>, &AtomicU8) -> Result<Output, StoreError<Failure>>
    + Send
    + 'static,
) -> Result<Output, StoreError<Failure>> {
    let state = Arc::new(AtomicU8::new(OPEN));
    let cancel = CancelOnDrop(Arc::clone(&state));
    let (send, receive) = mpsc::channel(WRITER_QUEUE);
    let writer_state = Arc::clone(&state);
    let writer = blocking.spawn(move || run(receive, &writer_state));
    if let Some(scope) = scope {
        scope.track(Arc::clone(blocking));
    }

    loop {
        let next = tokio::select! {
            biased;
            () = blocking.cancelled() => {
                drop(cancel);
                drop(body);
                drop(send);
                let _ = writer.await;
                return Err(StoreError::Interrupted);
            }
            chunk = body.chunks.next() => chunk,
        };
        let Some(chunk) = next else {
            break;
        };
        match chunk {
            Ok(chunk) => {
                if send.send(Message::Chunk(chunk)).await.is_err() {
                    return writer.await.map_err(io::Error::other)?;
                }
            }
            Err(failure) => {
                drop(cancel);
                drop(body);
                drop(send);
                let _ = writer.await;
                return Err(StoreError::Upstream(failure));
            }
        }
    }
    let _ = send.send(Message::Finish).await;
    drop(send);
    let outcome = writer.await.map_err(io::Error::other)?;
    drop(cancel);
    outcome
}

fn receive_verified<Key: ObjectKey, Failure>(
    key: &Key,
    mut stream: mpsc::Receiver<Message>,
    state: &AtomicU8,
    mut staging: Option<&mut Staging<'_>>,
) -> Result<(), StoreError<Failure>> {
    let mut verifier = key.verifier();
    let mut received = 0_u64;
    while let Some(message) = stream.blocking_recv() {
        if state.load(Ordering::Acquire) == CANCELLED {
            return Err(StoreError::Interrupted);
        }
        match message {
            Message::Chunk(bytes) => {
                received = received
                    .checked_add(bytes.len() as u64)
                    .filter(|length| *length <= key.byte_len())
                    .ok_or(StoreError::Corrupt)?;
                verifier.update(&bytes);
                if let Some(staging) = &mut staging {
                    staging.write(&bytes)?;
                }
            }
            Message::Finish => {
                if received != key.byte_len() || !verifier.matches() {
                    return Err(StoreError::Corrupt);
                }
                state
                    .compare_exchange(OPEN, SEALED, Ordering::AcqRel, Ordering::Acquire)
                    .map_err(|_| StoreError::Interrupted)?;
                return Ok(());
            }
        }
    }
    Err(StoreError::Interrupted)
}

fn verify_existing<Key: ObjectKey>(file: &File, key: &Key) -> io::Result<bool> {
    let mut verifier = key.verifier();
    let size = key.byte_len();
    let mut offset = 0;
    let mut buffer = vec![0_u8; VERIFY_CHUNK];
    while offset < size {
        let requested =
            usize::try_from((size - offset).min(VERIFY_CHUNK as u64)).unwrap_or(VERIFY_CHUNK);
        let count = file.read_at(&mut buffer[..requested], offset)?;
        if count == 0 {
            return Ok(false);
        }
        verifier.update(&buffer[..count]);
        offset += count as u64;
    }
    Ok(verifier.matches())
}

fn copy_verified<Key: IndexKey, Failure>(
    file: &File,
    staging: &mut Staging<'_>,
    size: u64,
    fence: &PurgeGuard<Key>,
    blocking: &BlockingJobs,
) -> Result<(), StoreError<Failure>> {
    let mut offset = 0;
    let mut buffer = vec![0_u8; VERIFY_CHUNK];
    while offset < size {
        check_fenced(fence, blocking)?;
        let requested =
            usize::try_from((size - offset).min(VERIFY_CHUNK as u64)).unwrap_or(VERIFY_CHUNK);
        file.read_exact_at(&mut buffer[..requested], offset)?;
        staging.write(&buffer[..requested])?;
        offset += requested as u64;
    }
    Ok(())
}

fn check_fenced<Key: Copy + Eq + std::hash::Hash, Failure>(
    fence: &PurgeGuard<Key>,
    blocking: &BlockingJobs,
) -> Result<(), StoreError<Failure>> {
    if let Some(generation) = fence.purged_generation() {
        return Err(StoreError::Purged { generation });
    }
    if blocking.is_cancelled() {
        return Err(StoreError::Interrupted);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::io;
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use futures::stream;
    use tokio::sync::oneshot;
    use vfs_testkit::{Reply, ScriptedSource};

    use super::{Store, StoreError};
    use crate::errors::Capacity;
    use crate::files::{FilePolicy, GroupId, ObjectPath, PartitionLayout, UnixMode};
    use crate::jobs::WorkScope;
    use crate::lru::IndexKey;
    use crate::object::{ObjectKey, ObjectSource, ObjectStream, ObjectVerifier};
    use crate::quota::{Quota, QuotaCharge};

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    struct TestKey(&'static str, &'static [u8]);

    impl IndexKey for TestKey {
        fn shard_byte(&self) -> u8 {
            self.0.as_bytes()[0]
        }
    }

    struct ExactVerifier(Option<&'static [u8]>);

    impl ObjectVerifier for ExactVerifier {
        fn update(&mut self, bytes: &[u8]) {
            self.0 = self.0.and_then(|rest| rest.strip_prefix(bytes));
        }

        fn matches(self) -> bool {
            self.0 == Some(b"")
        }
    }

    impl ObjectKey for TestKey {
        type Verifier = ExactVerifier;

        fn byte_len(&self) -> u64 {
            self.1.len() as u64
        }

        fn verifier(&self) -> Self::Verifier {
            ExactVerifier(Some(self.1))
        }
    }

    struct TestLayout;

    impl PartitionLayout for TestLayout {
        type Key = TestKey;

        fn object_path(&self, key: &Self::Key) -> io::Result<ObjectPath> {
            ObjectPath::new("shard".into(), key.0.into())
        }

        fn parse_object(&self, _: &str, _: &str, _: u64) -> Option<Self::Key> {
            None
        }

        fn file_policy(&self, _: &Self::Key) -> FilePolicy {
            FilePolicy {
                mode: UnixMode::READ_USER,
                timestamp: None,
            }
        }

        fn directory_mode(&self) -> UnixMode {
            UnixMode::DIR_USER
        }

        fn group(&self) -> Option<GroupId> {
            None
        }
    }

    struct UnitCharge;

    impl QuotaCharge for UnitCharge {
        fn mark_allocated(&mut self) {}
    }

    struct UnlimitedQuota;

    impl Quota for UnlimitedQuota {
        type Charge = UnitCharge;

        fn reserve(&self, _: u64) -> Result<Self::Charge, Capacity> {
            Ok(UnitCharge)
        }
    }

    #[derive(Clone)]
    struct Source(Arc<ScriptedSource<TestKey>>);

    impl ObjectSource<TestKey> for Source {
        type Failure = io::Error;

        async fn read(&self, key: &TestKey) -> io::Result<Option<ObjectStream<Self::Failure>>> {
            Ok(self
                .0
                .get(key)
                .await?
                .map(|body| ObjectStream::new(body.declared_size(), stream::iter(body))))
        }
    }

    fn present(key: TestKey) -> Reply {
        Reply::Present {
            declared_size: key.byte_len(),
            chunks: vec![Ok(Bytes::from_static(key.1))],
        }
    }

    #[tokio::test]
    async fn pinned_residency_coalesces_two_owned_downloads() {
        const PINNED: TestKey = TestKey("pinned", b"pinned");
        const KEY: TestKey = TestKey("target", b"target");
        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::tempdir().unwrap();
            let source = Source(Arc::new(ScriptedSource::new([
                (PINNED, present(PINNED)),
                (KEY, present(KEY)),
                (KEY, present(KEY)),
            ])));
            let store = Store::open(
                File::open(root.path()).unwrap(),
                TestLayout,
                PINNED.byte_len(),
                UnlimitedQuota,
            )
            .unwrap();
            let scope = WorkScope::default();
            let _pin = store.acquire(PINNED, source.clone(), &scope).await.unwrap();
            for _ in 0..2 {
                assert!(
                    store
                        .acquire_resident(KEY, source.clone(), &scope)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
            let first_path = root.path().join("first/object");
            let second_path = root.path().join("second/object");
            let gate = source.0.gate_next(KEY);
            let mut first = Box::pin(store.fetch_owned(
                KEY,
                &first_path,
                UnlimitedQuota,
                source.clone(),
                &scope,
            ));
            tokio::select! {
                () = gate.entered() => {},
                _ = &mut first => panic!("first GET escaped its gate"),
            }
            let mut second = Box::pin(store.fetch_owned(
                KEY,
                &second_path,
                UnlimitedQuota,
                source.clone(),
                &scope,
            ));
            assert!(futures::poll!(&mut second).is_pending());
            gate.release();
            let (first, second) = tokio::join!(first, second);
            let (_first, _second) = (first.unwrap(), second.unwrap());
            assert_eq!(source.0.gets(&KEY), 1);
            assert_eq!(std::fs::read(&first_path).unwrap(), KEY.1);
            assert_eq!(std::fs::read(&second_path).unwrap(), KEY.1);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn eager_probe_and_adoption_join_a_lazy_transient() {
        const KEY: TestKey = TestKey("target", b"oversized");
        tokio::time::timeout(Duration::from_secs(10), async {
            use std::os::unix::fs::MetadataExt as _;

            let root = tempfile::tempdir().unwrap();
            let source = Source(Arc::new(ScriptedSource::new([(KEY, present(KEY))])));
            let store = Store::open(
                File::open(root.path()).unwrap(),
                TestLayout,
                0,
                UnlimitedQuota,
            )
            .unwrap();
            let scope = WorkScope::default();
            let gate = source.0.gate_next(KEY);
            let mut lazy = Box::pin(store.acquire(KEY, source.clone(), &scope));
            tokio::select! {
                () = gate.entered() => {},
                _ = &mut lazy => panic!("lazy GET escaped its gate"),
            }
            let mut eager = Box::pin(store.acquire_resident(KEY, source.clone(), &scope));
            assert!(futures::poll!(&mut eager).is_pending());
            gate.release();
            let (lazy, eager) = tokio::join!(lazy, eager);
            let lazy = lazy.unwrap();
            let eager = eager
                .unwrap()
                .expect("eager probe joined the transient fetch");
            assert!(!eager.is_resident());
            drop(lazy);

            let first_path = root.path().join("first/object");
            let second_path = root.path().join("second/object");
            let files = store
                .fetch_owned_many(
                    KEY,
                    vec![first_path.clone(), second_path.clone()],
                    UnlimitedQuota,
                    source.clone(),
                    &scope,
                )
                .await
                .unwrap();
            assert_eq!(source.0.gets(&KEY), 1);
            assert_eq!(std::fs::read(&first_path).unwrap(), KEY.1);
            assert_eq!(std::fs::read(&second_path).unwrap(), KEY.1);
            assert_eq!(
                std::fs::metadata(first_path).unwrap().ino(),
                std::fs::metadata(second_path).unwrap().ino()
            );
            drop((files, eager));
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn all_acquisition_paths_share_the_same_source_failure() {
        const KEY: TestKey = TestKey("target", b"oversized");
        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::tempdir().unwrap();
            let source = Source(Arc::new(ScriptedSource::new([(KEY, Reply::Fault(io::ErrorKind::ConnectionReset))])));
            let store = Store::open(File::open(root.path()).unwrap(), TestLayout, 0, UnlimitedQuota).unwrap();
            let scope = WorkScope::default();
            let gate = source.0.gate_next(KEY);
            let mut lazy = Box::pin(store.acquire(KEY, source.clone(), &scope));
            tokio::select! {
                () = gate.entered() => {},
                _ = &mut lazy => panic!("GET escaped its gate"),
            }
            let destination = root.path().join("work/object");
            let mut eager = Box::pin(store.acquire_resident(KEY, source.clone(), &scope));
            let mut owned = Box::pin(store.fetch_owned(KEY, &destination, UnlimitedQuota, source.clone(), &scope));
            assert!(futures::poll!(&mut eager).is_pending());
            assert!(futures::poll!(&mut owned).is_pending());
            gate.release();
            let (lazy, eager, owned) = tokio::join!(lazy, eager, owned);
            let failure = lazy.unwrap_err();
            let Err(owned_failure) = owned else { panic!("failed GET published a file"); };
            assert!(matches!(failure.as_ref(), StoreError::Upstream(source) if source.kind() == io::ErrorKind::ConnectionReset));
            assert!(Arc::ptr_eq(&failure, &eager.unwrap_err()));
            assert!(Arc::ptr_eq(&failure, &owned_failure));
            assert_eq!(source.0.gets(&KEY), 1);
            assert!(!destination.exists());
        }).await.unwrap();
    }

    #[tokio::test]
    async fn full_scratch_retries_before_refusing_without_a_get() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct FullQuota(Arc<AtomicUsize>);

        impl Quota for FullQuota {
            type Charge = UnitCharge;

            fn reserve(&self, requested: u64) -> Result<Self::Charge, Capacity> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Err(Capacity::Volume { requested })
            }
        }

        const KEY: TestKey = TestKey("target", b"oversized");
        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::tempdir().unwrap();
            let source = Source(Arc::new(ScriptedSource::new([(KEY, present(KEY))])));
            let probes = Arc::new(AtomicUsize::new(0));
            let store = Store::open(File::open(root.path()).unwrap(), TestLayout, 0, FullQuota(Arc::clone(&probes))).unwrap();
            let destination = root.path().join("work/object");
            let result = store.fetch_owned(KEY, &destination, UnlimitedQuota, source.clone(), &WorkScope::default()).await;
            assert!(matches!(result, Err(error) if matches!(error.as_ref(), StoreError::Capacity(Capacity::Volume { requested }) if *requested == KEY.byte_len())));
            assert_eq!(probes.load(Ordering::Relaxed), super::SCRATCH_RETRIES + 1);
            assert_eq!(source.0.gets(&KEY), 0);
            assert_eq!(store.resident_admission_metrics().sample().scratch_full, 1);
            assert!(!destination.exists());
        }).await.unwrap();
    }

    #[tokio::test]
    async fn competing_eager_downloads_each_issue_one_get_when_only_one_fits() {
        const FIRST: TestKey = TestKey("first", b"first");
        const SECOND: TestKey = TestKey("second", b"second");

        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::tempdir().unwrap();
            let source = Source(Arc::new(ScriptedSource::new([
                (FIRST, present(FIRST)),
                (FIRST, present(FIRST)),
                (SECOND, present(SECOND)),
            ])));
            let store = Store::open(
                File::open(root.path()).unwrap(),
                TestLayout,
                SECOND.byte_len(),
                UnlimitedQuota,
            )
            .unwrap();
            let scope = WorkScope::default();
            let metrics = store.resident_admission_metrics();
            let gate = source.0.gate_next(FIRST);
            let mut first = Box::pin(store.acquire_resident(FIRST, source.clone(), &scope));
            tokio::select! {
                () = gate.entered() => {},
                _ = &mut first => panic!("first GET escaped its gate"),
            }
            let reserved_at_get = metrics.sample().reserved_bytes;
            let second = store
                .acquire_resident(SECOND, source.clone(), &scope)
                .await
                .unwrap();
            let second_owned = if second.is_none() {
                let path = root.path().join("work/second");
                let owned = store
                    .fetch_owned(SECOND, &path, UnlimitedQuota, source.clone(), &scope)
                    .await
                    .unwrap();
                assert_eq!(std::fs::read(path).unwrap(), SECOND.1);
                Some(owned)
            } else {
                None
            };

            gate.release();
            let first = first.await.unwrap();
            let first_owned = if first.is_none() {
                Some(
                    store
                        .fetch_owned(
                            FIRST,
                            &root.path().join("work/first"),
                            UnlimitedQuota,
                            source.clone(),
                            &scope,
                        )
                        .await
                        .unwrap(),
                )
            } else {
                None
            };

            assert_eq!(source.0.gets(&FIRST), 1, "eager fallback must not refetch");
            assert_eq!(source.0.gets(&SECOND), 1);
            assert_eq!(reserved_at_get, FIRST.byte_len());
            assert_eq!(
                std::fs::read(root.path().join("shard/first")).unwrap(),
                FIRST.1
            );
            assert!(first.is_some() && first_owned.is_none());
            assert!(second.is_none() && second_owned.is_some());
            assert_eq!(metrics.sample().resident_full, 1);
            assert_eq!(metrics.sample().reserved_bytes, 0);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn purging_a_pending_get_revokes_its_reservation_before_returning() {
        const KEY: TestKey = TestKey("target", b"blob");

        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::tempdir().unwrap();
            let source = Source(Arc::new(ScriptedSource::new([(KEY, present(KEY))])));
            let store = Store::open(
                File::open(root.path()).unwrap(),
                TestLayout,
                KEY.byte_len(),
                UnlimitedQuota,
            )
            .unwrap();
            let scope = WorkScope::default();
            let metrics = store.resident_admission_metrics();
            let gate = source.0.gate_next(KEY);
            let mut fetch = Box::pin(store.acquire_resident(KEY, source.clone(), &scope));
            tokio::select! {
                () = gate.entered() => {},
                _ = &mut fetch => panic!("GET escaped its gate"),
            }
            assert_eq!(metrics.sample().reserved_bytes, KEY.byte_len());
            let upload = ObjectStream::new(
                KEY.byte_len(),
                stream::iter([Ok::<_, io::Error>(Bytes::from_static(KEY.1))]),
            );
            assert!(!store.write_resident(KEY, upload, None).await.unwrap());
            assert_eq!(metrics.sample().key_reserved, 1);
            assert_eq!(metrics.sample().reserved_bytes, KEY.byte_len());
            let generation = store.purge(KEY).unwrap();
            assert_eq!(metrics.sample().reserved_bytes, 0);
            assert!(matches!(
                *fetch.await.unwrap_err(),
                StoreError::Purged { generation: actual } if actual == generation
            ));
            assert_eq!(source.0.gets(&KEY), 1);
            assert!(store.open_local(KEY).unwrap().is_none());
            gate.release();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn replacement_flight_during_purge_cannot_cache_pre_purge_inode_for_post_purge_joiner() {
        const KEY: TestKey = TestKey("target", b"secret-bytes");

        tokio::time::timeout(Duration::from_secs(10), async {
            let root = tempfile::tempdir().unwrap();
            let store = Arc::new(
                Store::open(
                    File::open(root.path()).unwrap(),
                    TestLayout,
                    64,
                    UnlimitedQuota,
                )
                .unwrap(),
            );
            let upload = ObjectStream::new(
                KEY.byte_len(),
                stream::iter([Ok::<_, io::Error>(Bytes::from_static(KEY.1))]),
            );
            assert!(store.write_resident(KEY, upload, None).await.unwrap());
            assert!(root.path().join("shard/target").is_file());

            let (purge_at_hook_tx, purge_at_hook_rx) = oneshot::channel();
            let (resume_purge_tx, resume_purge_rx) = oneshot::channel();
            let purge_store = Arc::clone(&store);
            let purge_task = tokio::task::spawn_blocking(move || {
                purge_store.purge_inner(KEY, move || {
                    let _ = purge_at_hook_tx.send(());
                    let _ = resume_purge_rx.blocking_recv();
                })
            });

            // Wait until `purge` has removed the resident entry and advanced the generation,
            // immediately before `loads.poison`.
            purge_at_hook_rx.await.unwrap();

            let source = Source(Arc::new(ScriptedSource::new([(KEY, Reply::Missing)])));
            let scope = WorkScope::default();
            let mut replacement = Box::pin(store.acquire(KEY, source.clone(), &scope));
            assert!(futures::poll!(replacement.as_mut()).is_pending());

            // Let `purge` finish poisoning flights and release the admission lock.
            resume_purge_tx.send(()).unwrap();
            assert_eq!(purge_task.await.unwrap().unwrap(), 1);

            // Replacement flight started mid-purge must fail with `Purged { generation: 1 }`.
            let mid_err = replacement.await.unwrap_err();
            assert!(matches!(*mid_err, StoreError::Purged { generation: 1 }));
            assert_eq!(source.0.gets(&KEY), 0);

            // A post-purge acquisition must not join the mid-purge flight or see the old inode.
            let after_err = store
                .acquire(KEY, source.clone(), &scope)
                .await
                .unwrap_err();
            assert!(matches!(*after_err, StoreError::Missing));
            assert_eq!(source.0.gets(&KEY), 1);
            assert!(store.open_local(KEY).unwrap().is_none());
            assert!(!root.path().join("shard/target").exists());
        })
        .await
        .unwrap();
    }
}
