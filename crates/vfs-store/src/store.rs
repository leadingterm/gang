use std::error::Error;
use std::fmt;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::FileExt as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

use bytes::Bytes;
use futures::StreamExt as _;
use parking_lot::Mutex;
use tokio::sync::mpsc;

use crate::errors::StoreError;
use crate::files::{Files, ObjectPath, OpenFile, OwnedFile, PartitionLayout, Staging};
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

enum Message {
    Chunk(Bytes),
    Finish,
}

struct CancelOnDrop(Arc<AtomicU8>);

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

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum LoadKind {
    Resident,
    Transient,
}

struct BackingHolding<Key: IndexKey, Charge> {
    kind: Holding<Key, Charge>,
    _files: Arc<Files>,
}

struct Backing<Key: IndexKey, Charge> {
    file: Arc<File>,
    holding: Arc<BackingHolding<Key, Charge>>,
    fetched: bool,
}

type LoadResult<Key, Charge, Failure> =
    Result<Option<Backing<Key, Charge>>, Arc<StoreError<Failure>>>;
type LayoutKey<Layout> = <Layout as PartitionLayout>::Key;
type LayoutBacking<Layout, Charge> = Backing<LayoutKey<Layout>, Charge>;
type Loads<Layout, Failure, Charge> =
    FlightTable<(LayoutKey<Layout>, LoadKind), LoadResult<LayoutKey<Layout>, Charge, Failure>>;
type LoadWaiter<Layout, Failure, Charge> =
    Waiter<(LayoutKey<Layout>, LoadKind), LoadResult<LayoutKey<Layout>, Charge, Failure>>;

enum Publication<Key: IndexKey, Charge> {
    Existing(Backing<Key, Charge>),
    Inserted(ResidencyPin<Key>),
}

type PublishResult<Layout, Failure, Charge> =
    Result<Option<Publication<LayoutKey<Layout>, Charge>>, StoreError<Failure>>;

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
    publication: Mutex<()>,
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
        Ok(Self::from_files(layout, files, resident_bytes, lru, quota))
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
        let files = Files::new(root, layout.directory_mode(), layout.group())?;
        Ok(Self::from_files(
            layout,
            files,
            resident_bytes,
            index,
            quota,
        ))
    }

    fn from_files(
        layout: Layout,
        files: Files,
        resident_bytes: u64,
        lru: Arc<ShardedLru<Layout::Key>>,
        quota: impl Quota<Charge = Charge> + Send + 'static,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                layout,
                files: Arc::new(files),
                resident_bytes,
                quota: Box::new(quota),
                lru,
                publication: Mutex::new(()),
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
        Source: ObjectSource<Layout::Key, Failure = Failure> + Clone,
    {
        if let Some(waiter) = self
            .inner
            .loads
            .join_existing(&(key, LoadKind::Transient), scope.clone())
        {
            return Self::lease(waiter, false)
                .await?
                .ok_or_else(|| Arc::new(StoreError::Interrupted));
        }
        if let Some(lease) = self
            .acquire_for(key, source.clone(), scope, LoadKind::Resident, false)
            .await?
        {
            return Ok(lease);
        }
        self.acquire_for(key, source, scope, LoadKind::Transient, false)
            .await?
            .ok_or_else(|| Arc::new(StoreError::Interrupted))
    }

    /// Gets a resident backing or reports that the caller must use its owned destination.
    /// Physical capacity refusal also returns `None` so eager callers can try their own volume.
    /// A known transient transfer does not delay an eager caller.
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
        match self
            .acquire_for(key, source, scope, LoadKind::Resident, true)
            .await
        {
            Err(error) if matches!(&*error, StoreError::Capacity(_)) => Ok(None),
            result => result,
        }
    }

    async fn acquire_for<Source>(
        &self,
        key: Layout::Key,
        source: Source,
        scope: &WorkScope,
        kind: LoadKind,
        resident_only: bool,
    ) -> Result<Option<FileLease>, Arc<StoreError<Failure>>>
    where
        Source: ObjectSource<Layout::Key, Failure = Failure>,
    {
        let inner = Arc::clone(&self.inner);
        let fence = Arc::new(self.inner.purge.enter(key));
        let task_fence = Arc::clone(&fence);
        let Some((waiter, _)) = self.inner.loads.join_if(
            (key, kind),
            &self.inner.blocking,
            scope.clone(),
            || fence.purged_generation().is_none(),
            move |jobs| async move {
                inner
                    .load(key, source, kind, jobs, task_fence)
                    .await
                    .map_err(Arc::new)
            },
        ) else {
            let generation = fence
                .purged_generation()
                .unwrap_or_else(|| self.inner.purge.generation());
            return Err(Arc::new(StoreError::Purged { generation }));
        };
        drop(fence);
        Self::lease(waiter, resident_only).await
    }

    async fn lease(
        waiter: LoadWaiter<Layout, Failure, Charge>,
        resident_only: bool,
    ) -> Result<Option<FileLease>, Arc<StoreError<Failure>>> {
        let result = waiter.result().await;
        if let Some(generation) = waiter.poisoned_generation() {
            return Err(Arc::new(StoreError::Purged { generation }));
        }
        let Some(backing) = result.as_ref().as_ref().map_err(Arc::clone)? else {
            return Ok(None);
        };
        let file = Arc::clone(&backing.file);
        if resident_only && matches!(&backing.holding.kind, Holding::Transient { .. }) {
            return Ok(None);
        }
        let fetched = backing.fetched && waiter.claim_delivery();
        Ok(Some(match &backing.holding.kind {
            Holding::Resident { .. } => {
                let holding: Arc<dyn Send + Sync> = backing.holding.clone();
                FileLease::new(file, holding, true, fetched)
            }
            Holding::Transient { .. } => FileLease::new(file, waiter.retain(), false, fetched),
        }))
    }

    /// Fetches an object directly onto a destination volume after resident admission is refused.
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
    ) -> Result<OwnedFile<RequestQuota::Charge>, StoreError<Failure>>
    where
        RequestQuota: Quota + Send + 'static,
        Source: ObjectSource<Layout::Key, Failure = Failure>,
    {
        let fence = self.inner.purge.enter(key);
        let blocking = self.inner.blocking.child();
        let reservation = blocking.spawn(move || quota.reserve(key.byte_len()));
        scope.track(Arc::clone(&blocking));
        let mut charge = reservation.await.map_err(io::Error::other)??;
        if let Some(generation) = fence.purged_generation() {
            return Err(StoreError::Purged { generation });
        }
        let body = read(&source, &key).await?;
        if let Some(generation) = fence.purged_generation() {
            return Err(StoreError::Purged { generation });
        }
        let destination = destination.to_owned();
        let owner = Arc::clone(&self.inner);
        write(&blocking, body, Some(scope), move |chunks, state| {
            let parent = destination
                .parent()
                .filter(|path| !path.as_os_str().is_empty());
            let name = destination.file_name();
            let (Some(parent), Some(name)) = (parent, name) else {
                return Err(
                    io::Error::new(io::ErrorKind::InvalidInput, "invalid destination").into(),
                );
            };
            fs::create_dir_all(parent)?;
            let directory = File::open(parent)?;
            let mut staging = owner.files.stage_at(&directory)?;
            receive_verified(&key, chunks, state, Some(&mut staging))?;
            staging.set_policy(owner.layout.file_policy(&key), None)?;
            let publication = owner.publication.lock();
            if let Some(generation) = fence.purged_generation() {
                return Err(StoreError::Purged { generation });
            }
            staging.adopt(Path::new(name))?;
            drop(publication);
            charge.mark_allocated();
            Ok(OwnedFile::new(directory, name.to_owned(), charge))
        })
        .await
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
        let fence = self.inner.purge.enter(key);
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
        let mut charge = if existing.is_some() {
            None
        } else {
            match self
                .inner
                .reserve_load(key, LoadKind::Resident, &blocking, scope)
                .await
            {
                Ok(charge) => charge,
                Err(StoreError::Capacity(_)) => None,
                Err(error) => return Err(error),
            }
        };
        let owner = Arc::clone(&self.inner);
        write(&blocking, body, scope, move |chunks, state| {
            let mut staging = if charge.is_some() {
                Some(owner.files.stage()?)
            } else {
                None
            };
            receive_verified(&key, chunks, state, staging.as_mut())?;
            let Some(staging) = staging else {
                if let Some(generation) = fence.purged_generation() {
                    return Err(StoreError::Purged { generation });
                }
                return Ok(existing.is_some());
            };
            let _file = owner
                .files
                .finish(&staging, owner.layout.file_policy(&key))?;
            if let Some(charge) = &mut charge {
                charge.mark_allocated();
            }
            let charge = charge.map(SharedCharge::new);
            let path = owner.layout.object_path(&key)?;
            let published = owner.publish(key, charge, &fence, None, || {
                owner.files.publish(&staging, &path)
            })?;
            Ok(published.is_some())
        })
        .await
    }

    /// Returns logical bytes with a live resident pin.
    #[must_use]
    pub fn pinned_bytes(&self) -> u64 {
        self.inner.lru.pinned_bytes()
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
        let _publication = self.inner.publication.lock();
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
        let _publication = self.inner.publication.lock();
        self.inner.lru.remove(key);
        let unlink_result = self.inner.files.purge_unlink(&path);
        let generation = match self.inner.purge.advance(key) {
            Ok(generation) => generation,
            Err(error) => {
                self.inner
                    .loads
                    .poison(&(key, LoadKind::Resident), u64::MAX);
                self.inner
                    .loads
                    .poison(&(key, LoadKind::Transient), u64::MAX);
                return Err(error);
            }
        };
        before_poison();
        self.inner
            .loads
            .poison(&(key, LoadKind::Resident), generation);
        self.inner
            .loads
            .poison(&(key, LoadKind::Transient), generation);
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
    async fn load<Source>(
        self: Arc<Self>,
        key: Layout::Key,
        source: Source,
        kind: LoadKind,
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
        let Some(mut charge) = self.reserve_load(key, kind, &blocking, None).await? else {
            return Ok(None);
        };
        check_fenced(&fence, &blocking)?;
        let body = tokio::select! {
            biased;
            () = blocking.cancelled() => {
                check_fenced(&fence, &blocking)?;
                return Err(StoreError::Interrupted);
            }
            result = read(&source, &key) => result?,
        };
        check_fenced(&fence, &blocking)?;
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
            charge.mark_allocated();
            let charge = SharedCharge::new(charge);
            let publication = if kind == LoadKind::Resident {
                owner.publish(
                    key,
                    Some(Arc::clone(&charge)),
                    &fence,
                    Some(&writer_blocking),
                    || owner.files.publish(&staging, &path),
                )?
            } else {
                None
            };
            let pin = match publication {
                Some(Publication::Existing(mut resident)) => {
                    drop(file);
                    staging.unlink()?;
                    resident.fetched = fetched;
                    return Ok(Some(resident));
                }
                Some(Publication::Inserted(pin)) => Some(pin),
                None => {
                    let _publication = owner.publication.lock();
                    check_fenced(&fence, &writer_blocking)?;
                    None
                }
            };
            staging.unlink()?;
            let holding = match pin {
                Some(pin) => Holding::Resident {
                    _pin: pin,
                    _charge: std::marker::PhantomData,
                },
                None => Holding::Transient {
                    _charge: charge,
                    _marker: std::marker::PhantomData,
                },
            };
            Ok(Some(Backing {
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

    async fn reserve_load(
        self: &Arc<Self>,
        key: Layout::Key,
        kind: LoadKind,
        blocking: &Arc<BlockingJobs>,
        scope: Option<&WorkScope>,
    ) -> Result<Option<Charge>, StoreError<Failure>> {
        if kind == LoadKind::Resident && !self.can_admit(&key) {
            return Ok(None);
        }
        let owner = Arc::clone(self);
        let reservation = blocking.spawn(move || {
            let bytes = key.byte_len();
            let error = match owner.quota.reserve(bytes) {
                Ok(charge) => return Ok(Some(charge)),
                Err(error) => error,
            };
            let reclaimed = {
                let _publication = owner.publication.lock();
                owner.evict_until(owner.lru.size_bytes().saturating_sub(bytes))?
            };
            if !reclaimed {
                return Err(error.into());
            }
            Ok(Some(owner.quota.reserve(bytes)?))
        });
        if let Some(scope) = scope {
            scope.track(Arc::clone(blocking));
        }
        reservation.await.map_err(io::Error::other)?
    }

    fn can_admit(&self, key: &Layout::Key) -> bool {
        self.resident_bytes
            .checked_sub(key.byte_len())
            .is_some_and(|target| self.lru.pinned_bytes() <= target)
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
        charge: Option<Arc<SharedCharge>>,
        fence: &PurgeGuard<Layout::Key>,
        blocking: Option<&BlockingJobs>,
        commit: impl FnOnce() -> io::Result<()>,
    ) -> PublishResult<Layout, Failure, Charge> {
        let path = self.layout.object_path(&key)?;
        loop {
            let publication = self.publication.lock();
            if let Some(generation) = fence.purged_generation() {
                return Err(StoreError::Purged { generation });
            }
            if blocking.is_some_and(BlockingJobs::is_cancelled) {
                return Err(StoreError::Interrupted);
            }
            if let Some(pin) = self.lru.pin_resident(key) {
                drop(publication);
                if let Some(existing) = self.open_pinned(key, &path, pin)? {
                    if let Some(generation) = fence.purged_generation() {
                        return Err(StoreError::Purged { generation });
                    }
                    if blocking.is_some_and(BlockingJobs::is_cancelled) {
                        return Err(StoreError::Interrupted);
                    }
                    return Ok(Some(Publication::Existing(existing)));
                }
                continue;
            }
            let Some(target) = self.resident_bytes.checked_sub(key.byte_len()) else {
                return Ok(None);
            };
            if self.lru.pinned_bytes() > target {
                return Ok(None);
            }
            self.evict_until(target)?;
            if self.lru.size_bytes() > target {
                return Ok(None);
            }
            let (outcome, pin) = self
                .lru
                .publish_charged(key, key.byte_len(), charge, commit)?;
            drop(publication);
            return match outcome {
                InsertOutcome::Inserted { .. } => Ok(Some(Publication::Inserted(pin))),
                InsertOutcome::AlreadyPresent => Ok(self
                    .open_pinned(key, &path, pin)?
                    .map(Publication::Existing)),
            };
        }
    }

    fn evict_until(&self, target: u64) -> io::Result<bool> {
        let evicted = self.lru.try_evict_unpinned_until(target, &mut |victim| {
            let victim_path = self.layout.object_path(&victim)?;
            self.files.unlink(&victim_path)
        })?;
        Ok(!evicted.is_empty())
    }
}

async fn read<Key: ObjectKey, Source: ObjectSource<Key>>(
    source: &Source,
    key: &Key,
) -> Result<ObjectStream<Source::Failure>, StoreError<Source::Failure>> {
    let body = source
        .read(key)
        .await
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use futures::stream;
    use tokio::sync::oneshot;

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
    struct GatedMissingSource {
        reads: Arc<AtomicUsize>,
        entered: Arc<parking_lot::Mutex<Option<oneshot::Sender<()>>>>,
        release: Arc<parking_lot::Mutex<Option<oneshot::Receiver<()>>>>,
    }

    impl ObjectSource<TestKey> for GatedMissingSource {
        type Failure = io::Error;

        async fn read(&self, _: &TestKey) -> io::Result<Option<ObjectStream<Self::Failure>>> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            if let Some(tx) = self.entered.lock().take() {
                let _ = tx.send(());
            }
            let rx = self.release.lock().take();
            if let Some(rx) = rx {
                let _ = rx.await;
            }
            Ok(None)
        }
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

            // Register a replacement resident flight in this exact mid-purge window. Because the
            // resident entry was already removed and unlinked, `open_resident` must miss and fall
            // through to the upstream source instead of caching the pre-purge inode.
            let (source_entered_tx, source_entered_rx) = oneshot::channel();
            let (source_release_tx, source_release_rx) = oneshot::channel();
            let source = GatedMissingSource {
                reads: Arc::new(AtomicUsize::new(0)),
                entered: Arc::new(parking_lot::Mutex::new(Some(source_entered_tx))),
                release: Arc::new(parking_lot::Mutex::new(Some(source_release_rx))),
            };
            let scope = WorkScope::default();
            let mut replacement = Box::pin(store.acquire(KEY, source.clone(), &scope));
            tokio::select! {
                ready = source_entered_rx => ready.unwrap(),
                outcome = &mut replacement => {
                    panic!("replacement flight must not return pre-purge resident backing: {outcome:?}");
                }
            }

            // Let `purge` finish poisoning flights and release `publication`.
            resume_purge_tx.send(()).unwrap();
            assert_eq!(purge_task.await.unwrap().unwrap(), 1);

            // Replacement flight started mid-purge must fail with `Purged { generation: 1 }`.
            let _ = source_release_tx.send(());
            let mid_err = replacement.await.unwrap_err();
            assert!(matches!(*mid_err, StoreError::Purged { generation: 1 }));

            // A post-purge acquisition must not join the mid-purge flight or see the old inode.
            let after_err = store
                .acquire(KEY, source.clone(), &scope)
                .await
                .unwrap_err();
            assert!(matches!(*after_err, StoreError::Missing));
            assert_eq!(source.reads.load(Ordering::Relaxed), 2);
            assert!(store.open_local(KEY).unwrap().is_none());
            assert!(!root.path().join("shard/target").exists());
        })
        .await
        .unwrap();
    }
}
