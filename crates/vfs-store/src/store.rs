use std::error::Error;
use std::fmt;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::FileExt as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use bytes::Bytes;
use futures::StreamExt as _;
use parking_lot::Mutex;
use tokio::sync::mpsc;

use crate::errors::StoreError;
use crate::files::{Files, ObjectPath, OwnedFile, PartitionLayout, Staging};
use crate::flight::{FlightTable, Waiter};
use crate::jobs::{BlockingJobs, WorkScope};
use crate::lease::FileLease;
use crate::lru::{IndexKey, InsertOutcome, ResidencyPin, ShardedLru};
use crate::object::{ObjectKey, ObjectSource, ObjectStream, ObjectVerifier};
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
        _charge: Option<Charge>,
    },
    Transient {
        _charge: Charge,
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
    loads: Loads<Layout, Failure, Charge>,
    blocking: Arc<BlockingJobs>,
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
                loads: FlightTable::new(),
                blocking: Arc::new(BlockingJobs::default()),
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
            .acquire_for(key, source.clone(), scope, LoadKind::Resident)
            .await?
        {
            return Ok(lease);
        }
        self.acquire_for(key, source, scope, LoadKind::Transient)
            .await?
            .ok_or_else(|| Arc::new(StoreError::Interrupted))
    }

    /// Gets a resident backing or reports that the caller must use its owned destination.
    /// A known transient transfer does not delay an eager caller.
    ///
    /// # Errors
    ///
    /// Returns a typed source, capacity, verification or local filesystem failure.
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
            .acquire_for(key, source, scope, LoadKind::Resident)
            .await?
            .filter(FileLease::is_resident))
    }

    async fn acquire_for<Source>(
        &self,
        key: Layout::Key,
        source: Source,
        scope: &WorkScope,
        kind: LoadKind,
    ) -> Result<Option<FileLease>, Arc<StoreError<Failure>>>
    where
        Source: ObjectSource<Layout::Key, Failure = Failure>,
    {
        let inner = Arc::clone(&self.inner);
        let (waiter, first) = self.inner.loads.join(
            (key, kind),
            &self.inner.blocking,
            scope.clone(),
            move |jobs| async move { inner.load(key, source, kind, jobs).await.map_err(Arc::new) },
        );
        Self::lease(waiter, first).await
    }

    async fn lease(
        waiter: LoadWaiter<Layout, Failure, Charge>,
        first: bool,
    ) -> Result<Option<FileLease>, Arc<StoreError<Failure>>> {
        let result = waiter.result().await;
        let Some(backing) = result.as_ref().as_ref().map_err(Arc::clone)? else {
            return Ok(None);
        };
        let file = Arc::clone(&backing.file);
        let fetched = first && backing.fetched;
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
        quota: &RequestQuota,
        source: Source,
        scope: &WorkScope,
    ) -> Result<OwnedFile<RequestQuota::Charge>, StoreError<Failure>>
    where
        RequestQuota: Quota,
        Source: ObjectSource<Layout::Key, Failure = Failure>,
    {
        let mut charge = quota.reserve(key.byte_len())?;
        let body = read(&source, &key).await?;
        let destination = destination.to_owned();
        let owner = Arc::clone(&self.inner);
        let blocking = self.inner.blocking.child();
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
            receive_verified(&key, chunks, state, &mut staging)?;
            staging.set_policy(owner.layout.file_policy(&key), None)?;
            staging.adopt(Path::new(name))?;
            charge.mark_allocated();
            Ok(OwnedFile::new(directory, name.to_owned(), charge))
        })
        .await
    }

    /// Waits for filesystem tasks after callers have stopped submitting or polling acquisitions.
    pub async fn drain(&self) {
        self.inner.blocking.drain().await;
    }

    /// Prepares the same confined shard used by verified transfers for an adapter-side writer.
    ///
    /// # Errors
    ///
    /// Returns I/O errors when the shard cannot be safely prepared.
    pub fn prepare_shard(&self, key: &Layout::Key) -> io::Result<File> {
        self.inner
            .files
            .prepare_shard(&self.inner.layout.object_path(key)?)
    }

    /// Returns logical bytes with a live resident pin.
    #[must_use]
    pub fn pinned_bytes(&self) -> u64 {
        self.inner.lru.pinned_bytes()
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
    ) -> Result<Option<LayoutBacking<Layout, Charge>>, StoreError<Failure>>
    where
        Source: ObjectSource<Layout::Key, Failure = Failure>,
    {
        let path = self.layout.object_path(&key)?;
        let owner = Arc::clone(&self);
        let (path, resident) = blocking
            .run(move || {
                let resident = owner.open_resident(key, &path);
                (path, resident)
            })
            .await?;
        if let Some(resident) = resident? {
            return Ok(Some(resident));
        }
        let Some(mut charge) = self.reserve_load(key, kind, &blocking).await? else {
            return Ok(None);
        };
        let body = read(&source, &key).await?;
        let owner = Arc::clone(&self);
        write(&blocking, body, None, move |chunks, state| {
            let mut staging = owner.files.stage()?;
            receive_verified(&key, chunks, state, &mut staging)?;
            let file = Arc::new(
                owner
                    .files
                    .finish(&staging, owner.layout.file_policy(&key))?,
            );
            let publication = if kind == LoadKind::Resident {
                owner.publish(key, || owner.files.publish(&staging, &path))?
            } else {
                None
            };
            let pin = match publication {
                Some((InsertOutcome::AlreadyPresent, pin)) => {
                    if let Some(mut resident) = owner.open_pinned(key, &path, pin)? {
                        drop(file);
                        staging.unlink()?;
                        resident.fetched = true;
                        return Ok(Some(resident));
                    }
                    None
                }
                Some((InsertOutcome::Inserted { .. }, pin)) => Some(pin),
                None => None,
            };
            charge.mark_allocated();
            staging.unlink()?;
            let holding = match pin {
                Some(pin) => Holding::Resident {
                    _pin: pin,
                    _charge: Some(charge),
                },
                None => Holding::Transient { _charge: charge },
            };
            Ok(Some(Backing {
                file,
                holding: Arc::new(BackingHolding {
                    kind: holding,
                    _files: Arc::clone(&owner.files),
                }),
                fetched: true,
            }))
        })
        .await
    }

    async fn reserve_load(
        self: &Arc<Self>,
        key: Layout::Key,
        kind: LoadKind,
        blocking: &Arc<BlockingJobs>,
    ) -> Result<Option<Charge>, StoreError<Failure>> {
        loop {
            if kind == LoadKind::Resident && !self.can_admit(&key) {
                return Ok(None);
            }
            let error = match self.quota.reserve(key.byte_len()) {
                Ok(charge) => return Ok(Some(charge)),
                Err(error) => error,
            };
            let owner = Arc::clone(self);
            let reclaimed = blocking
                .run(move || {
                    let _publication = owner.publication.lock();
                    owner.evict_until(owner.lru.size_bytes().saturating_sub(1))
                })
                .await??;
            if !reclaimed {
                return match kind {
                    LoadKind::Resident => Ok(None),
                    LoadKind::Transient => Err(error.into()),
                };
            }
        }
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
        let Some(file) = self.files.open(path, self.layout.file_policy(&key))? else {
            pin.remove_missing();
            return Ok(None);
        };
        if file.metadata()?.len() != key.byte_len() {
            return Err(StoreError::Corrupt);
        }
        if !pin.verified() {
            if !verify_existing(&file, &key)? {
                return Err(StoreError::Corrupt);
            }
            if !pin.mark_verified() {
                return Err(StoreError::Interrupted);
            }
        }
        Ok(Some(Backing {
            file: Arc::new(file),
            holding: Arc::new(BackingHolding {
                kind: Holding::Resident {
                    _pin: pin,
                    _charge: None,
                },
                _files: Arc::clone(&self.files),
            }),
            fetched: false,
        }))
    }

    fn publish(
        &self,
        key: Layout::Key,
        commit: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<Option<(InsertOutcome, ResidencyPin<Layout::Key>)>> {
        let _publication = self.publication.lock();
        let reuse = || {
            self.lru
                .pin_resident(key)
                .map(|pin| (InsertOutcome::AlreadyPresent, pin))
        };
        if let Some(existing) = reuse() {
            return Ok(Some(existing));
        }
        let Some(target) = self.resident_bytes.checked_sub(key.byte_len()) else {
            return Ok(None);
        };
        if self.lru.pinned_bytes() > target {
            return Ok(reuse());
        }
        self.evict_until(target)?;
        if self.lru.size_bytes() > target {
            return Ok(reuse());
        }
        self.lru
            .publish_pinned(key, key.byte_len(), commit)
            .map(Some)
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
    let _cancel = CancelOnDrop(Arc::clone(&state));
    let (send, receive) = mpsc::channel(WRITER_QUEUE);
    let writer = blocking.spawn(move || run(receive, &state));
    if let Some(scope) = scope {
        scope.track(Arc::clone(blocking));
    }

    while let Some(chunk) = body.chunks.next().await {
        match chunk {
            Ok(chunk) => {
                if send.send(Message::Chunk(chunk)).await.is_err() {
                    return writer.await.map_err(io::Error::other)?;
                }
            }
            Err(failure) => {
                drop(body);
                drop(send);
                let _ = writer.await;
                return Err(StoreError::Upstream(failure));
            }
        }
    }
    let _ = send.send(Message::Finish).await;
    drop(send);
    writer.await.map_err(io::Error::other)?
}

fn receive_verified<Key: ObjectKey, Failure>(
    key: &Key,
    mut stream: mpsc::Receiver<Message>,
    state: &AtomicU8,
    staging: &mut Staging<'_>,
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
                staging.write(&bytes)?;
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
