use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use bytes::Bytes;
use futures::StreamExt as _;
use parking_lot::Mutex;
use tokio::sync::mpsc;

use crate::errors::StoreError;
use crate::files::{Files, ObjectPath, PartitionLayout};
use crate::flight::FlightTable;
use crate::jobs::BlockingJobs;
use crate::lease::FileLease;
use crate::lru::{IndexKey, ResidencyPin, ShardedLru};
use crate::object::{ObjectKey, ObjectSource, ObjectStream, ObjectVerifier};
use crate::quota::Quota;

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
    Resident { _pin: ResidencyPin<Key> },
    Transient { _charge: Charge },
}

struct Backing<Key: IndexKey, Charge> {
    file: Arc<File>,
    holding: Holding<Key, Charge>,
    _files: Arc<Files>,
}

type LoadResult<Key, Charge, Failure> = Result<Backing<Key, Charge>, Arc<StoreError<Failure>>>;
type LayoutKey<Layout> = <Layout as PartitionLayout>::Key;
type LayoutBacking<Layout, Charge> = Backing<LayoutKey<Layout>, Charge>;
type SourceFailure<Layout, Source> = <Source as ObjectSource<LayoutKey<Layout>>>::Failure;
type Loads<Layout, Source, Charge> = FlightTable<
    LayoutKey<Layout>,
    LoadResult<LayoutKey<Layout>, Charge, SourceFailure<Layout, Source>>,
>;

/// One store and cache index for one preauthorized partition.
pub struct Store<Layout, Source, Charge>
where
    Layout: PartitionLayout,
    Source: ObjectSource<Layout::Key>,
{
    inner: Arc<Inner<Layout, Source, Charge>>,
}

struct Inner<Layout, Source, Charge>
where
    Layout: PartitionLayout,
    Source: ObjectSource<Layout::Key>,
{
    layout: Layout,
    files: Arc<Files>,
    source: Source,
    resident_bytes: u64,
    lru: Arc<ShardedLru<Layout::Key>>,
    publication: Mutex<()>,
    loads: Loads<Layout, Source, Charge>,
    blocking: Arc<BlockingJobs>,
}

impl<Layout, Source, Charge> Store<Layout, Source, Charge>
where
    Layout: PartitionLayout,
    Source: ObjectSource<Layout::Key>,
    Charge: Send + Sync + 'static,
{
    /// Opens a store over an already authorized, anchored partition directory.
    ///
    /// # Errors
    ///
    /// Returns I/O errors if the partition or its temporary directory is unusable.
    pub fn open(
        root: File,
        layout: Layout,
        source: Source,
        resident_bytes: u64,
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
        Ok(Self {
            inner: Arc::new(Inner {
                layout,
                files: Arc::new(files),
                source,
                resident_bytes,
                lru,
                publication: Mutex::new(()),
                loads: FlightTable::new(),
                blocking: Arc::new(BlockingJobs::default()),
            }),
        })
    }

    /// Acquires a verified lease, coalescing work across authorized callers in this partition.
    ///
    /// # Errors
    ///
    /// Returns a typed source, capacity, verification or local filesystem failure.
    pub async fn acquire<RequestQuota>(
        &self,
        key: Layout::Key,
        quota: RequestQuota,
    ) -> Result<FileLease, Arc<StoreError<Source::Failure>>>
    where
        RequestQuota: Quota<Charge = Charge> + Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        let flight = self.inner.loads.join(key, move || async move {
            inner.load(key, quota).await.map_err(Arc::new)
        });
        let result = flight.result().await;
        let backing = result.as_ref().as_ref().map_err(Arc::clone)?;
        let file = Arc::clone(&backing.file);
        Ok(match backing.holding {
            Holding::Resident { .. } => FileLease::new(file, result, true),
            Holding::Transient { .. } => FileLease::new(file, flight, false),
        })
    }

    /// Waits for filesystem tasks after callers have stopped submitting or polling acquisitions.
    pub async fn drain(&self) {
        self.inner.blocking.drain().await;
    }

    /// Returns logical bytes with a live resident pin.
    #[must_use]
    pub fn pinned_bytes(&self) -> u64 {
        self.inner.lru.pinned_bytes()
    }
}

impl<Layout, Source, Charge> Inner<Layout, Source, Charge>
where
    Layout: PartitionLayout,
    Source: ObjectSource<Layout::Key>,
    Charge: Send + Sync + 'static,
{
    async fn load<RequestQuota: Quota<Charge = Charge> + Send>(
        self: Arc<Self>,
        key: Layout::Key,
        quota: RequestQuota,
    ) -> Result<LayoutBacking<Layout, Charge>, StoreError<Source::Failure>> {
        let path = self.layout.object_path(&key)?;
        let owner = Arc::clone(&self);
        let (path, resident) = self
            .blocking
            .run(move || {
                let resident = owner.open_resident(key, &path);
                (path, resident)
            })
            .await?;
        if let Some(resident) = resident? {
            return Ok(resident);
        }

        let charge = quota.reserve(key.byte_len())?;
        let body = self
            .source
            .read(&key)
            .await
            .map_err(StoreError::Upstream)?
            .ok_or(StoreError::Missing)?;
        if body.size != key.byte_len() {
            return Err(StoreError::Corrupt);
        }
        self.write(key, path, body, charge).await
    }

    fn open_resident(
        &self,
        key: Layout::Key,
        path: &ObjectPath,
    ) -> Result<Option<LayoutBacking<Layout, Charge>>, StoreError<Source::Failure>> {
        let Some(pin) = self.lru.pin_resident(key) else {
            return Ok(None);
        };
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
            holding: Holding::Resident { _pin: pin },
            _files: Arc::clone(&self.files),
        }))
    }

    async fn write(
        self: Arc<Self>,
        key: Layout::Key,
        path: ObjectPath,
        mut body: ObjectStream<Source::Failure>,
        charge: Charge,
    ) -> Result<LayoutBacking<Layout, Charge>, StoreError<Source::Failure>> {
        let state = Arc::new(AtomicU8::new(OPEN));
        let _cancel = CancelOnDrop(Arc::clone(&state));
        let (send, receive) = mpsc::channel(WRITER_QUEUE);
        let owner = Arc::clone(&self);
        let writer = self
            .blocking
            .spawn(move || owner.write_blocking(key, &path, receive, charge, &state));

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

    fn write_blocking(
        &self,
        key: Layout::Key,
        path: &ObjectPath,
        mut stream: mpsc::Receiver<Message>,
        charge: Charge,
        state: &AtomicU8,
    ) -> Result<LayoutBacking<Layout, Charge>, StoreError<Source::Failure>> {
        let mut staging = self.files.stage()?;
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
                    let file = Arc::new(staging.finish(self.layout.file_policy(&key))?);
                    let pin = self.publish(key, || staging.publish(path))?;
                    staging.unlink()?;
                    let holding = match pin {
                        Some(pin) => Holding::Resident { _pin: pin },
                        None => Holding::Transient { _charge: charge },
                    };
                    return Ok(Backing {
                        file,
                        holding,
                        _files: Arc::clone(&self.files),
                    });
                }
            }
        }
        Err(StoreError::Interrupted)
    }

    fn publish(
        &self,
        key: Layout::Key,
        commit: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<Option<ResidencyPin<Layout::Key>>> {
        let _publication = self.publication.lock();
        let Some(target) = self.resident_bytes.checked_sub(key.byte_len()) else {
            return Ok(None);
        };
        if self.lru.pinned_bytes() > target {
            return Ok(None);
        }
        self.lru.try_evict_unpinned_until(target, &mut |victim| {
            let victim_path = self.layout.object_path(&victim)?;
            self.files.unlink(&victim_path)
        })?;
        if self.lru.size_bytes() > target {
            return Ok(None);
        }
        let (_, pin) = self.lru.publish_pinned(key, key.byte_len(), commit)?;
        Ok(Some(pin))
    }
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
