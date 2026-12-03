use std::future::Future;
use std::hash::Hash;
use std::io;
use std::sync::Arc;

use parking_lot::Mutex;
use vfs_mount::ViewError;
use vfs_view::DirectoryIndex;

use crate::flight::FlightTable;
use crate::jobs::{BlockingJobs, WorkScope};
use crate::purge::PurgeFence;

/// Failure resolving a directory from [`DirectoryCache`].
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum DirectoryError<Failure> {
    /// The directory was purged while its resolution was in flight.
    #[error("directory purged at generation {generation}")]
    Purged {
        /// Monotonic purge generation that fenced this resolution.
        generation: u64,
    },
    /// The caller-provided loader failed.
    #[error("directory load failed")]
    Load(#[source] Arc<Failure>),
}

impl<Failure> Clone for DirectoryError<Failure> {
    fn clone(&self) -> Self {
        match self {
            Self::Purged { generation } => Self::Purged {
                generation: *generation,
            },
            Self::Load(failure) => Self::Load(Arc::clone(failure)),
        }
    }
}

impl<Failure> DirectoryError<Failure> {
    /// Maps a directory cache failure to a mount-facing [`ViewError`].
    #[must_use]
    pub fn into_view_error(self) -> ViewError<Arc<Failure>> {
        match self {
            Self::Purged { .. } => ViewError::Denied,
            Self::Load(failure) => ViewError::Backing(failure),
        }
    }
}

type ResultHandle<Directory, Failure> = Result<Arc<Directory>, DirectoryError<Failure>>;

/// Decoded immutable metadata cache scoped to one source, representation and visibility scope.
///
/// Root views must authorize each lookup before probing this cache, including warm hits.
pub struct DirectoryCache<Key: Copy + Eq + Hash, Directory, Failure> {
    index: Arc<Mutex<DirectoryIndex<Key, Arc<Directory>>>>,
    purge: Arc<PurgeFence<Key>>,
    loads: FlightTable<Key, ResultHandle<Directory, Failure>>,
    jobs: Arc<BlockingJobs>,
}

impl<Key, Directory, Failure> DirectoryCache<Key, Directory, Failure>
where
    Key: Copy + Eq + Hash + Send + Sync + 'static,
    Directory: Send + Sync + 'static,
    Failure: Send + Sync + 'static,
{
    /// Creates a metadata cache with a budget independent of resident blob bytes.
    #[must_use]
    pub fn new(budget: u64) -> Self {
        Self {
            index: Arc::new(Mutex::new(DirectoryIndex::new(budget))),
            purge: PurgeFence::new(),
            loads: FlightTable::new(),
            jobs: Arc::default(),
        }
    }

    /// Returns already interned metadata without decoding or fetching it.
    pub fn get(&self, key: Key) -> Option<Arc<Directory>> {
        self.index.lock().get(key).cloned()
    }

    /// Interns metadata verified by a caller that already obtained it, e.g. a verified tree page.
    pub fn intern(&self, key: Key, entry: Arc<Directory>, bytes: u64) -> Arc<Directory> {
        self.index.lock().intern(key, entry, bytes)
    }

    /// Returns whether a directory is interned without affecting recency.
    #[must_use]
    pub fn contains(&self, key: Key) -> bool {
        self.index.lock().contains(key)
    }

    /// Returns the number of interned directories.
    #[must_use]
    pub fn len(&self) -> usize {
        self.index.lock().len()
    }

    /// Returns whether no directories are interned.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.index.lock().is_empty()
    }

    /// Returns the charged bytes for interned metadata.
    #[must_use]
    pub fn used_bytes(&self) -> u64 {
        self.index.lock().used_bytes()
    }

    /// Returns the byte budget for metadata.
    #[must_use]
    pub fn capacity(&self) -> u64 {
        self.index.lock().capacity()
    }

    /// Returns the current monotonic purge generation of this directory cache.
    #[must_use]
    pub fn purge_generation(&self) -> u64 {
        self.purge.generation()
    }

    /// Evicts an interned directory and fences any matching in-flight resolution against
    /// re-interning or returning stale directory entries.
    ///
    /// Returns the new monotonic purge generation.
    ///
    /// # Errors
    ///
    /// Returns an error if the monotonic purge generation counter is exhausted.
    pub fn purge(&self, key: Key) -> io::Result<u64> {
        let mut index = self.index.lock();
        index.remove(key);
        let generation = match self.purge.advance(key) {
            Ok(generation) => generation,
            Err(error) => {
                self.loads.poison(&key, u64::MAX);
                return Err(error);
            }
        };
        self.loads.poison(&key, generation);
        drop(index);
        Ok(generation)
    }

    /// Coalesces the verified read and decode of a single directory.
    /// The loader supplies the actual owned representation and its memory charge.
    ///
    /// # Errors
    ///
    /// Returns [`DirectoryError::Purged`] if the directory was purged while loading, or
    /// [`DirectoryError::Load`] with the caller-provided failure without caching it.
    pub async fn resolve<Load>(
        &self,
        key: Key,
        load: impl FnOnce() -> Load + Send + 'static,
    ) -> ResultHandle<Directory, Failure>
    where
        Load: Future<Output = Result<(Directory, u64), Failure>> + Send + 'static,
    {
        if let Some(entry) = self.get(key) {
            return Ok(entry);
        }
        let fence = Arc::new(self.purge.enter(key));
        let task_fence = Arc::clone(&fence);
        let index = Arc::clone(&self.index);
        let Some((flight, _)) = self.loads.join_if(
            key,
            &self.jobs,
            WorkScope::default(),
            || fence.purged_generation().is_none(),
            move |_| async move {
                if let Some(generation) = task_fence.purged_generation() {
                    return Err(DirectoryError::Purged { generation });
                }
                if let Some(entry) = index.lock().get(key).cloned() {
                    if let Some(generation) = task_fence.purged_generation() {
                        return Err(DirectoryError::Purged { generation });
                    }
                    return Ok(entry);
                }
                let (entry, bytes) = load()
                    .await
                    .map_err(|err| DirectoryError::Load(Arc::new(err)))?;
                let mut index = index.lock();
                if let Some(generation) = task_fence.purged_generation() {
                    return Err(DirectoryError::Purged { generation });
                }
                Ok(index.intern(key, Arc::new(entry), bytes))
            },
        ) else {
            let generation = fence
                .purged_generation()
                .unwrap_or_else(|| self.purge.generation());
            return Err(DirectoryError::Purged { generation });
        };
        drop(fence);
        let result = flight.result().await;
        if let Some(generation) = flight.poisoned_generation() {
            return Err(DirectoryError::Purged { generation });
        }
        result.as_ref().clone()
    }
}
