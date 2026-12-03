use std::future::Future;
use std::hash::Hash;
use std::sync::Arc;

use parking_lot::Mutex;
use vfs_view::DirectoryIndex;

use crate::flight::FlightTable;
use crate::jobs::{BlockingJobs, WorkScope};

type ResultHandle<Directory, Failure> = Result<Arc<Directory>, Arc<Failure>>;

/// Decoded immutable metadata cache scoped to one source, representation and visibility scope.
///
/// Root views must authorize each lookup before probing this cache, including warm hits.
pub struct DirectoryCache<Key: Copy + Eq + Hash, Directory, Failure> {
    index: Arc<Mutex<DirectoryIndex<Key, Arc<Directory>>>>,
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

    /// Coalesces the verified read and decode of a single directory.
    /// The loader supplies the actual owned representation and its memory charge.
    ///
    /// # Errors
    ///
    /// Returns the caller-provided backing or decoding failure without caching it.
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
        let index = Arc::clone(&self.index);
        let (flight, _) =
            self.loads
                .join(key, &self.jobs, WorkScope::default(), move |_| async move {
                    if let Some(entry) = index.lock().get(key).cloned() {
                        return Ok(entry);
                    }
                    let (entry, bytes) = load().await.map_err(Arc::new)?;
                    Ok(index.lock().intern(key, Arc::new(entry), bytes))
                });
        flight.result().await.as_ref().clone()
    }
}
