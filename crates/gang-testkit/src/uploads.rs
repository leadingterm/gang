//! Shared in-memory implementation and contract checks for upload staging.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use bytes::Bytes;
use futures::stream;
use gang_clock::{Clock, SystemClock, Timestamp};
use gang_spi::{BlobStream, PortError, UPLOAD_SESSION_TTL, UploadAppend, UploadSessionStore};
use gang_types::Digest;
use parking_lot::Mutex;

const READ_CHUNK_BYTES: usize = 64 * 1024;

#[derive(Debug)]
struct Prefix {
    chunks: Arc<Mutex<Vec<Bytes>>>,
    size: u64,
    created: Timestamp,
}

/// In-memory upload staging whose clones share atomic append and expiry state.
#[derive(Clone)]
pub struct MemoryUploadSessionStore {
    clock: Arc<dyn Clock>,
    prefixes: Arc<Mutex<HashMap<Digest, Prefix>>>,
}

impl std::fmt::Debug for MemoryUploadSessionStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MemoryUploadSessionStore")
            .field("sessions", &self.prefixes.lock().len())
            .finish_non_exhaustive()
    }
}

impl Default for MemoryUploadSessionStore {
    fn default() -> Self {
        Self::new(Arc::new(SystemClock::new()))
    }
}

impl MemoryUploadSessionStore {
    /// Creates staging with the supplied clock for deterministic expiry.
    #[must_use]
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            prefixes: Arc::default(),
        }
    }
}

impl UploadSessionStore for MemoryUploadSessionStore {
    async fn load(
        &self,
        session: Digest,
        max_chunk: NonZeroUsize,
    ) -> Result<Option<BlobStream>, PortError> {
        let mut prefixes = self.prefixes.lock();
        let Some(prefix) = prefixes.get(&session) else {
            return Ok(None);
        };
        if self.clock.wall().saturating_duration_since(prefix.created) >= UPLOAD_SESSION_TTL {
            prefixes.remove(&session);
            return Ok(None);
        }
        let chunks = Arc::clone(&prefix.chunks);
        let count = chunks.lock().len();
        let size = prefix.size;
        let limit = READ_CHUNK_BYTES.min(max_chunk.get());
        Ok(Some(BlobStream {
            size,
            chunks: Box::pin(stream::unfold(
                (chunks, 0_usize, 0_usize),
                move |(chunks, index, offset)| async move {
                    if index == count {
                        return None;
                    }
                    let bytes = chunks.lock().get(index).cloned()?;
                    let end = offset.saturating_add(limit).min(bytes.len());
                    let frame = if end - offset < bytes.len() {
                        Bytes::copy_from_slice(&bytes[offset..end])
                    } else {
                        bytes.clone()
                    };
                    let (index, offset) = if end == bytes.len() {
                        (index + 1, 0)
                    } else {
                        (index, end)
                    };
                    Some((Ok(frame), (chunks, index, offset)))
                },
            )),
        }))
    }

    async fn append(
        &self,
        session: Digest,
        offset: u64,
        bytes: Bytes,
    ) -> Result<UploadAppend, PortError> {
        let mut prefixes = self.prefixes.lock();
        let now = self.clock.wall();
        if prefixes.get(&session).is_some_and(|prefix| {
            now.saturating_duration_since(prefix.created) >= UPLOAD_SESSION_TTL
        }) {
            prefixes.remove(&session);
        }
        if !prefixes.contains_key(&session) && offset != 0 {
            return Ok(UploadAppend::Conflict);
        }
        let prefix = prefixes.entry(session).or_insert_with(|| Prefix {
            chunks: Arc::default(),
            size: 0,
            created: now,
        });
        if prefix.size != offset {
            return Ok(UploadAppend::Conflict);
        }
        prefix.size = prefix
            .size
            .checked_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX))
            .ok_or_else(|| PortError::refused(gang_spi::Rejection::ResourceExhausted))?;
        if !bytes.is_empty() {
            prefix.chunks.lock().push(bytes);
        }
        Ok(UploadAppend::Appended)
    }

    async fn remove_if_unchanged(&self, session: Digest, offset: u64) -> Result<(), PortError> {
        let mut prefixes = self.prefixes.lock();
        if prefixes
            .get(&session)
            .is_some_and(|prefix| prefix.size == offset)
        {
            prefixes.remove(&session);
        }
        Ok(())
    }

    async fn remove(&self, session: Digest) -> Result<(), PortError> {
        self.prefixes.lock().remove(&session);
        Ok(())
    }
}

/// Exercises atomic offsets, immutable prefix snapshots and cleanup against a real backend.
///
/// # Panics
/// Panics when the backend violates the upload-session contract.
///
/// # Errors
/// Returns the backend error or reports a missing prefix.
pub async fn upload_session_contract<S: UploadSessionStore>(store: &S) -> crate::TestResult {
    let key = Digest::from_bytes(b"upload-session-contract");
    assert!(
        store
            .load(key, NonZeroUsize::MIN.saturating_add(READ_CHUNK_BYTES - 1))
            .await?
            .is_none()
    );
    assert_eq!(
        store.append(key, 9, Bytes::from_static(b"bad")).await?,
        UploadAppend::Conflict
    );
    assert!(
        store
            .load(key, NonZeroUsize::MIN.saturating_add(READ_CHUNK_BYTES - 1))
            .await?
            .is_none()
    );
    assert_eq!(
        store.append(key, 0, Bytes::new()).await?,
        UploadAppend::Appended
    );
    assert_eq!(
        store
            .load(key, NonZeroUsize::MIN.saturating_add(READ_CHUNK_BYTES - 1))
            .await?
            .ok_or("empty session missing")?
            .size,
        0
    );
    assert_eq!(
        store.append(key, 0, Bytes::from_static(b"abc")).await?,
        UploadAppend::Appended
    );
    let snapshot = store
        .load(key, NonZeroUsize::MIN.saturating_add(READ_CHUNK_BYTES - 1))
        .await?
        .ok_or("prefix missing")?;
    let (first, second) = tokio::join!(
        Box::pin(store.append(key, 3, Bytes::from_static(b"def"))),
        Box::pin(store.append(key, 3, Bytes::from_static(b"def"))),
    );
    assert!(matches!(
        (first?, second?),
        (UploadAppend::Appended, UploadAppend::Conflict)
            | (UploadAppend::Conflict, UploadAppend::Appended)
    ));
    assert_eq!(snapshot.collect().await?, b"abc".as_slice());
    let current = store
        .load(key, NonZeroUsize::MIN.saturating_add(READ_CHUNK_BYTES - 1))
        .await?
        .ok_or("updated prefix missing")?;
    assert_eq!(current.size, 6);
    assert_eq!(current.collect().await?, b"abcdef".as_slice());
    store.remove_if_unchanged(key, 3).await?;
    assert_eq!(
        store
            .load(key, NonZeroUsize::MIN.saturating_add(READ_CHUNK_BYTES - 1))
            .await?
            .ok_or("stale cleanup removed progress")?
            .size,
        6
    );
    store.remove_if_unchanged(key, 6).await?;
    assert!(
        store
            .load(key, NonZeroUsize::MIN.saturating_add(READ_CHUNK_BYTES - 1))
            .await?
            .is_none()
    );
    store.remove(key).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use gang_clock::TestClock;

    #[tokio::test]
    async fn memory_upload_reads_bounded_frames_from_large_staged_chunks() -> crate::TestResult {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let store = MemoryUploadSessionStore::default();
            let payload = Bytes::from(vec![23; READ_CHUNK_BYTES * 2 + 1]);
            let key = Digest::from_bytes(&payload);
            store.append(key, 0, payload.clone()).await?;
            for limit in [1, 32, READ_CHUNK_BYTES] {
                let bound = NonZeroUsize::new(limit).ok_or("zero bound")?;
                let mut loaded = store.load(key, bound).await?.ok_or("prefix missing")?;
                let mut actual = Vec::new();
                let mut count = 0;
                use futures::StreamExt as _;
                while let Some(chunk) = loaded.chunks.next().await {
                    let chunk = chunk?;
                    assert!(chunk.len() <= limit, "read exceeds requested bound");
                    actual.extend_from_slice(&chunk);
                    count += 1;
                }
                assert_eq!(count, payload.len().div_ceil(limit));
                assert_eq!(actual.as_slice(), payload.as_ref());
            }
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn memory_upload_contract_and_expiry() -> crate::TestResult {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let clock = Arc::new(TestClock::new(Timestamp::UNIX_EPOCH));
            let store = MemoryUploadSessionStore::new(clock.clone());
            upload_session_contract(&store).await?;
            let key = Digest::from_bytes(b"expired");
            store.append(key, 0, Bytes::from_static(b"prefix")).await?;
            clock.advance(UPLOAD_SESSION_TTL / 2);
            store.append(key, 6, Bytes::from_static(b"tail")).await?;
            clock.advance(UPLOAD_SESSION_TTL / 2);
            assert!(
                store
                    .load(key, NonZeroUsize::MIN.saturating_add(READ_CHUNK_BYTES - 1))
                    .await?
                    .is_none()
            );
            assert_eq!(
                store.append(key, 6, Bytes::from_static(b"tail")).await?,
                UploadAppend::Conflict
            );
            Ok(())
        })
        .await?
    }
}
