//! Fenced persistence of scheduler history and source activity profiles.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

use gang_clock::Timestamp;
use gang_spi::{
    ApplyRecords, ExpiringRecordPort, LearnedChange, LearnedHistory, Lease, MAX_RECORD_BODY_BYTES,
    MAX_RECORD_BODY_BYTES_PER_BATCH, MAX_RECORD_CHANGES, PortError, RecordChange, RecordId,
    RecordKey, RecordKind,
};
use ring::digest::{Context, SHA256, digest};

use crate::records::RecordOrder;

const BODY_LIMIT: usize = MAX_RECORD_BODY_BYTES;
const BATCH_LIMIT: usize = MAX_RECORD_CHANGES;
const BATCH_BYTES: usize = MAX_RECORD_BODY_BYTES_PER_BATCH;
const HEADER: usize = 56;
const MAGIC: &[u8; 4] = b"GH01";

/// What the store still owes the repository for one key.
#[derive(Debug)]
enum Owed {
    /// The record must hold this history, whose body hashes to the fingerprint.
    Put(Arc<LearnedHistory>, [u8; 32]),
    /// The record must not exist.
    Delete,
}

#[derive(Debug, Clone)]
struct Head {
    generation: u64,
    count: u32,
    hash: [u8; 32],
    expires_at: Timestamp,
}

impl Head {
    fn encode(&self, body: &[u8]) -> Result<Vec<u8>, HistoryError> {
        let mut header = Vec::with_capacity(if self.count != 0 {
            HEADER
        } else {
            HEADER + body.len()
        });
        header.extend_from_slice(MAGIC);
        header.extend_from_slice(&self.generation.to_be_bytes());
        header.extend_from_slice(
            &u64::try_from(body.len())
                .map_err(|_| HistoryError::Malformed)?
                .to_be_bytes(),
        );
        header.extend_from_slice(&self.hash);
        header.extend_from_slice(&self.count.to_be_bytes());
        if self.count == 0 {
            header.extend_from_slice(body);
        }
        Ok(header)
    }
}

/// Failure to read or persist learned history.
#[derive(Debug, thiserror::Error)]
pub enum HistoryError {
    /// The repository could not complete an operation.
    #[error("history storage: {0}")]
    Storage(#[from] PortError),
    /// The write was fenced; this does not establish that another leader holds the lease.
    #[error("learned history writes are fenced")]
    Fenced,
    /// A source record is invalid or exceeds the configured encoding bound.
    #[error("invalid or oversized learned history")]
    Malformed,
}

/// Persists the changes of the learned history, and owns every one not yet durable.
///
/// A change is owed from [`Self::merge`] until a flush commits it; a failed or fenced flush
/// keeps it, and a later change to the same key replaces it. Only changed keys are written or
/// deleted: a record this controller never changed stays as the previous leader left it.
#[derive(Debug)]
pub struct LearnedHistoryStore {
    max_record_bytes: NonZeroUsize,
    heads: BTreeMap<RecordKey, Head>,
    cleanup: BTreeSet<RecordKey>,
    order: Arc<RecordOrder>,
    uncertain: bool,
    owed: BTreeMap<RecordKey, Owed>,
    imported_profiles: BTreeMap<RecordKey, ([u8; 32], Timestamp)>,
    canonical_pending: bool,
}

fn hash(bytes: &[u8]) -> [u8; 32] {
    let mut result = [0; 32];
    result.copy_from_slice(digest(&SHA256, bytes).as_ref());
    result
}

fn chunk_key(key: RecordKey, generation: u64, hash: &[u8; 32], index: u32) -> RecordKey {
    let mut context = Context::new(&SHA256);
    context.update(b"gang-learned-history-chunk-v1\0");
    context.update(key.kind.as_str().as_bytes());
    context.update(key.id.as_bytes());
    context.update(&generation.to_be_bytes());
    context.update(hash);
    context.update(&index.to_be_bytes());
    let mut id = [0; 32];
    id.copy_from_slice(context.finish().as_ref());
    RecordKey {
        kind: RecordKind::HistoryChunk,
        id: RecordId::new(id),
    }
}

fn chunks(key: RecordKey, head: &Head) -> impl Iterator<Item = RecordKey> + '_ {
    (0..head.count).map(move |index| chunk_key(key, head.generation, &head.hash, index))
}

impl LearnedHistoryStore {
    /// Creates a store with a bound on each encoded source record.
    ///
    /// Use exactly one store for each newly acquired lease epoch, including all load retries.
    #[must_use]
    pub fn new(max_record_bytes: NonZeroUsize) -> Self {
        Self::with_order(max_record_bytes, Arc::new(RecordOrder::default()))
    }

    pub(crate) fn with_order(max_record_bytes: NonZeroUsize, order: Arc<RecordOrder>) -> Self {
        Self {
            max_record_bytes,
            heads: BTreeMap::new(),
            cleanup: BTreeSet::new(),
            order,
            uncertain: false,
            owed: BTreeMap::new(),
            imported_profiles: BTreeMap::new(),
            canonical_pending: false,
        }
    }

    async fn apply<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lease: &Lease,
        now: Timestamp,
        changes: &[RecordChange<'_>],
    ) -> Result<(), HistoryError> {
        self.uncertain = true;
        match self.order.apply(repository, lease, now, changes).await? {
            ApplyRecords::Applied => {
                self.uncertain = false;
                Ok(())
            }
            ApplyRecords::Fenced => Err(HistoryError::Fenced),
        }
    }

    async fn clean<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lease: &Lease,
        now: Timestamp,
    ) -> Result<(), HistoryError> {
        while !self.cleanup.is_empty() {
            let keys: Vec<_> = self.cleanup.iter().copied().take(BATCH_LIMIT).collect();
            let changes: Vec<_> = keys
                .iter()
                .map(|&key| RecordChange::Delete { key })
                .collect();
            self.apply(repository, lease, now, &changes).await?;
            for key in keys {
                self.cleanup.remove(&key);
            }
        }
        Ok(())
    }

    /// Loads live history and removes malformed heads and orphan chunks under the lease.
    ///
    /// # Errors
    /// Returns a storage error or lease loss if loading or cleanup cannot complete.
    pub async fn load<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lease: &Lease,
        now: Timestamp,
        into: &mut Vec<LearnedHistory>,
    ) -> Result<(), HistoryError> {
        self.reconcile(repository, lease, now, Some(into)).await
    }

    /// Reads complete valid histories without claiming authority or deleting another holder's
    /// staged chunks. Heavy import finishes before a prepared contender requests handover.
    ///
    /// # Errors
    /// Returns a storage or framing error if heads or chunks cannot be read.
    pub async fn prepare<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        now: Timestamp,
        into: &mut Vec<LearnedHistory>,
    ) -> Result<(), HistoryError> {
        self.scan_heads(repository, now, Some(into)).await?;
        self.cleanup.clear();
        self.uncertain = false;
        Ok(())
    }

    /// Remembers the source profiles as imported, so that one still equal to its import is
    /// never written over a head the previous leader replaced since.
    pub fn imported(&mut self, profiles: &[LearnedHistory]) {
        self.imported_profiles.clear();
        self.imported_profiles.extend(
            profiles
                .iter()
                .map(|record| (record.key, (hash(&record.body), record.expires_at))),
        );
        self.canonical_pending = true;
    }

    /// A bounded authority check only; canonical reconciliation is persistence work, not
    /// a destructive reload of the running engine during promotion.
    ///
    /// # Errors
    /// Returns a storage error or [`HistoryError::Fenced`] if the lease is no longer valid.
    pub async fn activate<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lease: &Lease,
        now: Timestamp,
    ) -> Result<(), HistoryError> {
        self.apply(repository, lease, now, &[]).await?;
        self.canonical_pending = true;
        Ok(())
    }

    async fn scan_heads<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        now: Timestamp,
        mut into: Option<&mut Vec<LearnedHistory>>,
    ) -> Result<(), HistoryError> {
        self.heads.clear();
        self.cleanup.clear();
        if let Some(records) = into.as_mut() {
            records.clear();
        }
        self.uncertain = true;
        let mut page = Vec::new();
        let limit = NonZeroUsize::MIN.saturating_add(BATCH_LIMIT - 1);
        for kind in [
            RecordKind::ResourceHistory,
            RecordKind::DurationHistory,
            RecordKind::SourceProfile,
        ] {
            let mut after = None;
            loop {
                let more = repository
                    .records(kind, after, limit, now, &mut page)
                    .await?;
                after = page.last().map(|(id, _)| *id);
                for (id, record) in page.drain(..) {
                    let key = RecordKey { kind, id };
                    if let Some((head, body)) =
                        self.decode_latest(repository, key, record, now).await?
                    {
                        if let Some(records) = into.as_mut() {
                            records.push(LearnedHistory {
                                key,
                                body,
                                expires_at: head.expires_at,
                            });
                        }
                        self.heads.insert(key, head);
                    } else {
                        self.cleanup.insert(key);
                    }
                }
                if !more {
                    break;
                }
                if after.is_none() {
                    return Err(HistoryError::Malformed);
                }
            }
        }
        Ok(())
    }

    async fn reconcile<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lease: &Lease,
        now: Timestamp,
        into: Option<&mut Vec<LearnedHistory>>,
    ) -> Result<(), HistoryError> {
        self.apply(repository, lease, now, &[]).await?;
        self.scan_heads(repository, now, into).await?;
        let referenced: BTreeSet<_> = self
            .heads
            .iter()
            .flat_map(|(&key, head)| chunks(key, head))
            .collect();
        self.clean(repository, lease, now).await?;
        self.uncertain = true;
        let mut page = Vec::new();
        let limit = NonZeroUsize::MIN.saturating_add(BATCH_LIMIT - 1);
        let mut after = None;
        loop {
            let more = repository
                .records(RecordKind::HistoryChunk, after, limit, now, &mut page)
                .await?;
            for (id, _) in &page {
                let key = RecordKey {
                    kind: RecordKind::HistoryChunk,
                    id: *id,
                };
                if !referenced.contains(&key) {
                    self.cleanup.insert(key);
                }
            }
            after = page.last().map(|(id, _)| *id);
            self.clean(repository, lease, now).await?;
            self.uncertain = true;
            if !more {
                break;
            }
            if after.is_none() {
                return Err(HistoryError::Malformed);
            }
        }
        self.uncertain = false;
        Ok(())
    }

    async fn decode_latest<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        key: RecordKey,
        mut record: gang_spi::Record,
        now: Timestamp,
    ) -> Result<Option<(Head, Vec<u8>)>, HistoryError> {
        loop {
            let version = record.version;
            if let Some(decoded) = self.decode(repository, key, record, now).await? {
                return Ok(Some(decoded));
            }
            // A passive reader may race the old writer replacing a head and cleaning its
            // previous chunks. Retry the new incarnation, never mislabel it as malformed.
            match repository.get(&key, now).await? {
                Some(current) if current.version != version => record = current,
                _ => return Ok(None),
            }
        }
    }

    async fn decode<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        key: RecordKey,
        mut record: gang_spi::Record,
        now: Timestamp,
    ) -> Result<Option<(Head, Vec<u8>)>, HistoryError> {
        let bytes = &record.body;
        if bytes.len() < HEADER || bytes.len() > BODY_LIMIT || &bytes[..4] != MAGIC {
            return Ok(None);
        }
        let generation = u64::from_be_bytes(
            bytes[4..12]
                .try_into()
                .map_err(|_| HistoryError::Malformed)?,
        );
        let len_u64 = u64::from_be_bytes(
            bytes[12..20]
                .try_into()
                .map_err(|_| HistoryError::Malformed)?,
        );
        let Ok(len) = usize::try_from(len_u64) else {
            return Ok(None);
        };
        if generation == 0 || len > self.max_record_bytes.get() {
            return Ok(None);
        }
        let mut expected = [0; 32];
        expected.copy_from_slice(&bytes[20..52]);
        let count = u32::from_be_bytes(
            bytes[52..56]
                .try_into()
                .map_err(|_| HistoryError::Malformed)?,
        );
        let expected_count = len / BODY_LIMIT + usize::from(len % BODY_LIMIT != 0);
        let body = if count == 0 {
            if len != bytes.len() - HEADER {
                return Ok(None);
            }
            drop(record.body.drain(..HEADER));
            record.body
        } else {
            if bytes.len() != HEADER
                || usize::try_from(count).ok() != Some(expected_count)
                || len <= BODY_LIMIT - HEADER
            {
                return Ok(None);
            }
            let mut body = Vec::with_capacity(len);
            for index in 0..count {
                let Some(chunk) = repository
                    .get(&chunk_key(key, generation, &expected, index), now)
                    .await?
                else {
                    return Ok(None);
                };
                let expected_len = (len - body.len()).min(BODY_LIMIT);
                if chunk.body.len() != expected_len || chunk.expires_at != record.expires_at {
                    return Ok(None);
                }
                body.extend_from_slice(&chunk.body);
            }
            body
        };
        if hash(&body) != expected {
            return Ok(None);
        }
        Ok(Some((
            Head {
                generation,
                count,
                hash: expected,
                expires_at: record.expires_at,
            },
            body,
        )))
    }

    async fn commit_heads<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lease: &Lease,
        now: Timestamp,
        pending: &mut Vec<(RecordKey, Vec<u8>, Head, Option<Head>)>,
    ) -> Result<(), HistoryError> {
        if pending.is_empty() {
            return Ok(());
        }
        let changes: Vec<_> = pending
            .iter()
            .map(|(key, body, head, _)| RecordChange::Put {
                key: *key,
                body,
                expires_at: head.expires_at,
            })
            .collect();
        self.apply(repository, lease, now, &changes).await?;
        for (key, _, head, old) in pending.drain(..) {
            self.owed.remove(&key);
            for chunk in chunks(key, &head) {
                self.cleanup.remove(&chunk);
            }
            self.heads.insert(key, head);
            if let Some(old) = old {
                self.cleanup.extend(chunks(key, &old));
            }
        }
        self.clean(repository, lease, now).await
    }

    async fn stage_chunks<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lease: &Lease,
        now: Timestamp,
        record: &LearnedHistory,
        head: &Head,
    ) -> Result<(), HistoryError> {
        let parts: Vec<_> = (0..head.count)
            .zip(record.body.chunks(BODY_LIMIT))
            .collect();
        // Six full chunks fit within both the raw-byte and operation limits.
        let per_batch = BATCH_LIMIT.min(BATCH_BYTES / BODY_LIMIT);
        for batch in parts.chunks(per_batch) {
            let changes: Vec<_> = batch
                .iter()
                .map(|(index, body)| RecordChange::Put {
                    key: chunk_key(record.key, head.generation, &head.hash, *index),
                    body,
                    expires_at: head.expires_at,
                })
                .collect();
            self.apply(repository, lease, now, &changes).await?;
            self.cleanup.extend(
                batch
                    .iter()
                    .map(|(index, _)| chunk_key(record.key, head.generation, &head.hash, *index)),
            );
        }
        Ok(())
    }

    async fn reconcile_before_write<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lease: &Lease,
        now: Timestamp,
    ) -> Result<(), HistoryError> {
        if self.uncertain || self.canonical_pending {
            // Decode one record at a time to validate canonical heads; retain only metadata,
            // not another full learned-history dump and never mutate the running engine.
            self.reconcile(repository, lease, now, None).await?;
            self.canonical_pending = false;
        }
        Ok(())
    }

    /// Takes ownership of `changes`, each replacing any change still owed for its key.
    ///
    /// # Errors
    /// Returns `Malformed`, after merging the rest, if a change is not a resource, duration or
    /// source history or its body exceeds the configured bound; that change is dropped.
    pub fn merge(
        &mut self,
        changes: impl IntoIterator<Item = LearnedChange>,
    ) -> Result<(), HistoryError> {
        let mut malformed = false;
        for change in changes {
            let (key, owed) = match change {
                LearnedChange::Put(record) if self.accepts(&record) => {
                    let fingerprint = hash(&record.body);
                    (record.key, Owed::Put(Arc::new(record), fingerprint))
                }
                LearnedChange::Delete(key) if Self::accepts_kind(key.kind) => (key, Owed::Delete),
                LearnedChange::Put(_) | LearnedChange::Delete(_) => {
                    malformed = true;
                    continue;
                }
            };
            self.owed.insert(key, owed);
        }
        if malformed {
            return Err(HistoryError::Malformed);
        }
        Ok(())
    }

    const fn accepts_kind(kind: RecordKind) -> bool {
        matches!(
            kind,
            RecordKind::ResourceHistory | RecordKind::DurationHistory
        )
    }

    fn accepts(&self, record: &LearnedHistory) -> bool {
        Self::accepts_kind(record.key.kind) && record.body.len() <= self.max_record_bytes.get()
    }

    /// Owes the source `profiles` that differ from their import, and forgets none: profiles
    /// are few and have no change feed, so each flush hands over all that are live, and a
    /// profile nobody renews expires with its record.
    ///
    /// # Errors
    /// Returns `Malformed`, after owing the rest, for a record that is not a source profile
    /// or exceeds the configured bound.
    pub fn merge_profiles(
        &mut self,
        profiles: &mut Vec<LearnedHistory>,
    ) -> Result<(), HistoryError> {
        let changed = profiles.drain(..).filter(|record| {
            let unchanged = self.imported_profiles.get(&record.key)
                == Some(&(hash(&record.body), record.expires_at));
            !unchanged
        });
        let mut malformed = false;
        for record in changed {
            if record.key.kind != RecordKind::SourceProfile
                || record.body.len() > self.max_record_bytes.get()
            {
                malformed = true;
                continue;
            }
            let fingerprint = hash(&record.body);
            self.owed
                .insert(record.key, Owed::Put(Arc::new(record), fingerprint));
        }
        if malformed {
            return Err(HistoryError::Malformed);
        }
        Ok(())
    }

    /// Writes every change still owed, acknowledging each committed batch independently.
    /// A change that is not committed stays owed for the next flush.
    ///
    /// # Errors
    /// Returns storage or lease errors.
    pub async fn flush<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lease: &Lease,
        now: Timestamp,
    ) -> Result<(), HistoryError> {
        self.reconcile_before_write(repository, lease, now).await?;
        self.clean(repository, lease, now).await?;
        self.delete_owed(repository, lease, now).await?;
        self.clean(repository, lease, now).await?;
        self.put_owed(repository, lease, now).await
    }

    /// Deletes the records of the keys owed a deletion, and of the keys owed a history that
    /// has already expired.
    async fn delete_owed<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lease: &Lease,
        now: Timestamp,
    ) -> Result<(), HistoryError> {
        let deletions: Vec<RecordKey> = self
            .owed
            .iter()
            .filter(|(_, owed)| match owed {
                Owed::Delete => true,
                Owed::Put(record, _) => record.expires_at <= now,
            })
            .map(|(&key, _)| key)
            .collect();
        let (stored, absent): (Vec<_>, Vec<_>) = deletions
            .into_iter()
            .partition(|key| self.heads.contains_key(key));
        for key in absent {
            self.owed.remove(&key);
        }
        for batch in stored.chunks(BATCH_LIMIT) {
            let changes: Vec<_> = batch
                .iter()
                .map(|&key| RecordChange::Delete { key })
                .collect();
            self.apply(repository, lease, now, &changes).await?;
            for key in batch {
                self.owed.remove(key);
                if let Some(old) = self.heads.remove(key) {
                    self.cleanup.extend(chunks(*key, &old));
                }
            }
        }
        Ok(())
    }

    async fn put_owed<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lease: &Lease,
        now: Timestamp,
    ) -> Result<(), HistoryError> {
        let keys: Vec<RecordKey> = self.owed.keys().copied().collect();
        let mut pending = Vec::new();
        let mut pending_bytes = 0;
        for key in keys {
            let Some(Owed::Put(record, fingerprint)) = self.owed.get(&key) else {
                continue;
            };
            let (record, fingerprint) = (Arc::clone(record), *fingerprint);
            let old = self.heads.get(&key).cloned();
            if old.as_ref().is_some_and(|head| {
                head.hash == fingerprint && head.expires_at == record.expires_at
            }) {
                self.owed.remove(&key);
                continue;
            }
            let generation = match &old {
                Some(head) => head
                    .generation
                    .checked_add(1)
                    .ok_or(HistoryError::Malformed)?,
                None => 1,
            };
            let chunked = record.body.len() > BODY_LIMIT - HEADER;
            let count = if chunked {
                u32::try_from(
                    record.body.len() / BODY_LIMIT
                        + usize::from(record.body.len() % BODY_LIMIT != 0),
                )
                .map_err(|_| HistoryError::Malformed)?
            } else {
                0
            };
            let head = Head {
                generation,
                count,
                hash: fingerprint,
                expires_at: record.expires_at,
            };
            let header = head.encode(&record.body)?;
            if pending.len() == BATCH_LIMIT || pending_bytes + header.len() > BATCH_BYTES {
                self.commit_heads(repository, lease, now, &mut pending)
                    .await?;
                pending_bytes = 0;
            }
            if chunked {
                self.stage_chunks(repository, lease, now, &record, &head)
                    .await?;
            }
            pending_bytes += header.len();
            pending.push((key, header, head, old));
        }
        self.commit_heads(repository, lease, now, &mut pending)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gang_spi::{
        Acquisition, ControllerId, Insert, LeaderLeasePort, Record, RecordBatchSeq, RecordVersion,
        Remove, Replace,
    };
    use gang_testkit::FakeRepository;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Fail one selected apply call while retaining the real in-memory repository semantics.
    struct Failing {
        inner: FakeRepository,
        calls: AtomicUsize,
        /// Records written or deleted by the batches that went through.
        applied: AtomicUsize,
        fail_at: usize,
        after_commit: bool,
        hang: bool,
    }

    impl ExpiringRecordPort for Failing {
        async fn insert(
            &self,
            records: &[(RecordKey, &[u8])],
            version: RecordVersion,
            now: Timestamp,
            expires_at: Timestamp,
        ) -> Result<Insert, PortError> {
            ExpiringRecordPort::insert(&self.inner, records, version, now, expires_at).await
        }
        async fn get(&self, key: &RecordKey, now: Timestamp) -> Result<Option<Record>, PortError> {
            self.inner.get(key, now).await
        }
        async fn replace(
            &self,
            key: &RecordKey,
            version: RecordVersion,
            body: &[u8],
            now: Timestamp,
            expires_at: Timestamp,
        ) -> Result<Replace, PortError> {
            self.inner
                .replace(key, version, body, now, expires_at)
                .await
        }
        async fn remove(
            &self,
            key: &RecordKey,
            version: RecordVersion,
            now: Timestamp,
        ) -> Result<Remove, PortError> {
            self.inner.remove(key, version, now).await
        }
        async fn records(
            &self,
            kind: RecordKind,
            after: Option<RecordId>,
            limit: NonZeroUsize,
            now: Timestamp,
            into: &mut Vec<(RecordId, Record)>,
        ) -> Result<bool, PortError> {
            self.inner.records(kind, after, limit, now, into).await
        }
        async fn apply(
            &self,
            lease: &Lease,
            sequence: RecordBatchSeq,
            version: RecordVersion,
            now: Timestamp,
            changes: &[RecordChange<'_>],
        ) -> Result<ApplyRecords, PortError> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == self.fail_at {
                if self.after_commit {
                    self.inner
                        .apply(lease, sequence, version, now, changes)
                        .await?;
                    if self.hang {
                        std::future::pending::<()>().await;
                    }
                }
                return Err(PortError::unavailable("injected batch failure"));
            }
            self.applied.fetch_add(changes.len(), Ordering::SeqCst);
            self.inner
                .apply(lease, sequence, version, now, changes)
                .await
        }
        async fn purge(&self, now: Timestamp) -> Result<(), PortError> {
            self.inner.purge(now).await
        }
    }

    fn time(ms: u64) -> Timestamp {
        Timestamp::from_unix_millis(ms)
    }
    fn store() -> LearnedHistoryStore {
        LearnedHistoryStore::new(NonZeroUsize::new(2_000_000).unwrap())
    }
    fn puts(records: &[LearnedHistory]) -> Vec<LearnedChange> {
        records.iter().cloned().map(LearnedChange::Put).collect()
    }
    /// Owes `changes`, then writes everything owed.
    async fn flush<R: ExpiringRecordPort>(
        store: &mut LearnedHistoryStore,
        repository: &R,
        lease: &Lease,
        now: Timestamp,
        changes: Vec<LearnedChange>,
    ) -> Result<(), HistoryError> {
        store.merge(changes).unwrap();
        store.flush(repository, lease, now).await
    }
    fn entry(id: u8, size: usize, expiry: Timestamp) -> LearnedHistory {
        LearnedHistory {
            key: RecordKey {
                kind: RecordKind::ResourceHistory,
                id: RecordId::new([id; 32]),
            },
            body: vec![id; size],
            expires_at: expiry,
        }
    }
    async fn lease(repository: &FakeRepository) -> Lease {
        match repository
            .acquire(
                &gang_spi::LeaseCandidate {
                    holder: ControllerId::new("history-test"),
                    priority: gang_spi::CandidatePriority::registered(
                        gang_spi::CandidateGeneration::default(),
                    ),
                },
                time(1),
                time(1),
                time(100_000),
                gang_spi::Takeover::Observe,
            )
            .await
            .unwrap()
        {
            Acquisition::Acquired(lease) => lease,
            Acquisition::Held(_) | Acquisition::Contending(_) | Acquisition::Reserved => {
                panic!("fresh repository must grant lease")
            }
        }
    }

    #[tokio::test]
    async fn large_history_replacement_and_inline_collects_chunks() {
        let repository = FakeRepository::default();
        let lease = lease(&repository).await;
        let mut first = store();
        let mut record = entry(1, 410 * 1024, time(50_000));
        flush(
            &mut first,
            &repository,
            &lease,
            time(10),
            puts(std::slice::from_ref(&record)),
        )
        .await
        .unwrap();
        assert_eq!(repository.stored_records(), 3);
        let mut loaded = Vec::new();
        repository.release(&lease).await.unwrap();
        let lease = self::lease(&repository).await;
        let mut successor = store();
        successor
            .load(&repository, &lease, time(20), &mut loaded)
            .await
            .unwrap();
        assert_eq!(loaded, vec![record.clone()]);
        record.body[0] = 42;
        flush(
            &mut successor,
            &repository,
            &lease,
            time(30),
            puts(std::slice::from_ref(&record)),
        )
        .await
        .unwrap();
        assert_eq!(repository.stored_records(), 3);
        record.body.truncate(10);
        flush(
            &mut successor,
            &repository,
            &lease,
            time(40),
            puts(std::slice::from_ref(&record)),
        )
        .await
        .unwrap();
        assert_eq!(repository.stored_records(), 1);
        successor
            .load(&repository, &lease, time(50), &mut loaded)
            .await
            .unwrap();
        assert_eq!(loaded, vec![record]);
    }

    #[tokio::test]
    async fn inline_heads_share_a_batch() {
        let repository = FakeRepository::default();
        let lease = lease(&repository).await;
        let counting = Failing {
            inner: repository,
            calls: AtomicUsize::new(0),
            applied: AtomicUsize::new(0),
            fail_at: usize::MAX,
            after_commit: false,
            hang: false,
        };
        let records = [entry(1, 10, time(50_000)), entry(2, 10, time(50_000))];
        flush(&mut store(), &counting, &lease, time(10), puts(&records))
            .await
            .unwrap();
        assert_eq!(counting.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_flush_writes_exactly_the_changed_keys() {
        let repository = FakeRepository::default();
        let lease = lease(&repository).await;
        let counting = Failing {
            inner: repository,
            calls: AtomicUsize::new(0),
            applied: AtomicUsize::new(0),
            fail_at: usize::MAX,
            after_commit: false,
            hang: false,
        };
        let mut store = store();
        let records: Vec<_> = (0..200).map(|id| entry(id, 10, time(50_000))).collect();
        flush(&mut store, &counting, &lease, time(10), puts(&records))
            .await
            .unwrap();
        let written = counting.applied.load(Ordering::SeqCst);
        assert_eq!(written, 200);

        let mut edited = records[3].clone();
        edited.body[0] = 99;
        let changes = vec![
            LearnedChange::Put(edited),
            LearnedChange::Delete(records[7].key),
            LearnedChange::Put(entry(250, 10, time(50_000))),
        ];
        flush(&mut store, &counting, &lease, time(20), changes)
            .await
            .unwrap();
        assert_eq!(
            counting.applied.load(Ordering::SeqCst) - written,
            3,
            "one write per changed key, none for the other 197"
        );

        let before = counting.applied.load(Ordering::SeqCst);
        store.flush(&counting, &lease, time(30)).await.unwrap();
        assert_eq!(
            counting.applied.load(Ordering::SeqCst),
            before,
            "nothing is owed after a flush"
        );
    }

    #[tokio::test]
    async fn partial_failure_keeps_uncommitted_changes_owed() {
        let repository = FakeRepository::default();
        let lease = lease(&repository).await;
        let failing = Failing {
            inner: repository.clone(),
            calls: AtomicUsize::new(0),
            applied: AtomicUsize::new(0),
            fail_at: 1,
            after_commit: false,
            hang: false,
        };
        let records: Vec<_> = (0..100).map(|id| entry(id, 10, time(50_000))).collect();
        let mut store = store();
        assert!(matches!(
            flush(&mut store, &failing, &lease, time(10), puts(&records)).await,
            Err(HistoryError::Storage(_))
        ));
        assert_eq!(store.heads.len(), BATCH_LIMIT);
        store.flush(&failing, &lease, time(20)).await.unwrap();
        assert_eq!(failing.calls.load(Ordering::SeqCst), 4);
        let mut loaded = Vec::new();
        store
            .load(&repository, &lease, time(30), &mut loaded)
            .await
            .unwrap();
        assert_eq!(loaded, records);
    }

    #[tokio::test]
    async fn a_newer_change_replaces_one_a_failed_flush_kept() {
        let repository = FakeRepository::default();
        let lease = lease(&repository).await;
        let failing = Failing {
            inner: repository.clone(),
            calls: AtomicUsize::new(0),
            applied: AtomicUsize::new(0),
            fail_at: 0,
            after_commit: false,
            hang: false,
        };
        let mut store = store();
        let first = entry(1, 10, time(50_000));
        let mut newer = first.clone();
        newer.body[0] = 7;
        let doomed = entry(2, 10, time(50_000));
        assert!(matches!(
            flush(
                &mut store,
                &failing,
                &lease,
                time(10),
                vec![
                    LearnedChange::Put(first),
                    LearnedChange::Put(doomed.clone())
                ]
            )
            .await,
            Err(HistoryError::Storage(_))
        ));
        let changes = vec![
            LearnedChange::Put(newer.clone()),
            LearnedChange::Delete(doomed.key),
        ];
        flush(&mut store, &failing, &lease, time(20), changes)
            .await
            .unwrap();
        let mut loaded = Vec::new();
        store
            .load(&repository, &lease, time(30), &mut loaded)
            .await
            .unwrap();
        assert_eq!(loaded, vec![newer], "the later change wins for each key");
    }

    #[tokio::test]
    async fn a_fenced_flush_keeps_its_changes_for_the_next_term_of_the_lease() {
        let repository = FakeRepository::default();
        let lease = lease(&repository).await;
        let mut store = store();
        let record = entry(1, 10, time(50_000));
        repository.release(&lease).await.unwrap();
        assert!(matches!(
            flush(
                &mut store,
                &repository,
                &lease,
                time(10),
                puts(std::slice::from_ref(&record))
            )
            .await,
            Err(HistoryError::Fenced | HistoryError::Storage(_))
        ));
        let lease = self::lease(&repository).await;
        store.flush(&repository, &lease, time(20)).await.unwrap();
        let mut loaded = Vec::new();
        store
            .load(&repository, &lease, time(30), &mut loaded)
            .await
            .unwrap();
        assert_eq!(loaded, vec![record]);
    }

    #[tokio::test]
    async fn deleting_a_key_that_was_never_stored_writes_nothing() {
        let repository = FakeRepository::default();
        let lease = lease(&repository).await;
        let counting = Failing {
            inner: repository,
            calls: AtomicUsize::new(0),
            applied: AtomicUsize::new(0),
            fail_at: usize::MAX,
            after_commit: false,
            hang: false,
        };
        let mut store = store();
        let changes = vec![LearnedChange::Delete(entry(9, 1, time(1)).key)];
        flush(&mut store, &counting, &lease, time(10), changes)
            .await
            .unwrap();
        assert_eq!(counting.applied.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_change_to_an_expired_history_deletes_its_record() {
        let repository = FakeRepository::default();
        let lease = lease(&repository).await;
        let mut store = store();
        let record = entry(1, 10, time(100));
        flush(
            &mut store,
            &repository,
            &lease,
            time(10),
            puts(std::slice::from_ref(&record)),
        )
        .await
        .unwrap();
        assert_eq!(repository.stored_records(), 1);
        flush(&mut store, &repository, &lease, time(100), puts(&[record]))
            .await
            .unwrap();
        assert_eq!(repository.stored_records(), 0);
    }

    #[tokio::test]
    async fn an_invalid_change_is_reported_without_losing_the_others() {
        let repository = FakeRepository::default();
        let lease = lease(&repository).await;
        let mut store = store();
        let valid = entry(1, 10, time(50_000));
        let mut wrong_kind = entry(2, 10, time(50_000));
        wrong_kind.key.kind = RecordKind::LoginAttempt;
        let oversized = entry(3, 2_000_001, time(50_000));
        assert!(matches!(
            store.merge(vec![
                LearnedChange::Put(wrong_kind),
                LearnedChange::Put(valid.clone()),
                LearnedChange::Put(oversized),
            ]),
            Err(HistoryError::Malformed)
        ));
        store.flush(&repository, &lease, time(10)).await.unwrap();
        let mut loaded = Vec::new();
        store
            .load(&repository, &lease, time(20), &mut loaded)
            .await
            .unwrap();
        assert_eq!(loaded, vec![valid]);
    }

    #[tokio::test]
    async fn lost_commit_response_reloads_before_changed_snapshot() {
        let repository = FakeRepository::default();
        let lease = lease(&repository).await;
        let failing = Failing {
            inner: repository.clone(),
            calls: AtomicUsize::new(0),
            applied: AtomicUsize::new(0),
            fail_at: 1,
            after_commit: true,
            hang: false,
        };
        let mut store = store();
        let mut record = entry(5, 410 * 1024, time(50_000));
        assert!(matches!(
            flush(
                &mut store,
                &failing,
                &lease,
                time(10),
                puts(std::slice::from_ref(&record))
            )
            .await,
            Err(HistoryError::Storage(_))
        ));
        record.body[0] = 99;
        flush(
            &mut store,
            &failing,
            &lease,
            time(20),
            puts(std::slice::from_ref(&record)),
        )
        .await
        .unwrap();
        let mut loaded = Vec::new();
        store
            .load(&repository, &lease, time(30), &mut loaded)
            .await
            .unwrap();
        assert_eq!(loaded, vec![record]);
        assert_eq!(repository.stored_records(), 3);
    }

    #[tokio::test]
    async fn lost_commit_response_is_not_rewritten_when_nothing_changed_since() {
        let repository = FakeRepository::default();
        let lease = lease(&repository).await;
        let failing = Failing {
            inner: repository.clone(),
            calls: AtomicUsize::new(0),
            applied: AtomicUsize::new(0),
            fail_at: 0,
            after_commit: true,
            hang: false,
        };
        let mut store = store();
        let record = entry(5, 10, time(50_000));
        assert!(matches!(
            flush(
                &mut store,
                &failing,
                &lease,
                time(10),
                puts(std::slice::from_ref(&record))
            )
            .await,
            Err(HistoryError::Storage(_))
        ));
        let before = failing.applied.load(Ordering::SeqCst);
        store.flush(&failing, &lease, time(20)).await.unwrap();
        assert_eq!(
            failing.applied.load(Ordering::SeqCst),
            before,
            "the canonical head already holds the record"
        );
        let mut loaded = Vec::new();
        store
            .load(&repository, &lease, time(30), &mut loaded)
            .await
            .unwrap();
        assert_eq!(loaded, vec![record]);
    }

    #[tokio::test]
    async fn cancelled_delete_reloads_before_identical_reinsert() {
        let repository = FakeRepository::default();
        let lease = lease(&repository).await;
        let failing = Failing {
            inner: repository.clone(),
            calls: AtomicUsize::new(0),
            applied: AtomicUsize::new(0),
            fail_at: 1,
            after_commit: true,
            hang: true,
        };
        let mut store = store();
        let record = entry(6, 10, time(50_000));
        flush(
            &mut store,
            &failing,
            &lease,
            time(10),
            puts(std::slice::from_ref(&record)),
        )
        .await
        .unwrap();
        store
            .merge(vec![LearnedChange::Delete(record.key)])
            .unwrap();
        {
            let mut future = Box::pin(store.flush(&failing, &lease, time(20)));
            assert!(matches!(
                futures::poll!(&mut future),
                std::task::Poll::Pending
            ));
        }
        flush(
            &mut store,
            &failing,
            &lease,
            time(30),
            puts(std::slice::from_ref(&record)),
        )
        .await
        .unwrap();
        let mut loaded = Vec::new();
        store
            .load(&repository, &lease, time(40), &mut loaded)
            .await
            .unwrap();
        assert_eq!(loaded, vec![record]);
    }

    #[tokio::test]
    async fn expiry_is_original() {
        let repository = FakeRepository::default();
        let lease = lease(&repository).await;
        let mut store = store();
        let record = entry(3, 410 * 1024, time(100));
        flush(&mut store, &repository, &lease, time(10), puts(&[record]))
            .await
            .unwrap();
        let mut loaded = Vec::new();
        store
            .load(&repository, &lease, time(100), &mut loaded)
            .await
            .unwrap();
        assert!(loaded.is_empty());
    }

    #[tokio::test]
    async fn missing_chunk_discards_head_and_collects_remaining_chunks() {
        let repository = FakeRepository::default();
        let lease = lease(&repository).await;
        let mut store = store();
        let record = entry(4, 410 * 1024, time(50_000));
        flush(
            &mut store,
            &repository,
            &lease,
            time(10),
            puts(std::slice::from_ref(&record)),
        )
        .await
        .unwrap();
        store
            .apply(
                &repository,
                &lease,
                time(20),
                &[RecordChange::Delete {
                    key: chunk_key(record.key, 1, &hash(&record.body), 0),
                }],
            )
            .await
            .unwrap();
        let mut loaded = Vec::new();
        store
            .load(&repository, &lease, time(30), &mut loaded)
            .await
            .unwrap();
        assert!(loaded.is_empty());
        assert_eq!(repository.stored_records(), 0);
    }

    #[tokio::test]
    async fn a_takeover_writes_only_its_own_changes_over_the_previous_leaders_records() {
        let repository = FakeRepository::default();
        let old_lease = lease(&repository).await;
        let mut old = store();
        let mut old_records = vec![
            entry(1, 410 * 1024, time(50_000)),
            entry(2, 32, time(50_000)),
        ];
        flush(
            &mut old,
            &repository,
            &old_lease,
            time(10),
            puts(&old_records),
        )
        .await
        .unwrap();
        let mut candidate = store();
        let mut imported = Vec::new();
        candidate
            .prepare(&repository, time(20), &mut imported)
            .await
            .unwrap();
        assert_eq!(imported, old_records);
        candidate.imported(&[]);
        // The previous leader keeps learning until it yields.
        old_records[0].body[0] = 42;
        let removed = old_records.pop().unwrap();
        old_records.push(entry(3, 410 * 1024, time(50_000)));
        let late = vec![
            LearnedChange::Put(old_records[0].clone()),
            LearnedChange::Delete(removed.key),
            LearnedChange::Put(old_records[1].clone()),
        ];
        flush(&mut old, &repository, &old_lease, time(30), late)
            .await
            .unwrap();
        repository.release(&old_lease).await.unwrap();
        let lease = self::lease(&repository).await;
        candidate
            .activate(&repository, &lease, time(40))
            .await
            .unwrap();
        // Nothing changed here, so the first flush leaves every record as the old leader left it.
        candidate
            .flush(&repository, &lease, time(50))
            .await
            .unwrap();
        let mut observer = store();
        let mut canonical = Vec::new();
        observer
            .prepare(&repository, time(60), &mut canonical)
            .await
            .unwrap();
        assert_eq!(
            canonical, old_records,
            "late updates and new keys win; deleted keys stay deleted"
        );
        // Actual new learning replaces its key but cannot delete keys it never held.
        let mut learned = old_records[0].clone();
        learned.body[0] = 91;
        learned.expires_at = time(60_000);
        flush(
            &mut candidate,
            &repository,
            &lease,
            time(70),
            vec![LearnedChange::Put(learned.clone())],
        )
        .await
        .unwrap();
        observer
            .prepare(&repository, time(80), &mut canonical)
            .await
            .unwrap();
        assert_eq!(canonical.len(), 2);
        assert_eq!(&canonical[0], &learned);
        assert_eq!(&canonical[1], &old_records[1]);
        flush(
            &mut candidate,
            &repository,
            &lease,
            time(90),
            vec![LearnedChange::Delete(learned.key)],
        )
        .await
        .unwrap();
        observer
            .prepare(&repository, time(100), &mut canonical)
            .await
            .unwrap();
        assert_eq!(canonical.as_slice(), std::slice::from_ref(&old_records[1]));
    }

    #[tokio::test]
    async fn rollback_skipping_unreadable_head_preserves_it_across_activate_and_flush() {
        let repository = FakeRepository::default();
        let v6_lease = lease(&repository).await;
        let v6_record = entry(1, 64, time(50_000));
        flush(
            &mut store(),
            &repository,
            &v6_lease,
            time(10),
            puts(std::slice::from_ref(&v6_record)),
        )
        .await
        .unwrap();
        repository.release(&v6_lease).await.unwrap();

        // Rollback controller prepares, skips the unreadable v6 record on restore, activates
        // leadership, and learns an unrelated target: the v6 head stays.
        let mut rollback = store();
        let mut prepared = Vec::new();
        rollback
            .prepare(&repository, time(20), &mut prepared)
            .await
            .unwrap();
        assert_eq!(prepared.as_slice(), std::slice::from_ref(&v6_record));
        rollback.imported(&[]);
        let rb_lease = lease(&repository).await;
        rollback
            .activate(&repository, &rb_lease, time(30))
            .await
            .unwrap();
        let other = entry(2, 64, time(50_000));
        flush(
            &mut rollback,
            &repository,
            &rb_lease,
            time(40),
            puts(std::slice::from_ref(&other)),
        )
        .await
        .unwrap();

        let mut after = Vec::new();
        store()
            .prepare(&repository, time(50), &mut after)
            .await
            .unwrap();
        assert_eq!(after, vec![v6_record, other]);
    }

    fn profile(id: u8, body: u8) -> LearnedHistory {
        LearnedHistory {
            key: RecordKey {
                kind: RecordKind::SourceProfile,
                id: RecordId::new([id; 32]),
            },
            body: vec![body; 16],
            expires_at: time(50_000),
        }
    }

    #[tokio::test]
    async fn source_profiles_are_written_only_once_they_differ_from_their_import() {
        let repository = FakeRepository::default();
        let old_lease = lease(&repository).await;
        let mut old = store();
        old.merge_profiles(&mut vec![profile(1, 1), profile(2, 1)])
            .unwrap();
        old.flush(&repository, &old_lease, time(10)).await.unwrap();
        let mut candidate = store();
        let mut imported = Vec::new();
        candidate
            .prepare(&repository, time(20), &mut imported)
            .await
            .unwrap();
        candidate.imported(&imported);
        // The previous leader replaces profile 2 before handing over.
        old.merge_profiles(&mut vec![profile(1, 1), profile(2, 9)])
            .unwrap();
        old.flush(&repository, &old_lease, time(30)).await.unwrap();
        repository.release(&old_lease).await.unwrap();
        let lease = self::lease(&repository).await;
        candidate
            .activate(&repository, &lease, time(40))
            .await
            .unwrap();
        // Profile 1 is as imported, 2 is as imported too (the stale one), 3 is new.
        candidate
            .merge_profiles(&mut vec![profile(1, 1), profile(2, 1), profile(3, 5)])
            .unwrap();
        candidate
            .flush(&repository, &lease, time(50))
            .await
            .unwrap();
        let mut canonical = Vec::new();
        store()
            .prepare(&repository, time(60), &mut canonical)
            .await
            .unwrap();
        assert_eq!(
            canonical,
            vec![profile(1, 1), profile(2, 9), profile(3, 5)],
            "an unchanged import never overwrites the previous leader's newer profile"
        );
    }
}
