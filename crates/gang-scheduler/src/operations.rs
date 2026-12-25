//! Slab-indexed operation state, deduplication with priority promotion, watchers, and timeouts.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::time::Duration;

use gang_clock::{Tick, Timestamp};
use gang_types::{
    ActionEnvironment, ActionResources, BuildId, Bytes, CpuWeight, Digest, FleetSet, Mnemonic,
    OperationName, SourceId, TargetLabel,
};

use crate::qos;
use crate::queue::OperationQueue;
use crate::sketch::OperationPeaks;

/// Monotonic and wall-clock reading passed explicitly into deterministic scheduler methods.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Now {
    /// Monotonic tick used for deadlines, timeouts, and elapsed intervals.
    pub tick: Tick,
    /// Wall-clock timestamp used for persistence, snapshots, and projections.
    pub wall: Timestamp,
}

/// Compact generation-checked `u32` slab reused by operations and workers.
#[derive(Debug, Clone)]
pub(crate) struct Slab<T> {
    slots: Vec<Slot<T>>,
    free_head: Option<u32>,
    len: usize,
}

#[derive(Debug, Clone)]
enum Slot<T> {
    Occupied {
        generation: u32,
        value: T,
    },
    Free {
        generation: u32,
        next_free: Option<u32>,
    },
}

impl<T> Default for Slab<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Slab<T> {
    /// Creates an empty slab.
    #[must_use]
    pub(crate) const fn new() -> Self {
        Self {
            slots: Vec::new(),
            free_head: None,
            len: 0,
        }
    }

    /// Returns the number of live entries in the slab.
    #[must_use]
    pub(crate) const fn len(&self) -> usize {
        self.len
    }

    /// Returns `true` when the slab holds no live entries.
    #[must_use]
    pub(crate) const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Inserts `value` and returns its `(index, generation)` handle, or `None` if `u32` capacity
    /// is exhausted.
    pub(crate) fn insert(&mut self, value: T) -> Option<(u32, u32)> {
        if let Some(index) = self.free_head {
            let slot_index = usize::try_from(index).ok()?;
            let slot = self.slots.get_mut(slot_index)?;
            let (generation, next_free) = match slot {
                Slot::Free {
                    generation,
                    next_free,
                } => (*generation, *next_free),
                Slot::Occupied { .. } => return None,
            };
            *slot = Slot::Occupied { generation, value };
            self.free_head = next_free;
            self.len += 1;
            return Some((index, generation));
        }

        let index = u32::try_from(self.slots.len()).ok()?;
        let generation = 1;
        self.slots.push(Slot::Occupied { generation, value });
        self.len += 1;
        Some((index, generation))
    }

    /// Borrows a live entry matching `(index, generation)`.
    #[must_use]
    pub(crate) fn get(&self, index: u32, generation: u32) -> Option<&T> {
        let slot_index = usize::try_from(index).ok()?;
        match self.slots.get(slot_index)? {
            Slot::Occupied {
                generation: slot_gen,
                value,
            } if *slot_gen == generation => Some(value),
            _ => None,
        }
    }

    /// Mutably borrows a live entry matching `(index, generation)`.
    pub(crate) fn get_mut(&mut self, index: u32, generation: u32) -> Option<&mut T> {
        let slot_index = usize::try_from(index).ok()?;
        match self.slots.get_mut(slot_index)? {
            Slot::Occupied {
                generation: slot_gen,
                value,
            } if *slot_gen == generation => Some(value),
            _ => None,
        }
    }

    /// Removes a live entry matching `(index, generation)`, bumping the slot's generation.
    pub(crate) fn remove(&mut self, index: u32, generation: u32) -> Option<T> {
        let slot_index = usize::try_from(index).ok()?;
        let slot = self.slots.get_mut(slot_index)?;
        let matches = matches!(
            slot,
            Slot::Occupied {
                generation: slot_gen,
                ..
            } if *slot_gen == generation
        );
        if !matches {
            return None;
        }
        let next_gen = generation.wrapping_add(1).max(1);
        let previous = std::mem::replace(
            slot,
            Slot::Free {
                generation: next_gen,
                next_free: self.free_head,
            },
        );
        self.free_head = Some(index);
        self.len -= 1;
        match previous {
            Slot::Occupied { value, .. } => Some(value),
            Slot::Free { .. } => None,
        }
    }

    /// Iterates over all live `(index, generation, &value)` entries.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (u32, u32, &T)> {
        self.slots
            .iter()
            .enumerate()
            .filter_map(|(idx, slot)| match slot {
                Slot::Occupied { generation, value } => {
                    let index = u32::try_from(idx).ok()?;
                    Some((index, *generation, value))
                }
                Slot::Free { .. } => None,
            })
    }
}

/// Generation-checked `u32` handle for an [`Operation`] stored in [`Operations`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OperationKey {
    index: u32,
    generation: u32,
}

impl OperationKey {
    /// Constructs a key from raw `(index, generation)` parts.
    #[must_use]
    pub(crate) const fn from_raw(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }

    /// Returns the slab slot index.
    #[must_use]
    pub const fn index(self) -> u32 {
        self.index
    }

    /// Returns the slot generation counter.
    #[must_use]
    pub const fn generation(self) -> u32 {
        self.generation
    }
}

/// Lifecycle stage of an [`Operation`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OperationStage {
    /// Waiting in the priority queue for an eligible worker.
    Queued,
    /// Dispatched to a worker (offered or actively executing).
    Running,
    /// Reached a terminal execution/cache outcome.
    Completed,
    /// Cancelled explicitly or dropped after client-less timeout.
    Cancelled,
}

impl OperationStage {
    /// Returns `true` when the operation has reached a terminal stage.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled)
    }
}

/// Deduplication key for non-`skip_cache_lookup` operations.
///
/// Operations with `skip_cache_lookup = true` are never inserted into or matched against the
/// deduplication table.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DedupKey {
    /// Digest of the `REAPI` `Action`.
    pub action_digest: Digest,
    /// Canonicalized platform key distinguishing incompatible execution environments.
    pub platform_key: String,
}

impl DedupKey {
    /// Constructs a deduplication key from an action digest and canonical platform key.
    #[must_use]
    pub fn new(action_digest: Digest, platform_key: impl Into<String>) -> Self {
        Self {
            action_digest,
            platform_key: platform_key.into(),
        }
    }
}

/// Builds a canonical, collision-free platform key from borrowed `(key, value)` property pairs.
///
/// Pairs are sorted lexicographically and length-prefixed so arbitrary keys and values never
/// collide across delimiter boundaries.
#[must_use]
pub fn canonical_platform_key<'a>(
    properties: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> String {
    let mut pairs: Vec<(&'a str, &'a str)> = properties.into_iter().collect();
    pairs.sort_unstable();
    let mut encoded = String::new();
    for (key, value) in pairs {
        let _ = write!(encoded, "{}:{key}={}:{value};", key.len(), value.len());
    }
    encoded
}

/// Retry and escalation step counters owned by an [`Operation`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetryCounts {
    /// Generic non-resource execution retries consumed (`max_job_retries`).
    pub generic: u32,
    /// Worker-loss / ack-timeout retries consumed (`max_worker_loss_retries`).
    pub worker_loss: u32,
    /// Memory escalation steps consumed.
    pub memory_steps: u32,
    /// Disk escalation steps consumed.
    pub disk_steps: u32,
}

/// Parameters required to admit a new [`Operation`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewOperation {
    /// Unique `REAPI` operation resource name.
    pub name: OperationName,
    /// Digest of the `REAPI` `Action`.
    pub action_digest: Digest,
    /// Canonical platform key for deduplication.
    pub platform_key: String,
    /// Whether `ActionCache` lookup was skipped (`true` disables deduplication).
    pub skip_cache_lookup: bool,
    /// Whether the worker must skip writing the `ActionResult` to `ActionCache`.
    pub do_not_cache: bool,
    /// Authenticated first-creator source, if present.
    pub source: Option<SourceId>,
    /// First submitter's build identifier, if present.
    pub build: Option<BuildId>,
    /// Bazel target label from request metadata, if present.
    pub target: Option<TargetLabel>,
    /// Bazel mnemonic from request metadata, if present.
    pub mnemonic: Option<Mnemonic>,
    /// Candidate fleet indices in preference order.
    pub candidates: FleetSet,
    /// The worker rootfs identity the request pins.
    pub environment: ActionEnvironment,
    /// Initial `ExecutionPolicy.priority`.
    pub priority: i32,
    /// Whether the client supplied an explicit CPU floor.
    pub has_explicit_cpu_floor: bool,
    /// Fitted resource reservation for this operation.
    pub reservation: ActionResources,
    /// The CPU an attempt is expected to use, in millicores; see
    /// [`FittedPlan::expected_cpu_millicores`](crate::FittedPlan::expected_cpu_millicores).
    pub expected_cpu_millicores: u64,
    /// Pre-fit learned resource reservation, if different from `reservation`.
    pub learned_reservation: Option<ActionResources>,
    /// Initial active watcher count (normally `1` for `Execute`).
    pub initial_watchers: u32,
}

/// The client streams attached to one operation, each of them a watcher.
///
/// A stream that carries a build identity is counted under its build; a stream without one
/// (`GetOperation`, an unattributed caller) is counted as anonymous. The total is derived from
/// the two, so the count and the set of builds cannot disagree. The builds are bounded by the
/// live streams, which `server.http2.max_connections` and `server.http2.max_concurrent_streams`
/// bound; an operation nobody attributes holds no allocation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Watchers {
    anonymous: u32,
    /// The attached builds with their stream counts, sorted by build, none zero.
    builds: Vec<(BuildId, u32)>,
}

impl Watchers {
    /// `count` streams of `build`, or anonymous ones when `build` is `None`.
    fn new(count: u32, build: Option<BuildId>) -> Self {
        let mut watchers = Self::default();
        watchers.attach(build, count);
        watchers
    }

    /// The number of attached streams.
    #[must_use]
    pub fn count(&self) -> u32 {
        self.builds
            .iter()
            .fold(self.anonymous, |total, (_, streams)| {
                total.saturating_add(*streams)
            })
    }

    /// The distinct builds with an attached stream, in build order.
    pub fn builds(&self) -> impl ExactSizeIterator<Item = BuildId> + '_ {
        self.builds.iter().map(|(build, _)| *build)
    }

    fn attach(&mut self, build: Option<BuildId>, count: u32) {
        if count == 0 {
            return;
        }
        let Some(build) = build else {
            self.anonymous = self.anonymous.saturating_add(count);
            return;
        };
        match self.builds.binary_search_by_key(&build, |(held, _)| *held) {
            Ok(index) => {
                let streams = &mut self.builds[index].1;
                *streams = streams.saturating_add(count);
            }
            Err(index) => self.builds.insert(index, (build, count)),
        }
    }

    /// Whether no stream is attached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.anonymous == 0 && self.builds.is_empty()
    }

    /// Detaches one stream of `build`, or an anonymous one when `build` is `None`. A build with no
    /// stream attached detaches nothing.
    fn detach(&mut self, build: Option<BuildId>) {
        let Some(build) = build else {
            self.anonymous = self.anonymous.saturating_sub(1);
            return;
        };
        let Ok(index) = self.builds.binary_search_by_key(&build, |(held, _)| *held) else {
            return;
        };
        self.builds[index].1 -= 1;
        if self.builds[index].1 == 0 {
            self.builds.remove(index);
        }
    }
}

/// An admitted operation tracked by the scheduler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Operation {
    /// Unique `REAPI` operation resource name.
    pub name: OperationName,
    /// Digest of the `REAPI` `Action`.
    pub action_digest: Digest,
    /// Canonical platform key used for deduplication.
    pub platform_key: String,
    /// Whether `ActionCache` lookup was skipped.
    pub skip_cache_lookup: bool,
    /// Whether writing the `ActionResult` to `ActionCache` is disabled.
    pub do_not_cache: bool,
    /// First creator's source identifier.
    pub source: Option<SourceId>,
    /// First creator's build identifier.
    pub build: Option<BuildId>,
    /// First creator's target label.
    pub target: Option<TargetLabel>,
    /// First creator's action mnemonic.
    pub mnemonic: Option<Mnemonic>,
    /// Candidate fleets in preference order.
    pub candidates: FleetSet,
    /// The worker rootfs identity the request pins; only workers reporting exactly it may run
    /// the action.
    pub environment: ActionEnvironment,
    /// Current effective priority (never lowered by deduplication).
    pub priority: i32,
    /// Whether the client supplied an explicit CPU floor.
    pub has_explicit_cpu_floor: bool,
    /// Current `cgroup` v2 `cpu.weight` derived from `priority`.
    pub cpu_weight: CpuWeight,
    /// Monotonic admission sequence number, preserved across promotions and requeues.
    pub seq: u64,
    /// Current resource reservation.
    pub reservation: ActionResources,
    /// The CPU an attempt is expected to use, in millicores.
    pub expected_cpu_millicores: u64,
    /// Initial learned reservation snapshot prior to fitting.
    pub learned_reservation: Option<ActionResources>,
    /// When none of the candidate fleets first stopped serving this queued operation's rootfs.
    pub(crate) unserved_since: Option<Tick>,
    /// Current lifecycle stage.
    pub stage: OperationStage,
    /// The active client streams watching this operation.
    pub watchers: Watchers,
    /// Monotonic tick when `watchers` dropped to zero while non-terminal.
    pub client_less_since: Option<Tick>,
    /// Instant the operation was first admitted; ages priority and the backfill head wait.
    pub queued_since: Now,
    /// Instant of the latest queue entry: admission, then every requeue. Measures queue wait.
    pub queued_at: Now,
    /// The reason class last reported for the wait that began at [`queued_at`](Self::queued_at).
    pub(crate) reported_reason: Option<usize>,
    /// Consumed retry and escalation step counters.
    pub retry_counts: RetryCounts,
    /// Memory the operation's last memory escalation step reserved; zero until one does. A
    /// refit never fits the operation below its own escalation.
    pub escalated_memory: Bytes,
    /// Disk the operation's last disk escalation step reserved; zero until one does.
    pub escalated_disk: Bytes,
    /// The memory and disk samples this operation's attempts contributed to its history key.
    pub(crate) history_peaks: OperationPeaks,
    /// Speculative backfills interrupted before this operation completed.
    pub(crate) backfill_preemptions: u32,
    pub(crate) pending_block: Option<crate::pending::PendingBlock>,
}

/// Outcome of admitting an operation through [`Operations::admit`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmitOutcome {
    /// A brand-new operation was inserted and enqueued.
    Inserted {
        /// Key of the newly inserted operation.
        key: OperationKey,
        /// Assigned monotonic sequence number.
        seq: u64,
        /// Assigned `cgroup` v2 CPU weight.
        cpu_weight: CpuWeight,
    },
    /// The request deduplicated onto an active operation.
    Deduplicated {
        /// Key of the existing active operation.
        key: OperationKey,
        /// The name the joining request asked for.
        joiner: OperationName,
        /// `true` when incoming priority strictly exceeded the existing operation's priority.
        promoted: bool,
        /// Resulting priority after any promotion.
        priority: i32,
        /// Resulting `cpu.weight` after any promotion.
        cpu_weight: CpuWeight,
    },
    /// Admission failed because the operation name already exists or slab capacity is exhausted.
    Rejected(AdmitError),
}

/// Why [`Operations::admit`] refused to insert a new operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AdmitError {
    /// An operation with the same [`OperationName`] already exists.
    #[error("duplicate operation name")]
    DuplicateName,
    /// The operation slab reached `u32::MAX` entries.
    #[error("operation slab capacity exhausted")]
    SlabFull,
}

/// Why [`Operations::complete`] refused to complete an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CompleteError {
    /// No operation has this key.
    #[error("unknown operation")]
    Unknown,
    /// The operation is not running, so no worker attempt can have finished it.
    #[error("operation is {0:?}, not running")]
    NotRunning(OperationStage),
}

/// Result of calling [`Operations::unwatch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnwatchResult {
    /// Remaining watcher count after decrementing.
    pub watchers: u32,
    /// `true` when this call dropped watchers to zero on a non-terminal operation.
    pub became_client_less: bool,
}

/// A queued operation dropped from the registry after `client_action_timeout`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedOperation {
    /// Key of the dropped operation.
    pub key: OperationKey,
    /// `REAPI` operation name.
    pub name: OperationName,
    /// Priority it was queued at.
    pub priority: i32,
    /// Its latest queue entry.
    pub queued_at: Now,
}

/// Outcome of expiring a client-less operation after `client_action_timeout`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientLessExpiry {
    /// It was queued, so it was dequeued and dropped from the registry.
    Dropped(DroppedOperation),
    /// It was running, so it was marked [`OperationStage::Cancelled`].
    Cancelled {
        /// Key of the expired operation.
        key: OperationKey,
        /// `true` when an active worker attempt must be sent `Kill(Cancelled)`.
        needs_kill: bool,
    },
}

/// Slab-indexed registry of operations and their deduplication map.
#[derive(Debug, Clone)]
pub struct Operations {
    slab: Slab<Operation>,
    by_name: HashMap<OperationName, OperationKey>,
    dedup: HashMap<DedupKey, OperationKey>,
    /// The queued operations that pin a rootfs, by identity. Entering [`OperationStage::Queued`]
    /// indexes an operation and leaving it removes it, so a requeued operation is always found.
    queued_pins: BTreeMap<ActionEnvironment, BTreeSet<OperationKey>>,
    /// The pinned operations a requeue returned to the queue since the last
    /// [`Self::take_requeued_pins`].
    requeued_pins: Vec<OperationKey>,
    next_seq: u64,
}

impl Default for Operations {
    fn default() -> Self {
        Self::new()
    }
}

impl Operations {
    /// Creates an empty operation registry.
    #[must_use]
    pub fn new() -> Self {
        Self {
            slab: Slab::new(),
            by_name: HashMap::new(),
            dedup: HashMap::new(),
            queued_pins: BTreeMap::new(),
            requeued_pins: Vec::new(),
            next_seq: 1,
        }
    }

    /// The queued operations pinned to the rootfs `pin`.
    pub fn queued_pinned(
        &self,
        pin: &ActionEnvironment,
    ) -> impl Iterator<Item = OperationKey> + '_ {
        self.queued_pins.get(pin).into_iter().flatten().copied()
    }

    /// The pinned operations requeued since the last call, to be re-examined once.
    pub fn take_requeued_pins(&mut self) -> Vec<OperationKey> {
        std::mem::take(&mut self.requeued_pins)
    }

    fn index_pin(&mut self, key: OperationKey) {
        if let Some(pin) = self
            .slab
            .get(key.index, key.generation)
            .map(|op| op.environment.clone())
        {
            self.queued_pins.entry(pin).or_default().insert(key);
        }
    }

    fn unindex_pin(&mut self, key: OperationKey) {
        let Some(op) = self.slab.get_mut(key.index, key.generation) else {
            return;
        };
        op.unserved_since = None;
        let pin = &op.environment;
        if let Some(keys) = self.queued_pins.get_mut(pin) {
            keys.remove(&key);
            if keys.is_empty() {
                self.queued_pins.remove(pin);
            }
        }
    }

    /// Returns the number of operations currently retained in the slab.
    #[must_use]
    pub fn len(&self) -> usize {
        self.slab.len()
    }

    /// Returns `true` when no operations are held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.slab.is_empty()
    }

    /// Returns the number of active deduplication entries.
    #[must_use]
    pub fn dedup_len(&self) -> usize {
        self.dedup.len()
    }

    /// Borrows an operation by its generation-checked [`OperationKey`].
    #[must_use]
    pub fn get(&self, key: OperationKey) -> Option<&Operation> {
        self.slab.get(key.index, key.generation)
    }

    /// Mutably borrows an operation by its generation-checked [`OperationKey`].
    pub fn get_mut(&mut self, key: OperationKey) -> Option<&mut Operation> {
        self.slab.get_mut(key.index, key.generation)
    }

    /// Resolves an [`OperationName`] to its [`OperationKey`].
    #[must_use]
    pub fn lookup_name(&self, name: &OperationName) -> Option<OperationKey> {
        self.by_name.get(name).copied()
    }

    /// Looks up an active non-terminal operation by `(action_digest, platform_key)`.
    #[must_use]
    pub fn lookup_dedup(&self, action_digest: Digest, platform_key: &str) -> Option<OperationKey> {
        let lookup_key = DedupKey::new(action_digest, platform_key);
        let key = self.dedup.get(&lookup_key).copied()?;
        let op = self.get(key)?;
        (!op.stage.is_terminal()).then_some(key)
    }

    /// Admits a new operation or deduplicates onto an active operation with optional priority
    /// promotion.
    ///
    /// When deduplication hits a `Queued` operation with strictly higher priority, `priority` and
    /// `cpu_weight` are raised and `queue` is re-indexed preserving the operation's original
    /// `seq`. When deduplication hits a `Running` operation with higher priority, the promoted
    /// `priority` and `cpu_weight` are recorded on the operation for any future retry.
    pub fn admit(
        &mut self,
        spec: NewOperation,
        now: Now,
        queue: &mut OperationQueue,
    ) -> AdmitOutcome {
        if !spec.skip_cache_lookup
            && let Some(existing_key) = self.lookup_dedup(spec.action_digest, &spec.platform_key)
        {
            return self.deduplicate_onto(
                existing_key,
                spec.name,
                spec.priority,
                spec.build,
                spec.initial_watchers,
                queue,
            );
        }

        if self.by_name.contains_key(&spec.name) {
            return AdmitOutcome::Rejected(AdmitError::DuplicateName);
        }

        let seq = self.next_seq;
        let cpu_weight =
            qos::weight_for_reservation(spec.priority, spec.reservation.cpu_millicores);
        let client_less_since = (spec.initial_watchers == 0).then_some(now.tick);
        let dedup_key = (!spec.skip_cache_lookup)
            .then(|| DedupKey::new(spec.action_digest, spec.platform_key.clone()));

        let operation = Operation {
            name: spec.name.clone(),
            action_digest: spec.action_digest,
            platform_key: spec.platform_key,
            skip_cache_lookup: spec.skip_cache_lookup,
            do_not_cache: spec.do_not_cache,
            source: spec.source,
            build: spec.build,
            target: spec.target,
            mnemonic: spec.mnemonic,
            candidates: spec.candidates,
            environment: spec.environment,
            priority: spec.priority,
            has_explicit_cpu_floor: spec.has_explicit_cpu_floor,
            cpu_weight,
            seq,
            reservation: spec.reservation,
            expected_cpu_millicores: spec.expected_cpu_millicores,
            learned_reservation: spec.learned_reservation,
            unserved_since: None,
            stage: OperationStage::Queued,
            watchers: Watchers::new(spec.initial_watchers, spec.build),
            client_less_since,
            queued_since: now,
            queued_at: now,
            reported_reason: None,
            retry_counts: RetryCounts::default(),
            escalated_memory: Bytes::new(0),
            escalated_disk: Bytes::new(0),
            history_peaks: OperationPeaks::default(),
            backfill_preemptions: 0,
            pending_block: None,
        };

        let Some((index, generation)) = self.slab.insert(operation) else {
            return AdmitOutcome::Rejected(AdmitError::SlabFull);
        };
        self.next_seq = self.next_seq.saturating_add(1);
        let key = OperationKey::from_raw(index, generation);
        self.index_pin(key);
        self.by_name.insert(spec.name, key);
        if let Some(dedup_key) = dedup_key {
            self.dedup.insert(dedup_key, key);
        }
        queue.enqueue(key, spec.candidates, spec.priority, seq);

        AdmitOutcome::Inserted {
            key,
            seq,
            cpu_weight,
        }
    }

    fn deduplicate_onto(
        &mut self,
        key: OperationKey,
        joiner: OperationName,
        incoming_priority: i32,
        incoming_build: Option<BuildId>,
        incoming_watchers: u32,
        queue: &mut OperationQueue,
    ) -> AdmitOutcome {
        let Some(op) = self.slab.get_mut(key.index, key.generation) else {
            return AdmitOutcome::Rejected(AdmitError::DuplicateName);
        };

        if incoming_watchers > 0 {
            op.watchers.attach(incoming_build, incoming_watchers);
            op.client_less_since = None;
        }

        let mut promoted = false;
        if incoming_priority > op.priority {
            let old_priority = op.priority;
            queue.void_block(key, op);
            op.priority = incoming_priority;
            op.cpu_weight =
                qos::weight_for_reservation(incoming_priority, op.reservation.cpu_millicores);
            promoted = true;
            if op.stage == OperationStage::Queued {
                queue.promote(key, op.candidates, old_priority, op.priority, op.seq);
            }
        }

        AdmitOutcome::Deduplicated {
            key,
            joiner,
            promoted,
            priority: op.priority,
            cpu_weight: op.cpu_weight,
        }
    }

    /// Attaches a watcher of `build` to `key`, clearing any pending client-less deadline.
    ///
    /// Returns the updated watcher count, or `None` when `key` is invalid.
    pub fn watch(&mut self, key: OperationKey, build: Option<BuildId>) -> Option<u32> {
        let op = self.get_mut(key)?;
        op.watchers.attach(build, 1);
        op.client_less_since = None;
        Some(op.watchers.count())
    }

    /// Attaches a watcher of `build` by [`OperationName`], returning its [`OperationKey`] when
    /// found.
    pub fn watch_by_name(
        &mut self,
        name: &OperationName,
        build: Option<BuildId>,
    ) -> Option<OperationKey> {
        let key = self.lookup_name(name)?;
        self.watch(key, build)?;
        Some(key)
    }

    /// Detaches one watcher of `build` from `key`.
    ///
    /// When no watcher remains on a non-terminal operation, `client_less_since` is stamped with
    /// `now`.
    pub fn unwatch(
        &mut self,
        key: OperationKey,
        build: Option<BuildId>,
        now: Tick,
    ) -> Option<UnwatchResult> {
        let op = self.get_mut(key)?;
        op.watchers.detach(build);
        let became_client_less = if op.watchers.is_empty()
            && !op.stage.is_terminal()
            && op.client_less_since.is_none()
        {
            op.client_less_since = Some(now);
            true
        } else {
            false
        };
        Some(UnwatchResult {
            watchers: op.watchers.count(),
            became_client_less,
        })
    }

    /// Returns `true` when `key` is non-terminal, has zero watchers, and has been client-less
    /// for at least `timeout` at `now`.
    #[must_use]
    pub fn is_client_less_expired(&self, key: OperationKey, now: Tick, timeout: Duration) -> bool {
        let Some(op) = self.get(key) else {
            return false;
        };
        !op.stage.is_terminal()
            && op.watchers.is_empty()
            && op
                .client_less_since
                .is_some_and(|since| now.saturating_duration_since(since) >= timeout)
    }

    /// Expires `key` if its client-less timeout has elapsed.
    ///
    /// Queued operations are dequeued and dropped from the registry; running operations are marked
    /// [`OperationStage::Cancelled`] and removed from the deduplication table, needing a kill.
    pub fn try_expire_client_less(
        &mut self,
        key: OperationKey,
        now: Tick,
        timeout: Duration,
        queue: &mut OperationQueue,
    ) -> Option<ClientLessExpiry> {
        if !self.is_client_less_expired(key, now, timeout) {
            return None;
        }
        match self.get(key)?.stage {
            OperationStage::Queued => {
                let op = self.remove(key, queue)?;
                Some(ClientLessExpiry::Dropped(DroppedOperation {
                    key,
                    name: op.name,
                    priority: op.priority,
                    queued_at: op.queued_at,
                }))
            }
            OperationStage::Running => {
                self.cancel(key, queue)?;
                Some(ClientLessExpiry::Cancelled {
                    key,
                    needs_kill: true,
                })
            }
            OperationStage::Completed | OperationStage::Cancelled => None,
        }
    }

    /// Transitions a [`OperationStage::Queued`] operation to [`OperationStage::Running`] and
    /// removes it from `queue`.
    pub fn mark_running(&mut self, key: OperationKey, queue: &mut OperationQueue) -> bool {
        let Some(op) = self.get_mut(key) else {
            return false;
        };
        if op.stage != OperationStage::Queued {
            return false;
        }
        queue.dequeue(key, op.candidates, op.priority, op.seq);
        queue.clear_block(op);
        op.reported_reason = None;
        op.stage = OperationStage::Running;
        self.unindex_pin(key);
        true
    }

    /// Sets a live operation's candidate fleets, reindexing it in `queue` while it is
    /// [`OperationStage::Queued`]; a running one requeues into them. The queue keeps its
    /// headroom holds in the fleets it keeps.
    pub(crate) fn set_candidates(
        &mut self,
        key: OperationKey,
        candidates: FleetSet,
        queue: &mut OperationQueue,
    ) {
        let Some(op) = self.get_mut(key) else {
            return;
        };
        if op.stage.is_terminal() || candidates == op.candidates {
            return;
        }
        if op.stage == OperationStage::Queued {
            queue.update_candidates(key, op.candidates, candidates, op.priority, op.seq);
            queue.void_block(key, op);
        }
        op.candidates = candidates;
    }

    /// Requeues a [`OperationStage::Running`] operation at its current `priority` (including any
    /// promotion received while running) and original `seq`, restarting its queue wait at `now`.
    pub fn requeue(&mut self, key: OperationKey, now: Now, queue: &mut OperationQueue) -> bool {
        let Some(op) = self.get_mut(key) else {
            return false;
        };
        if op.stage != OperationStage::Running {
            return false;
        }
        queue.void_block(key, op);
        op.stage = OperationStage::Queued;
        op.queued_at = now;
        op.reported_reason = None;
        queue.enqueue(key, op.candidates, op.priority, op.seq);
        self.requeued_pins.push(key);
        self.index_pin(key);
        true
    }

    /// Transitions a [`OperationStage::Running`] operation to [`OperationStage::Completed`] and
    /// removes its deduplication entry. An operation completes, or fails, only through an attempt
    /// a worker has taken, so a queued operation is refused: it leaves the queue by dispatch or
    /// cancellation.
    ///
    /// # Errors
    ///
    /// Returns [`CompleteError`] when `key` is unknown or the operation is not running.
    pub fn complete(
        &mut self,
        key: OperationKey,
        queue: &mut OperationQueue,
    ) -> Result<(), CompleteError> {
        let op = self.get_mut(key).ok_or(CompleteError::Unknown)?;
        if op.stage != OperationStage::Running {
            return Err(CompleteError::NotRunning(op.stage));
        }
        self.finish(key, queue);
        Ok(())
    }

    /// Transitions a [`OperationStage::Queued`] operation that can never be placed to
    /// [`OperationStage::Completed`], dequeuing it, and returns its latest queue entry so the
    /// caller can end its wait. Returns `None`, changing nothing, unless the operation is queued.
    pub fn fail_queued(&mut self, key: OperationKey, queue: &mut OperationQueue) -> Option<Now> {
        let op = self.get_mut(key)?;
        if op.stage != OperationStage::Queued {
            return None;
        }
        let queued_at = op.queued_at;
        queue.dequeue(key, op.candidates, op.priority, op.seq);
        self.finish(key, queue);
        Some(queued_at)
    }

    /// Completes the live operation `key`, which must already have left the queue.
    fn finish(&mut self, key: OperationKey, queue: &mut OperationQueue) {
        if let Some(op) = self.get_mut(key) {
            queue.clear_block(op);
            op.stage = OperationStage::Completed;
            op.client_less_since = None;
        }
        self.unindex_pin(key);
        self.remove_dedup_for(key);
    }

    /// Transitions a non-terminal operation to [`OperationStage::Cancelled`], returning its
    /// previous stage.
    pub fn cancel(
        &mut self,
        key: OperationKey,
        queue: &mut OperationQueue,
    ) -> Option<OperationStage> {
        let op = self.get_mut(key)?;
        if op.stage.is_terminal() {
            return None;
        }
        let previous = op.stage;
        if previous == OperationStage::Queued {
            queue.dequeue(key, op.candidates, op.priority, op.seq);
        }
        queue.clear_block(op);
        op.stage = OperationStage::Cancelled;
        op.client_less_since = None;
        self.unindex_pin(key);
        self.remove_dedup_for(key);
        Some(previous)
    }

    /// Iterates over all live operations with their keys.
    pub fn iter(&self) -> impl Iterator<Item = (OperationKey, &Operation)> {
        self.slab
            .iter()
            .map(|(index, generation, op)| (OperationKey::from_raw(index, generation), op))
    }

    fn remove_dedup_for(&mut self, key: OperationKey) {
        let Some(op) = self.get(key) else {
            return;
        };
        if !op.skip_cache_lookup {
            let dedup_key = DedupKey::new(op.action_digest, op.platform_key.clone());
            if self.dedup.get(&dedup_key) == Some(&key) {
                self.dedup.remove(&dedup_key);
            }
        }
    }

    /// Removes `key` from all indices and the slab.
    pub fn remove(&mut self, key: OperationKey, queue: &mut OperationQueue) -> Option<Operation> {
        if self
            .get(key)
            .is_some_and(|op| op.stage == OperationStage::Queued)
        {
            self.unindex_pin(key);
        }
        let mut op = self.slab.remove(key.index, key.generation)?;
        queue.clear_block(&mut op);
        if op.stage == OperationStage::Queued {
            queue.dequeue(key, op.candidates, op.priority, op.seq);
        }
        if self.by_name.get(&op.name) == Some(&key) {
            self.by_name.remove(&op.name);
        }
        if !op.skip_cache_lookup {
            let dedup_key = DedupKey::new(op.action_digest, op.platform_key.clone());
            if self.dedup.get(&dedup_key) == Some(&key) {
                self.dedup.remove(&dedup_key);
            }
        }
        Some(op)
    }

    /// Releases a terminal index entry after its reply leaves the scheduler.
    pub(crate) fn forget_terminal(&mut self, key: OperationKey, queue: &mut OperationQueue) {
        if self.get(key).is_some_and(|op| op.stage.is_terminal()) {
            self.remove(key, queue);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build(id: &str) -> BuildId {
        id.parse().expect("build id")
    }

    #[test]
    fn watchers_count_streams_and_list_each_attached_build_once_in_order() {
        let (b, a) = (build("zzzzzzzzzzzzzzzz"), build("12rsfjsg79g6h7f3"));
        let mut watchers = Watchers::new(1, Some(b));
        watchers.attach(Some(a), 1);
        watchers.attach(Some(b), 1);
        watchers.attach(None, 1);

        assert_eq!(watchers.count(), 4);
        assert_eq!(watchers.builds().collect::<Vec<_>>(), [a, b]);

        watchers.detach(Some(b));
        assert_eq!(
            watchers.builds().collect::<Vec<_>>(),
            [a, b],
            "b keeps a stream"
        );
        watchers.detach(Some(b));
        assert_eq!(watchers.builds().collect::<Vec<_>>(), [a]);
        watchers.detach(Some(b));
        assert_eq!(
            watchers.count(),
            2,
            "a build without a stream detaches nothing"
        );
        watchers.detach(Some(a));
        watchers.detach(None);
        assert!(watchers.is_empty());
        watchers.detach(None);
        assert!(watchers.is_empty(), "detaching never underflows");
    }

    #[test]
    fn reattaching_a_build_reuses_the_held_storage() {
        let id = build("12rsfjsg79g6h7f3");
        let mut watchers = Watchers::new(1, Some(id));
        let held = watchers.builds.capacity();
        for _ in 0..100 {
            watchers.detach(Some(id));
            watchers.attach(Some(id), 1);
        }
        assert_eq!(
            watchers.builds.capacity(),
            held,
            "no allocation per retried stream"
        );
        assert!(
            Watchers::default().builds.capacity() == 0,
            "no waiter holds no allocation"
        );
    }

    #[test]
    fn a_joining_request_waits_under_its_own_build() {
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        let (first, joiner) = (build("12rsfjsg79g6h7f3"), build("zzzzzzzzzzzzzzzz"));
        let mut spec = new_op("operations/1", b"a", 100);
        spec.build = Some(first);
        let AdmitOutcome::Inserted { key, .. } = ops.admit(spec, now(1), &mut queue) else {
            panic!("expected insert");
        };
        let mut join = new_op("operations/1-join", b"a", 100);
        join.build = Some(joiner);
        assert!(matches!(
            ops.admit(join, now(2), &mut queue),
            AdmitOutcome::Deduplicated { .. }
        ));

        let op = ops.get(key).expect("operation");
        assert_eq!(
            op.build,
            Some(first),
            "the first submitter stays the attribution"
        );
        assert_eq!(op.watchers.builds().collect::<Vec<_>>(), [first, joiner]);

        ops.unwatch(key, Some(first), now(3).tick);
        let op = ops.get(key).expect("operation");
        assert_eq!(op.build, Some(first));
        assert_eq!(op.watchers.builds().collect::<Vec<_>>(), [joiner]);
        assert!(
            op.client_less_since.is_none(),
            "the joiner keeps the action alive"
        );
    }

    #[test]
    fn forgetting_terminal_entries_does_not_evict_active_operations() {
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        let AdmitOutcome::Inserted { key: queued, .. } = ops.admit(
            new_op("operations/queued", b"queued", 100),
            now(1),
            &mut queue,
        ) else {
            panic!("insert queued")
        };
        let AdmitOutcome::Inserted { key: running, .. } = ops.admit(
            new_op("operations/running", b"running", 100),
            now(1),
            &mut queue,
        ) else {
            panic!("insert running")
        };
        assert!(ops.mark_running(running, &mut queue));
        for index in 0..2 {
            let name = format!("operations/terminal-{index}");
            let AdmitOutcome::Inserted { key, .. } =
                ops.admit(new_op(&name, name.as_bytes(), 100), now(1), &mut queue)
            else {
                panic!("insert terminal")
            };
            if index % 2 == 0 {
                assert!(ops.mark_running(key, &mut queue));
                assert_eq!(ops.complete(key, &mut queue), Ok(()));
            } else {
                assert!(ops.cancel(key, &mut queue).is_some());
            }
            ops.forget_terminal(key, &mut queue);
            assert!(ops.get(key).is_none());
        }
        ops.forget_terminal(queued, &mut queue);
        ops.forget_terminal(running, &mut queue);
        assert_eq!(ops.len(), 2);
        assert!(
            ops.lookup_name(&OperationName::try_new("operations/terminal-0").expect("name"))
                .is_none()
        );
        assert_eq!(
            ops.get(queued).expect("queued preserved").stage,
            OperationStage::Queued
        );
        assert_eq!(
            ops.get(running).expect("running preserved").stage,
            OperationStage::Running
        );
        assert_eq!(ops.dedup_len(), 2);
    }

    #[test]
    fn forgetting_terminal_operation_preserves_generation_checked_reuse() {
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        let mut keys = Vec::new();
        for name in ["operations/first", "operations/second", "operations/third"] {
            let AdmitOutcome::Inserted { key, .. } =
                ops.admit(new_op(name, name.as_bytes(), 100), now(1), &mut queue)
            else {
                panic!("insert")
            };
            keys.push(key);
        }
        for key in &keys {
            assert!(ops.mark_running(*key, &mut queue));
        }
        assert_eq!(ops.complete(keys[1], &mut queue), Ok(()));
        assert_eq!(ops.complete(keys[0], &mut queue), Ok(()));
        assert_eq!(
            ops.complete(keys[1], &mut queue),
            Err(CompleteError::NotRunning(OperationStage::Completed))
        );
        assert_eq!(ops.complete(keys[2], &mut queue), Ok(()));
        assert_eq!(
            ops.complete(keys[2], &mut queue),
            Err(CompleteError::NotRunning(OperationStage::Completed))
        );
        ops.forget_terminal(keys[1], &mut queue);
        assert!(ops.get(keys[1]).is_none());
        assert!(ops.get(keys[0]).is_some());
        let AdmitOutcome::Inserted {
            key: replacement, ..
        } = ops.admit(
            new_op("operations/second", b"operations/second", 100),
            now(2),
            &mut queue,
        )
        else {
            panic!("evicted name and digest must be reusable")
        };
        assert_eq!(replacement.index(), keys[1].index());
        assert_ne!(replacement.generation(), keys[1].generation());
        assert!(
            ops.get(keys[1]).is_none(),
            "stale handle must not alias replacement"
        );
        assert_eq!(
            ops.lookup_name(&ops.get(replacement).expect("replacement").name),
            Some(replacement)
        );
        assert!(ops.cancel(replacement, &mut queue).is_some());
        assert!(ops.get(keys[0]).is_some());
        assert!(ops.get(keys[2]).is_some());
    }

    fn now(secs: u64) -> Now {
        Now {
            tick: Tick::from_elapsed(Duration::from_secs(secs)),
            wall: Timestamp::from_unix_millis(secs * 1_000),
        }
    }

    fn new_op(name: &str, digest_seed: &[u8], priority: i32) -> NewOperation {
        NewOperation {
            name: OperationName::try_new(name).expect("valid op name"),
            action_digest: Digest::from_bytes(digest_seed),
            platform_key: canonical_platform_key([("ISA", "x86-64"), ("fleet", "default")]),
            skip_cache_lookup: false,
            do_not_cache: false,
            source: None,
            build: None,
            target: None,
            mnemonic: None,
            candidates: FleetSet::try_from_indices([0]).expect("valid fleet"),
            environment: "host:test".parse().expect("identity"),
            priority,
            has_explicit_cpu_floor: false,
            reservation: ActionResources::default(),
            expected_cpu_millicores: 0,
            learned_reservation: None,
            initial_watchers: 1,
        }
    }

    #[test]
    fn a_new_scan_invalidates_all_unvisited_reasons_in_its_fleet() {
        use crate::pending::{Block, Coverage};
        use crate::qos::PriorityTier;
        use crate::queue::QueueKey;

        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(2).expect("queue");
        let entries = [0, 0, 0, 1].map(|fleet| {
            let name = format!("operations/scan-{}", ops.len());
            let mut spec = new_op(&name, name.as_bytes(), 200);
            spec.candidates = FleetSet::try_from_indices([fleet]).unwrap();
            let AdmitOutcome::Inserted { key, seq, .. } = ops.admit(spec, now(0), &mut queue)
            else {
                panic!("operation should enter the queue");
            };
            let entry = QueueKey::new(200, seq, key);
            queue.record_block(&mut ops, entry, Some(fleet), Block::Disk, Coverage::All);
            entry
        });

        queue.begin_scan(0);
        queue.record_block(
            &mut ops,
            entries[0],
            Some(0),
            Block::CpuSaturation,
            Coverage::All,
        );

        let reason = |entry: QueueKey| queue.pending_block(ops.get(entry.key).unwrap());
        assert_eq!(
            entries.map(reason),
            [
                Some(Block::CpuSaturation),
                Some(Block::BeyondScanLimit),
                Some(Block::BeyondScanLimit),
                Some(Block::Disk)
            ]
        );
        let counts: Vec<_> = queue
            .pending_cells()
            .map(|(tier, reason, count, _)| (tier, reason, count))
            .filter(|(_, _, count)| *count > 0)
            .collect();
        assert_eq!(
            counts,
            vec![
                (PriorityTier::Gate, "disk", 1),
                (PriorityTier::Gate, "cpu_saturation", 1),
                (PriorityTier::Gate, "beyond_scan_limit", 2)
            ]
        );
        for entry in entries {
            assert!(ops.mark_running(entry.key, &mut queue));
            assert_eq!(queue.pending_block(ops.get(entry.key).unwrap()), None);
        }
        assert!(queue.pending_cells().all(|(_, _, count, _)| count == 0));
    }

    #[test]
    fn dedup_promotes_queued_operation_preserving_seq_and_never_lowers_priority() {
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");

        let AdmitOutcome::Inserted {
            key: first,
            seq: seq_first,
            ..
        } = ops.admit(new_op("operations/1", b"a", 100), now(1), &mut queue)
        else {
            panic!("expected insert");
        };
        let AdmitOutcome::Inserted {
            key: second,
            seq: seq_second,
            ..
        } = ops.admit(new_op("operations/2", b"b", 0), now(2), &mut queue)
        else {
            panic!("expected insert");
        };
        let AdmitOutcome::Inserted {
            key: third,
            seq: seq_third,
            ..
        } = ops.admit(new_op("operations/3", b"c", 100), now(3), &mut queue)
        else {
            panic!("expected insert");
        };
        assert_eq!((seq_first, seq_second, seq_third), (1, 2, 3));

        // Dedup onto `second` with priority 100 -> promotes and updates CpuWeight, keeping seq=2.
        let outcome = ops.admit(new_op("operations/2-dup", b"b", 100), now(4), &mut queue);
        assert_eq!(
            outcome,
            AdmitOutcome::Deduplicated {
                key: second,
                joiner: OperationName::try_new("operations/2-dup").expect("name"),
                promoted: true,
                priority: 100,
                cpu_weight: CpuWeight::INTERACTIVE,
            }
        );
        let second_op = ops.get(second).expect("second exists");
        assert_eq!(second_op.seq, 2);
        assert_eq!(second_op.watchers.count(), 2);
        assert_eq!(second_op.priority, 100);
        assert_eq!(second_op.cpu_weight, CpuWeight::INTERACTIVE);

        let order: Vec<_> = queue.global_iter().map(|q| q.key).collect();
        assert_eq!(order, [first, second, third]);

        // Lower incoming priority must not demote.
        let lower = ops.admit(new_op("operations/2-low", b"b", -10), now(5), &mut queue);
        assert_eq!(
            lower,
            AdmitOutcome::Deduplicated {
                key: second,
                joiner: OperationName::try_new("operations/2-low").expect("name"),
                promoted: false,
                priority: 100,
                cpu_weight: CpuWeight::INTERACTIVE,
            }
        );
        assert_eq!(ops.get(second).expect("exists").watchers.count(), 3);

        // Higher incoming priority promotes to Gate tier (1000).
        let gate = ops.admit(new_op("operations/2-gate", b"b", 250), now(6), &mut queue);
        assert_eq!(
            gate,
            AdmitOutcome::Deduplicated {
                key: second,
                joiner: OperationName::try_new("operations/2-gate").expect("name"),
                promoted: true,
                priority: 250,
                cpu_weight: CpuWeight::GATE,
            }
        );
        let order_after_gate: Vec<_> = queue.global_iter().map(|q| q.key).collect();
        assert_eq!(order_after_gate, [second, first, third]);
    }

    #[test]
    fn dedup_on_running_operation_applies_on_requeue_and_skips_skip_cache_lookup() {
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");

        let AdmitOutcome::Inserted { key, .. } =
            ops.admit(new_op("operations/run", b"work", 10), now(1), &mut queue)
        else {
            panic!("expected insert");
        };
        assert!(ops.mark_running(key, &mut queue));
        assert!(queue.is_empty());

        // Deduplicating while Running records the promotion without enqueueing yet.
        let dedup = ops.admit(
            new_op("operations/run-dup", b"work", 200),
            now(2),
            &mut queue,
        );
        assert_eq!(
            dedup,
            AdmitOutcome::Deduplicated {
                key,
                joiner: OperationName::try_new("operations/run-dup").expect("name"),
                promoted: true,
                priority: 200,
                cpu_weight: CpuWeight::GATE,
            }
        );
        assert!(queue.is_empty());

        // Requeue uses the promoted priority and original seq=1.
        assert!(ops.requeue(key, now(2), &mut queue));
        let head = queue.global_iter().next().expect("queued");
        assert_eq!(head, crate::queue::QueueKey::new(200, 1, key));

        // `skip_cache_lookup = true` never deduplicates and never registers in dedup map.
        let mut no_cache = new_op("operations/nocache", b"work", 10);
        no_cache.skip_cache_lookup = true;
        let AdmitOutcome::Inserted { key: k2, .. } = ops.admit(no_cache, now(3), &mut queue) else {
            panic!("skip_cache_lookup must insert a distinct operation");
        };
        assert_ne!(k2, key);

        // Distinct platform_key does not deduplicate either.
        let mut other_plat = new_op("operations/arm", b"work", 10);
        other_plat.platform_key = canonical_platform_key([("ISA", "aarch64")]);
        let AdmitOutcome::Inserted { key: k3, .. } = ops.admit(other_plat, now(4), &mut queue)
        else {
            panic!("distinct platform must insert a distinct operation");
        };
        assert_ne!(k3, key);
    }

    #[test]
    fn client_less_timeout_drops_queued_and_cancels_running() {
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        let timeout = Duration::from_mins(1);

        let AdmitOutcome::Inserted { key: queued_k, .. } =
            ops.admit(new_op("operations/q", b"q", 0), now(10), &mut queue)
        else {
            panic!("expected insert");
        };
        let AdmitOutcome::Inserted { key: running_k, .. } =
            ops.admit(new_op("operations/r", b"r", 0), now(10), &mut queue)
        else {
            panic!("expected insert");
        };
        assert!(ops.mark_running(running_k, &mut queue));

        // Detach watcher at t=20s.
        assert_eq!(
            ops.unwatch(queued_k, None, now(20).tick),
            Some(UnwatchResult {
                watchers: 0,
                became_client_less: true,
            })
        );
        assert_eq!(
            ops.unwatch(running_k, None, now(20).tick),
            Some(UnwatchResult {
                watchers: 0,
                became_client_less: true,
            })
        );

        // Before deadline (t=79s): neither expires.
        assert_eq!(
            ops.try_expire_client_less(queued_k, now(79).tick, timeout, &mut queue),
            None
        );
        assert_eq!(
            ops.try_expire_client_less(running_k, now(79).tick, timeout, &mut queue),
            None
        );

        // Re-watching cancels the client-less timer.
        assert_eq!(ops.watch(queued_k, None), Some(1));
        assert_eq!(
            ops.try_expire_client_less(queued_k, now(100).tick, timeout, &mut queue),
            None
        );

        // Unwatch again at t=100s, expire at t=160s.
        ops.unwatch(queued_k, None, now(100).tick);
        let q_expired = ops
            .try_expire_client_less(queued_k, now(160).tick, timeout, &mut queue)
            .expect("queued expires");
        assert!(matches!(
            q_expired,
            ClientLessExpiry::Dropped(DroppedOperation { key, .. }) if key == queued_k
        ));
        assert!(ops.get(queued_k).is_none());
        assert!(queue.is_empty());

        let r_expired = ops
            .try_expire_client_less(running_k, now(80).tick, timeout, &mut queue)
            .expect("running expires");
        assert_eq!(
            r_expired,
            ClientLessExpiry::Cancelled {
                key: running_k,
                needs_kill: true
            }
        );
        assert_eq!(
            ops.get(running_k).expect("retained cancelled op").stage,
            OperationStage::Cancelled
        );
        assert_eq!(ops.dedup_len(), 0);
    }

    #[test]
    fn slab_generation_prevents_stale_key_aliasing() {
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        let AdmitOutcome::Inserted { key: old_key, .. } =
            ops.admit(new_op("operations/a", b"1", 0), now(1), &mut queue)
        else {
            panic!("expected insert");
        };
        assert!(ops.remove(old_key, &mut queue).is_some());
        let AdmitOutcome::Inserted { key: new_key, .. } =
            ops.admit(new_op("operations/b", b"2", 0), now(2), &mut queue)
        else {
            panic!("expected insert");
        };
        assert_eq!(old_key.index(), new_key.index());
        assert_ne!(old_key.generation(), new_key.generation());
        assert!(ops.get(old_key).is_none());
        assert!(ops.get(new_key).is_some());
    }
}
