//! Bounded resource histograms (log2 for memory and disk, `2^(1/4)` for `CPU`), per-key `LRU`
//! families, and the snapshot codec.
//!
//! A pure, single-owner state machine for resource sampling.
//! A sample counts for between half a window and a whole one (two half-window histograms per
//! entry), weighted by `2^(-age / history_half_life)`. An operation contributes one memory and
//! one disk sample to its key: the peak a kill reached as a lower bound, raised by any larger
//! peak its later attempts measure (see [`OperationPeaks`]). Cancelled and deadline-stopped
//! attempts teach nothing. Command keys stay on probation until their second sighting or a kill.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher, Hash};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use gang_config::{ActionsConfig, SiblingHistoryTuning};
use gang_types::Percent;

use crate::escalation::KillResource;

/// Buckets of the log2 histograms: bucket `0` for values under `1000`, bucket `i` for
/// `1000 * 2^(i - 1) <= v < 1000 * 2^i`.
pub const HIST_BUCKETS: usize = 25;

/// Smallest `CPU` bucket edge in millicores; bucket `0` holds everything below it.
const CPU_BASE_MILLICORES: u64 = 250;

/// Buckets of the geometric `CPU` histogram: bucket `0` below [`CPU_BASE_MILLICORES`], then four
/// buckets per octave through 256 cores (`250 * 2^10` millicores) and one more beyond it, then
/// one saturating bucket.
pub const CPU_HIST_BUCKETS: usize = 43;

/// Per-dimension sampler generations carried in resource snapshots and records.
///
/// Changing one dimension's generation clears only that dimension on restore while preserving
/// the others; duration history has its own generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResourceGenerations {
    /// Generation of learned CPU histograms and maxima.
    pub cpu: u32,
    /// Generation of learned memory histograms and maxima.
    pub memory: u32,
    /// Generation of learned disk histograms and maxima.
    pub disk: u32,
}

impl ResourceGenerations {
    /// Current sampler generations for CPU, memory, and disk.
    ///
    /// CPU generation 5 drops v0.4.11 window-quantile CPU history on upgrade while keeping memory
    /// and disk history at generation 4 (ADR-73).
    pub const CURRENT: Self = Self {
        cpu: 5,
        memory: 4,
        disk: 4,
    };

    /// Uniform generations mapped from a legacy single-generation v5 header.
    #[must_use]
    pub const fn uniform(generation: u32) -> Self {
        Self {
            cpu: generation,
            memory: generation,
            disk: generation,
        }
    }

    /// Whether at least one dimension matches `expected`.
    #[must_use]
    pub const fn any_matches(self, expected: Self) -> bool {
        self.cpu == expected.cpu || self.memory == expected.memory || self.disk == expected.disk
    }
}

impl std::fmt::Display for ResourceGenerations {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "cpu={}/memory={}/disk={}",
            self.cpu, self.memory, self.disk
        )
    }
}

/// Fixed byte charge for an entry and its map/`Arc` bookkeeping.
pub const ENTRY_BYTES: u64 = (size_of::<Entry>() + size_of::<SketchKey>() + 160 + 256) as u64;

/// Conservative byte charge for a probation node, its `Arc` header, and its hash slot.
pub const PROBATION_ENTRY_BYTES: u64 = 256;

/// Reserved hash-table storage per configured slot, even when the `LRU` is empty.
const HASH_SLOT_BYTES: u64 = 64;

/// Fixed overhead charged for maps, shard headers, and sentinel slots.
const FIXED_BYTES: u64 = (SHARDS
    * (size_of::<Inner>() + 6 * (size_of::<Entry>() + size_of::<SketchKey>() + 32) + 2 * 128)
    + size_of::<ResourceSketch>()
    + 1024) as u64;

/// Default shard count across which families are distributed by key hash.
pub const SHARDS: usize = 32;

/// Default `memory_budget_bytes`: about 300k keys.
pub const DEFAULT_MEMORY_BUDGET_BYTES: u64 = 128 << 20;

/// Default retention window in days.
pub const DEFAULT_WINDOW_DAYS: u64 = 7;

/// Default recency half-life in hours.
pub const DEFAULT_HALF_LIFE_HOURS: u64 = 24;

/// Default reservation headroom percentage.
pub const DEFAULT_HEADROOM_PERCENT: u64 = 20;

const SNAPSHOT_MAGIC: &[u8; 4] = b"NLHS";
const SNAPSHOT_VERSION_V5: u8 = 5;
const SNAPSHOT_VERSION: u8 = 6;

/// Fractional-half-life quantization steps: `WEIGHT_TABLE[j] = round(2^32 * 2^(j / 64))`.
///
/// Every fresh weight lies in `[2^32, 2^33)`, so one `u64` bucket holds over `2^31 - 1`
/// fresh-equivalent samples per half-window before saturating, and at the configured maximum of
/// 31 half-lives per window every retained sample weighs at least `2^32 >> 31 = 2`.
const WEIGHT_STEPS: u64 = 64;
const WEIGHT_TABLE: [u64; 64] = [
    4_294_967_296,
    4_341_736_423,
    4_389_014_833,
    4_436_808_071,
    4_485_121_744,
    4_533_961_517,
    4_583_333_121,
    4_633_242_347,
    4_683_695_048,
    4_734_697_143,
    4_786_254_615,
    4_838_373_510,
    4_891_059_943,
    4_944_320_094,
    4_998_160_210,
    5_052_586_606,
    5_107_605_667,
    5_163_223_846,
    5_219_447_668,
    5_276_283_726,
    5_333_738_689,
    5_391_819_295,
    5_450_532_358,
    5_509_884_764,
    5_569_883_475,
    5_630_535_530,
    5_691_848_042,
    5_753_828_203,
    5_816_483_285,
    5_879_820_635,
    5_943_847_684,
    6_008_571_941,
    6_074_001_000,
    6_140_142_534,
    6_207_004_303,
    6_274_594_148,
    6_342_919_999,
    6_411_989_869,
    6_481_811_861,
    6_552_394_164,
    6_623_745_059,
    6_695_872_913,
    6_768_786_189,
    6_842_493_438,
    6_917_003_306,
    6_992_324_534,
    7_068_465_956,
    7_145_436_504,
    7_223_245_206,
    7_301_901_189,
    7_381_413_680,
    7_461_792_005,
    7_543_045_592,
    7_625_183_973,
    7_708_216_783,
    7_792_153_760,
    7_877_004_752,
    7_962_779_710,
    8_049_488_696,
    8_137_141_881,
    8_225_749_546,
    8_315_322_086,
    8_405_870_007,
    8_497_403_930,
];

fn step_index(now_s: u64, half_life_s: u64) -> usize {
    let rem = u128::from(now_s % half_life_s);
    let idx = (rem * u128::from(WEIGHT_STEPS)) / u128::from(half_life_s);
    usize::try_from(idx).unwrap_or(0)
}

/// Fixed-point unit weight `TABLE[j(now_s)]` for a sample at `now_s` relative to its own
/// half-life epoch.
fn unit_weight(now_s: u64, half_life_s: u64) -> u64 {
    WEIGHT_TABLE[step_index(now_s, half_life_s)]
}

/// Weight of a sample recorded at `at_s` relative to reference epoch `ref_epoch` (`at_s / h <=
/// ref_epoch`). Samples older than 63 half-lives weigh 0.
fn sample_weight(at_s: u64, ref_epoch: u64, half_life_s: u64) -> u64 {
    let epoch = at_s / half_life_s;
    let shift = ref_epoch.saturating_sub(epoch);
    u32::try_from(shift)
        .ok()
        .and_then(|bits| unit_weight(at_s, half_life_s).checked_shr(bits))
        .unwrap_or(0)
}

/// An `O(1)` bounded `LRU` map backed by an index-linked list and a `HashMap`.
#[derive(Debug, Clone)]
pub(crate) struct LruMap<K, V> {
    cap: NonZeroUsize,
    map: HashMap<K, usize>,
    slots: Vec<Option<Slot<K, V>>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
}

#[derive(Debug, Clone)]
struct Slot<K, V> {
    key: K,
    value: V,
    prev: Option<usize>,
    next: Option<usize>,
}

impl<K, V> LruMap<K, V>
where
    K: Eq + Hash + Clone,
{
    pub(crate) fn new(cap: NonZeroUsize) -> Self {
        Self {
            cap,
            map: HashMap::new(),
            slots: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
        }
    }

    pub(crate) const fn cap(&self) -> NonZeroUsize {
        self.cap
    }

    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }

    pub(crate) fn clear(&mut self) {
        self.map.clear();
        self.slots.clear();
        self.free.clear();
        self.head = None;
        self.tail = None;
    }

    pub(crate) fn contains<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        self.map.contains_key(key)
    }

    pub(crate) fn peek<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let index = *self.map.get(key)?;
        self.slots
            .get(index)
            .and_then(Option::as_ref)
            .map(|slot| &slot.value)
    }

    pub(crate) fn get<Q>(&mut self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let index = *self.map.get(key)?;
        self.move_to_front(index);
        self.slots
            .get(index)
            .and_then(Option::as_ref)
            .map(|slot| &slot.value)
    }

    pub(crate) fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let index = *self.map.get(key)?;
        self.move_to_front(index);
        self.slots
            .get_mut(index)
            .and_then(Option::as_mut)
            .map(|slot| &mut slot.value)
    }

    /// The most recently used value.
    pub(crate) fn front_mut(&mut self) -> Option<&mut V> {
        let index = self.head?;
        self.slots
            .get_mut(index)
            .and_then(Option::as_mut)
            .map(|slot| &mut slot.value)
    }

    pub(crate) fn put(&mut self, key: K, value: V) -> Option<(K, V)> {
        if let Some(&index) = self.map.get(&key) {
            self.move_to_front(index);
            if let Some(Some(slot)) = self.slots.get_mut(index) {
                let old = std::mem::replace(&mut slot.value, value);
                return Some((slot.key.clone(), old));
            }
        }
        let evicted = if self.len() >= self.cap.get() {
            self.pop_lru()
        } else {
            None
        };
        let index = if let Some(free) = self.free.pop() {
            free
        } else {
            let idx = self.slots.len();
            self.slots.push(None);
            idx
        };
        let old_head = self.head;
        self.slots[index] = Some(Slot {
            key: key.clone(),
            value,
            prev: None,
            next: old_head,
        });
        if let Some(head_idx) = old_head
            && let Some(Some(head)) = self.slots.get_mut(head_idx)
        {
            head.prev = Some(index);
        }
        self.head = Some(index);
        if self.tail.is_none() {
            self.tail = Some(index);
        }
        self.map.insert(key, index);
        evicted
    }

    pub(crate) fn pop<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let index = self.map.remove(key)?;
        self.remove_slot(index).map(|(_, value)| value)
    }

    pub(crate) fn pop_lru(&mut self) -> Option<(K, V)> {
        let index = self.tail?;
        let removed = self.remove_slot(index)?;
        self.map.remove(&removed.0);
        Some(removed)
    }

    /// Iterates from most recently used to least recently used.
    pub(crate) fn iter(&self) -> LruIter<'_, K, V> {
        LruIter {
            slots: &self.slots,
            next: self.head,
        }
    }

    /// Iterates from least recently used to most recently used.
    pub(crate) fn iter_rev(&self) -> LruRevIter<'_, K, V> {
        LruRevIter {
            slots: &self.slots,
            prev: self.tail,
        }
    }

    /// Iterates mutably from most recently used to least recently used without changing recency.
    pub(crate) fn for_each_mut(&mut self, mut visit: impl FnMut(&K, &mut V)) {
        let mut cursor = self.head;
        while let Some(index) = cursor {
            let Some(Some(slot)) = self.slots.get_mut(index) else {
                break;
            };
            let next = slot.next;
            visit(&slot.key, &mut slot.value);
            cursor = next;
        }
    }

    fn move_to_front(&mut self, index: usize) {
        if self.head == Some(index) {
            return;
        }
        let Some(Some(slot)) = self.slots.get(index) else {
            return;
        };
        let prev = slot.prev;
        let next = slot.next;
        if let Some(prev_idx) = prev
            && let Some(Some(prev_slot)) = self.slots.get_mut(prev_idx)
        {
            prev_slot.next = next;
        }
        if let Some(next_idx) = next
            && let Some(Some(next_slot)) = self.slots.get_mut(next_idx)
        {
            next_slot.prev = prev;
        } else if self.tail == Some(index) {
            self.tail = prev;
        }
        let old_head = self.head;
        if let Some(Some(slot)) = self.slots.get_mut(index) {
            slot.prev = None;
            slot.next = old_head;
        }
        if let Some(head_idx) = old_head
            && let Some(Some(head_slot)) = self.slots.get_mut(head_idx)
        {
            head_slot.prev = Some(index);
        }
        self.head = Some(index);
        if self.tail.is_none() {
            self.tail = Some(index);
        }
    }

    fn remove_slot(&mut self, index: usize) -> Option<(K, V)> {
        let slot = self.slots.get_mut(index)?.take()?;
        self.free.push(index);
        if let Some(prev_idx) = slot.prev
            && let Some(Some(prev_slot)) = self.slots.get_mut(prev_idx)
        {
            prev_slot.next = slot.next;
        } else {
            self.head = slot.next;
        }
        if let Some(next_idx) = slot.next
            && let Some(Some(next_slot)) = self.slots.get_mut(next_idx)
        {
            next_slot.prev = slot.prev;
        } else {
            self.tail = slot.prev;
        }
        Some((slot.key, slot.value))
    }
}

pub(crate) struct LruIter<'a, K, V> {
    slots: &'a [Option<Slot<K, V>>],
    next: Option<usize>,
}

impl<'a, K, V> Iterator for LruIter<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        let index = self.next?;
        let slot = self.slots.get(index)?.as_ref()?;
        self.next = slot.next;
        Some((&slot.key, &slot.value))
    }
}

pub(crate) struct LruRevIter<'a, K, V> {
    slots: &'a [Option<Slot<K, V>>],
    prev: Option<usize>,
}

impl<'a, K, V> Iterator for LruRevIter<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        let index = self.prev?;
        let slot = self.slots.get(index)?.as_ref()?;
        self.prev = slot.prev;
        Some((&slot.key, &slot.value))
    }
}

/// Errors decoding or loading a [`Snapshot`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SketchError {
    /// The encoded payload does not start with the `NLHS` magic header.
    #[error("resource sketch snapshot: not a snapshot")]
    InvalidMagic,
    /// The snapshot format version is not supported.
    #[error("resource sketch snapshot: unsupported version {version}")]
    UnsupportedVersion {
        /// Version byte found in the header.
        version: u8,
    },
    /// No dimension's sampler generation matches [`ResourceGenerations::CURRENT`].
    #[error(
        "resource sketch snapshot: incompatible sampler generations {found} (expected {expected})"
    )]
    IncompatibleSampler {
        /// Sampler generations in the snapshot.
        found: ResourceGenerations,
        /// Current sampler generations.
        expected: ResourceGenerations,
    },
    /// The encoded entry count exceeds the caller's budget or payload bounds.
    #[error("resource sketch snapshot: entry count exceeds budget or payload")]
    InvalidEntryCount,
    /// A key tag byte is unknown.
    #[error("resource sketch snapshot: unknown key tag {tag}")]
    UnknownKeyTag {
        /// Key tag byte found.
        tag: u8,
    },
    /// A string field is not valid UTF-8.
    #[error("resource sketch snapshot: invalid UTF-8 string")]
    InvalidUtf8,
    /// A histogram declares more nonzero buckets than it has.
    #[error("resource sketch snapshot: invalid histogram count {count}")]
    InvalidHistogramCount {
        /// Nonzero bucket count declared.
        count: usize,
    },
    /// A histogram entry names an out-of-range bucket index.
    #[error("resource sketch snapshot: invalid histogram bucket {bucket}")]
    InvalidHistogramBucket {
        /// Bucket index found.
        bucket: usize,
    },
    /// The payload ended before the declared fields finished.
    #[error("resource sketch snapshot: truncated at byte {offset}")]
    Truncated {
        /// Byte offset where decoding failed.
        offset: usize,
    },
    /// Unparsed trailing bytes remained after decoding all entries.
    #[error("resource sketch snapshot: {remaining} trailing bytes")]
    TrailingBytes {
        /// Number of trailing bytes.
        remaining: usize,
    },
}

/// What a measurement is filed under, chosen from what the client sent.
#[derive(Clone, Debug, Hash, Eq, PartialEq)]
pub enum SketchKey {
    /// The client named a target; `mnemonic` is `None` when it named no mnemonic.
    Target {
        /// Target label.
        target: Arc<str>,
        /// Optional action mnemonic.
        mnemonic: Option<Arc<str>>,
    },
    /// Exact resource history for target-less requests.
    Mnemonic {
        /// Action mnemonic.
        mnemonic: Arc<str>,
    },
    /// The client named neither: the command digest as `<hash>/<size>` or `<hash>-<size>`.
    Command {
        /// Command digest string.
        digest: Arc<str>,
    },
}

impl SketchKey {
    /// The key for an attempt: the target when the client sent one, else the mnemonic, else the
    /// command digest. Empty strings count as absent.
    #[must_use]
    pub fn for_attempt(target: Option<&str>, mnemonic: Option<&str>, command_digest: &str) -> Self {
        let target = target.filter(|s| !s.is_empty());
        let mnemonic = mnemonic.filter(|s| !s.is_empty());
        match (target, mnemonic) {
            (Some(target), mnemonic) => Self::Target {
                target: Arc::from(target),
                mnemonic: mnemonic.map(Arc::from),
            },
            (None, Some(mnemonic)) => Self::Mnemonic {
                mnemonic: Arc::from(mnemonic),
            },
            (None, None) => Self::Command {
                digest: Arc::from(command_digest),
            },
        }
    }

    /// Returns which `LRU` family owns this key.
    #[must_use]
    pub const fn family(&self) -> Family {
        match self {
            Self::Target { .. } => Family::Target,
            Self::Mnemonic { .. } => Family::Mnemonic,
            Self::Command { .. } => Family::Command,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SiblingKey {
    package: Option<Arc<str>>,
    mnemonic: Arc<str>,
}

impl SiblingKey {
    fn for_target(target: &str, mnemonic: &Arc<str>) -> [Option<Self>; 2] {
        let package = target.rsplit_once(':').and_then(|(package, name)| {
            let (repository, _) = package.split_once("//")?;
            ((!name.is_empty()) && (repository.is_empty() || repository.starts_with('@'))).then(
                || Self {
                    package: Some(Arc::from(package)),
                    mnemonic: Arc::clone(mnemonic),
                },
            )
        });
        [
            package,
            Some(Self {
                package: None,
                mnemonic: Arc::clone(mnemonic),
            }),
        ]
    }
}

struct SiblingIndex {
    groups: LruMap<SiblingKey, Vec<Arc<str>>>,
    tuning: SiblingHistoryTuning,
    payload_limit: u64,
    slot_charge: u64,
    bytes: u64,
}

/// Reserve table and slab slack even when evictions leave their backing allocations empty.
const SIBLING_SLOT_BYTES: u64 = (4
    * (size_of::<Option<Slot<SiblingKey, Vec<Arc<str>>>>>()
        + size_of::<(SiblingKey, usize)>()
        + size_of::<usize>()
        + 1)) as u64;

const fn label_charge(label: &str) -> u64 {
    label.len() as u64 + 32
}

impl SiblingIndex {
    fn new(tuning: SiblingHistoryTuning, allowance: u64) -> Self {
        let affordable =
            usize::try_from(allowance / (2 * SIBLING_SLOT_BYTES)).unwrap_or(usize::MAX);
        let capacity = tuning
            .max_cohorts()
            .min(NonZeroUsize::new(affordable).unwrap_or(NonZeroUsize::MIN));
        let slot_charge = (capacity.get() as u64 * SIBLING_SLOT_BYTES).min(allowance);
        Self {
            groups: LruMap::new(capacity),
            tuning,
            payload_limit: allowance - slot_charge,
            slot_charge,
            bytes: 0,
        }
    }

    fn charge(&self, key: &SiblingKey, targets: &[Arc<str>]) -> u64 {
        let labels = targets
            .iter()
            .map(|target| label_charge(target))
            .sum::<u64>();
        (usize::from(self.tuning.max_targets().get()) * size_of::<Arc<str>>()) as u64
            + labels
            + label_charge(&key.mnemonic)
            + key.package.as_deref().map_or(0, label_charge)
    }

    fn remember(&mut self, key: SiblingKey, target: &Arc<str>) {
        if self.charge(&key, std::slice::from_ref(target)) > self.payload_limit {
            return;
        }
        let target_limit = usize::from(self.tuning.max_targets().get());
        let mut targets = self.groups.pop(&key).map_or_else(
            || Vec::with_capacity(target_limit),
            |targets| {
                self.bytes -= self.charge(&key, &targets);
                targets
            },
        );
        if let Some(index) = targets.iter().position(|existing| existing == target) {
            targets.remove(index);
        } else if targets.len() == target_limit {
            targets.remove(0);
        }
        targets.push(Arc::clone(target));
        let mut charge = self.charge(&key, &targets);
        let mut discard = 0;
        for oldest in &targets {
            if charge <= self.payload_limit {
                break;
            }
            charge -= label_charge(oldest);
            discard += 1;
        }
        targets.drain(..discard);
        while charge > self.payload_limit - self.bytes
            || self.groups.len() == self.groups.cap().get()
        {
            let Some((removed, members)) = self.groups.pop_lru() else {
                break;
            };
            self.bytes -= self.charge(&removed, &members);
        }
        self.groups.put(key, targets);
        self.bytes += charge;
    }
}

/// The three independent `LRU` families so a flood of nameless actions cannot evict target keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Family {
    /// Target-keyed entries.
    Target,
    /// Exact target-less mnemonic entries.
    Mnemonic,
    /// Command-digest entries.
    Command,
}

impl Family {
    /// All families in canonical index order.
    pub const ALL: [Self; 3] = [Self::Target, Self::Mnemonic, Self::Command];

    /// Stable human-readable family name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Target => "target",
            Self::Mnemonic => "mnemonic",
            Self::Command => "command",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Target => 0,
            Self::Mnemonic => 1,
            Self::Command => 2,
        }
    }
}

/// Index of the bucket holding the selected percentile across `a` and `b` combined, if any.
fn percentile_bucket(a: &[u64], b: &[u64], percentile: Percent) -> Option<usize> {
    let total: u128 = a.iter().chain(b).map(|&n| u128::from(n)).sum();
    if total == 0 {
        return None;
    }
    let target = (total * u128::from(percentile.get())).div_ceil(100);
    let mut seen = 0_u128;
    for (i, (&x, &y)) in a.iter().zip(b).enumerate() {
        seen += u128::from(x) + u128::from(y);
        if seen >= target {
            return Some(i);
        }
    }
    None
}

/// Upper edges of the finite `CPU` buckets: `250 * 2^(i / 4)` millicores for bucket `i`.
const CPU_EDGES: [u64; CPU_HIST_BUCKETS - 1] = {
    // 2^(r / 4) for r in 0..4, scaled by 1e9.
    const QUARTER_STEPS: [u64; 4] = [1_000_000_000, 1_189_207_115, 1_414_213_562, 1_681_792_831];
    let mut edges = [0_u64; CPU_HIST_BUCKETS - 1];
    let mut i = 0;
    while i < edges.len() {
        edges[i] = ((CPU_BASE_MILLICORES * QUARTER_STEPS[i % 4]) << (i / 4)) / 1_000_000_000;
        i += 1;
    }
    edges
};

/// A geometric `CPU` histogram: four buckets per octave, so a bucket's geometric midpoint is
/// within 2^(1/8) - 1 (about 9.1%) of any sample it holds.
///
/// Bucket `0` holds values under `250` millicores, bucket `i` holds `[CPU_EDGES[i - 1],
/// CPU_EDGES[i])`, and the last bucket saturates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CpuHist(pub [u64; CPU_HIST_BUCKETS]);

impl CpuHist {
    /// Returns the bucket index for `millicores`.
    #[must_use]
    pub fn bucket(millicores: u64) -> usize {
        CPU_EDGES.partition_point(|&edge| edge <= millicores)
    }

    /// Records one weighted observation into its bucket (saturating).
    pub fn add(&mut self, millicores: u64, weight: u64) {
        let bucket = &mut self.0[Self::bucket(millicores)];
        *bucket = bucket.saturating_add(weight);
    }

    fn decay(&mut self, bits: Option<u32>) {
        for weight in &mut self.0 {
            *weight = bits.and_then(|s| weight.checked_shr(s)).unwrap_or(0);
        }
    }

    fn scale(&mut self, unit: u64) {
        for weight in &mut self.0 {
            *weight = weight.saturating_mul(unit);
        }
    }

    /// Returns the total weight across all buckets.
    #[must_use]
    pub fn total(&self) -> u64 {
        self.0.iter().fold(0_u64, |sum, &n| sum.saturating_add(n))
    }

    /// Representative value of the selected percentile bucket across `self` and `other`
    /// combined, or `0` when empty.
    ///
    /// A finite bucket `[lower, upper)` is represented by its geometric midpoint, the integer
    /// square root of `lower * upper` (computed exactly in `u128`, rounded down, hence within
    /// `[lower, upper)`), so the reservation headroom is the only systematic margin. Bucket `0`
    /// has no positive lower bound and is represented by its upper edge; the saturating bucket
    /// has no upper edge and is unbounded. Callers cap the result by the exact maximum.
    #[must_use]
    pub fn percentile_midpoint_with(&self, other: &Self, percentile: Percent) -> u64 {
        percentile_bucket(&self.0, &other.0, percentile).map_or(0, |i| match i {
            0 => CPU_EDGES[0],
            i if i >= CPU_EDGES.len() => u64::MAX,
            i => {
                let product = u128::from(CPU_EDGES[i - 1]) * u128::from(CPU_EDGES[i]);
                u64::try_from(product.isqrt()).unwrap_or(u64::MAX)
            }
        })
    }
}

impl Default for CpuHist {
    fn default() -> Self {
        Self([0; CPU_HIST_BUCKETS])
    }
}

/// A log2 histogram matching the rollup buckets (`0`: `< 1000`, `i`: `[1000*2^(i-1), 1000*2^i)`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Hist(pub [u64; HIST_BUCKETS]);

impl Hist {
    /// Returns the bucket index for `value`.
    #[must_use]
    pub fn bucket(value: u64) -> usize {
        if value < 1000 {
            return 0;
        }
        let exponent = usize::try_from((value / 1000).ilog2()).unwrap_or(HIST_BUCKETS) + 1;
        exponent.min(HIST_BUCKETS - 1)
    }

    /// Records one weighted observation into its log2 bucket (saturating).
    pub fn add(&mut self, value: u64, weight: u64) {
        let bucket = &mut self.0[Self::bucket(value)];
        *bucket = bucket.saturating_add(weight);
    }

    /// Subtracts `weight` of an observation of `value` from its log2 bucket (saturating).
    fn remove(&mut self, value: u64, weight: u64) {
        let bucket = &mut self.0[Self::bucket(value)];
        *bucket = bucket.saturating_sub(weight);
    }

    fn decay(&mut self, bits: Option<u32>) {
        for weight in &mut self.0 {
            *weight = bits.and_then(|s| weight.checked_shr(s)).unwrap_or(0);
        }
    }

    fn scale(&mut self, unit: u64) {
        for weight in &mut self.0 {
            *weight = weight.saturating_mul(unit);
        }
    }

    /// Returns the total weight across all buckets.
    #[must_use]
    pub fn total(&self) -> u64 {
        self.0.iter().fold(0_u64, |sum, &n| sum.saturating_add(n))
    }

    /// Upper bound of the bucket containing the 95th percentile sample, or `0` when empty.
    #[must_use]
    pub fn p95_upper(&self) -> u64 {
        self.p95_upper_with(&Self::default())
    }

    /// Upper bound of the 95th percentile bucket across `self` and `other` combined.
    #[must_use]
    pub fn p95_upper_with(&self, other: &Self) -> u64 {
        self.percentile_upper_with(other, Percent::from_percent(95))
    }

    /// Upper bound of the selected percentile bucket across `self` and `other` combined.
    #[must_use]
    pub fn percentile_upper_with(&self, other: &Self, percentile: Percent) -> u64 {
        percentile_bucket(&self.0, &other.0, percentile).map_or(0, |i| 1000_u64 << i)
    }
}

/// Samples collected during a single half-window: histograms and exact maxima.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Half {
    /// Peak memory samples in `KiB`.
    pub memory: Hist,
    /// Learned CPU samples in millicores, one per completed attempt (see
    /// [`Observation::cpu_millicores`]).
    pub cpu: CpuHist,
    /// Peak private disk samples in `KiB`.
    pub disk: Hist,
    /// Exact maximum memory peak in `KiB`.
    pub max_memory_kb: u64,
    /// Exact maximum learned CPU in millicores.
    pub max_cpu_millicores: u64,
    /// Exact maximum disk peak in `KiB`.
    pub max_disk_kb: u64,
}

impl Half {
    fn decay(&mut self, bits: Option<u32>) {
        self.memory.decay(bits);
        self.cpu.decay(bits);
        self.disk.decay(bits);
    }

    fn scale(&mut self, unit: u64) {
        self.memory.scale(unit);
        self.cpu.scale(unit);
        self.disk.scale(unit);
    }

    fn is_empty(&self) -> bool {
        self.max_memory_kb == 0
            && self.max_cpu_millicores == 0
            && self.max_disk_kb == 0
            && self.memory.total() == 0
            && self.cpu.total() == 0
            && self.disk.total() == 0
    }
}

/// Learned measurements for one key across two half-windows.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Entry {
    /// Cumulative number of samples recorded for this entry.
    pub samples: u32,
    /// Current half-window samples.
    pub current: Half,
    /// Previous half-window samples.
    pub previous: Half,
    /// Unix seconds of the most recent sample.
    pub last_seen_s: u64,
    /// Half-window period index `now_s / (window_s / 2)` for `current`.
    pub period: u64,
    /// Whether this entry came from a hints seed (replaced whole by the first real sample).
    pub seeded: bool,
    /// Transient identity, assigned whenever the entry enters the sketch and never encoded: an
    /// operation's contribution to an earlier entry of the same key never touches this one.
    lineage: u64,
}

/// How an observed attempt ended, which decides what its CPU and peaks teach.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Ending {
    /// The process ended on its own, with any exit code: its CPU and peaks are measurements.
    #[default]
    Exited,
    /// The attempt was cancelled, hit its deadline, or was killed at a peak within the
    /// reservation it was assigned: its CPU and peaks are truncated and teach nothing.
    Stopped,
    /// A resource kill (bypasses command probation). It teaches only the killed `resource`, and
    /// only as a lower bound: the operation needed more than `exceeded_kb`. Its CPU and other
    /// peaks are truncated and teach nothing.
    Killed {
        /// The resource the attempt was killed for.
        resource: KillResource,
        /// What the attempt provably exceeded, in `KiB`: the peak of `resource` it reached past
        /// its assigned reservation or, unmeasured, that reservation.
        exceeded_kb: NonZeroU64,
    },
}

/// One attempt's resource measurements passed to [`ResourceSketch::observe`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Observation {
    /// Peak memory observed in `KiB`; a measurement only when the attempt exited.
    pub peak_memory_kb: u64,
    /// CPU millicores: the attempt's lifetime average, or `None` when the worker did not measure
    /// CPU or co-residents starved the attempt below its assigned CPU reservation for at least 15%
    /// of its sampled lifetime (ADR-73). Only an attempt that exited contributes it (see
    /// [`Self::learned_cpu_millicores`]).
    pub cpu_millicores: Option<u64>,
    /// Peak disk observed in `KiB`; a measurement only when the attempt exited.
    pub peak_disk_kb: u64,
    /// How the attempt ended, which decides what its peaks teach (see [`Ending`]).
    pub ending: Ending,
    /// Observation timestamp in seconds since the Unix epoch.
    pub now_s: u64,
}

impl Observation {
    /// The CPU this observation teaches: its measurement when the attempt exited on its own, as a
    /// stopped or killed attempt's CPU is truncated like its peaks.
    #[must_use]
    pub fn learned_cpu_millicores(&self) -> Option<u64> {
        self.cpu_millicores
            .filter(|_| matches!(self.ending, Ending::Exited))
    }
}

/// The one memory sample and one disk sample an operation contributes to its key's history.
///
/// A killed attempt contributes the peak it reached as a lower bound; a later attempt of the same
/// operation raises that sample rather than adding another, and never lowers it. An escalation
/// chain therefore counts once, and no success erases what a kill proved: the sample ages out
/// with its half-window like any other. This is the Kubernetes VPA recommender's treatment of an
/// OOM, an extra peak sample that a larger peak in the same aggregation interval replaces, with
/// the operation as the interval. The caller keeps one per operation, starting from `default()`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OperationPeaks {
    memory: Contribution,
    disk: Contribution,
}

/// One sample an operation contributed: its value, its observation timestamp in Unix seconds
/// (which names both its half-window period `at / half_s` and its decayed weight), and the
/// identity of the entry it went to.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Contribution {
    kb: u64,
    at: u64,
    lineage: u64,
}

/// What a key's running attempts measure now, bounding its reservation until they end: the
/// largest of each dimension over them, so an attempt's contribution ends with it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LiveUsage {
    /// The largest current CPU estimate of a running attempt in millicores, zero when none
    /// reported one.
    pub cpu_millicores: u64,
    /// The largest working set a running attempt reached, in `KiB`.
    pub memory_kb: u64,
}

/// A reservation shaped from an [`Entry`]. Zero memory or disk indicates an unstated dimension.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Shaped {
    /// CPU reservation in millicores, or `None` when no natural exit has measured CPU.
    pub cpu_count: Option<u64>,
    /// Memory reservation in `KiB`.
    pub memory_kb: u64,
    /// Measured memory demand before reservation headroom.
    pub memory_demand: MemoryDemand,
    /// Disk reservation in `KiB`.
    pub disk_kb: u64,
    /// Optional matched size class name.
    pub class: Option<String>,
}

/// Measured memory demand of an action family before reservation headroom.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryDemand {
    /// The larger of the capped p95 peak and the live peak, in `KiB`.
    pub kb: u64,
}

impl MemoryDemand {
    /// Whether `usable_kb` of memory per instance holds this demand. A kill's sample sits one
    /// `KiB` above the peak it reached, so memory equal to that peak never holds it.
    #[must_use]
    pub const fn fits(self, usable_kb: u64) -> bool {
        self.kb <= usable_kb
    }
}

/// A named point on a fleet's size ladder (optional; zero leaves a dimension unstated).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SizeClass {
    /// Class name.
    pub name: String,
    /// CPU reservation in millicores.
    pub cpu_count: u64,
    /// Memory reservation in `KiB`.
    pub memory_kb: u64,
    /// Disk reservation in `KiB`.
    pub disk_kb: u64,
}

/// Policy parameters governing how [`ResourceSketch::shape`] computes reservations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Policy {
    /// Percentage headroom added on top of learned statistics.
    pub headroom_percent: u64,
    /// Percentile of learned CPU millicores used for CPU reservations.
    pub cpu_reservation_percentile: Percent,
    /// Optional ascending size classes.
    pub classes: Vec<SizeClass>,
    /// Whether the fleet reserves CPU.
    pub reserve_cpu: bool,
    /// Whether the fleet reserves memory.
    pub reserve_memory: bool,
    /// Whether the fleet reserves disk.
    pub reserve_disk: bool,
    /// Smallest learned CPU reservation in millicores. A measured action never reserves less.
    pub min_cpu_millicores: NonZeroU64,
}

/// Per-family key capacities derived from a byte budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Budget {
    /// Capacity of the `Target` family.
    pub target: usize,
    /// Capacity of the `Mnemonic` family.
    pub mnemonic: usize,
    /// Capacity of the `Command` family.
    pub command: usize,
    /// Capacity of the `Command` probation cache.
    pub probation: usize,
}

impl Budget {
    /// Computes per-family entry limits from a total memory budget in bytes.
    ///
    /// Reserves three quarters for snapshot encoding/loading and transient storage; of the
    /// resident quarter, 10% funds probation and the remainder splits 80/10/10.
    #[must_use]
    pub fn from_bytes(bytes: u64) -> Self {
        Self::from_resident(Self::resident_bytes(bytes))
    }

    const fn resident_bytes(bytes: u64) -> u64 {
        bytes.saturating_sub(FIXED_BYTES) / 4
    }

    fn from_resident(resident: u64) -> Self {
        let probation = resident / 10;
        let entries = usize::try_from((resident - probation) / ENTRY_BYTES).unwrap_or(usize::MAX);
        let tenth = entries / 10;
        Self {
            target: (entries - 2 * tenth).max(1),
            mnemonic: tenth.max(1),
            command: tenth.max(1),
            probation: usize::try_from(probation / PROBATION_ENTRY_BYTES)
                .unwrap_or(usize::MAX)
                .max(1),
        }
    }
}

/// Occupancy and eviction counters across all shards.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Current entry counts per family (`[Target, Mnemonic, Command]`).
    pub entries: [usize; 3],
    /// Configured capacity per family.
    pub capacity: [usize; 3],
    /// Cumulative evictions per family.
    pub evictions: [u64; 3],
    /// Cumulative recorded observations per family.
    pub samples: [u64; 3],
    /// Current entries in the command probation cache.
    pub probation: usize,
}

struct Inner {
    families: [LruMap<SketchKey, Entry>; 3],
    /// The last [`Entry`] identity this shard assigned.
    lineage: u64,
    probation: LruMap<Arc<str>, ()>,
    evictions: [u64; 3],
    samples: [u64; 3],
    bytes: [u64; 3],
    probation_bytes: u64,
}

fn key_bytes(key: &SketchKey) -> u64 {
    match key {
        SketchKey::Target { target, mnemonic } => {
            (target.len() + mnemonic.as_ref().map_or(0, |m| m.len())) as u64
        }
        SketchKey::Mnemonic { mnemonic } => mnemonic.len() as u64,
        SketchKey::Command { digest } => digest.len() as u64,
    }
}

fn entry_charge(key: &SketchKey) -> u64 {
    ENTRY_BYTES - HASH_SLOT_BYTES - 256 + key_bytes(key)
}

const fn probation_charge(digest: &str) -> u64 {
    PROBATION_ENTRY_BYTES - HASH_SLOT_BYTES - 128 + digest.len() as u64
}

impl Inner {
    /// Inserts `entry` under a fresh identity, evicting least recently used entries to fit, and
    /// returns it when it was kept.
    fn insert(&mut self, key: SketchKey, mut entry: Entry) -> Option<&mut Entry> {
        // Snapshot strings use u32 lengths; never retain a key that would be truncated.
        let encodable = match &key {
            SketchKey::Target { target, mnemonic } => {
                u32::try_from(target.len()).is_ok()
                    && mnemonic
                        .as_ref()
                        .is_none_or(|value| u32::try_from(value.len()).is_ok())
            }
            SketchKey::Mnemonic { mnemonic } => u32::try_from(mnemonic.len()).is_ok(),
            SketchKey::Command { digest } => u32::try_from(digest.len()).is_ok(),
        };
        if !encodable {
            return None;
        }
        let i = key.family().index();
        let map = &mut self.families[i];
        let allowance = map.cap().get() as u64 * (ENTRY_BYTES - HASH_SLOT_BYTES);
        let charge = entry_charge(&key);
        if charge > allowance {
            return None;
        }
        while self.bytes[i] + charge > allowance || map.len() == map.cap().get() {
            let Some((removed, _)) = map.pop_lru() else {
                break;
            };
            self.bytes[i] -= entry_charge(&removed);
            self.evictions[i] += 1;
        }
        self.lineage += 1;
        entry.lineage = self.lineage;
        map.put(key, entry);
        self.bytes[i] += charge;
        map.front_mut()
    }

    fn remember_probation(&mut self, digest: Arc<str>) {
        let allowance =
            self.probation.cap().get() as u64 * (PROBATION_ENTRY_BYTES - HASH_SLOT_BYTES);
        let charge = probation_charge(&digest);
        if charge > allowance {
            return;
        }
        while self.probation_bytes + charge > allowance
            || self.probation.len() == self.probation.cap().get()
        {
            let Some((removed, ())) = self.probation.pop_lru() else {
                break;
            };
            self.probation_bytes -= probation_charge(&removed);
        }
        self.probation.put(digest, ());
        self.probation_bytes += charge;
    }
}

/// Bounded per-key resource measurement sketch across three `LRU` families.
pub struct ResourceSketch {
    shards: Box<[Inner]>,
    siblings: SiblingIndex,
    hasher: BuildHasherDefault<DefaultHasher>,
    policy: Policy,
    window: Duration,
    half_life: Duration,
    budget: Budget,
}

impl std::fmt::Debug for ResourceSketch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResourceSketch")
            .field("budget", &self.budget)
            .field("window", &self.window)
            .field("half_life", &self.half_life)
            .field("shards", &self.shards.len())
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

fn cache(capacity: usize) -> LruMap<SketchKey, Entry> {
    LruMap::new(NonZeroUsize::new(capacity.max(1)).unwrap_or(NonZeroUsize::MIN))
}

impl ResourceSketch {
    /// Creates a new sketch using the default [`SHARDS`] count.
    #[must_use]
    pub fn new(policy: Policy, budget: Budget, window: Duration, half_life: Duration) -> Self {
        Self::with_shards(policy, budget, window, half_life, SHARDS)
    }

    /// Creates a sketch distributed across `shards` (clamped to `1..=SHARDS` and the minimum
    /// family capacity). Passing `1` yields a single deterministic `LRU` order.
    #[must_use]
    pub fn with_shards(
        policy: Policy,
        budget: Budget,
        window: Duration,
        half_life: Duration,
        shards: usize,
    ) -> Self {
        let tuning = SiblingHistoryTuning::default();
        let siblings = SiblingIndex::new(tuning, tuning.max_bytes().as_u64());
        Self::with_index(policy, budget, window, half_life, shards, siblings)
    }

    pub(crate) fn for_actions(policy: Policy, actions: &ActionsConfig) -> Self {
        let resident = Budget::resident_bytes(actions.history_memory_budget.as_units());
        let tuning = actions.history_siblings;
        let allowance = tuning.max_bytes().as_u64().min(resident / 8);
        let budget = Budget::from_resident(resident - allowance);
        Self::with_index(
            policy,
            budget,
            actions.history_window.get(),
            actions.history_half_life.get(),
            SHARDS,
            SiblingIndex::new(tuning, allowance),
        )
    }

    fn with_index(
        policy: Policy,
        budget: Budget,
        window: Duration,
        half_life: Duration,
        shards: usize,
        siblings: SiblingIndex,
    ) -> Self {
        let shards = shards.clamp(1, SHARDS).min(
            budget
                .target
                .min(budget.mnemonic)
                .min(budget.command)
                .min(budget.probation)
                .max(1),
        );
        let per = |capacity: usize, shard: usize| {
            (capacity / shards + usize::from(shard < capacity % shards)).max(1)
        };
        let inners = (0..shards)
            .map(|shard| Inner {
                families: [
                    cache(per(budget.target, shard)),
                    cache(per(budget.mnemonic, shard)),
                    cache(per(budget.command, shard)),
                ],
                probation: LruMap::new(
                    NonZeroUsize::new(per(budget.probation, shard)).unwrap_or(NonZeroUsize::MIN),
                ),
                lineage: 0,
                evictions: [0; 3],
                samples: [0; 3],
                bytes: [0; 3],
                probation_bytes: 0,
            })
            .collect();
        Self {
            shards: inners,
            siblings,
            hasher: BuildHasherDefault::default(),
            policy,
            window,
            half_life,
            budget,
        }
    }

    fn shard_index(&self, key: &SketchKey) -> usize {
        let hash = self.hasher.hash_one(key);
        usize::try_from(hash % self.shards.len() as u64).unwrap_or(0)
    }

    fn shard_mut(&mut self, key: &SketchKey) -> &mut Inner {
        let index = self.shard_index(key);
        &mut self.shards[index]
    }

    const fn window_s(&self) -> u64 {
        self.window.as_secs()
    }

    const fn half_life_s(&self) -> u64 {
        let secs = self.half_life.as_secs();
        if secs == 0 { 1 } else { secs }
    }

    /// Returns the shaping policy.
    #[must_use]
    pub const fn policy(&self) -> &Policy {
        &self.policy
    }

    /// Returns the family capacities.
    #[must_use]
    pub const fn budget(&self) -> Budget {
        self.budget
    }

    /// Returns the retention window.
    #[must_use]
    pub const fn window(&self) -> Duration {
        self.window
    }

    /// Returns the recency half-life.
    #[must_use]
    pub const fn half_life(&self) -> Duration {
        self.half_life
    }

    /// Removes all learned entries and probation while retaining cumulative statistics.
    pub fn clear(&mut self) {
        self.siblings.groups.clear();
        self.siblings.bytes = 0;
        for inner in &mut self.shards {
            for family in &mut inner.families {
                family.clear();
            }
            inner.probation.clear();
            inner.bytes = [0; 3];
            inner.probation_bytes = 0;
        }
    }

    /// Records one attempt observation of the operation whose contribution is `peaks`.
    ///
    /// A `Command` key with no entry yet goes on probation on its first non-killed sighting and
    /// is recorded on its second sighting or on a kill. Observations, kills included, stay
    /// scoped to `key`. Returns whether a sample was recorded.
    pub fn observe(
        &mut self,
        key: SketchKey,
        observation: &Observation,
        peaks: &mut OperationPeaks,
    ) -> bool {
        let candidate = observation
            .learned_cpu_millicores()
            .is_some_and(|cpu| cpu > 0)
            .then(|| key.clone());
        let recorded = self.record_key(key, observation, peaks);
        if recorded && let Some(candidate) = candidate {
            self.index_sibling(&candidate);
        }
        recorded
    }

    fn index_sibling(&mut self, key: &SketchKey) {
        if let SketchKey::Target {
            target,
            mnemonic: Some(mnemonic),
        } = key
        {
            for group in SiblingKey::for_target(target, mnemonic)
                .into_iter()
                .skip(usize::from(self.siblings.groups.cap().get() == 1))
                .flatten()
            {
                self.siblings.remember(group, target);
            }
        }
    }

    pub(crate) fn sibling_cpu(&self, target: &str, mnemonic: &str, now_s: u64) -> Option<u64> {
        if !self.policy.reserve_cpu {
            return None;
        }
        let mnemonic: Arc<str> = Arc::from(mnemonic);
        let window_s = self.window_s();
        let period = now_s / Entry::half_s(window_s);
        let cutoff = now_s.saturating_sub(window_s);
        let percentile = self.policy.cpu_reservation_percentile;
        for group in SiblingKey::for_target(target, &mnemonic)
            .into_iter()
            .flatten()
        {
            let Some(targets) = self.siblings.groups.peek(&group) else {
                continue;
            };
            let mut values = [0; u8::MAX as usize];
            let mut count = 0;
            for sibling in targets.iter().filter(|sibling| sibling.as_ref() != target) {
                let key = SketchKey::Target {
                    target: Arc::clone(sibling),
                    mnemonic: Some(Arc::clone(&mnemonic)),
                };
                let Some(entry) =
                    self.shards[self.shard_index(&key)].families[Family::Target.index()].peek(&key)
                else {
                    continue;
                };
                if entry.seeded || entry.last_seen_s < cutoff {
                    continue;
                }
                let value = entry.completed_cpu_at(period, percentile).unwrap_or(0);
                if value > 0 {
                    values[count] = value;
                    count += 1;
                }
            }
            if count >= usize::from(self.siblings.tuning.min_targets().get()) {
                let values = &mut values[..count];
                let percentile = percentile.min(self.siblings.tuning.percentile_cap());
                let rank = (count * usize::from(percentile.get())).div_ceil(100);
                let (_, selected, _) = values.select_nth_unstable(rank - 1);
                return Some((*selected).max(self.policy.min_cpu_millicores.get()));
            }
        }
        None
    }

    fn record_key(
        &mut self,
        key: SketchKey,
        observation: &Observation,
        peaks: &mut OperationPeaks,
    ) -> bool {
        let family = key.family();
        let window_s = self.window_s();
        let half_life_s = self.half_life_s();
        let inner = self.shard_mut(&key);
        if let SketchKey::Command { digest } = &key
            && !inner.families[family.index()].contains(&key)
            && !matches!(observation.ending, Ending::Killed { .. })
        {
            if inner.probation.pop(digest).is_some() {
                inner.probation_bytes -= probation_charge(digest);
            } else {
                inner.remember_probation(digest.clone());
                return false;
            }
        }
        inner.samples[family.index()] += 1;
        let entry = if inner.families[family.index()].contains(&key) {
            inner.families[family.index()].get_mut(&key)
        } else {
            inner.insert(key, Entry::default())
        };
        let Some(entry) = entry else {
            return false;
        };
        entry.record(observation, window_s, half_life_s, peaks);
        true
    }

    /// Inserts a seeded entry when `key` has no existing entry.
    pub fn seed(&mut self, key: SketchKey, entry: Entry) -> bool {
        let family = key.family();
        let inner = self.shard_mut(&key);
        if inner.families[family.index()].contains(&key) {
            return false;
        }
        inner.insert(key, entry).is_some()
    }

    /// Looks up `key`, promoting it to most recently used if present and unexpired.
    ///
    /// Expired entries are dropped.
    pub fn lookup(&mut self, key: &SketchKey, now_s: u64) -> Option<Entry> {
        let window_s = self.window_s();
        let cutoff = now_s.saturating_sub(window_s);
        let inner = self.shard_mut(key);
        let map = &mut inner.families[key.family().index()];
        let entry = map.get(key)?;
        if !entry.seeded && entry.last_seen_s < cutoff {
            map.pop(key);
            inner.bytes[key.family().index()] -= entry_charge(key);
            return None;
        }
        Some(entry.clone())
    }

    /// Shapes a reservation from `entry`, bounded by the `live` usage of its key's running
    /// attempts, using this sketch's [`Policy`].
    #[must_use]
    pub fn shape(&self, entry: &Entry, live: LiveUsage) -> Shaped {
        shape(&self.policy, entry, live)
    }

    /// Returns aggregate occupancy, capacity, sample, and eviction counters.
    #[must_use]
    pub fn stats(&self) -> Stats {
        let mut stats = Stats::default();
        for inner in &self.shards {
            stats.probation += inner.probation.len();
            for family in Family::ALL {
                let i = family.index();
                stats.entries[i] += inner.families[i].len();
                stats.capacity[i] += inner.families[i].cap().get();
                stats.evictions[i] += inner.evictions[i];
                stats.samples[i] += inner.samples[i];
            }
        }
        stats
    }

    /// Ages every entry to `now_s` and drops non-seeded entries older than the window.
    ///
    /// Returns the number of dropped keys.
    pub fn age_out(&mut self, now_s: u64) -> usize {
        let window_s = self.window_s();
        let cutoff = now_s.saturating_sub(window_s);
        let mut dropped = 0_usize;
        for inner in &mut self.shards {
            for family in Family::ALL {
                let map = &mut inner.families[family.index()];
                let mut stale = Vec::new();
                map.for_each_mut(|key, entry| {
                    if !entry.seeded && entry.last_seen_s < cutoff {
                        stale.push(key.clone());
                    } else {
                        entry.settle(now_s, window_s);
                    }
                });
                dropped += stale.len();
                let reclaimed = stale.iter().map(entry_charge).sum::<u64>();
                for key in stale {
                    map.pop(&key);
                }
                inner.bytes[family.index()] -= reclaimed;
            }
        }
        dropped
    }

    /// Visits all live entries, least recently used first within each shard and family, without
    /// cloning.
    pub(crate) fn for_each_live_entry(
        &self,
        now_s: u64,
        mut visit: impl FnMut(&SketchKey, &Entry),
    ) {
        let cutoff = now_s.saturating_sub(self.window_s());
        for inner in &self.shards {
            for map in &inner.families {
                for (key, entry) in map.iter_rev() {
                    if entry.seeded || (entry.samples > 0 && entry.last_seen_s >= cutoff) {
                        visit(key, entry);
                    }
                }
            }
        }
    }

    /// Captures all live entries, least recently used first within each shard and family, without
    /// their transient identities.
    #[must_use]
    pub fn snapshot(&self, now_s: u64) -> Snapshot {
        let mut entries = Vec::new();
        self.for_each_live_entry(now_s, |key, entry| {
            let mut entry = entry.clone();
            entry.lineage = 0;
            entries.push((key.clone(), entry));
        });
        Snapshot {
            generations: ResourceGenerations::CURRENT,
            written_at_s: now_s,
            entries,
        }
    }

    /// Upper bound in bytes on an encoded [`Snapshot`] produced by this sketch.
    #[must_use]
    pub const fn snapshot_byte_limit(&self) -> u64 {
        33 + (self.budget.target + self.budget.mnemonic + self.budget.command) as u64 * ENTRY_BYTES
    }

    /// Encodes all live entries directly into the `NLHS` binary format.
    #[must_use]
    pub fn encode_snapshot(&self, now_s: u64) -> Vec<u8> {
        let limit = self.snapshot_byte_limit();
        let mut bytes = Vec::with_capacity(usize::try_from(limit).unwrap_or(usize::MAX));
        Snapshot::encode_header_into(&mut bytes, ResourceGenerations::CURRENT, now_s, 0);
        let mut count = 0_u64;
        self.for_each_live_entry(now_s, |key, entry| {
            encode_entry(&mut bytes, key, entry);
            count += 1;
        });
        bytes[25..33].copy_from_slice(&count.to_le_bytes());
        bytes
    }

    /// Conservative resident memory estimate in bytes, including unused hash slots.
    #[must_use]
    pub fn charged_bytes(&self) -> u64 {
        let mut bytes = FIXED_BYTES + self.siblings.slot_charge + self.siblings.bytes;
        for inner in &self.shards {
            bytes += inner.bytes.iter().sum::<u64>() + inner.probation_bytes;
            bytes += (inner.families.iter().map(|m| m.cap().get()).sum::<usize>()
                + inner.probation.cap().get()) as u64
                * HASH_SLOT_BYTES;
        }
        bytes
    }

    /// Restores non-expired entries from `snapshot` without overwriting existing entries, clearing
    /// any dimension whose sampler generation does not match [`ResourceGenerations::CURRENT`].
    ///
    /// Returns the number of newly loaded entries.
    ///
    /// # Errors
    ///
    /// Returns [`SketchError::IncompatibleSampler`] if none of `snapshot.generations` match
    /// [`ResourceGenerations::CURRENT`].
    pub fn load(&mut self, snapshot: Snapshot, now_s: u64) -> Result<usize, SketchError> {
        self.load_for_generations(snapshot, now_s, ResourceGenerations::CURRENT)
    }

    pub(crate) fn load_for_generations(
        &mut self,
        snapshot: Snapshot,
        now_s: u64,
        expected: ResourceGenerations,
    ) -> Result<usize, SketchError> {
        if !snapshot.generations.any_matches(expected) {
            return Err(SketchError::IncompatibleSampler {
                found: snapshot.generations,
                expected,
            });
        }
        let cutoff = now_s.saturating_sub(self.window_s());
        let mut loaded = 0_usize;
        for (key, mut entry) in snapshot.entries {
            if !entry.seeded && entry.last_seen_s < cutoff {
                continue;
            }
            entry.retain_matching_generations(snapshot.generations, expected);
            if !entry.seeded && entry.is_empty() {
                continue;
            }
            let candidate = (!entry.seeded && entry.max_cpu_millicores() > 0).then(|| key.clone());
            let family = key.family();
            let inner = self.shard_mut(&key);
            if inner.families[family.index()].contains(&key) || inner.insert(key, entry).is_none() {
                continue;
            }
            if let Some(candidate) = candidate {
                self.index_sibling(&candidate);
            }
            loaded += 1;
        }
        Ok(loaded)
    }

    /// Returns up to `limit` shaped hint rows ordered most recently seen first.
    #[must_use]
    pub fn hints(&self, family: Option<Family>, limit: usize) -> Vec<HintRow> {
        let mut rows = Vec::new();
        for inner in &self.shards {
            for f in Family::ALL {
                if family.is_some_and(|wanted| wanted != f) {
                    continue;
                }
                for (key, entry) in inner.families[f.index()].iter().take(limit) {
                    rows.push(HintRow {
                        key: key.clone(),
                        shaped: self.shape(entry, LiveUsage::default()),
                        samples: entry.samples,
                        last_seen_s: entry.last_seen_s,
                        seeded: entry.seeded,
                    });
                }
            }
        }
        rows.sort_by_key(|row| std::cmp::Reverse(row.last_seen_s));
        rows.truncate(limit);
        rows
    }
}

/// One admin summary row pairing a [`SketchKey`] with its currently shaped reservation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HintRow {
    /// Entry key.
    pub key: SketchKey,
    /// Current shaped reservation.
    pub shaped: Shaped,
    /// Recorded sample count.
    pub samples: u32,
    /// Last observation time in Unix seconds.
    pub last_seen_s: u64,
    /// Whether this row came from a static seed.
    pub seeded: bool,
}

impl Entry {
    /// The CPU percentile of the attempts completed in the windows `period` reads, or `None`
    /// when none of them measured CPU, which differs from a measured `Some(0)`.
    fn completed_cpu_at(&self, period: u64, percentile: Percent) -> Option<u64> {
        let empty = CpuHist::default();
        let (previous, max) = match period.saturating_sub(self.period) {
            0 => (&self.previous.cpu, self.max_cpu_millicores()),
            1 => (&empty, self.current.max_cpu_millicores),
            _ => return None,
        };
        (self.current.cpu.total() > 0 || previous.total() > 0).then(|| {
            percentile_capped(
                self.current
                    .cpu
                    .percentile_midpoint_with(previous, percentile),
                max,
            )
        })
    }

    /// Maximum peak memory in `KiB` across both half-windows.
    #[must_use]
    pub fn max_memory_kb(&self) -> u64 {
        self.current.max_memory_kb.max(self.previous.max_memory_kb)
    }

    /// Maximum learned CPU in millicores across both half-windows.
    #[must_use]
    pub fn max_cpu_millicores(&self) -> u64 {
        self.current
            .max_cpu_millicores
            .max(self.previous.max_cpu_millicores)
    }

    /// Maximum peak disk in `KiB` across both half-windows.
    #[must_use]
    pub fn max_disk_kb(&self) -> u64 {
        self.current.max_disk_kb.max(self.previous.max_disk_kb)
    }

    /// 95th percentile memory bucket upper bound across both half-windows.
    #[must_use]
    pub fn memory_p95_upper(&self) -> u64 {
        self.current.memory.p95_upper_with(&self.previous.memory)
    }

    /// 95th percentile disk bucket upper bound across both half-windows.
    #[must_use]
    pub fn disk_p95_upper(&self) -> u64 {
        self.current.disk.p95_upper_with(&self.previous.disk)
    }

    /// Total memory weight retained across both half-windows (test-only).
    #[cfg(test)]
    #[must_use]
    pub(crate) fn memory_weight(&self) -> u64 {
        self.current
            .memory
            .total()
            .saturating_add(self.previous.memory.total())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.current.is_empty() && self.previous.is_empty()
    }

    /// Clears only the dimensions whose sampler generation does not match `expected`.
    pub(crate) fn retain_matching_generations(
        &mut self,
        found: ResourceGenerations,
        expected: ResourceGenerations,
    ) {
        for half in [&mut self.current, &mut self.previous] {
            if found.cpu != expected.cpu {
                half.cpu = CpuHist::default();
                half.max_cpu_millicores = 0;
            }
            if found.memory != expected.memory {
                half.memory = Hist::default();
                half.max_memory_kb = 0;
            }
            if found.disk != expected.disk {
                half.disk = Hist::default();
                half.max_disk_kb = 0;
            }
        }
    }

    fn half_s(window_s: u64) -> u64 {
        (window_s / 2).max(1)
    }

    fn half_for_period(&mut self, period: u64) -> Option<&mut Half> {
        match self.period.checked_sub(period) {
            Some(0) => Some(&mut self.current),
            Some(1) => Some(&mut self.previous),
            _ => None,
        }
    }

    /// Advances the reference epoch and `last_seen_s` to `now_s`, shifting retained bucket
    /// weights right by the number of whole half-lives elapsed.
    fn advance(&mut self, now_s: u64, half_life_s: u64) {
        let old_epoch = self.last_seen_s / half_life_s;
        let new_epoch = now_s / half_life_s;
        let shift = new_epoch.saturating_sub(old_epoch);
        if shift > 0 {
            let bits = u32::try_from(shift).ok();
            self.current.decay(bits);
            self.previous.decay(bits);
        }
        self.last_seen_s = self.last_seen_s.max(now_s);
    }

    /// Rotates half-windows to `now_s`. Seeded entries are left intact until their first real
    /// observation.
    pub fn settle(&mut self, now_s: u64, window_s: u64) {
        if self.seeded {
            return;
        }
        let period = now_s / Self::half_s(window_s);
        if period > self.period {
            if period == self.period + 1 {
                self.previous = std::mem::take(&mut self.current);
            } else {
                self.previous = Half::default();
                self.current = Half::default();
            }
            self.period = period;
        }
    }

    fn record(
        &mut self,
        observation: &Observation,
        window_s: u64,
        half_life_s: u64,
        peaks: &mut OperationPeaks,
    ) {
        if self.seeded {
            *self = Self {
                lineage: self.lineage,
                ..Self::default()
            };
        }
        let half_s = Self::half_s(window_s);
        let obs_period = observation.now_s / half_s;
        if self.samples == 0 {
            self.period = obs_period;
        }
        self.settle(observation.now_s, window_s);
        if self
            .period
            .checked_sub(obs_period)
            .is_none_or(|age| age > 1)
        {
            return;
        }
        self.advance(observation.now_s, half_life_s);
        self.samples = self.samples.saturating_add(1);
        let ref_epoch = self.last_seen_s / half_life_s;
        let weight = sample_weight(observation.now_s, ref_epoch, half_life_s);
        if let Some(millicores) = observation.learned_cpu_millicores()
            && let Some(half) = self.half_for_period(obs_period)
        {
            half.cpu.add(millicores, weight);
            half.max_cpu_millicores = half.max_cpu_millicores.max(millicores);
        }
        let (memory_kb, disk_kb) = match observation.ending {
            Ending::Exited => (observation.peak_memory_kb, observation.peak_disk_kb),
            Ending::Stopped => (0, 0),
            Ending::Killed {
                resource: KillResource::Memory,
                exceeded_kb,
            } => (beyond(exceeded_kb), 0),
            Ending::Killed {
                resource: KillResource::Disk,
                exceeded_kb,
            } => (0, beyond(exceeded_kb)),
        };
        if memory_kb > 0 {
            self.raise(
                &mut peaks.memory,
                memory_kb,
                observation.now_s,
                half_s,
                half_life_s,
                |half| (&mut half.memory, &mut half.max_memory_kb),
            );
        }
        if disk_kb > 0 {
            self.raise(
                &mut peaks.disk,
                disk_kb,
                observation.now_s,
                half_s,
                half_life_s,
                |half| (&mut half.disk, &mut half.max_disk_kb),
            );
        }
        self.seeded = false;
    }

    /// Raises an operation's `contribution` to the dimension `field` selects to `kb`, filing it
    /// in the half-window its timestamp names. A retained sample already at least `kb` stays.
    fn raise(
        &mut self,
        contribution: &mut Contribution,
        kb: u64,
        now_s: u64,
        half_s: u64,
        half_life_s: u64,
        field: fn(&mut Half) -> (&mut Hist, &mut u64),
    ) {
        let obs_period = now_s / half_s;
        if self
            .period
            .checked_sub(obs_period)
            .is_none_or(|age| age > 1)
        {
            return;
        }
        let ref_epoch = self.last_seen_s / half_life_s;
        let prior_period = (contribution.kb != 0 && contribution.lineage == self.lineage)
            .then_some(contribution.at / half_s);
        if let Some(old_period) = prior_period
            && let Some(holder) = self.half_for_period(old_period)
        {
            if kb <= contribution.kb {
                return;
            }
            let old_weight = sample_weight(contribution.at, ref_epoch, half_life_s);
            field(holder).0.remove(contribution.kb, old_weight);
        }
        let Some(target) = self.half_for_period(obs_period) else {
            return;
        };
        let weight = sample_weight(now_s, ref_epoch, half_life_s);
        let (hist, max_kb) = field(target);
        hist.add(kb, weight);
        *max_kb = (*max_kb).max(kb);
        *contribution = Contribution {
            kb,
            at: now_s,
            lineage: self.lineage,
        };
    }

    /// Constructs a seeded entry standing in for a hints-file entry until its first real sample.
    #[must_use]
    pub fn seeded(cpu: u64, memory_kb: u64, disk_kb: u64, samples: u32, last_seen_s: u64) -> Self {
        let mut entry = Self {
            samples: samples.max(1),
            last_seen_s,
            seeded: true,
            ..Self::default()
        };
        let unit = WEIGHT_TABLE[0];
        if memory_kb > 0 {
            entry.current.memory.add(memory_kb, unit);
            entry.current.max_memory_kb = memory_kb;
        }
        if cpu > 0 {
            entry.current.cpu.add(cpu, unit);
            entry.current.max_cpu_millicores = cpu;
        }
        if disk_kb > 0 {
            entry.current.disk.add(disk_kb, unit);
            entry.current.max_disk_kb = disk_kb;
        }
        entry
    }
}

const fn percentile_capped(upper: u64, max: u64) -> u64 {
    if max == 0 {
        return 0;
    }
    if upper == 0 || max < upper {
        max
    } else {
        upper
    }
}

fn with_headroom(value: u64, headroom_percent: u64) -> u64 {
    if value == 0 {
        return 0;
    }
    let product = u128::from(value).saturating_mul(100 + u128::from(headroom_percent));
    u64::try_from(product.div_ceil(100)).unwrap_or(u64::MAX)
}

fn smallest_dominating_class(
    classes: &[SizeClass],
    memory_kb: u64,
    cpu: u64,
    disk_kb: u64,
) -> Option<&SizeClass> {
    classes.last()?;
    for class in classes {
        if class.memory_kb < memory_kb {
            continue;
        }
        if class.cpu_count > 0 && cpu > 0 && class.cpu_count < cpu {
            continue;
        }
        if class.disk_kb > 0 && disk_kb > 0 && class.disk_kb < disk_kb {
            continue;
        }
        return Some(class);
    }
    None
}

/// The lower bound a kill proves: the attempt needed more than it `exceeded`.
const fn beyond(exceeded: NonZeroU64) -> u64 {
    exceeded.get().saturating_add(1)
}

fn shape(policy: &Policy, entry: &Entry, live: LiveUsage) -> Shaped {
    let headroom = policy.headroom_percent;
    let measured_demand = MemoryDemand {
        kb: percentile_capped(entry.memory_p95_upper(), entry.max_memory_kb()).max(live.memory_kb),
    };
    let mut memory_kb = with_headroom(measured_demand.kb, headroom);
    let completed_cpu = entry.completed_cpu_at(entry.period, policy.cpu_reservation_percentile);
    let mut cpu = with_headroom(completed_cpu.unwrap_or(0), headroom);
    let mut disk_kb = with_headroom(
        percentile_capped(entry.disk_p95_upper(), entry.max_disk_kb()),
        headroom,
    );
    let live_cpu = if completed_cpu.is_none() {
        live.cpu_millicores
    } else {
        0
    };
    cpu = cpu.max(with_headroom(live_cpu, headroom));
    if completed_cpu.is_some() || live_cpu > 0 {
        cpu = cpu.max(policy.min_cpu_millicores.get());
    }
    if !policy.reserve_cpu {
        cpu = 0;
    }
    if !policy.reserve_memory {
        memory_kb = 0;
    }
    if !policy.reserve_disk {
        disk_kb = 0;
    }
    if memory_kb == 0 && cpu == 0 && disk_kb == 0 {
        return Shaped::default();
    }
    let mut class = None;
    let found = smallest_dominating_class(&policy.classes, memory_kb, cpu, disk_kb).or_else(|| {
        policy.classes.last().filter(|top| {
            (!policy.reserve_memory || top.memory_kb >= with_headroom(live.memory_kb, headroom))
                && (!policy.reserve_cpu
                    || top.cpu_count == 0
                    || top.cpu_count >= with_headroom(live_cpu, headroom))
        })
    });
    if let Some(found) = found {
        class = Some(found.name.clone());
        if found.memory_kb > 0 {
            memory_kb = found.memory_kb;
        }
        if found.cpu_count > 0 {
            cpu = found.cpu_count;
        }
        if found.disk_kb > 0 {
            disk_kb = found.disk_kb;
        }
    }
    Shaped {
        cpu_count: (policy.reserve_cpu && cpu > 0).then_some(cpu),
        memory_kb: if policy.reserve_memory { memory_kb } else { 0 },
        memory_demand: if policy.reserve_memory {
            measured_demand
        } else {
            MemoryDemand::default()
        },
        disk_kb: if policy.reserve_disk { disk_kb } else { 0 },
        class,
    }
}

/// Binary snapshot of resource sketch entries (`NLHS`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    /// Per-dimension sampler generations that produced this snapshot.
    pub generations: ResourceGenerations,
    /// Snapshot creation time in Unix seconds.
    pub written_at_s: u64,
    /// Entries ordered least recently used first within each shard so sequential replay preserves
    /// recency.
    pub entries: Vec<(SketchKey, Entry)>,
}

impl Snapshot {
    /// Header bytes needed to inspect generations and write time without decoding entries.
    pub const HEADER_BYTES: u64 = 25;

    fn encode_header_into(
        out: &mut Vec<u8>,
        generations: ResourceGenerations,
        written_at_s: u64,
        count: u64,
    ) {
        out.extend_from_slice(SNAPSHOT_MAGIC);
        out.push(SNAPSHOT_VERSION);
        out.extend_from_slice(&generations.cpu.to_le_bytes());
        out.extend_from_slice(&generations.memory.to_le_bytes());
        out.extend_from_slice(&generations.disk.to_le_bytes());
        out.extend_from_slice(&written_at_s.to_le_bytes());
        out.extend_from_slice(&count.to_le_bytes());
    }

    /// Encodes a single-entry snapshot directly from borrowed `key` and `entry`.
    pub(crate) fn encode_single_into(
        out: &mut Vec<u8>,
        generations: ResourceGenerations,
        written_at_s: u64,
        key: &SketchKey,
        entry: &Entry,
    ) {
        Self::encode_header_into(out, generations, written_at_s, 1);
        encode_entry(out, key, entry);
    }

    /// Encodes the snapshot into its compact `NLHS` binary form (v6).
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(40 + self.entries.len() * 160);
        Self::encode_header_into(
            &mut out,
            self.generations,
            self.written_at_s,
            u64::try_from(self.entries.len()).unwrap_or(u64::MAX),
        );
        for (key, entry) in &self.entries {
            encode_entry(&mut out, key, entry);
        }
        out
    }

    fn read_header(r: &mut Reader<'_>) -> Result<(u8, ResourceGenerations, u64), SketchError> {
        if r.take(4)? != SNAPSHOT_MAGIC {
            return Err(SketchError::InvalidMagic);
        }
        let version = r.u8()?;
        let generations = match version {
            SNAPSHOT_VERSION_V5 => ResourceGenerations::uniform(r.u32()?),
            SNAPSHOT_VERSION => ResourceGenerations {
                cpu: r.u32()?,
                memory: r.u32()?,
                disk: r.u32()?,
            },
            _ => return Err(SketchError::UnsupportedVersion { version }),
        };
        Ok((version, generations, r.u64()?))
    }

    /// Reads the snapshot timestamp only when its format and at least one sampler generation are
    /// compatible.
    ///
    /// # Errors
    ///
    /// Returns [`SketchError`] if the header is invalid or no sampler generation matches.
    pub fn compatible_written_at(bytes: &[u8]) -> Result<u64, SketchError> {
        let (_, generations, written_at) = Self::read_header(&mut Reader { bytes, at: 0 })?;
        if !generations.any_matches(ResourceGenerations::CURRENT) {
            return Err(SketchError::IncompatibleSampler {
                found: generations,
                expected: ResourceGenerations::CURRENT,
            });
        }
        Ok(written_at)
    }

    /// Decodes a v5 or v6 snapshot while enforcing an upper bound of `max_entries`.
    ///
    /// Legacy v5 counts are migrated in place to fixed-point weights using the entry's own
    /// `last_seen_s` unit weight under `half_life`, and its single generation maps to all three
    /// dimensions.
    ///
    /// # Errors
    ///
    /// Returns [`SketchError`] if the header, entry count, UTF-8 strings, histograms, or framing
    /// are invalid.
    pub fn decode(
        bytes: &[u8],
        max_entries: usize,
        half_life: Duration,
    ) -> Result<Self, SketchError> {
        const MIN_ENTRY_BYTES: usize = 80;
        let mut r = Reader { bytes, at: 0 };
        let (version, generations, written_at_s) = Self::read_header(&mut r)?;
        let count = usize::try_from(r.u64()?).map_err(|_| SketchError::InvalidEntryCount)?;
        if count > max_entries || count > (bytes.len() - r.at) / MIN_ENTRY_BYTES {
            return Err(SketchError::InvalidEntryCount);
        }
        let half_life_s = half_life.as_secs().max(1);
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let key = match r.u8()? {
                0 => {
                    let target = r.str()?;
                    let mnemonic = if r.u8()? == 1 { Some(r.str()?) } else { None };
                    SketchKey::Target { target, mnemonic }
                }
                1 => SketchKey::Mnemonic { mnemonic: r.str()? },
                2 => SketchKey::Command { digest: r.str()? },
                tag => return Err(SketchError::UnknownKeyTag { tag }),
            };
            let samples = r.u32()?;
            let mut current = r.half()?;
            let mut previous = r.half()?;
            let last_seen_s = r.u64()?;
            let period = r.u64()?;
            let seeded = r.u8()? == 1;
            if version == SNAPSHOT_VERSION_V5 {
                let unit = unit_weight(last_seen_s, half_life_s);
                current.scale(unit);
                previous.scale(unit);
            }
            entries.push((
                key,
                Entry {
                    samples,
                    current,
                    previous,
                    last_seen_s,
                    period,
                    seeded,
                    lineage: 0,
                },
            ));
        }
        if r.at != bytes.len() {
            return Err(SketchError::TrailingBytes {
                remaining: bytes.len() - r.at,
            });
        }
        Ok(Self {
            generations,
            written_at_s,
            entries,
        })
    }
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    let len = u32::try_from(s.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&s.as_bytes()[..len as usize]);
}

fn put_hist(out: &mut Vec<u8>, counts: &[u64]) {
    let nonzero = counts.iter().filter(|&&n| n > 0).count();
    out.push(u8::try_from(nonzero).unwrap_or(u8::MAX));
    for (i, &n) in counts.iter().enumerate() {
        if n > 0 {
            out.push(u8::try_from(i).unwrap_or(u8::MAX));
            out.extend_from_slice(&n.to_le_bytes());
        }
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], SketchError> {
        let Some(end) = self
            .at
            .checked_add(n)
            .filter(|&end| end <= self.bytes.len())
        else {
            return Err(SketchError::Truncated { offset: self.at });
        };
        let out = &self.bytes[self.at..end];
        self.at = end;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, SketchError> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, SketchError> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn u64(&mut self) -> Result<u64, SketchError> {
        let b = self.take(8)?;
        let mut arr = [0_u8; 8];
        arr.copy_from_slice(b);
        Ok(u64::from_le_bytes(arr))
    }

    fn str(&mut self) -> Result<Arc<str>, SketchError> {
        let len = self.u32()? as usize;
        let b = self.take(len)?;
        std::str::from_utf8(b)
            .map(Arc::from)
            .map_err(|_| SketchError::InvalidUtf8)
    }

    fn half(&mut self) -> Result<Half, SketchError> {
        Ok(Half {
            memory: Hist(self.hist()?),
            cpu: CpuHist(self.hist()?),
            disk: Hist(self.hist()?),
            max_memory_kb: self.u64()?,
            max_cpu_millicores: self.u64()?,
            max_disk_kb: self.u64()?,
        })
    }

    fn hist<const BUCKETS: usize>(&mut self) -> Result<[u64; BUCKETS], SketchError> {
        let nonzero = usize::from(self.u8()?);
        if nonzero > BUCKETS {
            return Err(SketchError::InvalidHistogramCount { count: nonzero });
        }
        let mut counts = [0_u64; BUCKETS];
        for _ in 0..nonzero {
            let i = usize::from(self.u8()?);
            let n = self.u64()?;
            if i >= BUCKETS {
                return Err(SketchError::InvalidHistogramBucket { bucket: i });
            }
            counts[i] = n;
        }
        Ok(counts)
    }
}

fn encode_entry(out: &mut Vec<u8>, key: &SketchKey, entry: &Entry) {
    match key {
        SketchKey::Target { target, mnemonic } => {
            out.push(0);
            put_str(out, target);
            match mnemonic {
                Some(mnemonic) => {
                    out.push(1);
                    put_str(out, mnemonic);
                }
                None => out.push(0),
            }
        }
        SketchKey::Mnemonic { mnemonic } => {
            out.push(1);
            put_str(out, mnemonic);
        }
        SketchKey::Command { digest } => {
            out.push(2);
            put_str(out, digest);
        }
    }
    out.extend_from_slice(&entry.samples.to_le_bytes());
    for half in [&entry.current, &entry.previous] {
        for counts in [&half.memory.0[..], &half.cpu.0[..], &half.disk.0[..]] {
            put_hist(out, counts);
        }
        for value in [
            half.max_memory_kb,
            half.max_cpu_millicores,
            half.max_disk_kb,
        ] {
            out.extend_from_slice(&value.to_le_bytes());
        }
    }
    for value in [entry.last_seen_s, entry.period] {
        out.extend_from_slice(&value.to_le_bytes());
    }
    out.push(u8::from(entry.seeded));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_measured_peak_fits_at_the_usable_memory() {
        let measured = MemoryDemand { kb: 60 };
        assert!(
            measured.fits(60),
            "a measured peak equal to the capacity ran there"
        );
        assert!(!measured.fits(59));
    }

    fn policy(headroom_percent: u64, percentile: u8, classes: Vec<SizeClass>) -> Policy {
        Policy {
            headroom_percent,
            cpu_reservation_percentile: Percent::from_percent(percentile),
            classes,
            reserve_cpu: true,
            reserve_memory: true,
            reserve_disk: true,
            min_cpu_millicores: NonZeroU64::new(25).expect("nonzero"),
        }
    }

    fn small_budget() -> Budget {
        Budget {
            target: 4,
            mnemonic: 4,
            command: 4,
            probation: 4,
        }
    }

    const TEST_HALF_LIFE: Duration = Duration::from_hours(DEFAULT_HALF_LIFE_HOURS);
    const UNIT_W0: u64 = WEIGHT_TABLE[0];

    #[test]
    fn live_usage_shapes_a_key_without_completed_samples() {
        let sketch = ResourceSketch::with_shards(
            policy(0, 50, Vec::new()),
            small_budget(),
            Duration::from_secs(100),
            TEST_HALF_LIFE,
            1,
        );
        let live = LiveUsage {
            cpu_millicores: 4_000,
            memory_kb: 2_000,
        };
        let shaped = sketch.shape(&Entry::default(), live);
        assert_eq!(shaped.cpu_count, Some(4_000));
        assert_eq!(shaped.memory_kb, 2_000);
        assert_eq!(
            sketch.shape(&Entry::default(), LiveUsage::default()),
            Shaped::default(),
            "nothing measured, nothing shaped"
        );
    }

    #[test]
    fn completed_cpu_is_not_overridden_by_inflight_bursts() {
        let mut sketch = ResourceSketch::with_shards(
            policy(20, 50, Vec::new()),
            small_budget(),
            Duration::from_secs(100),
            TEST_HALF_LIFE,
            1,
        );
        let key = SketchKey::for_attempt(Some("//pkg:burst"), Some("Rustc"), "");
        let burst = LiveUsage {
            cpu_millicores: 15_000,
            memory_kb: 4_000,
        };
        let cold = sketch.shape(&Entry::default(), burst);
        assert_eq!(cold.cpu_count, Some(18_000));
        assert!(sketch.observe(
            key.clone(),
            &Observation {
                cpu_millicores: Some(2_500),
                peak_memory_kb: 5_000,
                now_s: 11,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        ));
        let entry = sketch.lookup(&key, 11).expect("completed entry");
        let completed = sketch.shape(&entry, LiveUsage::default());
        assert_eq!(completed.cpu_count, Some(3_000));
        assert_eq!(completed.memory_kb, 6_000);
        let running = sketch.shape(
            &entry,
            LiveUsage {
                cpu_millicores: 15_000,
                memory_kb: 7_000,
            },
        );
        assert_eq!(running.cpu_count, Some(3_000));
        assert_eq!(running.memory_kb, 8_400);
        assert!(sketch.observe(
            key.clone(),
            &Observation {
                cpu_millicores: Some(2_500),
                now_s: 13,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        ));
        let entry = sketch.lookup(&key, 13).expect("next completion");
        assert_eq!(sketch.shape(&entry, burst).cpu_count, Some(3_000));
    }

    #[test]
    fn completed_cpu_survives_rotation_and_snapshot_with_live_bursts() {
        let mut sketch = ResourceSketch::with_shards(
            policy(20, 50, Vec::new()),
            small_budget(),
            Duration::from_secs(100),
            TEST_HALF_LIFE,
            1,
        );
        let key = SketchKey::for_attempt(Some("//pkg:burst"), Some("Rustc"), "");
        assert!(sketch.observe(
            key.clone(),
            &Observation {
                cpu_millicores: Some(2_500),
                now_s: 10,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        ));
        let burst = LiveUsage {
            cpu_millicores: 15_000,
            memory_kb: 4_000,
        };
        let entry = sketch.lookup(&key, 55).expect("rotated");
        assert_eq!(sketch.shape(&entry, burst).cpu_count, Some(3_000));
        let bytes = sketch.encode_snapshot(55);
        let decoded = Snapshot::decode(&bytes, usize::MAX, TEST_HALF_LIFE).expect("snapshot");
        let mut restored = ResourceSketch::with_shards(
            policy(20, 50, Vec::new()),
            small_budget(),
            Duration::from_secs(100),
            TEST_HALF_LIFE,
            1,
        );
        assert_eq!(restored.load(decoded, 55), Ok(1));
        let entry = restored.lookup(&key, 56).expect("restored");
        assert_eq!(restored.shape(&entry, burst).cpu_count, Some(3_000));
        assert_eq!(restored.shape(&entry, burst).memory_kb, 4_800);
    }

    #[test]
    fn a_live_floor_is_not_reduced_by_a_smaller_size_class() {
        let classes = vec![SizeClass {
            name: "small".to_owned(),
            cpu_count: 2_000,
            memory_kb: 1_000,
            disk_kb: 0,
        }];
        let sketch = ResourceSketch::with_shards(
            policy(0, 50, classes),
            small_budget(),
            Duration::from_secs(100),
            TEST_HALF_LIFE,
            1,
        );
        let live = LiveUsage {
            cpu_millicores: 4_000,
            memory_kb: 2_000,
        };
        let shaped = sketch.shape(&Entry::default(), live);
        assert!(shaped.cpu_count >= Some(4_000));
        assert!(shaped.memory_kb >= 2_000);
    }

    #[test]
    fn bucket_edges_and_percentile_upper_match_spec() {
        assert_eq!(Hist::bucket(0), 0);
        assert_eq!(Hist::bucket(999), 0);
        assert_eq!(Hist::bucket(1000), 1);
        assert_eq!(Hist::bucket(1999), 1);
        assert_eq!(Hist::bucket(2000), 2);
        assert_eq!(Hist::bucket(u64::MAX), HIST_BUCKETS - 1);

        let mut h = Hist::default();
        for _ in 0..18 {
            h.add(500, 1);
        }
        for _ in 0..2 {
            h.add(12_000, 1);
        }
        assert_eq!(
            h.percentile_upper_with(&Hist::default(), Percent::from_percent(50)),
            1000
        );
        assert_eq!(h.p95_upper(), 16_000);
    }

    const GIB_KB: u64 = 1024 * 1024;
    const HALF_DAY_S: u64 = 12 * 60 * 60;

    /// A one-shard sketch with 20% headroom over a 24 h window (12 h half-windows).
    fn kill_sketch() -> ResourceSketch {
        ResourceSketch::with_shards(
            policy(20, 50, Vec::new()),
            small_budget(),
            Duration::from_hours(24),
            TEST_HALF_LIFE,
            1,
        )
    }

    fn oom_key() -> SketchKey {
        SketchKey::for_attempt(Some("//pkg:oom"), Some("Rustc"), "")
    }

    fn kill_memory(
        sketch: &mut ResourceSketch,
        operation: &mut OperationPeaks,
        peak_kb: u64,
        now_s: u64,
    ) {
        sketch.observe(
            oom_key(),
            &Observation {
                ending: Ending::Killed {
                    resource: KillResource::Memory,
                    exceeded_kb: NonZeroU64::new(peak_kb).expect("nonzero"),
                },
                peak_memory_kb: peak_kb,
                now_s,
                ..Observation::default()
            },
            operation,
        );
    }

    fn exit_with(
        sketch: &mut ResourceSketch,
        key: &SketchKey,
        operation: &mut OperationPeaks,
        peak_kb: u64,
        now_s: u64,
    ) {
        sketch.observe(
            key.clone(),
            &Observation {
                peak_memory_kb: peak_kb,
                now_s,
                ..Observation::default()
            },
            operation,
        );
    }

    fn oom_entry(sketch: &mut ResourceSketch, now_s: u64) -> Entry {
        sketch.lookup(&oom_key(), now_s).expect("entry")
    }

    #[test]
    fn a_kill_is_one_sample_a_kib_above_the_peak_it_reached() {
        let mut sketch = kill_sketch();
        kill_memory(&mut sketch, &mut OperationPeaks::default(), 40_000, 10);
        let entry = oom_entry(&mut sketch, 11);
        assert_eq!(entry.memory_weight(), UNIT_W0);
        assert_eq!(entry.max_memory_kb(), 40_001);
        let shaped = sketch.shape(&entry, LiveUsage::default());
        assert_eq!(
            shaped.memory_kb, 48_002,
            "headroom over the kill's lower bound"
        );
        assert!(
            !shaped.memory_demand.fits(40_000),
            "memory equal to the kill peak cannot hold what it killed"
        );
        assert!(shaped.memory_demand.fits(40_001));
    }

    #[test]
    fn an_escalation_chain_raises_its_operations_one_sample() {
        let mut sketch = kill_sketch();
        let mut operation = OperationPeaks::default();
        kill_memory(&mut sketch, &mut operation, 40_000, 10);
        kill_memory(&mut sketch, &mut operation, 80_000, 20);
        exit_with(&mut sketch, &oom_key(), &mut operation, 100_000, 30);
        let entry = oom_entry(&mut sketch, 31);
        assert_eq!(entry.memory_weight(), UNIT_W0, "one operation, one sample");
        assert_eq!(entry.max_memory_kb(), 100_000);
        assert_eq!(
            sketch.shape(&entry, LiveUsage::default()).memory_kb,
            120_000
        );
    }

    #[test]
    fn a_lower_natural_peak_never_lowers_what_the_kill_proved() {
        let mut sketch = kill_sketch();
        let mut operation = OperationPeaks::default();
        kill_memory(&mut sketch, &mut operation, 40_000, 10);
        exit_with(&mut sketch, &oom_key(), &mut operation, 1_000, 20);
        let entry = oom_entry(&mut sketch, 21);
        assert_eq!(entry.memory_weight(), UNIT_W0);
        assert_eq!(
            sketch.shape(&entry, LiveUsage::default()).memory_kb,
            48_002,
            "the kill's sample stays until it ages out"
        );
    }

    #[test]
    fn separate_operations_each_contribute_a_sample() {
        let mut sketch = kill_sketch();
        kill_memory(&mut sketch, &mut OperationPeaks::default(), 40_000, 10);
        exit_with(
            &mut sketch,
            &oom_key(),
            &mut OperationPeaks::default(),
            1_000,
            20,
        );
        assert_eq!(oom_entry(&mut sketch, 21).memory_weight(), 2 * UNIT_W0);
    }

    #[test]
    fn a_raise_moves_the_sample_out_of_the_previous_half_window() {
        let mut sketch = kill_sketch();
        let mut operation = OperationPeaks::default();
        kill_memory(&mut sketch, &mut operation, 40_000, HALF_DAY_S);
        exit_with(
            &mut sketch,
            &oom_key(),
            &mut operation,
            100_000,
            2 * HALF_DAY_S,
        );
        let entry = oom_entry(&mut sketch, 2 * HALF_DAY_S + 1);
        assert_eq!(entry.previous.memory.total(), 0, "the kill's sample moved");
        assert_eq!(entry.current.memory.total(), UNIT_W0);
        assert_eq!(entry.current.max_memory_kb, 100_000);
    }

    #[test]
    fn an_aged_out_sample_is_contributed_afresh() {
        let mut sketch = kill_sketch();
        let mut operation = OperationPeaks::default();
        kill_memory(&mut sketch, &mut operation, 40_000, HALF_DAY_S);
        exit_with(
            &mut sketch,
            &oom_key(),
            &mut operation,
            1_000,
            4 * HALF_DAY_S,
        );
        let entry = oom_entry(&mut sketch, 4 * HALF_DAY_S + 1);
        assert_eq!(entry.memory_weight(), UNIT_W0);
        assert_eq!(
            entry.max_memory_kb(),
            1_000,
            "the kill aged out with its window, so the exit is the only sample"
        );
    }

    #[test]
    fn a_raise_after_eviction_leaves_the_recreated_entrys_samples_alone() {
        let mut sketch = kill_sketch();
        let mut stale = OperationPeaks::default();
        kill_memory(&mut sketch, &mut stale, 40_000, 10);
        // Four other targets evict the killed key from its four-entry family.
        for index in 0..4 {
            let other = SketchKey::for_attempt(Some(&format!("//pkg:other_{index}")), None, "");
            exit_with(
                &mut sketch,
                &other,
                &mut OperationPeaks::default(),
                1_000,
                11,
            );
        }
        assert!(sketch.lookup(&oom_key(), 12).is_none(), "evicted");
        // Another operation recreates the key with a sample in the kill sample's bucket.
        exit_with(
            &mut sketch,
            &oom_key(),
            &mut OperationPeaks::default(),
            40_000,
            12,
        );
        // The killed operation's retry now raises its stale contribution.
        exit_with(&mut sketch, &oom_key(), &mut stale, 100_000, 13);
        let entry = oom_entry(&mut sketch, 14);
        assert_eq!(
            entry.memory_weight(),
            2 * UNIT_W0,
            "the recreated entry keeps the other operation's sample"
        );
        assert_eq!(entry.max_memory_kb(), 100_000);
    }

    #[test]
    fn a_disk_kill_teaches_disk_and_no_memory() {
        let mut sketch = kill_sketch();
        sketch.observe(
            oom_key(),
            &Observation {
                ending: Ending::Killed {
                    resource: KillResource::Disk,
                    exceeded_kb: NonZeroU64::new(5_000_000).expect("nonzero"),
                },
                peak_disk_kb: 5_000_000,
                peak_memory_kb: 600 * 1024,
                now_s: 10,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        );
        let entry = oom_entry(&mut sketch, 11);
        assert_eq!(entry.max_disk_kb(), 5_000_001);
        assert_eq!(
            entry.memory_weight(),
            0,
            "the killed attempt's memory is truncated"
        );
    }

    #[test]
    fn a_stopped_attempt_teaches_nothing() {
        let mut sketch = kill_sketch();
        let mut operation = OperationPeaks::default();
        kill_memory(&mut sketch, &mut operation, 40 * GIB_KB, 10);
        sketch.observe(
            oom_key(),
            &Observation {
                ending: Ending::Stopped,
                peak_memory_kb: 60 * GIB_KB,
                peak_disk_kb: 1024,
                cpu_millicores: Some(2_000),
                now_s: 15,
            },
            &mut operation,
        );
        let entry = oom_entry(&mut sketch, 16);
        assert_eq!(entry.memory_weight(), UNIT_W0);
        assert_eq!(
            entry.max_memory_kb(),
            40 * GIB_KB + 1,
            "a stop raises nothing"
        );
        assert_eq!(entry.max_disk_kb(), 0);
        assert_eq!(
            entry.max_cpu_millicores(),
            0,
            "a stopped attempt's CPU is truncated"
        );
        assert_eq!(
            sketch.shape(&entry, LiveUsage::default()).cpu_count,
            None,
            "no natural exit measured CPU"
        );
    }

    #[test]
    fn a_killed_attempt_teaches_no_cpu_and_a_natural_exit_does() {
        let mut sketch = kill_sketch();
        let observe = |sketch: &mut ResourceSketch, ending, now_s| {
            sketch.observe(
                oom_key(),
                &Observation {
                    ending,
                    cpu_millicores: Some(2_000),
                    now_s,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            );
        };
        let killed = Ending::Killed {
            resource: KillResource::Memory,
            exceeded_kb: NonZeroU64::new(GIB_KB).expect("nonzero"),
        };
        observe(&mut sketch, killed, 10);
        let entry = oom_entry(&mut sketch, 11);
        assert_eq!(entry.max_cpu_millicores(), 0, "a kill teaches no CPU");
        assert_eq!(sketch.shape(&entry, LiveUsage::default()).cpu_count, None);
        observe(&mut sketch, Ending::Exited, 12);
        let entry = oom_entry(&mut sketch, 13);
        assert_eq!(
            entry.max_cpu_millicores(),
            2_000,
            "a natural exit teaches CPU"
        );
    }

    #[test]
    fn a_natural_exit_that_measured_zero_cpu_reserves_the_minimum() {
        let mut sketch = kill_sketch();
        sketch.observe(
            oom_key(),
            &Observation {
                cpu_millicores: Some(0),
                peak_memory_kb: GIB_KB,
                now_s: 10,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        );
        let entry = oom_entry(&mut sketch, 11);
        assert_eq!(
            sketch.shape(&entry, LiveUsage::default()).cpu_count,
            Some(25),
            "a measured idle action reserves the minimum, never zero"
        );
    }

    #[test]
    fn the_minimum_cpu_reservation_is_configurable_and_floors_every_learned_cpu() {
        let mut configured = policy(20, 50, Vec::new());
        configured.min_cpu_millicores = NonZeroU64::new(400).expect("nonzero");
        let budget = Budget {
            target: 16,
            mnemonic: 16,
            command: 16,
            probation: 16,
        };
        let mut sketch = ResourceSketch::with_shards(
            configured,
            budget,
            Duration::from_hours(24),
            TEST_HALF_LIFE,
            1,
        );
        let observe = |sketch: &mut ResourceSketch, target: &str, cpu| {
            assert!(sketch.observe(
                SketchKey::for_attempt(Some(target), Some("Tlc"), ""),
                &Observation {
                    cpu_millicores: Some(cpu),
                    now_s: 10,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            ));
        };
        observe(&mut sketch, "//pkg:idle", 0);
        observe(&mut sketch, "//pkg:small", 300);
        for index in 0..5 {
            observe(&mut sketch, &format!("//pkg:cell_{index}"), 260);
        }
        for target in ["//pkg:idle", "//pkg:small"] {
            let key = SketchKey::for_attempt(Some(target), Some("Tlc"), "");
            let entry = sketch.lookup(&key, 11).expect("entry");
            assert_eq!(
                sketch.shape(&entry, LiveUsage::default()).cpu_count,
                Some(400),
                "{target}"
            );
        }
        assert_eq!(
            sketch.sibling_cpu("//pkg:new", "Tlc", 11),
            Some(400),
            "a sibling estimate below the minimum is raised to it"
        );
    }

    #[test]
    fn one_huge_kill_does_not_pin_a_busy_mnemonic() {
        let mut sketch = kill_sketch();
        let mnemonic = SketchKey::for_attempt(None, Some("TestRunner"), "");
        for second in 0..20 {
            exit_with(
                &mut sketch,
                &mnemonic,
                &mut OperationPeaks::default(),
                2 * GIB_KB,
                second,
            );
        }
        let mut huge = OperationPeaks::default();
        for (second, peak_kb) in [(20, 3 * GIB_KB), (21, 64 * GIB_KB), (22, 127 * GIB_KB)] {
            sketch.observe(
                mnemonic.clone(),
                &Observation {
                    ending: Ending::Killed {
                        resource: KillResource::Memory,
                        exceeded_kb: NonZeroU64::new(peak_kb).expect("nonzero"),
                    },
                    now_s: second,
                    ..Observation::default()
                },
                &mut huge,
            );
        }
        let entry = sketch.lookup(&mnemonic, 23).expect("entry");
        assert_eq!(
            entry.memory_weight(),
            21 * UNIT_W0,
            "the escalation chain counts once"
        );
        assert_eq!(
            sketch.shape(&entry, LiveUsage::default()).memory_kb,
            4_915_200,
            "the p95 bucket (4,096,000 KiB) plus headroom, not the 127 GiB kill"
        );
    }

    #[test]
    fn a_kill_sample_snapshot_round_trips() {
        let mut sketch = kill_sketch();
        kill_memory(&mut sketch, &mut OperationPeaks::default(), 40_000, 10);
        let bytes = sketch.encode_snapshot(10);
        let decoded = Snapshot::decode(&bytes, usize::MAX, TEST_HALF_LIFE).expect("snapshot");
        assert_eq!(decoded.entries[0].1.max_memory_kb(), 40_001);
        assert_eq!(decoded.encode(), bytes);
    }

    #[test]
    fn cpu_bucket_midpoint_is_within_9_5_percent_of_every_sample() {
        for millicores in 250..=256_000_u64 {
            let bucket = CpuHist::bucket(millicores);
            let mut hist = CpuHist::default();
            hist.add(millicores, 1);
            let midpoint =
                hist.percentile_midpoint_with(&CpuHist::default(), Percent::from_percent(50));
            assert_eq!(hist.0[bucket], 1);
            assert!(
                (CPU_EDGES[bucket - 1]..CPU_EDGES[bucket]).contains(&midpoint),
                "{midpoint} outside bucket {bucket} of sample {millicores}"
            );
            assert!(
                u128::from(midpoint.abs_diff(millicores)) * 1_000 <= u128::from(millicores) * 95,
                "{midpoint} more than 9.5% from sample {millicores}"
            );
        }
    }

    #[test]
    fn cpu_histogram_has_a_zero_bucket_and_saturates() {
        assert_eq!(CpuHist::bucket(0), 0);
        assert_eq!(CpuHist::bucket(249), 0);
        assert_eq!(CpuHist::bucket(250), 1);
        assert_eq!(CpuHist::bucket(u64::MAX), CPU_HIST_BUCKETS - 1);
        let mut hist = CpuHist::default();
        hist.add(100, 1);
        assert_eq!(
            hist.percentile_midpoint_with(&CpuHist::default(), Percent::from_percent(50)),
            250,
            "the zero bucket has no positive lower bound and keeps its upper edge"
        );
        assert_eq!(
            CpuHist::default()
                .percentile_midpoint_with(&CpuHist::default(), Percent::from_percent(50)),
            0
        );
        let mut saturated = CpuHist::default();
        saturated.add(u64::MAX, 1);
        assert_eq!(
            saturated.percentile_midpoint_with(&CpuHist::default(), Percent::from_percent(50)),
            u64::MAX,
            "the saturating bucket is unbounded and left to the exact-maximum cap"
        );
    }

    #[test]
    fn cpu_reservation_tracks_the_sample_within_one_bucket() {
        let mut sketch = ResourceSketch::with_shards(
            policy(20, 50, Vec::new()),
            small_budget(),
            Duration::from_secs(100),
            TEST_HALF_LIFE,
            1,
        );
        let key = SketchKey::for_attempt(Some("//pkg:five"), Some("Rustc"), "");
        // The larger sample keeps the exact maximum from capping the median bucket midpoint.
        for (millicores, now_s) in [(5_000, 10), (5_000, 11), (5_000, 12), (7_900, 13)] {
            assert!(sketch.observe(
                key.clone(),
                &Observation {
                    cpu_millicores: Some(millicores),
                    now_s,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            ));
        }
        let entry = sketch.lookup(&key, 13).expect("entry");
        let reserved = sketch
            .shape(&entry, LiveUsage::default())
            .cpu_count
            .expect("measured CPU");
        // The median sample sits in one bucket; headroom is the only margin beyond its midpoint.
        let bucket = CpuHist::bucket(5_000);
        let (lower, upper) = (CPU_EDGES[bucket - 1], CPU_EDGES[bucket]);
        assert!(
            (with_headroom(lower, 20)..=with_headroom(upper, 20)).contains(&reserved),
            "reservation {reserved} outside the median bucket [{lower}, {upper}) plus headroom"
        );
        assert!(
            u128::from(reserved.abs_diff(6_000)) * 1_000 <= 6_000 * 95,
            "reservation {reserved} more than 9.5% from 5000m plus headroom"
        );
    }

    #[test]
    fn snapshot_round_trips_the_cpu_histogram() {
        let mut sketch = ResourceSketch::with_shards(
            policy(20, 50, Vec::new()),
            small_budget(),
            Duration::from_hours(24),
            TEST_HALF_LIFE,
            1,
        );
        let key = SketchKey::for_attempt(Some("//pkg:rt"), Some("Rustc"), "");
        for millicores in [100, 1_500, 5_000, 400_000] {
            sketch.observe(
                key.clone(),
                &Observation {
                    cpu_millicores: Some(millicores),
                    now_s: 10,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            );
        }
        let bytes = sketch.encode_snapshot(10);
        let decoded = Snapshot::decode(&bytes, usize::MAX, TEST_HALF_LIFE).expect("snapshot");
        let cpu = decoded.entries[0].1.current.cpu;
        for millicores in [100, 1_500, 5_000, 400_000] {
            assert_eq!(cpu.0[CpuHist::bucket(millicores)], UNIT_W0, "{millicores}");
        }
        assert_eq!(decoded.encode(), bytes);
    }

    #[test]
    fn previous_snapshot_and_sampler_generations_are_incompatible() {
        let mut sketch = ResourceSketch::with_shards(
            policy(20, 50, Vec::new()),
            small_budget(),
            Duration::from_hours(24),
            TEST_HALF_LIFE,
            1,
        );
        sketch.observe(
            SketchKey::for_attempt(Some("//pkg:old"), Some("Rustc"), ""),
            &Observation {
                cpu_millicores: Some(1_000),
                now_s: 10,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        );
        let current = sketch.encode_snapshot(10);
        let mut old_format = current.clone();
        old_format[4] = 3;
        assert_eq!(
            Snapshot::decode(&old_format, usize::MAX, TEST_HALF_LIFE),
            Err(SketchError::UnsupportedVersion { version: 3 })
        );
        assert_eq!(
            Snapshot::compatible_written_at(&old_format),
            Err(SketchError::UnsupportedVersion { version: 3 })
        );
        let mut old_generation = current;
        for slot in [5..9, 9..13, 13..17] {
            old_generation[slot].copy_from_slice(&2_u32.to_le_bytes());
        }
        assert_eq!(
            Snapshot::compatible_written_at(&old_generation),
            Err(SketchError::IncompatibleSampler {
                found: ResourceGenerations::uniform(2),
                expected: ResourceGenerations::CURRENT
            })
        );
    }

    #[test]
    fn command_probation_and_target_observations_stay_isolated() {
        let mut sketch = ResourceSketch::with_shards(
            policy(20, 50, vec![]),
            small_budget(),
            Duration::from_hours(24),
            TEST_HALF_LIFE,
            1,
        );

        let cmd = SketchKey::for_attempt(None, None, "abc/123");
        let obs = Observation {
            peak_memory_kb: 22_387,
            cpu_millicores: Some(1500),
            peak_disk_kb: 1536,
            now_s: 100,
            ..Observation::default()
        };
        assert!(!sketch.observe(cmd.clone(), &obs, &mut OperationPeaks::default()));
        assert!(sketch.lookup(&cmd, 100).is_none());
        assert!(sketch.observe(cmd.clone(), &obs, &mut OperationPeaks::default()));
        let entry = sketch
            .lookup(&cmd, 100)
            .expect("recorded on second sighting");
        assert_eq!(entry.samples, 1);
        assert_eq!(sketch.shape(&entry, LiveUsage::default()).memory_kb, 26_865);

        let killed_cmd = SketchKey::for_attempt(None, None, "killed/1");
        assert!(sketch.observe(
            killed_cmd.clone(),
            &Observation {
                ending: Ending::Killed {
                    resource: KillResource::Memory,
                    exceeded_kb: NonZeroU64::new(40_000).expect("nonzero"),
                },
                now_s: 100,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        ));
        let killed_entry = sketch
            .lookup(&killed_cmd, 100)
            .expect("killed bypasses probation");
        assert_eq!(
            sketch.shape(&killed_entry, LiveUsage::default()).memory_kb,
            48_002
        );

        let target = SketchKey::for_attempt(Some("//pkg:tgt"), Some("Rustc"), "");
        assert!(sketch.observe(target.clone(), &obs, &mut OperationPeaks::default()));
        assert!(sketch.lookup(&target, 100).is_some());
        let mnemonic = SketchKey::for_attempt(None, Some("Rustc"), "");
        assert!(sketch.lookup(&mnemonic, 100).is_none());
        assert!(sketch.observe(
            target.clone(),
            &Observation {
                ending: Ending::Killed {
                    resource: KillResource::Memory,
                    exceeded_kb: NonZeroU64::new(122 * 1024 * 1024).expect("nonzero"),
                },
                now_s: 101,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        ));
        assert!(
            sketch.lookup(&mnemonic, 101).is_none(),
            "a target's kill must not reach its mnemonic"
        );
        assert_eq!(
            sketch.lookup(&target, 101).expect("target").max_memory_kb(),
            122 * 1024 * 1024 + 1
        );
    }

    #[test]
    fn resource_history_budget_charges_retained_sibling_labels() {
        let actions = gang_config::ActionsConfig {
            history_memory_budget: "1MiB".parse().expect("history budget"),
            ..gang_config::ActionsConfig::default()
        };
        let mut learned = crate::Learned::new(&actions, &gang_config::ScalingConfig::default(), 1)
            .expect("learned history");
        let sketch = learned.histories_mut().resource_mut();
        let path = "p".repeat(2048);
        for index in 0..384 {
            let target = format!("//{path}/pkg_{index}:cell");
            assert!(sketch.observe(
                SketchKey::for_attempt(Some(&target), Some("Tlc"), ""),
                &Observation {
                    cpu_millicores: Some(1_000),
                    now_s: 10,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            ));
        }
        let charged = sketch.charged_bytes();
        assert!(
            sketch.siblings.bytes > 0,
            "the index must retain some history"
        );
        assert!(
            charged >= FIXED_BYTES + sketch.siblings.bytes,
            "charged {charged} bytes but the sibling labels alone use {} bytes",
            sketch.siblings.bytes
        );
        assert!(charged + sketch.snapshot_byte_limit() <= 1024 * 1024);
        assert!(charged <= FIXED_BYTES + Budget::resident_bytes(1024 * 1024));
        assert!(
            sketch.siblings.slot_charge + sketch.siblings.bytes
                <= Budget::resident_bytes(1024 * 1024) / 8
        );
    }

    #[test]
    fn configured_sibling_limits_shape_the_fallback_without_changing_exact_history() {
        use serde::Deserialize;
        use serde::de::value::{Error, MapDeserializer};

        let settings = [
            ("min_targets", 2_u64),
            ("max_targets", 3),
            ("max_cohorts", 1),
            ("percentile_cap", 50),
        ];
        let history_siblings = SiblingHistoryTuning::deserialize(MapDeserializer::<_, Error>::new(
            settings.into_iter(),
        ))
        .expect("sibling history tuning");
        let actions = ActionsConfig {
            history_siblings,
            ..ActionsConfig::default()
        };
        let mut sketch = ResourceSketch::for_actions(policy(0, 100, Vec::new()), &actions);
        let mut sample = Observation {
            cpu_millicores: Some(16_000),
            now_s: 10,
            ..Observation::default()
        };
        let oldest = SketchKey::for_attempt(Some("//pkg:first"), Some("Tlc"), "");
        assert!(sketch.observe(oldest.clone(), &sample, &mut OperationPeaks::default()));
        assert_eq!(
            sketch.sibling_cpu("//pkg:new", "Tlc", 11),
            None,
            "one target cannot seed a cohort"
        );
        for (index, cpu) in [1_000, 2_000, 4_000].into_iter().enumerate() {
            sample.cpu_millicores = Some(cpu);
            assert!(sketch.observe(
                SketchKey::for_attempt(Some(&format!("//pkg:cell_{index}")), Some("Tlc"), ""),
                &sample,
                &mut OperationPeaks::default()
            ));
        }
        assert_eq!(
            sketch.sibling_cpu("//pkg:new", "Tlc", 11),
            Some(2_000),
            "p50 of the three most recent targets"
        );
        assert!(sketch.observe(
            SketchKey::for_attempt(Some("//pkg:rust"), Some("Rustc"), ""),
            &sample,
            &mut OperationPeaks::default()
        ));
        assert_eq!(
            sketch.sibling_cpu("//pkg:new", "Tlc", 11),
            None,
            "a single cohort can remain"
        );
        assert_eq!(
            sketch
                .lookup(&oldest, 11)
                .expect("exact target retained")
                .max_cpu_millicores(),
            16_000
        );
    }

    #[test]
    fn sibling_index_does_not_evict_exact_mnemonic_history() {
        let mut sketch = ResourceSketch::with_shards(
            policy(0, 50, Vec::new()),
            Budget {
                target: 8,
                ..small_budget()
            },
            Duration::from_secs(100),
            TEST_HALF_LIFE,
            1,
        );
        let exact = ["Tlc", "Rustc", "Test", "Link"]
            .map(|mnemonic| SketchKey::for_attempt(None, Some(mnemonic), ""));
        let sample = Observation {
            cpu_millicores: Some(1_000),
            now_s: 10,
            ..Observation::default()
        };
        for key in &exact {
            assert!(sketch.observe(key.clone(), &sample, &mut OperationPeaks::default()));
        }
        for index in 0..5 {
            assert!(sketch.observe(
                SketchKey::for_attempt(Some(&format!("//pkg:cell_{index}")), Some("Tlc"), ""),
                &sample,
                &mut OperationPeaks::default(),
            ));
        }
        assert_eq!(sketch.sibling_cpu("//pkg:new", "Tlc", 11), Some(1_000));
        for key in exact {
            assert!(
                sketch.lookup(&key, 11).is_some(),
                "exact history evicted: {key:?}"
            );
        }
    }

    #[test]
    fn sibling_cpu_aggregates_are_not_exact_mnemonic_history() {
        let mut sketch = ResourceSketch::with_shards(
            policy(0, 50, Vec::new()),
            Budget {
                target: 8,
                ..small_budget()
            },
            Duration::from_secs(100),
            TEST_HALF_LIFE,
            1,
        );
        for index in 0..5 {
            assert!(sketch.observe(
                SketchKey::for_attempt(Some(&format!("//pkg:cell_{index}")), Some("Tlc"), ""),
                &Observation {
                    cpu_millicores: Some(8_000),
                    now_s: 10,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            ));
        }
        let exact = SketchKey::for_attempt(None, Some("Tlc"), "");
        assert!(sketch.lookup(&exact, 11).is_none());
        assert_eq!(sketch.sibling_cpu("//pkg:new", "Tlc", 11), Some(8_000));
        assert_eq!(sketch.sibling_cpu("//other:new", "Tlc", 100), None);
    }

    #[test]
    fn snapshot_encode_decode_preserves_bytes_and_lru_order() {
        let mut sketch = ResourceSketch::with_shards(
            policy(20, 50, vec![]),
            small_budget(),
            Duration::from_hours(24),
            TEST_HALF_LIFE,
            1,
        );
        for (idx, name) in ["a", "b", "c", "d"].into_iter().enumerate() {
            sketch.observe(
                SketchKey::for_attempt(Some(name), Some("cc"), ""),
                &Observation {
                    peak_memory_kb: (idx as u64 + 1) * 10_000,
                    cpu_millicores: Some(1500),
                    peak_disk_kb: 2048,
                    now_s: 100 + idx as u64,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            );
        }
        // Promote "a" so "b" becomes LRU.
        assert!(
            sketch
                .lookup(&SketchKey::for_attempt(Some("a"), Some("cc"), ""), 105)
                .is_some()
        );

        let snapshot = sketch.snapshot(105);
        let bytes = sketch.encode_snapshot(105);
        assert_eq!(
            Snapshot::decode(&bytes, usize::MAX, TEST_HALF_LIFE),
            Ok(snapshot)
        );
        assert_eq!(Snapshot::compatible_written_at(&bytes), Ok(105));
        let decoded = Snapshot::decode(&bytes, usize::MAX, TEST_HALF_LIFE).expect("valid snapshot");
        assert_eq!(decoded.encode(), bytes);

        let mut restored = ResourceSketch::with_shards(
            policy(20, 50, vec![]),
            small_budget(),
            Duration::from_hours(24),
            TEST_HALF_LIFE,
            1,
        );
        assert_eq!(restored.load(decoded, 105), Ok(4));

        // Adding one more target evicts "b" (the LRU), not "a".
        restored.observe(
            SketchKey::for_attempt(Some("e"), Some("cc"), ""),
            &Observation {
                peak_memory_kb: 5000,
                now_s: 106,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        );
        assert!(
            restored
                .lookup(&SketchKey::for_attempt(Some("b"), Some("cc"), ""), 106)
                .is_none()
        );
        assert!(
            restored
                .lookup(&SketchKey::for_attempt(Some("a"), Some("cc"), ""), 106)
                .is_some()
        );
    }

    #[test]
    fn snapshot_decode_rejects_corruption_and_bounds() {
        let mut sketch = ResourceSketch::with_shards(
            policy(0, 95, vec![]),
            small_budget(),
            Duration::from_hours(24),
            TEST_HALF_LIFE,
            1,
        );
        sketch.observe(
            SketchKey::for_attempt(Some("t"), None, ""),
            &Observation {
                peak_memory_kb: 1024,
                now_s: 10,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        );
        let bytes = sketch.encode_snapshot(10);
        assert_eq!(
            Snapshot::decode(&bytes, 0, TEST_HALF_LIFE),
            Err(SketchError::InvalidEntryCount)
        );
        assert!(matches!(
            Snapshot::decode(&bytes[..bytes.len() - 1], usize::MAX, TEST_HALF_LIFE),
            Err(SketchError::Truncated { .. })
        ));
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert_eq!(
            Snapshot::decode(&trailing, usize::MAX, TEST_HALF_LIFE),
            Err(SketchError::TrailingBytes { remaining: 1 })
        );
        let mut bad_magic = bytes;
        bad_magic[0] = b'X';
        assert_eq!(
            Snapshot::decode(&bad_magic, usize::MAX, TEST_HALF_LIFE),
            Err(SketchError::InvalidMagic)
        );
    }

    #[test]
    fn weight_table_matches_exact_power_of_two_formula() {
        let base = f64::from(1_u32 << 31) * 2.0;
        for (j, &actual) in WEIGHT_TABLE.iter().enumerate() {
            let value =
                (base * 2.0_f64.powf(f64::from(u32::try_from(j).expect("j")) / 64.0)).round();
            let expected: u64 = format!("{value:.0}").parse().expect("rounded integer");
            assert_eq!(actual, expected, "step {j}");
        }
        assert_eq!(WEIGHT_TABLE[0], 1_u64 << 32);
        assert!(WEIGHT_TABLE[63] < (1_u64 << 33));
    }

    #[test]
    fn decay_exactness_and_equal_age_percentile_equivalence() {
        let h = 86_400_u64;
        let window = Duration::from_hours(7 * 24);
        let mut sketch = ResourceSketch::with_shards(
            policy(0, 50, Vec::new()),
            small_budget(),
            window,
            Duration::from_secs(h),
            1,
        );
        let key = SketchKey::for_attempt(Some("//pkg:decay"), Some("Rustc"), "");
        // Three samples across three half-lives in distinct memory buckets (within one 3.5 d half).
        let samples = [
            (2_000_u64, 1_000_u64),        // epoch 0
            (20_000_u64, h + 21_600),      // epoch 1 (quarter half-life)
            (200_000_u64, 2 * h + 43_200), // epoch 2 (half half-life)
        ];
        for &(mem_kb, at_s) in &samples {
            sketch.observe(
                key.clone(),
                &Observation {
                    peak_memory_kb: mem_kb,
                    now_s: at_s,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            );
        }
        let entry = sketch.lookup(&key, 2 * h + 43_200).expect("entry");
        let ref_epoch = entry.last_seen_s / h;
        assert_eq!(ref_epoch, 2);
        for &(mem_kb, at_s) in &samples {
            let bucket = Hist::bucket(mem_kb);
            assert_eq!(
                entry.current.memory.0[bucket],
                sample_weight(at_s, ref_epoch, h),
                "bucket {bucket} at {at_s}"
            );
        }
        // One half-life older weighs exactly half of the same step index.
        assert_eq!(sample_weight(21_600, 1, h), unit_weight(21_600, h) >> 1);

        // Equal-age equivalence: scaling every bucket by any WEIGHT_TABLE[j] gives identical
        // percentiles for p in 1..=100 across memory, disk, and CPU.
        let mut seed = 0x5eed_cafe_1234_5678_u64;
        let mut next = || {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            seed
        };
        for j in [0, 1, 17, 32, 63] {
            let scale = WEIGHT_TABLE[j];
            let mut unit_mem_cur = Hist::default();
            let mut unit_mem_prev = Hist::default();
            let mut scaled_mem_cur = Hist::default();
            let mut scaled_mem_prev = Hist::default();
            for b in 0..HIST_BUCKETS {
                let ca = next() % 20;
                let cb = next() % 20;
                unit_mem_cur.0[b] = ca;
                unit_mem_prev.0[b] = cb;
                scaled_mem_cur.0[b] = ca * scale;
                scaled_mem_prev.0[b] = cb * scale;
            }
            let mut unit_cpu_cur = CpuHist::default();
            let mut unit_cpu_prev = CpuHist::default();
            let mut scaled_cpu_cur = CpuHist::default();
            let mut scaled_cpu_prev = CpuHist::default();
            for b in 0..CPU_HIST_BUCKETS {
                let ca = next() % 20;
                let cb = next() % 20;
                unit_cpu_cur.0[b] = ca;
                unit_cpu_prev.0[b] = cb;
                scaled_cpu_cur.0[b] = ca * scale;
                scaled_cpu_prev.0[b] = cb * scale;
            }
            for p in 1..=100_u8 {
                let pct = Percent::from_percent(p);
                assert_eq!(
                    unit_mem_cur.percentile_upper_with(&unit_mem_prev, pct),
                    scaled_mem_cur.percentile_upper_with(&scaled_mem_prev, pct),
                    "mem j={j} p={p}"
                );
                assert_eq!(
                    unit_cpu_cur.percentile_midpoint_with(&unit_cpu_prev, pct),
                    scaled_cpu_cur.percentile_midpoint_with(&scaled_cpu_prev, pct),
                    "cpu j={j} p={p}"
                );
            }
        }
    }

    #[test]
    fn bucket_overflow_saturates_without_wrapping() {
        let mut hist = Hist::default();
        let w = WEIGHT_TABLE[63];
        hist.0[1] = u64::MAX - w + 1;
        hist.add(1_500, w);
        assert_eq!(hist.0[1], u64::MAX);
        hist.add(1_500, w);
        assert_eq!(hist.0[1], u64::MAX);

        let mut cpu = CpuHist::default();
        cpu.0[2] = u64::MAX - w + 1;
        cpu.add(300, w);
        assert_eq!(cpu.0[2], u64::MAX);
        cpu.add(300, w);
        assert_eq!(cpu.0[2], u64::MAX);
    }

    #[test]
    fn out_of_order_sample_across_half_window_boundary_then_raise() {
        // 24 h window (12 h half-windows), 24 h half-life.
        let mut sketch = kill_sketch();
        let key = oom_key();
        // Establish period 2 at t = 24 h (last_seen_s = 86_400, ref_epoch = 1).
        exit_with(
            &mut sketch,
            &key,
            &mut OperationPeaks::default(),
            10_000,
            2 * HALF_DAY_S,
        );
        // Out-of-order kill arrives from period 1 (previous half) at t = 20 h.
        let t_ooo = 20 * 3_600;
        let mut op = OperationPeaks::default();
        kill_memory(&mut sketch, &mut op, 40_000, t_ooo);
        let entry = sketch.lookup(&key, 2 * HALF_DAY_S).expect("entry");
        let old_bucket = Hist::bucket(40_001);
        assert_eq!(
            entry.previous.memory.0[old_bucket],
            sample_weight(t_ooo, 1, 86_400),
            "out-of-order sample must land in previous half"
        );
        assert_eq!(
            entry.current.memory.0[old_bucket], 0,
            "out-of-order sample must not pollute current half"
        );

        // Now raise the operation at t = 25 h (period 2, current half).
        let t_raise = 25 * 3_600;
        exit_with(&mut sketch, &key, &mut op, 100_000, t_raise);
        let entry = sketch.lookup(&key, t_raise).expect("entry");
        assert_eq!(
            entry.previous.memory.0[old_bucket], 0,
            "raising an out-of-order sample removes it cleanly from previous"
        );
        assert_eq!(entry.current.memory.0[old_bucket], 0);
        assert_eq!(
            entry.current.memory.0[Hist::bucket(100_000)],
            sample_weight(t_raise, 1, 86_400)
        );
        assert_eq!(
            entry.current.memory.0[Hist::bucket(10_000)],
            sample_weight(2 * HALF_DAY_S, 1, 86_400)
        );

        // An observation older than previous (period 0 while current is period 2) is dropped.
        let before = entry.clone();
        exit_with(
            &mut sketch,
            &key,
            &mut OperationPeaks::default(),
            500_000,
            3_600,
        );
        let after = sketch.lookup(&key, t_raise).expect("entry");
        assert_eq!(after.current, before.current);
        assert_eq!(after.previous, before.previous);
        assert_eq!(after.samples, before.samples);
    }

    #[test]
    fn stopped_observation_crossing_half_life_halves_old_weights_once() {
        let h = 86_400_u64;
        let mut sketch = ResourceSketch::with_shards(
            policy(0, 50, Vec::new()),
            small_budget(),
            Duration::from_hours(7 * 24),
            Duration::from_secs(h),
            1,
        );
        let key = oom_key();
        // Record initial sample in epoch 0.
        sketch.observe(
            key.clone(),
            &Observation {
                peak_memory_kb: 50_000,
                cpu_millicores: Some(2_000),
                peak_disk_kb: 10_000,
                ending: Ending::Exited,
                now_s: 10,
            },
            &mut OperationPeaks::default(),
        );
        let w0 = sample_weight(10, 0, h);
        // Stopped attempt crosses into epoch 1 (one full half-life later).
        sketch.observe(
            key.clone(),
            &Observation {
                ending: Ending::Stopped,
                peak_memory_kb: 900_000,
                cpu_millicores: Some(9_000),
                peak_disk_kb: 900_000,
                now_s: h + 10,
            },
            &mut OperationPeaks::default(),
        );
        let after_stop = sketch.lookup(&key, h + 10).expect("entry");
        assert_eq!(after_stop.last_seen_s, h + 10);
        assert_eq!(after_stop.max_memory_kb(), 50_000);
        assert_eq!(after_stop.current.memory.0[Hist::bucket(50_000)], w0 >> 1);
        assert_eq!(after_stop.current.cpu.0[CpuHist::bucket(2_000)], w0 >> 1);
        assert_eq!(after_stop.current.disk.0[Hist::bucket(10_000)], w0 >> 1);

        // Next real sample in epoch 1 must NOT halve the old weights a second time.
        sketch.observe(
            key.clone(),
            &Observation {
                peak_memory_kb: 200_000,
                cpu_millicores: Some(4_000),
                peak_disk_kb: 40_000,
                ending: Ending::Exited,
                now_s: h + 20,
            },
            &mut OperationPeaks::default(),
        );
        let after_sample = sketch.lookup(&key, h + 20).expect("entry");
        assert_eq!(
            after_sample.current.memory.0[Hist::bucket(50_000)],
            w0 >> 1,
            "old memory weight halved exactly once"
        );
        assert_eq!(
            after_sample.current.cpu.0[CpuHist::bucket(2_000)],
            w0 >> 1,
            "old CPU weight halved exactly once"
        );
        assert_eq!(
            after_sample.current.disk.0[Hist::bucket(10_000)],
            w0 >> 1,
            "old disk weight halved exactly once"
        );
        assert_eq!(
            after_sample.current.memory.0[Hist::bucket(200_000)],
            sample_weight(h + 20, 1, h)
        );
    }

    #[test]
    fn range_limit_at_thirty_one_half_lives_keeps_sample_positive_and_survives_raise() {
        let h = 86_400_u64;
        // Exact configured bound: window = 31 * half_life (31 d / 24 h), half_s = 15.5 d = 372 h.
        let window_s = 31 * h;
        let half_s = window_s / 2;
        let mut sketch = ResourceSketch::with_shards(
            policy(0, 50, Vec::new()),
            small_budget(),
            Duration::from_secs(window_s),
            Duration::from_secs(h),
            1,
        );
        let key = oom_key();
        // Two operations land in the same bucket at the start of period 1 (t = 372 h, epoch 15).
        let t_old = half_s;
        exit_with(
            &mut sketch,
            &key,
            &mut OperationPeaks::default(),
            50_000,
            t_old,
        );
        let mut raised_op = OperationPeaks::default();
        exit_with(&mut sketch, &key, &mut raised_op, 50_000, t_old + 1);

        // Advance to the very last second of period 2 (t = 1116 h - 1 s, epoch 46 -> shift = 31)
        // and raise the second operation out of the bucket.
        let t_end = 3 * half_s - 1;
        assert_eq!((t_end / h) - (t_old / h), 31);
        exit_with(&mut sketch, &key, &mut raised_op, 200_000, t_end);

        let entry = sketch.lookup(&key, t_end).expect("entry");
        let old_bucket = Hist::bucket(50_000);
        let surviving = entry.previous.memory.0[old_bucket];
        let single_weight = sample_weight(t_old, t_end / h, h);
        assert!(
            single_weight >= 2,
            "single sample at 31 half-lives must weigh >= 2; got {single_weight}"
        );
        assert_eq!(sample_weight(0, 31, h), 2);
        assert!(
            surviving >= single_weight,
            "oldest retained sample at 31 half-lives must weigh >= 1 and survive a raise; got {surviving}"
        );
        // Raising a lone sample at the 31-half-life bound still empties its bucket cleanly.
        let lone_key = SketchKey::for_attempt(Some("//pkg:lone"), Some("Rustc"), "");
        let mut lone_op = OperationPeaks::default();
        exit_with(&mut sketch, &lone_key, &mut lone_op, 50_000, t_old);
        exit_with(&mut sketch, &lone_key, &mut lone_op, 200_000, t_end);
        let lone = sketch.lookup(&lone_key, t_end).expect("lone");
        assert_eq!(lone.previous.memory.0[old_bucket], 0);
        assert_eq!(
            lone.current.memory.0[Hist::bucket(200_000)],
            sample_weight(t_end, t_end / h, h)
        );
    }

    fn assert_raise_does_not_saturate(
        entry: &Entry,
        contrib: Contribution,
        obs_t: u64,
        effective_kb: u64,
        window_s: u64,
        h: u64,
        step: usize,
    ) {
        let half_s = window_s / 2;
        let mut probe = entry.clone();
        probe.settle(obs_t, window_s);
        probe.advance(obs_t, h);
        let obs_period = obs_t / half_s;
        let ref_epoch = probe.last_seen_s / h;
        if effective_kb > 0
            && probe
                .period
                .checked_sub(obs_period)
                .is_some_and(|age| age <= 1)
            && contrib.kb != 0
            && contrib.lineage == probe.lineage
            && effective_kb > contrib.kb
            && let Some(holder) = probe.half_for_period(contrib.at / half_s)
        {
            let sub = sample_weight(contrib.at, ref_epoch, h);
            let have = holder.memory.0[Hist::bucket(contrib.kb)];
            assert!(
                have >= sub,
                "step {step}: subtraction would saturate ({have} < {sub})"
            );
        }
    }

    fn exercise_lone_sample_raise(
        entry: &mut Entry,
        now_s: &mut u64,
        shift_delta: u64,
        window_s: u64,
        h: u64,
    ) {
        let mut lone = OperationPeaks::default();
        let lone_kb = 600_000_000;
        let lone_bucket = Hist::bucket(lone_kb);
        entry.record(
            &Observation {
                peak_memory_kb: lone_kb,
                now_s: *now_s,
                ..Observation::default()
            },
            window_s,
            h,
            &mut lone,
        );
        *now_s = now_s.saturating_add(shift_delta);
        let new_ref = (*now_s).max(entry.last_seen_s) / h;
        assert!(sample_weight(lone.memory.at, new_ref, h) >= 1);
        entry.record(
            &Observation {
                peak_memory_kb: 1_500_000_000,
                now_s: *now_s,
                ..Observation::default()
            },
            window_s,
            h,
            &mut lone,
        );
        assert_eq!(entry.current.memory.0[lone_bucket], 0);
        assert_eq!(entry.previous.memory.0[lone_bucket], 0);
    }

    #[test]
    fn seeded_random_add_raise_shift_never_saturates_and_empties_lone_bucket() {
        let h = 3_600_u64;
        let window_s = 24 * h; // 24 half-lives (<= 31), half_s = 12 h
        let half_s = window_s / 2;
        let mut entry = Entry {
            lineage: 1,
            ..Entry::default()
        };
        let mut state = 0x2290_cafe_beef_1234_u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut ops: Vec<OperationPeaks> = (0..12).map(|_| OperationPeaks::default()).collect();
        let mut now_s = 10 * window_s;

        for step in 0..1_500_usize {
            let delta = match next() % 6 {
                0 => 0,
                1 => next() % h,
                2 => h + (next() % h),
                3 => 3 * h + (next() % h),
                4 => half_s / 2,
                _ => next() % (2 * h),
            };
            now_s = now_s.saturating_add(delta);
            if step % 25 == 0 {
                let shift_delta = (next() % 10) * h + (next() % h);
                exercise_lone_sample_raise(&mut entry, &mut now_s, shift_delta, window_s, h);
                continue;
            }
            let obs_t = match next() % 10 {
                0 => now_s.saturating_sub(next() % (half_s + h)),
                1 => now_s.saturating_sub(window_s + h),
                _ => now_s,
            };
            let op_idx = usize::try_from(next() % (ops.len() as u64)).expect("idx");
            let kb = 1_000_u64 << (next() % 12);
            let ending = match next() % 5 {
                0 => Ending::Stopped,
                1 => Ending::Killed {
                    resource: KillResource::Memory,
                    exceeded_kb: NonZeroU64::new(kb).expect("nonzero"),
                },
                _ => Ending::Exited,
            };
            let effective_kb = match ending {
                Ending::Exited => kb,
                Ending::Killed {
                    resource: KillResource::Memory,
                    exceeded_kb,
                } => beyond(exceeded_kb),
                _ => 0,
            };
            assert_raise_does_not_saturate(
                &entry,
                ops[op_idx].memory,
                obs_t,
                effective_kb,
                window_s,
                h,
                step,
            );
            entry.record(
                &Observation {
                    peak_memory_kb: kb,
                    cpu_millicores: Some(500 + (next() % 4_000)),
                    peak_disk_kb: kb / 2,
                    ending,
                    now_s: obs_t,
                },
                window_s,
                h,
                &mut ops[op_idx],
            );
        }
    }

    fn encode_legacy_v5_entry(key: &SketchKey, last_seen_s: u64) -> Vec<u8> {
        let mut v5_entry = Entry {
            samples: 1,
            last_seen_s,
            period: 0,
            ..Entry::default()
        };
        v5_entry.current.memory.add(40_000, 1);
        v5_entry.current.max_memory_kb = 40_000;
        v5_entry.current.cpu.add(2_000, 1);
        v5_entry.current.max_cpu_millicores = 2_000;
        v5_entry.current.disk.add(8_000, 1);
        v5_entry.current.max_disk_kb = 8_000;
        let mut bytes = Vec::new();
        bytes.extend_from_slice(SNAPSHOT_MAGIC);
        bytes.push(SNAPSHOT_VERSION_V5);
        bytes.extend_from_slice(&4_u32.to_le_bytes());
        bytes.extend_from_slice(&last_seen_s.to_le_bytes());
        bytes.extend_from_slice(&1_u64.to_le_bytes());
        encode_entry(&mut bytes, key, &v5_entry);
        bytes
    }

    #[test]
    fn per_dimension_generations_clear_only_mismatched_dimensions() {
        let h = Duration::from_hours(24);
        let make = || {
            ResourceSketch::with_shards(
                policy(20, 50, Vec::new()),
                small_budget(),
                Duration::from_hours(48),
                h,
                1,
            )
        };
        let mut source = make();
        let both_key = SketchKey::for_attempt(Some("//pkg:both"), Some("Rustc"), "");
        let cpu_only_key = SketchKey::for_attempt(Some("//pkg:cpu_only"), Some("Rustc"), "");
        source.observe(
            both_key.clone(),
            &Observation {
                peak_memory_kb: 40_000,
                cpu_millicores: Some(2_000),
                peak_disk_kb: 8_000,
                now_s: 43_200, // mid-half-life (j = 32)
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        );
        source.observe(
            cpu_only_key.clone(),
            &Observation {
                cpu_millicores: Some(3_000),
                now_s: 43_200,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        );

        // 1) v6 snapshot with mismatched CPU generation (4/4/4 vs CURRENT 5/4/4): keeps memory &
        // disk, clears only CPU, and drops the CPU-only entry.
        let mut v6_bytes = source.encode_snapshot(43_200);
        v6_bytes[5..9].copy_from_slice(&4_u32.to_le_bytes());
        assert_eq!(Snapshot::compatible_written_at(&v6_bytes), Ok(43_200));
        let decoded = Snapshot::decode(&v6_bytes, usize::MAX, h).expect("v6 decode");
        let mut restored = make();
        assert_eq!(restored.load(decoded, 43_201), Ok(1));
        assert!(
            restored.lookup(&cpu_only_key, 43_201).is_none(),
            "CPU-only entry is empty after clearing CPU and must not be restored"
        );
        let entry = restored.lookup(&both_key, 43_201).expect("both_key");
        assert_eq!(entry.max_cpu_millicores(), 0);
        assert_eq!(entry.current.cpu.total(), 0);
        assert_eq!(entry.max_memory_kb(), 40_000);
        assert_eq!(entry.max_disk_kb(), 8_000);
        assert_eq!(restored.sibling_cpu("//pkg:other", "Rustc", 43_201), None);
        let shaped = restored.shape(&entry, LiveUsage::default());
        assert_eq!(shaped.cpu_count, None);
        assert_eq!(shaped.memory_kb, 48_000);
        assert_eq!(shaped.disk_kb, 9_600);

        // 2) Memory and disk generation mismatch (5/3/3 vs CURRENT 5/4/4): keeps CPU and sibling
        // CPU, clears memory and disk.
        let mut mem_disk_bad = source.encode_snapshot(43_200);
        mem_disk_bad[9..13].copy_from_slice(&3_u32.to_le_bytes());
        mem_disk_bad[13..17].copy_from_slice(&3_u32.to_le_bytes());
        let decoded_md = Snapshot::decode(&mem_disk_bad, usize::MAX, h).expect("md decode");
        let mut restored_md = make();
        assert_eq!(restored_md.load(decoded_md, 43_201), Ok(2));
        let md_entry = restored_md.lookup(&both_key, 43_201).expect("md both");
        assert_eq!(md_entry.max_cpu_millicores(), 2_000);
        assert_eq!(md_entry.max_memory_kb(), 0);
        assert_eq!(md_entry.max_disk_kb(), 0);
        assert_eq!(md_entry.current.memory.total(), 0);
        assert_eq!(md_entry.current.disk.total(), 0);
    }

    #[test]
    fn v5_record_under_bumped_cpu_generation_keeps_memory_and_disk() {
        let h = Duration::from_hours(24);
        let both_key = SketchKey::for_attempt(Some("//pkg:both"), Some("Rustc"), "");
        // Legacy v5 record (generation 4 -> 4/4/4) restored under CURRENT (5/4/4): migrates
        // memory & disk using U = TABLE[j(last_seen_s)] and clears only CPU.
        let v5_bytes = encode_legacy_v5_entry(&both_key, 43_200);
        let migrated = Snapshot::decode(&v5_bytes, usize::MAX, h).expect("v5 decode");
        assert_eq!(migrated.generations, ResourceGenerations::uniform(4));
        let expected_unit = unit_weight(43_200, 86_400);
        assert_eq!(expected_unit, WEIGHT_TABLE[32]);
        assert_eq!(
            migrated.entries[0].1.current.memory.0[Hist::bucket(40_000)],
            expected_unit
        );
        let mut next_gen = ResourceSketch::with_shards(
            policy(20, 50, Vec::new()),
            small_budget(),
            Duration::from_hours(48),
            h,
            1,
        );
        assert_eq!(next_gen.load(migrated, 43_201), Ok(1));
        let entry = next_gen.lookup(&both_key, 43_201).expect("migrated entry");
        assert_eq!(entry.max_cpu_millicores(), 0);
        assert_eq!(entry.current.cpu.total(), 0);
        assert_eq!(entry.max_memory_kb(), 40_000);
        assert_eq!(entry.current.memory.0[Hist::bucket(40_000)], expected_unit);
        assert_eq!(entry.max_disk_kb(), 8_000);
        assert_eq!(entry.current.disk.0[Hist::bucket(8_000)], expected_unit);
    }

    #[test]
    fn saturated_cpu_histograms_shape_without_overflow() {
        let mut entry = Entry {
            samples: 2,
            last_seen_s: 100,
            period: 1,
            ..Entry::default()
        };
        entry.current.cpu.0[CpuHist::bucket(2_000)] = u64::MAX;
        entry.current.max_cpu_millicores = 2_000;
        entry.previous.cpu.0[CpuHist::bucket(1_000)] = u64::MAX;
        entry.previous.max_cpu_millicores = 1_000;
        assert!(
            entry
                .completed_cpu_at(1, Percent::from_percent(95))
                .is_some()
        );
        let sketch = ResourceSketch::with_shards(
            policy(0, 95, Vec::new()),
            small_budget(),
            Duration::from_hours(48),
            Duration::from_hours(24),
            1,
        );
        let shaped = sketch.shape(&entry, LiveUsage::default());
        assert!(shaped.cpu_count.is_some_and(|c| c > 0));
    }

    #[test]
    fn dropped_rotated_out_observation_leaves_last_seen_s_unchanged() {
        let h = 86_400_u64;
        let window_s = 2 * h;
        let half_s = window_s / 2;
        let mut sketch = ResourceSketch::with_shards(
            policy(0, 50, Vec::new()),
            small_budget(),
            Duration::from_secs(window_s),
            Duration::from_secs(h),
            1,
        );
        let key = oom_key();
        let t_live = 2 * half_s + 100; // period 2
        exit_with(
            &mut sketch,
            &key,
            &mut OperationPeaks::default(),
            50_000,
            t_live,
        );
        let before = sketch.lookup(&key, t_live).expect("entry");
        assert_eq!(before.last_seen_s, t_live);
        assert_eq!(before.samples, 1);

        // Observation from period 0 (age = 2 > 1) must be dropped without mutating last_seen_s.
        exit_with(
            &mut sketch,
            &key,
            &mut OperationPeaks::default(),
            99_000,
            50,
        );
        let after = sketch.lookup(&key, t_live).expect("entry");
        assert_eq!(after.last_seen_s, t_live);
        assert_eq!(after.samples, 1);
        assert_eq!(after.current.memory, before.current.memory);
        assert_eq!(after.previous.memory, before.previous.memory);
    }
}
