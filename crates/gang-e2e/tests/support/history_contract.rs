//! Behavioral persistence cases shared by all database backends.

use std::num::{NonZeroU64, NonZeroUsize};
use std::time::Duration;

use gang_clock::Timestamp;
use gang_config::HistoryWindow;
use gang_scheduler::{
    ActionDurations, Budget, DEFAULT_HALF_LIFE_HOURS, Histories, LiveUsage, Observation,
    OperationPeaks, Policy, ResourceSketch, SketchKey, Snapshot,
};
use gang_server::LearnedHistoryStore;
use gang_spi::{
    Acquisition, CandidateGeneration, CandidatePriority, ControllerId, ExpiringRecordPort,
    LeaderLeasePort, LearnedChange, LearnedHistory, Lease, LeaseCandidate, PortError, RecordKind,
    Takeover,
};
use gang_testkit::TestResult;
use gang_types::Percent;
use parking_lot::Mutex;
use serde_json::json;

const DAY: u64 = 86_400_000;
const START: u64 = 100 * DAY;

struct HistoryFixture(Mutex<Histories>);

impl HistoryFixture {
    fn observe(&self, key: &SketchKey, now: u64) {
        let observation = Observation {
            peak_memory_kb: 22_387,
            cpu_millicores: Some(1500),
            peak_disk_kb: 1536,
            now_s: now / 1000,
            ..Default::default()
        };
        let mut histories = self.0.lock();
        if matches!(key, SketchKey::Command { .. }) {
            assert!(!histories.resource_mut().observe(
                key.clone(),
                &observation,
                &mut OperationPeaks::default()
            ));
        }
        assert!(histories.resource_mut().observe(
            key.clone(),
            &observation,
            &mut OperationPeaks::default()
        ));
    }

    fn lookup_shape(&self, key: &SketchKey, now_s: u64) -> Option<gang_scheduler::Shaped> {
        let mut histories = self.0.lock();
        let entry = histories.resource_mut().lookup(key, now_s)?;
        Some(histories.resource().shape(&entry, LiveUsage::default()))
    }

    fn record(&self, target: &str, mnemonic: &str, millis: u64, now: Timestamp) {
        self.0
            .lock()
            .durations_mut()
            .record(target, mnemonic, millis, now);
    }

    fn expected(&self, target: &str, mnemonic: &str, now: Timestamp) -> Option<Duration> {
        self.0
            .lock()
            .durations_mut()
            .expected(target, mnemonic, now)
    }

    fn drain_changes(&self, now: Timestamp) -> Vec<LearnedChange> {
        let mut changes = Vec::new();
        self.0.lock().drain_changes(now, &mut changes);
        changes
    }

    fn restore(&self, now: Timestamp, records: &[LearnedHistory]) -> Result<usize, PortError> {
        self.0
            .lock()
            .restore(now, records)
            .map_err(PortError::backend)
    }
}

fn default_policy() -> Policy {
    Policy {
        headroom_percent: 25,
        cpu_reservation_percentile: Percent::from_percent(95),
        classes: Vec::new(),
        reserve_cpu: true,
        reserve_memory: true,
        reserve_disk: true,
        min_cpu_millicores: NonZeroU64::MIN.saturating_add(24),
    }
}

fn source(days: u32) -> Result<HistoryFixture, Box<dyn std::error::Error>> {
    source_with_cap(days, 3)
}

fn source_with_cap(days: u32, keys: usize) -> Result<HistoryFixture, Box<dyn std::error::Error>> {
    let window = HistoryWindow::from_units(u64::from(days));
    let resource = ResourceSketch::new(
        default_policy(),
        Budget::from_bytes(256 * 1024 * 1024),
        window.get(),
        Duration::from_hours(DEFAULT_HALF_LIFE_HOURS),
    );
    let durations = ActionDurations::new(
        NonZeroUsize::new(keys).ok_or("duration capacity must be nonzero")?,
        window,
    );
    Ok(HistoryFixture(Mutex::new(Histories::new(
        resource, durations,
    ))))
}

fn tiny_source() -> HistoryFixture {
    let window = HistoryWindow::from_units(2);
    let budget = Budget {
        target: 1,
        mnemonic: 1,
        command: 1,
        probation: 1,
    };
    let resource = ResourceSketch::with_shards(
        default_policy(),
        budget,
        window.get(),
        Duration::from_hours(DEFAULT_HALF_LIFE_HOURS),
        1,
    );
    let durations = ActionDurations::new(NonZeroUsize::MIN.saturating_add(2), window);
    HistoryFixture(Mutex::new(Histories::new(resource, durations)))
}

fn at(ms: u64) -> Timestamp {
    Timestamp::from_unix_millis(ms)
}

fn store() -> LearnedHistoryStore {
    LearnedHistoryStore::new(NonZeroUsize::MIN.saturating_add(4 * 1024 * 1024 - 1))
}

async fn lease<D: LeaderLeasePort>(
    db: &D,
    holder: &str,
    now: u64,
    until: u64,
) -> Result<Lease, Box<dyn std::error::Error>> {
    let candidate = LeaseCandidate {
        holder: ControllerId::new(holder),
        priority: CandidatePriority::registered(CandidateGeneration::default()),
    };
    match db
        .acquire(&candidate, at(now), at(now), at(until), Takeover::Observe)
        .await?
    {
        Acquisition::Acquired(lease) => Ok(lease),
        Acquisition::Held(_) | Acquisition::Contending(_) => Err("fixture lease held".into()),
        Acquisition::Reserved => Err("fixture lease reserved".into()),
    }
}

async fn successor<D: LeaderLeasePort>(
    db: &D,
    current: &Lease,
    now: u64,
) -> Result<Lease, Box<dyn std::error::Error>> {
    db.release(current).await?;
    lease(db, "successor", now, now + 10 * DAY).await
}

/// The histories among `changes`.
fn puts(changes: &[LearnedChange]) -> Vec<LearnedHistory> {
    changes
        .iter()
        .filter_map(|change| match change {
            LearnedChange::Put(record) => Some(record.clone()),
            LearnedChange::Delete(_) => None,
        })
        .collect()
}

/// Hands `store` what `source` learned since the last call, as the controller does, and writes it.
async fn persist<D: ExpiringRecordPort>(
    db: &D,
    lease: &Lease,
    store: &mut LearnedHistoryStore,
    source: &HistoryFixture,
    now: u64,
) -> TestResult {
    store.merge(source.drain_changes(at(now)))?;
    store.flush(db, lease, at(now)).await?;
    Ok(())
}

async fn restore<D: ExpiringRecordPort>(
    db: &D,
    lease: &Lease,
    store: &mut LearnedHistoryStore,
    source: &HistoryFixture,
    now: u64,
) -> TestResult {
    let mut records = Vec::new();
    store.load(db, lease, at(now), &mut records).await?;
    source.restore(at(now), &records)?;
    Ok(())
}

/// Restores actual resource and duration estimates, including a chunked large key.
///
/// # Errors
/// Returns fixture or storage errors.
/// # Panics
/// Panics if learned estimates do not survive a restart.
pub async fn history_restart<D: ExpiringRecordPort + LeaderLeasePort>(db: &D) -> TestResult {
    let lease = lease(db, "first", START, START + 10 * DAY).await?;
    let first = source(2)?;
    let key = SketchKey::for_attempt(Some(&"x".repeat(410 * 1024)), None, "");
    first.observe(&key, START);
    first.record("target", "compile", 1200, at(START));
    let expected = first
        .lookup_shape(&key, START / 1000)
        .ok_or("restart resource was not learned")?;
    assert!(
        expected.memory_kb > 0
            && expected.cpu_count.is_some_and(|cpu| cpu > 0)
            && expected.disk_kb > 0
    );
    let mut writer = store();
    persist(db, &lease, &mut writer, &first, START + 1000).await?;
    let lease = successor(db, &lease, START + 2000).await?;
    let second = source(2)?;
    restore(db, &lease, &mut store(), &second, START + 2000).await?;
    let restored = second
        .lookup_shape(&key, (START + 2000) / 1000)
        .ok_or("restart resource was not restored")?;
    assert_eq!(restored, expected);
    assert_eq!(
        second.expected("target", "compile", at(START + 2000)),
        Some(Duration::from_millis(1200))
    );
    Ok(())
}

/// Expired histories do not return after restart.
///
/// # Errors
/// Returns fixture or storage errors.
/// # Panics
/// Panics if an expired measurement is restored.
pub async fn history_expiry<D: ExpiringRecordPort + LeaderLeasePort>(db: &D) -> TestResult {
    let lease = lease(db, "first", START, START + 10 * DAY).await?;
    let first = source(2)?;
    let key = SketchKey::for_attempt(None, None, "expiry");
    first.observe(&key, START);
    first.record("", "expiry", 900, at(START));
    persist(db, &lease, &mut store(), &first, START + 1000).await?;
    let lease = successor(db, &lease, START + 2 * DAY).await?;
    let second = source(2)?;
    restore(db, &lease, &mut store(), &second, START + 2 * DAY).await?;
    assert!(
        second
            .lookup_shape(&key, (START + 2 * DAY) / 1000)
            .is_none()
    );
    assert_eq!(second.expected("", "expiry", at(START + 2 * DAY)), None);
    Ok(())
}

/// Duration LRU eviction removes its previously persisted head.
///
/// # Errors
/// Returns fixture or storage errors.
/// # Panics
/// Panics if an evicted record remains in storage or is restored.
pub async fn history_eviction<D: ExpiringRecordPort + LeaderLeasePort>(db: &D) -> TestResult {
    let lease = lease(db, "first", START, START + 10 * DAY).await?;
    let first = source(2)?;
    first.record("", "old", 500, at(START));
    let learned = first.drain_changes(at(START));
    let old = puts(&learned)
        .into_iter()
        .find(|r| r.key.kind == RecordKind::DurationHistory)
        .ok_or("eviction fixture has no duration")?;
    let mut writer = store();
    writer.merge(learned)?;
    writer.flush(db, &lease, at(START)).await?;
    assert!(db.get(&old.key, at(START)).await?.is_some());
    for mnemonic in ["one", "two", "three"] {
        first.record("", mnemonic, 700, at(START + 1000));
    }
    persist(db, &lease, &mut writer, &first, START + 1000).await?;
    assert!(db.get(&old.key, at(START + 1000)).await?.is_none());
    let lease = successor(db, &lease, START + 2000).await?;
    let mut reader = store();
    let second = source(2)?;
    restore(db, &lease, &mut reader, &second, START + 2000).await?;
    assert_eq!(second.expected("", "old", at(START + 2000)), None);
    assert_eq!(
        second.expected("", "three", at(START + 2000)),
        Some(Duration::from_millis(700))
    );
    // A successor with a lower cap retains the newest records, independently
    // of the database's key ordering, and removes the evicted head on flush.
    let larger = source_with_cap(2, 4)?;
    for (index, name) in ["cap-old", "cap-one", "cap-two", "cap-three"]
        .into_iter()
        .enumerate()
    {
        larger.record("", name, 1000, at(START + 3000 + index as u64));
    }
    let oldest = gang_spi::RecordKey {
        kind: RecordKind::DurationHistory,
        id: gang_scheduler::history_id(1, &["cap-old"]),
    };
    persist(db, &lease, &mut reader, &larger, START + 4000).await?;
    assert!(db.get(&oldest, at(START + 4000)).await?.is_some());
    let lease = successor(db, &lease, START + 5000).await?;
    let smaller = source(2)?;
    let mut reader = store();
    restore(db, &lease, &mut reader, &smaller, START + 5000).await?;
    assert_eq!(smaller.expected("", "cap-old", at(START + 5000)), None);
    for name in ["cap-one", "cap-two", "cap-three"] {
        assert_eq!(
            smaller.expected("", name, at(START + 5000)),
            Some(Duration::from_secs(1))
        );
    }
    persist(db, &lease, &mut reader, &smaller, START + 5000).await?;
    assert!(db.get(&oldest, at(START + 5000)).await?.is_none());
    Ok(())
}

/// A restart after any number of flushes restores exactly what was flushed: what was learned
/// since the last flush is lost, and what was evicted since an earlier flush is gone.
///
/// # Errors
/// Returns fixture or storage errors.
/// # Panics
/// Panics if a restored estimate differs from the one flushed.
pub async fn history_flush_prefixes<D: ExpiringRecordPort + LeaderLeasePort>(db: &D) -> TestResult {
    let lease = lease(db, "writer", START, START + 10 * DAY).await?;
    let writer = tiny_source();
    let mut writer_store = store();
    let targets: Vec<SketchKey> = (0..5)
        .map(|index| SketchKey::for_attempt(Some(&format!("//pkg:{index}")), None, ""))
        .collect();
    for (round, target) in targets.iter().enumerate() {
        let round = round as u64;
        let now = START + (round + 1) * 1000;
        writer.observe(target, now);
        writer.record("", &format!("mnemonic{round}"), 100 * (round + 1), at(now));
        persist(db, &lease, &mut writer_store, &writer, now).await?;
        let flushed: Vec<_> = targets
            .iter()
            .map(|key| writer.lookup_shape(key, now / 1000))
            .collect();
        let durations: Vec<_> = (0..=round)
            .map(|index| writer.expected("", &format!("mnemonic{index}"), at(now)))
            .collect();
        // Learned after the flush: a restart does not see it.
        writer.observe(&targets[0], now + 500);
        writer.record("", &format!("unflushed{round}"), 7, at(now + 500));

        let restarted = tiny_source();
        let mut records = Vec::new();
        store().prepare(db, at(now), &mut records).await?;
        restarted.restore(at(now), &records)?;
        for (key, flushed) in targets.iter().zip(&flushed) {
            assert_eq!(
                &restarted.lookup_shape(key, now / 1000),
                flushed,
                "round {round}: {key:?}"
            );
        }
        for (index, flushed) in durations.iter().enumerate() {
            assert_eq!(
                &restarted.expected("", &format!("mnemonic{index}"), at(now)),
                flushed,
                "round {round}: mnemonic{index}"
            );
        }
        assert_eq!(
            restarted.expected("", &format!("unflushed{round}"), at(now)),
            None
        );
    }
    Ok(())
}

/// A new leader with fresh production collectors sees the previous leader's measurements.
///
/// # Errors
/// Returns fixture or storage errors.
/// # Panics
/// Panics if the successor cannot use the previous leader's estimates.
pub async fn history_new_leader<D: ExpiringRecordPort + LeaderLeasePort>(db: &D) -> TestResult {
    let first_lease = lease(db, "first", START, START + 5000).await?;
    let first = source(2)?;
    let key = SketchKey::for_attempt(None, None, "leader");
    first.observe(&key, START);
    let expected = first
        .lookup_shape(&key, START / 1000)
        .ok_or("leader resource was not learned")?;
    assert!(
        expected.memory_kb > 0
            && expected.cpu_count.is_some_and(|cpu| cpu > 0)
            && expected.disk_kb > 0
    );
    first.record("", "leader", 800, at(START));
    persist(db, &first_lease, &mut store(), &first, START + 1000).await?;
    let next_lease = lease(db, "second", START + 5001, START + 3 * DAY).await?;
    let second = source(2)?;
    restore(db, &next_lease, &mut store(), &second, START + 6000).await?;
    let restored = second
        .lookup_shape(&key, (START + 6000) / 1000)
        .ok_or("successor resource was not restored")?;
    assert_eq!(restored, expected);
    assert_eq!(
        second.expected("", "leader", at(START + 6000)),
        Some(Duration::from_millis(800))
    );
    Ok(())
}

/// Incompatible format, window and sampler generation are discarded and left in the store.
///
/// # Errors
/// Returns fixture or storage errors.
/// # Panics
/// Panics if incompatible data is restored or deleted.
pub async fn history_incompatible<D: ExpiringRecordPort + LeaderLeasePort>(db: &D) -> TestResult {
    let lease = lease(db, "first", START, START + 10 * DAY).await?;
    let first = source(2)?;
    for name in ["format", "window", "sampler"] {
        first.observe(&SketchKey::for_attempt(None, None, name), START);
        first.record("", name, 500, at(START));
    }
    let mut records = puts(&first.drain_changes(at(START)));
    for record in &mut records {
        match record.key.kind {
            RecordKind::ResourceHistory => {
                let mut snap = Snapshot::decode(&record.body[9..], 1)?;
                let label = match &snap
                    .entries
                    .first()
                    .ok_or("resource fixture has no entry")?
                    .0
                {
                    SketchKey::Command { digest } => digest.as_ref(),
                    _ => return Err("resource fixture key is not a command".into()),
                };
                match label {
                    "format" => record.body[0] = 99,
                    "window" => record.body[1..9].copy_from_slice(&1_u64.to_be_bytes()),
                    "sampler" => {
                        snap.generations.cpu += 1;
                        snap.generations.memory += 1;
                        snap.generations.disk += 1;
                        record.body.truncate(9);
                        record.body.extend_from_slice(&snap.encode());
                    }
                    _ => return Err("unexpected resource fixture key".into()),
                }
            }
            RecordKind::DurationHistory => {
                let mut value: serde_json::Value = serde_json::from_slice(&record.body)?;
                match value["key"]["Mnemonic"].as_str() {
                    Some("format") => value["version"] = json!(99),
                    Some("window") => value["window_ms"] = json!(1),
                    Some("sampler") => value["sampler_generation"] = json!(999),
                    _ => return Err("unexpected duration fixture key".into()),
                }
                record.body = serde_json::to_vec(&value)?;
            }
            _ => return Err("unexpected history record kind".into()),
        }
    }
    let mut writer = store();
    writer.merge(records.iter().cloned().map(LearnedChange::Put))?;
    writer.flush(db, &lease, at(START)).await?;
    let lease = successor(db, &lease, START + 1000).await?;
    let second = source(2)?;
    let mut reader = store();
    restore(db, &lease, &mut reader, &second, START + 1000).await?;
    for name in ["format", "window", "sampler"] {
        assert!(
            second
                .lookup_shape(
                    &SketchKey::for_attempt(None, None, name),
                    (START + 1000) / 1000
                )
                .is_none()
        );
        assert_eq!(second.expected("", name, at(START + 1000)), None);
    }
    persist(db, &lease, &mut reader, &second, START + 1000).await?;
    for record in records {
        assert!(
            db.get(&record.key, at(START + 1000)).await?.is_some(),
            "a controller leaves the records it cannot read in the store"
        );
    }
    Ok(())
}

/// Resource LRU eviction removes the persisted head before its original expiry.
///
/// # Errors
/// Returns fixture or storage errors.
/// # Panics
/// Panics if the evicted measurement survives or the replacement is lost.
pub async fn history_resource_eviction<D: ExpiringRecordPort + LeaderLeasePort>(
    db: &D,
) -> TestResult {
    let lease = lease(db, "first", START, START + 10 * DAY).await?;
    let first = tiny_source();
    let old = SketchKey::for_attempt(Some("old-target"), None, "");
    let new = SketchKey::for_attempt(Some("new-target"), None, "");
    first.observe(&old, START);
    let learned = first.drain_changes(at(START));
    let records = puts(&learned);
    assert_eq!(records.len(), 1);
    let old_head = records[0].key;
    let mut writer = store();
    writer.merge(learned)?;
    writer.flush(db, &lease, at(START)).await?;
    assert!(db.get(&old_head, at(START)).await?.is_some());
    first.observe(&new, START + 1000);
    assert!(first.lookup_shape(&old, (START + 1000) / 1000).is_none());
    let expected = first
        .lookup_shape(&new, (START + 1000) / 1000)
        .ok_or("replacement resource was not learned")?;
    assert!(
        expected.memory_kb > 0
            && expected.cpu_count.is_some_and(|cpu| cpu > 0)
            && expected.disk_kb > 0
    );
    persist(db, &lease, &mut writer, &first, START + 1000).await?;
    assert!(db.get(&old_head, at(START + 1000)).await?.is_none());
    let lease = successor(db, &lease, START + 2000).await?;
    let second = tiny_source();
    restore(db, &lease, &mut store(), &second, START + 2000).await?;
    assert!(second.lookup_shape(&old, (START + 2000) / 1000).is_none());
    let restored = second
        .lookup_shape(&new, (START + 2000) / 1000)
        .ok_or("replacement resource was not restored")?;
    assert_eq!(restored, expected);
    Ok(())
}

/// A controller that rolls back to a version that cannot read the current `NLHS\x06` records
/// starts cold and leaves them in the store.
///
/// # Errors
/// Returns fixture or storage errors.
/// # Panics
/// Panics if the record is duplicated, loses samples, or the rollback deletes it.
pub async fn history_rollback_preserves_unread_records<D: ExpiringRecordPort + LeaderLeasePort>(
    db: &D,
) -> TestResult {
    let target = "//pkg:rollback_target";
    let mnemonic = "Rustc";
    let key = SketchKey::for_attempt(Some(target), Some(mnemonic), "");
    let record_key = gang_spi::RecordKey {
        kind: RecordKind::ResourceHistory,
        id: gang_scheduler::history_id(0, &[target, mnemonic]),
    };
    let started_ms = START;

    // Phase 1: the running controller observes the key twice and flushes one `NLHS\x06` record.
    let lease = lease(db, "running", started_ms, started_ms + 10 * DAY).await?;
    let running = source(2)?;
    running.observe(&key, started_ms + 1_000);
    running.observe(&key, started_ms + 2_000);
    let mut running_store = store();
    persist(db, &lease, &mut running_store, &running, started_ms + 4_000).await?;

    let mut loaded = Vec::new();
    running_store
        .load(db, &lease, at(started_ms + 4_000), &mut loaded)
        .await?;
    assert_eq!(loaded.len(), 1, "one record per key");
    assert_eq!(loaded[0].key, record_key);
    assert_eq!(&loaded[0].body[9..14], b"NLHS\x06");
    let snap = Snapshot::decode(&loaded[0].body[9..], 1)?;
    assert_eq!(
        snap.generations,
        gang_scheduler::ResourceGenerations::CURRENT
    );
    assert_eq!(snap.entries.len(), 1);
    assert_eq!(snap.entries[0].1.samples, 2);

    assert_rollback_cold_start_and_preservation(
        db, &lease, record_key, &key, &loaded[0], started_ms,
    )
    .await
}

async fn assert_rollback_cold_start_and_preservation<D: ExpiringRecordPort + LeaderLeasePort>(
    db: &D,
    v6_lease: &Lease,
    record_key: gang_spi::RecordKey,
    key: &SketchKey,
    v6_record: &LearnedHistory,
    started_ms: u64,
) -> TestResult {
    // Phase 3: real rollback controller lifecycle (`prepare` -> restore skips unread v6 ->
    // `imported(&[])` -> `activate` -> flush of `other`) starts cold and leaves the v6 head,
    // which it never changed.
    let raw_before = db
        .get(&record_key, at(started_ms + 6_000))
        .await?
        .ok_or("v6 head missing before rollback write")?;
    let mut rb_store = store();
    let mut prepared = Vec::new();
    rb_store
        .prepare(db, at(started_ms + 6_000), &mut prepared)
        .await?;
    assert_eq!(prepared.len(), 1);
    assert_eq!(prepared[0].key, record_key);
    assert_eq!(&prepared[0].body[9..14], b"NLHS\x06");

    let mut future = v6_record.clone();
    future.body[13] = 7;
    let cold = source(2)?;
    assert_eq!(
        cold.restore(at(started_ms + 6_000), &[future])?,
        1,
        "the record of an unknown future version is counted as discarded"
    );
    assert!(
        cold.lookup_shape(key, (started_ms + 6_000) / 1000)
            .is_none(),
        "unknown future snapshot version must start cold rather than interpret weights"
    );
    rb_store.imported(&[]);

    let rb_lease = successor(db, v6_lease, started_ms + 6_000).await?;
    rb_store
        .activate(db, &rb_lease, at(started_ms + 7_000))
        .await?;
    let other_key = SketchKey::for_attempt(Some("//pkg:rollback_other"), Some("Rustc"), "");
    let rolled_back = source(2)?;
    rolled_back.observe(&other_key, started_ms + 8_000);
    persist(
        db,
        &rb_lease,
        &mut rb_store,
        &rolled_back,
        started_ms + 8_000,
    )
    .await?;
    let raw_after = db
        .get(&record_key, at(started_ms + 8_000))
        .await?
        .ok_or("v6 record must remain preserved in store across rollback")?;
    assert_eq!(raw_after.body, raw_before.body);
    Ok(())
}
