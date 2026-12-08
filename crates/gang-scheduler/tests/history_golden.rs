//! Golden-fixture tests pinning the learned-history wire format (v5 migration and v6
//! recency-weighted encoding), `SHA-256` keys, and shaped resource/duration reservations.

use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::time::Duration;

use gang_clock::Timestamp;
use gang_config::HistoryWindow;
use gang_scheduler::{
    ActionDurations, Budget, DEFAULT_HALF_LIFE_HOURS, Ending, Histories, KillResource, LiveUsage,
    MemoryDemand, Observation, OperationPeaks, Policy, ResourceSketch, Shaped, SketchKey,
    history_id,
};
use gang_spi::{LearnedHistory, RecordId, RecordKey, RecordKind};
use gang_types::Percent;

const TARGET_RESOURCE_ID: [u8; 32] = [
    125, 150, 197, 151, 12, 15, 16, 114, 221, 24, 96, 76, 65, 250, 140, 138, 107, 160, 93, 176,
    157, 166, 104, 217, 162, 185, 82, 201, 225, 103, 237, 22,
];

/// Frozen v0.4.11 (snapshot v5, unweighted counts, single generation 4) target resource record.
const TARGET_RESOURCE_BODY_V5: &[u8] = &[
    1, 0, 0, 0, 0, 0, 2, 163, 0, 78, 76, 72, 83, 5, 4, 0, 0, 0, 0, 163, 2, 0, 0, 0, 0, 0, 1, 0, 0,
    0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 47, 47, 97, 112, 112, 58, 98, 105, 110, 1, 10, 0, 0, 0, 67, 112,
    112, 67, 111, 109, 112, 105, 108, 101, 3, 0, 0, 0, 1, 5, 1, 0, 0, 0, 0, 0, 0, 0, 1, 5, 1, 0, 0,
    0, 0, 0, 0, 0, 1, 2, 1, 0, 0, 0, 0, 0, 0, 0, 48, 117, 0, 0, 0, 0, 0, 0, 244, 1, 0, 0, 0, 0, 0,
    0, 0, 8, 0, 0, 0, 0, 0, 0, 2, 5, 1, 0, 0, 0, 0, 0, 0, 0, 6, 1, 0, 0, 0, 0, 0, 0, 0, 1, 11, 1,
    0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 0, 0, 0, 0, 0, 0, 0, 65, 156, 0, 0, 0, 0, 0, 0, 220, 5, 0, 0, 0,
    0, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0, 163, 2, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0,
];

/// Expected v6 encoding after migrating [`TARGET_RESOURCE_BODY_V5`] (unit weight `2^32` for
/// `last_seen_s = 172_800` at 24 h half-life, per-dimension generations `5/4/4` which clears
/// v0.4.11 window-quantile CPU buckets and maxima while preserving memory and disk).
const TARGET_RESOURCE_BODY_V6_MIGRATED: &[u8] = &[
    1, 0, 0, 0, 0, 0, 2, 163, 0, 78, 76, 72, 83, 6, 5, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0, 0, 163, 2,
    0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 47, 47, 97, 112, 112, 58, 98, 105, 110,
    1, 10, 0, 0, 0, 67, 112, 112, 67, 111, 109, 112, 105, 108, 101, 3, 0, 0, 0, 1, 5, 0, 0, 0, 0,
    1, 0, 0, 0, 0, 1, 2, 0, 0, 0, 0, 1, 0, 0, 0, 48, 117, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 8, 0, 0, 0, 0, 0, 0, 2, 5, 0, 0, 0, 0, 1, 0, 0, 0, 6, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 1, 0, 0,
    0, 0, 1, 0, 0, 0, 65, 156, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0,
    163, 2, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0,
];

/// Golden v6 encoding produced live by replaying the observations at `t = 86_400` (previous half,
/// decayed by one 24 h half-life to `2^31`) and `t = 172_800` (current half, `2^32`), with
/// per-dimension generations `5/4/4`.
const TARGET_RESOURCE_BODY_V6: &[u8] = &[
    1, 0, 0, 0, 0, 0, 2, 163, 0, 78, 76, 72, 83, 6, 5, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0, 0, 163, 2,
    0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 47, 47, 97, 112, 112, 58, 98, 105, 110,
    1, 10, 0, 0, 0, 67, 112, 112, 67, 111, 109, 112, 105, 108, 101, 3, 0, 0, 0, 1, 5, 0, 0, 0, 0,
    1, 0, 0, 0, 1, 5, 0, 0, 0, 0, 1, 0, 0, 0, 1, 2, 0, 0, 0, 0, 1, 0, 0, 0, 48, 117, 0, 0, 0, 0, 0,
    0, 244, 1, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 2, 5, 0, 0, 0, 128, 0, 0, 0, 0, 6, 0, 0,
    0, 128, 0, 0, 0, 0, 1, 11, 0, 0, 0, 128, 0, 0, 0, 0, 1, 1, 0, 0, 0, 128, 0, 0, 0, 0, 65, 156,
    0, 0, 0, 0, 0, 0, 220, 5, 0, 0, 0, 0, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0, 163, 2, 0, 0, 0, 0, 0,
    2, 0, 0, 0, 0, 0, 0, 0, 0,
];

const COMMAND_RESOURCE_ID: [u8; 32] = [
    14, 222, 137, 161, 18, 161, 103, 147, 222, 51, 208, 202, 208, 160, 6, 238, 235, 72, 250, 185,
    195, 33, 168, 136, 108, 30, 250, 198, 123, 208, 114, 189,
];

/// Frozen v0.4.11 (snapshot v5) command resource record.
const COMMAND_RESOURCE_BODY_V5: &[u8] = &[
    1, 0, 0, 0, 0, 0, 2, 163, 0, 78, 76, 72, 83, 5, 4, 0, 0, 0, 0, 163, 2, 0, 0, 0, 0, 0, 1, 0, 0,
    0, 0, 0, 0, 0, 2, 11, 0, 0, 0, 100, 101, 97, 100, 98, 101, 101, 102, 47, 54, 52, 1, 0, 0, 0, 1,
    5, 1, 0, 0, 0, 0, 0, 0, 0, 1, 11, 1, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 0, 0, 0, 0, 0, 0, 0, 115,
    87, 0, 0, 0, 0, 0, 0, 220, 5, 0, 0, 0, 0, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 163, 2, 0, 0, 0, 0, 0, 2, 0, 0, 0,
    0, 0, 0, 0, 0,
];

/// Expected v6 command record after migrating [`COMMAND_RESOURCE_BODY_V5`] under `5/4/4` (clears
/// v0.4.11 CPU history while preserving memory and disk).
const COMMAND_RESOURCE_BODY_V6_MIGRATED: &[u8] = &[
    1, 0, 0, 0, 0, 0, 2, 163, 0, 78, 76, 72, 83, 6, 5, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0, 0, 163, 2,
    0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 11, 0, 0, 0, 100, 101, 97, 100, 98, 101, 101, 102,
    47, 54, 52, 1, 0, 0, 0, 1, 5, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 1, 0, 0, 0, 0, 1, 0, 0, 0, 115, 87,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 163, 2, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0,
    0, 0, 0,
];

/// Golden v6 command resource record produced live at `t = 172_800` under `5/4/4`.
const COMMAND_RESOURCE_BODY_V6: &[u8] = &[
    1, 0, 0, 0, 0, 0, 2, 163, 0, 78, 76, 72, 83, 6, 5, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0, 0, 163, 2,
    0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 11, 0, 0, 0, 100, 101, 97, 100, 98, 101, 101, 102,
    47, 54, 52, 1, 0, 0, 0, 1, 5, 0, 0, 0, 0, 1, 0, 0, 0, 1, 11, 0, 0, 0, 0, 1, 0, 0, 0, 1, 1, 0,
    0, 0, 0, 1, 0, 0, 0, 115, 87, 0, 0, 0, 0, 0, 0, 220, 5, 0, 0, 0, 0, 0, 0, 0, 6, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 163, 2,
    0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0,
];

const TARGET_DURATION_ID: [u8; 32] = [
    231, 70, 45, 215, 198, 118, 68, 238, 138, 221, 118, 67, 163, 123, 241, 174, 163, 166, 5, 99,
    232, 90, 224, 3, 223, 92, 156, 195, 139, 31, 147, 217,
];

const TARGET_DURATION_BODY: &[u8] = br#"{"version":1,"sampler_generation":2,"window_ms":172800000,"key":{"Target":{"mnemonic":"CppCompile","target":"//app:bin"}},"entry":{"period":2,"current":{"sum_ms":1200,"count":1},"previous":{"sum_ms":0,"count":0},"last_seen_ms":172800000}}"#;

fn make_histories(percentile: u8) -> Histories {
    let window = HistoryWindow::from_units(2);
    let sketch = ResourceSketch::with_shards(
        Policy {
            headroom_percent: 20,
            cpu_reservation_percentile: Percent::from_percent(percentile),
            classes: Vec::new(),
            reserve_cpu: true,
            reserve_memory: true,
            reserve_disk: true,
            min_cpu_millicores: NonZeroU64::MIN.saturating_add(24),
        },
        Budget {
            target: 8,
            mnemonic: 8,
            command: 8,
            probation: 8,
        },
        window.get(),
        Duration::from_hours(DEFAULT_HALF_LIFE_HOURS),
        1,
    );
    let durations = ActionDurations::new(NonZeroUsize::MIN.saturating_add(7), window);
    Histories::new(sketch, durations)
}

fn records_with(target_body: &[u8], command_body: &[u8]) -> Vec<LearnedHistory> {
    let expires_at = Timestamp::from_unix_millis(345_600_000);
    vec![
        LearnedHistory {
            key: RecordKey {
                kind: RecordKind::ResourceHistory,
                id: RecordId::new(TARGET_RESOURCE_ID),
            },
            body: target_body.to_vec(),
            expires_at,
        },
        LearnedHistory {
            key: RecordKey {
                kind: RecordKind::ResourceHistory,
                id: RecordId::new(COMMAND_RESOURCE_ID),
            },
            body: command_body.to_vec(),
            expires_at,
        },
        LearnedHistory {
            key: RecordKey {
                kind: RecordKind::DurationHistory,
                id: RecordId::new(TARGET_DURATION_ID),
            },
            body: TARGET_DURATION_BODY.to_vec(),
            expires_at,
        },
    ]
}

#[test]
fn golden_v5_records_migrate_to_v6_under_same_keys_and_preserve_shapes() {
    assert_eq!(
        history_id(0, &["//app:bin", "CppCompile"]),
        RecordId::new(TARGET_RESOURCE_ID)
    );
    assert_eq!(
        history_id(3, &["deadbeef/64"]),
        RecordId::new(COMMAND_RESOURCE_ID)
    );
    assert_eq!(
        history_id(0, &["CppCompile", "//app:bin"]),
        RecordId::new(TARGET_DURATION_ID)
    );

    let v5 = records_with(TARGET_RESOURCE_BODY_V5, COMMAND_RESOURCE_BODY_V5);
    let expected_v6 = records_with(
        TARGET_RESOURCE_BODY_V6_MIGRATED,
        COMMAND_RESOURCE_BODY_V6_MIGRATED,
    );
    let now = Timestamp::from_unix_millis(172_801_000);
    let now_s = now.as_unix_millis() / 1000;

    let mut median = make_histories(50);
    median.restore(now, &v5).expect("golden v5 migrate");

    let target_key = SketchKey::for_attempt(Some("//app:bin"), Some("CppCompile"), "");
    let cmd_key = SketchKey::for_attempt(None, None, "deadbeef/64");

    let target_entry = median
        .resource_mut()
        .lookup(&target_key, now_s)
        .expect("target restored");
    assert_eq!(
        median.resource().shape(&target_entry, LiveUsage::default()),
        Shaped {
            cpu_count: None,
            memory_kb: 48_002,
            memory_demand: MemoryDemand { kb: 40_001 },
            disk_kb: 2_458,
            class: None,
        }
    );

    let cmd_entry = median
        .resource_mut()
        .lookup(&cmd_key, now_s)
        .expect("command restored");
    assert_eq!(
        median.resource().shape(&cmd_entry, LiveUsage::default()),
        Shaped {
            cpu_count: None,
            memory_kb: 26_865,
            memory_demand: MemoryDemand { kb: 22_387 },
            disk_kb: 1_844,
            class: None,
        }
    );

    assert_eq!(
        median
            .durations_mut()
            .expected("//app:bin", "CppCompile", now),
        Some(Duration::from_millis(1_200))
    );
    assert_eq!(
        median
            .durations_mut()
            .p99("//app:bin", "CppCompile", now, NonZeroU32::MIN),
        None
    );

    let mut reencoded = Vec::new();
    median.snapshot(now, &mut reencoded);
    assert_eq!(reencoded.len(), expected_v6.len());
    for expected in &expected_v6 {
        let actual = reencoded
            .iter()
            .find(|r| r.key == expected.key)
            .expect("golden key present after v5 -> v6 migration");
        assert_eq!(actual.expires_at, expected.expires_at);
        assert_eq!(actual.body, expected.body);
    }
}

fn replay_golden_observations(target_key: &SketchKey, cmd_key: SketchKey) -> Histories {
    let mut fresh = make_histories(50);
    fresh.resource_mut().observe(
        target_key.clone(),
        &Observation {
            ending: Ending::Killed {
                resource: KillResource::Memory,
                exceeded_kb: NonZeroU64::MIN.saturating_add(39_999),
            },
            now_s: 86_400,
            ..Observation::default()
        },
        &mut OperationPeaks::default(),
    );
    fresh.resource_mut().observe(
        target_key.clone(),
        &Observation {
            peak_memory_kb: 22_387,
            cpu_millicores: Some(1_500),
            peak_disk_kb: 1_536,
            ending: Ending::Exited,
            now_s: 86_400,
        },
        &mut OperationPeaks::default(),
    );
    fresh.resource_mut().observe(
        target_key.clone(),
        &Observation {
            peak_memory_kb: 30_000,
            cpu_millicores: Some(500),
            peak_disk_kb: 2_048,
            ending: Ending::Exited,
            now_s: 172_800,
        },
        &mut OperationPeaks::default(),
    );
    let cmd_obs = Observation {
        peak_memory_kb: 22_387,
        cpu_millicores: Some(1_500),
        peak_disk_kb: 1_536,
        ending: Ending::Exited,
        now_s: 172_800,
    };
    assert!(!fresh.resource_mut().observe(
        cmd_key.clone(),
        &cmd_obs,
        &mut OperationPeaks::default()
    ));
    assert!(
        fresh
            .resource_mut()
            .observe(cmd_key, &cmd_obs, &mut OperationPeaks::default())
    );
    fresh.durations_mut().record(
        "//app:bin",
        "CppCompile",
        1_200,
        Timestamp::from_unix_millis(172_800_000),
    );
    fresh
}

#[test]
fn golden_v6_records_decode_reencode_byte_for_byte_and_match_live_replay() {
    let golden_v6 = records_with(TARGET_RESOURCE_BODY_V6, COMMAND_RESOURCE_BODY_V6);
    let now = Timestamp::from_unix_millis(172_801_000);
    let now_s = now.as_unix_millis() / 1000;
    let target_key = SketchKey::for_attempt(Some("//app:bin"), Some("CppCompile"), "");
    let cmd_key = SketchKey::for_attempt(None, None, "deadbeef/64");

    // 1) Decode golden v6 records and re-encode byte-for-byte.
    let mut restored_v6 = make_histories(50);
    restored_v6.restore(now, &golden_v6).expect("v6 restore");
    let target_entry = restored_v6
        .resource_mut()
        .lookup(&target_key, now_s)
        .expect("v6 target restored");
    assert_eq!(
        restored_v6
            .resource()
            .shape(&target_entry, LiveUsage::default()),
        Shaped {
            cpu_count: Some(653),
            memory_kb: 48_002,
            memory_demand: MemoryDemand { kb: 40_001 },
            disk_kb: 2_458,
            class: None,
        }
    );
    let mut roundtrip = Vec::new();
    restored_v6.snapshot(now, &mut roundtrip);
    assert_eq!(roundtrip.len(), golden_v6.len());
    for expected in &golden_v6 {
        let actual = roundtrip
            .iter()
            .find(|r| r.key == expected.key)
            .expect("v6 key present after round-trip");
        assert_eq!(actual.expires_at, expected.expires_at);
        assert_eq!(actual.body, expected.body);
    }

    // 2) Fresh live replay produces the exact golden v6 bytes.
    let fresh = replay_golden_observations(&target_key, cmd_key);
    let mut fresh_records = Vec::new();
    fresh.snapshot(now, &mut fresh_records);
    for expected in &golden_v6 {
        let actual = fresh_records
            .iter()
            .find(|r| r.key == expected.key)
            .expect("fresh record matches golden key");
        if expected.key.kind != RecordKind::DurationHistory {
            assert_eq!(actual.body, expected.body);
        }
    }
    let mut restored_fresh = make_histories(50);
    restored_fresh
        .restore(now, &fresh_records)
        .expect("extended duration history restores");
    assert_eq!(
        restored_fresh
            .durations_mut()
            .p99("//app:bin", "CppCompile", now, NonZeroU32::MIN),
        Some(Duration::from_millis(2_047))
    );

    let mut p95 = make_histories(95);
    p95.restore(now, &golden_v6).expect("p95 restore");
    let p95_entry = p95
        .resource_mut()
        .lookup(&target_key, now_s)
        .expect("p95 target restored");
    assert_eq!(
        p95.resource()
            .shape(&p95_entry, LiveUsage::default())
            .cpu_count,
        Some(1_800)
    );
}
