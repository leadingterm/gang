//! Mixed-size workload on saturated workers: idle CPU stays low and no Gate head is delayed.

#![cfg(test)]

mod support;

use std::ops::RangeInclusive;

use support::{DrainFleet, MIXED_HEADS};

/// Queued entries the placement scans of all seeds may evaluate. Without the entry-class cache
/// they evaluated 651,722 entries (424,578 in the head segments, 227,145 in the resume
/// segments); with it, about 63,000, because the thousands of blocked entries of one scan
/// differ in a handful of classes. The rest of the inspected entries take their class's verdict.
const MIXED_EVALUATED_ENTRIES: u64 = 100_000;
/// Seeds of the jittered mixed scenario, each drawing its own completion times.
const MIXED_SEEDS: RangeInclusive<u64> = 1..=10;
/// Summed over `MIXED_SEEDS`, with at most one hold per priority tier (the rule this change
/// replaced, measured at 8b73c74 with the same jitter streams; the knob that selected it no
/// longer exists): fleet idle CPU in core-seconds, the start in seconds of the Gate head of
/// each queue rank, and the mean wait in seconds of the 8-core Interactive tests.
const ONE_HOLD_PER_TIER_IDLE_CORE_S: u128 = 730_194;
const ONE_HOLD_PER_TIER_STARTS_S: [u64; MIXED_HEADS] = [4_294, 5_990, 7_523];
const ONE_HOLD_PER_TIER_TEST_WAIT_S: u64 = 12_150;

/// Mixed sizes on 13 saturated 15-core workers: three 13,984m Gate heads, then rounds of six
/// 1-core compiles, one 4-core link and one 8-core Interactive test, every completion up to
/// 20% early or late. Every aged head may hold, up to the fleet hold limit; against one hold
/// per tier that costs at most 5% more idle CPU and Interactive test wait, and starts no Gate
/// head later. Compared over seeds: under jitter a pin ranked by projection can drain after a
/// worker an unheld head would have found later, so a single seed may start one head later.
/// On every seed the Gate heads start in queue order: capacity that frees on a younger head's
/// worker goes to the oldest head waiting.
#[test]
fn mixed_sizes_cost_little_idle_and_no_head_delay() {
    let mut idle_core_s = 0_u128;
    let mut evaluated = 0_u64;
    let mut starts_s = [0_u64; MIXED_HEADS];
    let mut test_wait_s = 0_u64;
    for seed in MIXED_SEEDS {
        let mut fleet = DrainFleet::mixed(seed);
        fleet.run_until(fleet.started_ms + 3 * 3_600_000);
        assert!(
            fleet.sim.scheduler.queue().is_empty(),
            "seed {seed}: all work started"
        );
        evaluated += fleet
            .sim
            .scanned
            .iter()
            .map(|counts| counts.evaluated)
            .sum::<u64>();
        idle_core_s += fleet.fleet_idle / 1_000_000;
        let seed_starts_s: Vec<u64> = fleet
            .heads
            .iter()
            .map(|&head| {
                let (_, dispatched_ms) = fleet.head_start(head).expect("head started");
                (dispatched_ms - fleet.started_ms) / 1_000
            })
            .collect();
        assert!(
            seed_starts_s.is_sorted(),
            "seed {seed}: Gate heads started out of queue order at {seed_starts_s:?} s"
        );
        for (sum, started_s) in starts_s.iter_mut().zip(seed_starts_s) {
            *sum += started_s;
        }
        let waits = fleet.waits_ms(&fleet.tests);
        let count = u64::try_from(waits.len()).expect("fits u64");
        test_wait_s += waits.iter().sum::<u64>() / count / 1_000;
    }
    assert!(
        evaluated <= MIXED_EVALUATED_ENTRIES,
        "{evaluated} queued entries were evaluated, over the {MIXED_EVALUATED_ENTRIES} the entry classes allow"
    );
    assert!(
        idle_core_s * 100 <= ONE_HOLD_PER_TIER_IDLE_CORE_S * 105,
        "idle {idle_core_s} core-s exceeds one hold per tier's {ONE_HOLD_PER_TIER_IDLE_CORE_S} by over 5%"
    );
    assert!(
        u128::from(test_wait_s) * 100 <= u128::from(ONE_HOLD_PER_TIER_TEST_WAIT_S) * 105,
        "Interactive test wait {test_wait_s} s exceeds one hold per tier's {ONE_HOLD_PER_TIER_TEST_WAIT_S} s by over 5%"
    );
    for (rank, (started_s, baseline_s)) in starts_s
        .into_iter()
        .zip(ONE_HOLD_PER_TIER_STARTS_S)
        .enumerate()
    {
        assert!(
            started_s <= baseline_s,
            "Gate head {rank} started at {started_s} s summed over seeds, after {baseline_s} s with one hold per tier"
        );
    }
}
