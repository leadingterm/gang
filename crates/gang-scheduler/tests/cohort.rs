//! A Gate shard cohort leaves Interactive a measured share of its throughput.

#![cfg(test)]

mod support;

use gang_scheduler::PriorityTier;
use support::{DRAIN_FILLERS, DrainFleet, SHARD_MS, drain_order, filler_ms};

/// How much later than the two-wave bound the last shard may start with the hold limit of 6.
const LAST_SHARD_SLACK_MS: u64 = 60_000;

/// Interactive core-seconds the shard cohort scenario completes by the end of the first wave
/// (1,260 s) and of the second (1,860 s) with at most one hold per priority tier, the rule this
/// change replaced (measured at 8b73c74; the knob that selected it no longer exists).
const ONE_HOLD_PER_TIER_COHORT_INTERACTIVE_CORE_S: [u64; 2] = [15_360, 43_200];

/// The Gate shard cohort with the mixed scenario's Interactive rounds queued behind it. Hold
/// slots follow the tier dispatch weights, so with the hold limit of 6 (two fifths of 13 workers)
/// Gate keeps 5 slots and Interactive 1 while both have aged blocked heads, and Gate preempts no
/// Interactive hold within that share.
/// Interactive keeps a measured floor of its throughput under one hold per tier through each
/// wave and finishes all of its work by 3,600 s, as it does under one hold per tier, and the
/// shards still start within two waves and one minute. The last shard starts at 1,860 s when 12
/// of 13 workers hold or when 5 do, and at 1,920 s with the 6 holds of two fifths of 13: fewer held
/// workers drain for the cohort, so the last shard waits for the third shard on the earliest-draining
/// worker (720, 1,320, 1,920 s) instead of for a late-draining one.
#[test]
fn a_gate_cohort_leaves_interactive_a_floor() {
    let mut fleet = DrainFleet::shard_cohort(true);
    let holds = fleet.workers.len() - 1;
    let order = drain_order();
    let first_wave_ms = filler_ms(order[holds - 1], DRAIN_FILLERS);
    let wave_ends = [first_wave_ms, first_wave_ms + SHARD_MS];
    let all_done_end = fleet.started_ms + 3_600_000;
    fleet.run_until(all_done_end);
    let interactive = fleet.interactive.clone();
    // The policy is weighted fair share in dispatches: while both tiers are backlogged,
    // Interactive is dispatched at least `w_I / (w_G + w_I)` of the time, less at most one
    // weight round of discretisation (the `w_I` dispatches a round gives it). Core-seconds
    // depend on the action sizes and are only reported.
    let (weight_gate, weight_interactive) = (
        u64::from(PriorityTier::Gate.dispatch_weight()),
        u64::from(PriorityTier::Interactive.dispatch_weight()),
    );
    for (wave_ms, baseline) in wave_ends
        .into_iter()
        .zip(ONE_HOLD_PER_TIER_COHORT_INTERACTIVE_CORE_S)
    {
        let until_ms = fleet.started_ms + wave_ms;
        let (interactive_dispatches, gate_dispatches) =
            fleet.dispatches_between(fleet.started_ms..=until_ms);
        let completed = fleet.completed_core_s(&interactive, until_ms);
        eprintln!(
            "Interactive by {} s: {interactive_dispatches} of {} dispatches, {completed} \
                 core-s of one hold per tier's {baseline}",
            wave_ms / 1_000,
            interactive_dispatches + gate_dispatches
        );
        let backlogged = interactive.iter().any(|(operation, _)| {
            fleet
                .starts
                .get(operation)
                .is_none_or(|&(_, started_ms)| started_ms > until_ms)
        });
        assert!(
            !backlogged
                || (interactive_dispatches + weight_interactive)
                    * (weight_gate + weight_interactive)
                    >= (interactive_dispatches + gate_dispatches) * weight_interactive,
            "Interactive got {interactive_dispatches} of {} dispatches by {} s, under \
                 {weight_interactive}/{} of them less one round",
            interactive_dispatches + gate_dispatches,
            wave_ms / 1_000,
            weight_gate + weight_interactive
        );
    }
    let total: u64 = interactive
        .iter()
        .map(|(operation, cores)| cores * fleet.runtimes[operation] / 1_000)
        .sum();
    assert_eq!(
        fleet.completed_core_s(&interactive, all_done_end),
        total,
        "all Interactive work completes by 3,600 s"
    );
    let last_shard_ms = fleet
        .heads
        .iter()
        .filter_map(|&shard| fleet.head_start(shard))
        .map(|(_, started_ms)| started_ms - fleet.started_ms)
        .max();
    assert!(
        last_shard_ms.is_some_and(|last| last <= wave_ends[1] + LAST_SHARD_SLACK_MS),
        "the last shard started at {last_shard_ms:?} ms, after the two-wave bound and a minute"
    );
}
