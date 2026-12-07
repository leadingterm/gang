//! Whole-worker heads: which worker each pins, when it starts, and how holds move and give way.

#![cfg(test)]

mod support;

use gang_scheduler::{PriorityTier, compare_workers};
use gang_types::property;
use support::{
    DRAIN_FILLER_CORES, DRAIN_FILLERS, DrainFleet, HEAD_MILLICORES, LONG_BACKLOG_MS, SHARD_MS,
    SHARDS, SHORT_BACKLOG_MS, drain_order, drain_request, filler_ms,
};

/// Millicore-ms that `worker`'s fillers free before it drains, which no refill may use while
/// a hold pins it from the start.
fn released_before_drain(worker: usize) -> u128 {
    let drain_ms = filler_ms(worker, DRAIN_FILLERS);
    (1..DRAIN_FILLERS)
        .map(|slot| {
            let unused_ms = drain_ms - filler_ms(worker, slot);
            u128::from(DRAIN_FILLER_CORES * 1_000 * unused_ms)
        })
        .sum()
}

/// `gang#97`: a 13,984m head on 13 saturated 15-core workers pins the worker whose learned
/// attempts drain first, starts when that worker drains, and idles capacity only there.
#[test]
fn whole_worker_head_pins_the_earliest_projected_drain() {
    let mut fleet = DrainFleet::saturated(1, SHORT_BACKLOG_MS);
    let head = fleet.heads[0];
    let earliest = drain_order()[0];
    let registry = fleet.sim.scheduler.workers();
    let placement_first = fleet
        .workers
        .iter()
        .copied()
        .min_by(|&left, &right| {
            compare_workers(
                registry.get(left).expect("worker"),
                registry.get(right).expect("worker"),
            )
        })
        .expect("workers");
    assert_ne!(
        placement_first, fleet.workers[earliest],
        "the scenario must separate placement rank from the earliest drain"
    );
    assert_eq!(
        fleet.pinned(head),
        Some(fleet.workers[earliest]),
        "the hold must pin worker {earliest}, the earliest projected fit"
    );

    let projected_ms = fleet.started_ms + filler_ms(earliest, DRAIN_FILLERS);
    fleet.run_until(projected_ms);
    // Zero tolerance: the harness acknowledges each assignment in its dispatch step and
    // completes it at exactly its learned runtime, which are the projection's inputs.
    assert_eq!(
        fleet.head_start(head),
        Some((fleet.workers[earliest], projected_ms)),
        "the head starts when its pinned worker drains"
    );
    assert!(fleet.backlog_waits());
    assert_eq!(
        fleet.other_idle, 0,
        "the backlog refills every slot freed off the pinned worker"
    );
    // Without a hold the backlog refills each freed filler slot at once, so the hold idles at
    // most those slots until the drain: less than one worker for the drain interval.
    let lost = fleet.held_idle[earliest];
    let released = released_before_drain(earliest);
    assert!(
        lost <= released,
        "lost {lost} millicore-ms exceeds the {released} the pinned worker released"
    );
    fleet.sim.run_to_quiescence();
}

/// `gang#97` with several same-tier whole-worker heads: each holds its own worker, so the k-th
/// head starts at the k-th earliest drain instead of queueing behind earlier heads' drains,
/// and each hold idles only what its own worker frees before draining.
#[test]
fn same_tier_heads_each_drain_their_own_worker() {
    let order = drain_order();
    for heads in [2, 3] {
        let mut fleet = DrainFleet::saturated(heads, LONG_BACKLOG_MS);
        let last_ms = fleet.started_ms + filler_ms(order[heads - 1], DRAIN_FILLERS);
        fleet.run_until(last_ms);
        for (rank, &head) in fleet.heads.iter().enumerate() {
            let worker = order[rank];
            let drain_ms = fleet.started_ms + filler_ms(worker, DRAIN_FILLERS);
            assert_eq!(
                fleet.head_start(head),
                Some((fleet.workers[worker], drain_ms)),
                "head {rank} of {heads} starts when worker {worker} drains"
            );
            let lost = fleet.held_idle[worker];
            let released = released_before_drain(worker);
            assert!(
                lost <= released,
                "head {rank} of {heads}: lost {lost} millicore-ms exceeds the {released} worker {worker} released"
            );
        }
        assert!(fleet.backlog_waits());
        assert_eq!(fleet.other_idle, 0, "{heads} heads idled unpinned workers");
    }
}

/// The `gang#97` Gate shard cohort: 24 whole-worker shards learned at 600 s on 13 saturated
/// workers, with a placeable Gate backlog refilling every freed slot. The fleet hold limit
/// (drainable workers minus one: 12) is the only cap, so the 12 earliest-draining workers
/// each start a shard the moment they drain and the other 12 shards follow as those finish:
/// two waves, the last shard starting no later than the 12th drain plus one shard runtime.
#[test]
fn gate_shards_start_in_two_waves() {
    let mut fleet = DrainFleet::shards();
    let holds = fleet.workers.len() - 1;
    let waves = u64::try_from(SHARDS.div_ceil(holds)).expect("fits u64");
    assert_eq!((holds, waves), (12, 2));
    fleet.run_until(fleet.started_ms + 2 * 3_600_000);
    let order = drain_order();
    for &worker in &order[..holds] {
        let key = fleet.workers[worker];
        let first_ms = fleet
            .heads
            .iter()
            .filter_map(|&head| fleet.head_start(head))
            .filter_map(|(started_on, at_ms)| (started_on == key).then_some(at_ms))
            .min();
        let drain_ms = fleet.started_ms + filler_ms(worker, DRAIN_FILLERS);
        assert_eq!(
            first_ms,
            Some(drain_ms),
            "worker {worker} starts a shard when it drains"
        );
    }
    let first_wave_ms = filler_ms(order[holds - 1], DRAIN_FILLERS);
    let bound_ms = fleet.started_ms + first_wave_ms + (waves - 1) * SHARD_MS;
    for (index, &shard) in fleet.heads.iter().enumerate() {
        let (_, started_ms) = fleet.head_start(shard).expect("shard started");
        assert!(
            started_ms <= bound_ms,
            "shard {index} started at {} s, after the {} s bound",
            (started_ms - fleet.started_ms) / 1_000,
            (bound_ms - fleet.started_ms) / 1_000
        );
    }
}

/// The review's scenario: same-tier heads on three 15-core workers (hold limit 2). The older,
/// a 15-core head, pins the worker that drains at 340 s; the younger pins one learned to drain
/// at 600 s, which frees at 100 s while same-tier work waits. The older head starts there at
/// 100 s, whatever the younger head's size, and the younger one takes the older's pin.
#[test]
fn early_capacity_goes_to_the_older_same_tier_head() {
    for younger_cores in [1, 15] {
        let history = [("w1", 340_000), ("w2", 600_000), ("w3", 900_000)]
            .map(|(name, runtime_ms)| (format!("//compress:{name}"), "Block", runtime_ms));
        let mut fleet = DrainFleet::with_history(&history);
        for (name, runtime_ms) in [("w1", 340_000), ("w2", 100_000), ("w3", 900_000)] {
            fleet.add_worker();
            let request = drain_request(
                &format!("operations/block-{name}"),
                &format!("//compress:{name}"),
                "Block",
                10,
                (property::CPU_COUNT, 15),
            );
            fleet.submit(request, runtime_ms);
        }
        let [w1, w2] = [0, 1].map(|index| fleet.workers[index]);
        let older = fleet.submit_head_with("operations/older", 100, (property::CPU_COUNT, 15));
        let younger = fleet.submit_head_with(
            "operations/younger",
            100,
            (property::CPU_COUNT, younger_cores),
        );
        for index in 0..30 {
            let request = drain_request(
                &format!("operations/backlog-{index}"),
                "//compress:backlog",
                "Backlog",
                100,
                (property::CPU_COUNT, 1),
            );
            fleet.submit(request, 600_000);
        }
        fleet.run_until(fleet.started_ms + 99_999);
        assert_eq!(
            (fleet.pinned(older), fleet.pinned(younger)),
            (Some(w1), Some(w2)),
            "{younger_cores}-core younger head"
        );
        fleet.run_until(fleet.started_ms + 100_000);
        assert_eq!(
            fleet.head_start(older),
            Some((w2, fleet.started_ms + 100_000)),
            "the older head takes the capacity that freed early ({younger_cores}-core younger)"
        );
        assert_eq!(fleet.pinned(younger), Some(w1));
        assert_eq!(
            fleet.sim.headroom[PriorityTier::Interactive.dispatch_index()].compressed,
            1
        );
        fleet.run_until(fleet.started_ms + 340_000);
        let (_, younger_start) = fleet.head_start(younger).expect("younger head started");
        assert!(
            younger_start > fleet.started_ms + 100_000,
            "the older head starts first ({younger_cores}-core younger)"
        );
    }
}

/// The review's eviction scenario on four workers (hold limit 3): a Gate head and two
/// Interactive heads hold the drains at 100, 200 and 300 s. A second Gate head ages: with
/// three slots Gate's share is two and Interactive's one, so the youngest Interactive hold,
/// beyond that share, gives way and Gate pins its drain, while the Interactive tier's first
/// keeps its own; no Interactive head is left ranking ahead of a holder.
#[test]
fn a_gate_eviction_keeps_the_interactive_first_hold() {
    let drains = [100_000, 200_000, 300_000, 400_000];
    let history = drains.map(|runtime_ms| (format!("//evict:{runtime_ms}"), "Block", runtime_ms));
    let mut fleet = DrainFleet::with_history(&history);
    for runtime_ms in drains {
        fleet.add_worker();
        let request = drain_request(
            &format!("operations/block-{runtime_ms}"),
            &format!("//evict:{runtime_ms}"),
            "Block",
            10,
            (property::CPU_COUNT, 15),
        );
        fleet.submit(request, runtime_ms);
    }
    let [w1, w2, w3] = [0, 1, 2].map(|index| fleet.workers[index]);
    let gate = fleet.submit_head("operations/gate");
    let interactive = ["first", "extra"].map(|name| {
        fleet.submit_head_with(
            &format!("operations/interactive-{name}"),
            100,
            (property::CPU_MILLICORES, HEAD_MILLICORES),
        )
    });
    fleet.run_until(fleet.started_ms + 30_000);
    assert_eq!(
        [gate, interactive[0], interactive[1]].map(|head| fleet.pinned(head)),
        [Some(w1), Some(w2), Some(w3)],
        "every aged head holds within one scan"
    );
    let late_gate = fleet.submit_head("operations/late-gate");
    fleet.run_until(fleet.started_ms + 60_000);
    assert_eq!(
        [late_gate, interactive[0], interactive[1]].map(|head| fleet.pinned(head)),
        [Some(w3), Some(w2), None]
    );
}

/// Projections never precede now, so the older head's worker, past its learned drain but
/// within the overdue horizon, projects to free now, as does the younger head's worker when it
/// actually frees. The worker the older head fits now wins the tie: it starts there at 370 s
/// instead of waiting for its own worker's late attempt to end at 500 s.
#[test]
fn free_capacity_beats_a_drain_due_now() {
    let history = [("w1", 340_000), ("w2", 600_000), ("w3", 900_000)]
        .map(|(name, runtime_ms)| (format!("//due:{name}"), "Block", runtime_ms));
    let mut fleet = DrainFleet::with_history(&history);
    for (name, runtime_ms) in [("w1", 500_000), ("w2", 370_000), ("w3", 900_000)] {
        fleet.add_worker();
        let request = drain_request(
            &format!("operations/block-{name}"),
            &format!("//due:{name}"),
            "Block",
            10,
            (property::CPU_COUNT, 15),
        );
        fleet.submit(request, runtime_ms);
    }
    let [w1, w2] = [0, 1].map(|index| fleet.workers[index]);
    let older = fleet.submit_head_with("operations/older", 100, (property::CPU_COUNT, 15));
    let younger = fleet.submit_head_with("operations/younger", 100, (property::CPU_COUNT, 15));
    for index in 0..30 {
        let request = drain_request(
            &format!("operations/backlog-{index}"),
            "//due:backlog",
            "Backlog",
            100,
            (property::CPU_COUNT, 1),
        );
        fleet.submit(request, 600_000);
    }
    fleet.run_until(fleet.started_ms + 369_999);
    assert_eq!(
        (fleet.pinned(older), fleet.pinned(younger)),
        (Some(w1), Some(w2))
    );
    fleet.run_until(fleet.started_ms + 370_000);
    assert_eq!(
        fleet.head_start(older),
        Some((w2, fleet.started_ms + 370_000)),
        "the older head takes the worker it fits now over its own, due now"
    );
    assert_eq!(fleet.pinned(younger), Some(w1));
}

/// A worker whose attempt outlived its learned mean still projects a drain, within the
/// overdue horizon, so it ranks ahead of a worker learned to drain later.
#[test]
fn late_attempt_keeps_its_worker_earliest() {
    let history = [("b", 200_000), ("c", 300_000), ("a", 60_000)]
        .map(|(name, runtime_ms)| (format!("//late:{name}"), "Block", runtime_ms));
    let mut fleet = DrainFleet::with_history(&history);
    // Assigned first, `b` ranks first for placement.
    for (name, runtime_ms) in [("b", 200_000), ("c", 300_000), ("a", 80_000)] {
        fleet.add_worker();
        let request = drain_request(
            &format!("operations/block-{name}"),
            &format!("//late:{name}"),
            "Block",
            10,
            (property::CPU_COUNT, 15),
        );
        fleet.submit(request, runtime_ms);
    }
    let a = fleet.workers[2];
    fleet.run_until(fleet.started_ms + 70_000);
    let head = fleet.submit_head("operations/head");
    assert_eq!(
        fleet.pinned(head),
        Some(a),
        "`a` is 10 s past its 60 s mean, due now; `b` drains at 200 s"
    );
    fleet.run_until(fleet.started_ms + 80_000);
    assert_eq!(fleet.head_start(head), Some((a, fleet.started_ms + 80_000)));
    fleet.sim.run_to_quiescence();
}

/// A hold whose worker overruns its projected drain moves to a worker firmly projected to drain
/// sooner, never to one only guessed to free now.
#[test]
fn an_overrun_hold_moves_to_the_sooner_drain() {
    let history = [("a", 60_000), ("b", 120_000), ("c", 300_000)]
        .map(|(name, runtime_ms)| (format!("//overrun:{name}"), "Block", runtime_ms));
    let mut fleet = DrainFleet::with_history(&history);
    // `a` and `b` overrun their learned runtimes; `c` does not.
    for (name, runtime_ms) in [("a", 600_000), ("b", 400_000), ("c", 300_000)] {
        fleet.add_worker();
        let request = drain_request(
            &format!("operations/block-{name}"),
            &format!("//overrun:{name}"),
            "Block",
            10,
            (property::CPU_COUNT, 15),
        );
        fleet.submit(request, runtime_ms);
    }
    let [a, c] = [0, 2].map(|index| fleet.workers[index]);
    let head = fleet.submit_head("operations/head");
    assert_eq!(fleet.pinned(head), Some(a), "`a` is learned to drain first");

    // At 120 s `a` is past every learned bound and guessed to run another 60 s, while `b`, at
    // its 120 s mean, is only guessed to free now: no firm fit is sooner, so the hold stays.
    fleet.run_until(fleet.started_ms + 120_000);
    assert_eq!(fleet.pinned(head), Some(a), "`b` frees now only by guess");
    let repinned =
        |fleet: &DrainFleet| fleet.sim.headroom[PriorityTier::Gate.dispatch_index()].repinned;
    assert_eq!(repinned(&fleet), 0);

    // `a`'s guess keeps drifting while `c` drains firmly at 300 s; once the guess passes it,
    // the hold moves to `c`, and `b`, overrun too, never lures it.
    fleet.run_until(fleet.started_ms + 299_999);
    assert_eq!(
        (fleet.pinned(head), repinned(&fleet)),
        (Some(c), 1),
        "the hold moves once, to the firm drain"
    );
    fleet.run_until(fleet.started_ms + 300_000);
    assert_eq!(
        fleet.head_start(head),
        Some((c, fleet.started_ms + 300_000)),
        "the head still takes the first worker that frees"
    );
    fleet.sim.run_to_quiescence();
}
