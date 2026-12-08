//! Randomized multi-fleet soak: every invariant holds after every step and the fleet quiesces.

#![cfg(test)]

mod support;

use std::sync::Arc;
use std::time::Duration;

use gang_scheduler::{
    CompletionStatus, Effect, OperationKey, OperationStage, OperationUpdate, WorkerCompleted,
    WorkerEvent, WorkerKey,
};
use gang_types::{AttemptId, InstanceId};
use support::{
    Rng, Sim, SimMetrics, easy_fixture, headroom_request, lease, multi_fleet_catalog,
    occupied_headroom_fleet, release_compute, running_attempt, sim_policy, submit_backfill,
};

fn verify_bounded_drain_under_randomized_gate_backfill(seed: u64) {
    let mut rng = Rng::from_seed(seed);
    let (mut sim, blockers) = occupied_headroom_fleet();
    let head = sim
        .execute_request(headroom_request("operations/soak-drain", 100, 60))
        .expect("interactive head");
    let (_, pinned) = sim.scheduler.queue().headroom(0).expect("pinned worker");
    let mut gates = Vec::new();
    let horizon = rng.range_u64(130_000, 240_000);
    while sim.tick_ms < horizon {
        let elapsed = rng.range_u64(4_000, 12_000).min(horizon - sim.tick_ms);
        sim.advance_clock(elapsed, false);
        if gates.len() == 3 {
            let (worker, attempt) = gates.remove(rng.range(3));
            release_compute(&mut sim, worker, attempt);
        }
        let gate = sim
            .execute_request(headroom_request(
                &format!("operations/soak-gate-{}", sim.tick_ms),
                200,
                rng.range_u64(4, 8),
            ))
            .expect("gate arrival");
        gates.push(running_attempt(&sim, gate));
        sim.action_timer_sweep();
    }
    let (_, blocker) = blockers
        .into_iter()
        .find(|(worker, _)| *worker == pinned)
        .expect("pinned worker's original blocker");
    release_compute(&mut sim, pinned, blocker);
    assert_eq!(
        sim.scheduler.operations().get(head).expect("head").stage,
        OperationStage::Running,
        "seed={seed}: a viable, entitled head must dispatch when its original blocker clears at {horizon}ms"
    );
    assert_eq!(running_attempt(&sim, head).0, pinned);
    sim.run_to_quiescence();
}

fn verify_speculation_under_cleanup_races(seed: u64) {
    let mut rng = Rng::from_seed(seed);
    let mut grants = 0;
    for race in 0..3 {
        let (mut sim, worker, head, blocker) = easy_fixture(true);
        sim.advance_clock(rng.range_u64(0, 3_000), false);
        let fill = submit_backfill(&mut sim, "operations/racing-fill", "ShortBackfill", 100);
        let Some(lease) = lease(&sim, fill) else {
            continue;
        };
        grants += 1;
        let (_, attempt) = running_attempt(&sim, fill);
        sim.advance_to_tick(lease.shadow);
        let grace = sim.scheduler.policy().actions.backfill_cleanup_grace();
        if race != 0 {
            sim.advance_clock(rng.range_u64(1, 500), false);
            sim.action_timer_sweep();
            assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::KillWorker { attempt_id, .. } if *attempt_id == attempt)));
        }
        if race == 2 {
            assert_fenced_after_late_kill(&mut sim, worker, head, &blocker, grace);
            continue;
        }
        release_compute(&mut sim, worker, blocker);
        sim.deliver_worker_event(
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id: attempt,
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            }),
            "successful completion racing shadow",
            true,
        );
        assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::NotifyWatchers { operation, event: OperationUpdate::Completed } if *operation == fill)));
        assert!(
            !sim.effects
                .iter()
                .any(|effect| matches!(effect, Effect::BackfillWastedCpu(_)))
        );
        assert!(sim.now().tick <= lease.shadow + grace);
        assert_eq!(running_attempt(&sim, head).0, worker);
        sim.advance_to_tick(lease.shadow + grace);
        sim.action_timer_sweep();
        assert!(sim.scheduler.workers().get(worker).is_some());
    }
    assert_eq!(
        grants, 3,
        "seed={seed}: every race must exercise a speculative grant"
    );
}

fn assert_fenced_after_late_kill(
    sim: &mut Sim,
    worker: WorkerKey,
    head: OperationKey,
    blocker: &AttemptId,
    grace: Duration,
) {
    let attempts = sim.scheduler.attempts();
    let operation = attempts
        .get(attempts.lookup_id(blocker).unwrap())
        .unwrap()
        .operation;
    let cleanup = sim.now().tick + grace;
    sim.advance_to_tick(sim.now().tick + grace.saturating_sub(Duration::from_millis(1)));
    sim.action_timer_sweep();
    assert!(
        sim.scheduler.workers().get(worker).is_some(),
        "a late kill must receive the full cleanup grace"
    );
    sim.advance_to_tick(cleanup);
    sim.action_timer_sweep();
    assert!(sim.scheduler.workers().get(worker).is_none());
    let collateral = sim.scheduler.operations().get(operation).unwrap();
    assert_eq!(collateral.retry_counts.worker_loss, 0);
    assert_eq!(collateral.stage, OperationStage::Queued);
    let replacement = sim
        .register_new_worker(
            0,
            Arc::new(InstanceId::try_new("i-racing-replacement").unwrap()),
            false,
            false,
            None,
        )
        .unwrap();
    assert_eq!(running_attempt(sim, head).0, replacement);
}

#[test]
fn randomized_multi_fleet_soak_preserves_all_invariants_and_quiesces() {
    let mut totals = SimMetrics::default();

    for seed in 1_u64..=20 {
        verify_bounded_drain_under_randomized_gate_backfill(seed);
        verify_speculation_under_cleanup_races(seed);
        totals.accumulate(&soak_seed(seed, Topology::Pairs));
    }
    for seed in 21_u64..=200 {
        totals.accumulate(&soak_seed(seed, Topology::Singletons));
    }

    assert!(totals.executes > 800, "executes={}", totals.executes);
    assert!(totals.dedups > 80, "dedups={}", totals.dedups);
    assert!(totals.assigns > 800, "assigns={}", totals.assigns);
    assert!(totals.accepts > 200, "accepts={}", totals.accepts);
    assert!(totals.declines_disk > 10);
    assert!(totals.declines_draining > 10);
    assert!(totals.executed_ok > 150);
    assert!(totals.executed_kills > 80);
    assert!(
        totals.executed_stops > 20,
        "stops={}",
        totals.executed_stops
    );
    assert!(totals.completed_ok > 100);
    assert!(totals.completed_fail > 15);
    assert!(totals.cancels > 40);
    assert!(totals.worker_losses > 80);
    assert!(totals.cordons > 80);
    assert!(
        totals.replacements > 10,
        "replacements={}",
        totals.replacements
    );
    assert!(totals.retain_drains > 40);
    assert!(totals.backward_wall_jumps > 150);
    assert!(
        totals.capacity_refits > 20,
        "capacity_refits={}",
        totals.capacity_refits
    );
    assert!(
        totals.pinned_admits > 200,
        "pinned_admits={}",
        totals.pinned_admits
    );
}

#[derive(Clone, Copy)]
enum Topology {
    /// Every fleet starts with two workers; registrations add more.
    Pairs,
    /// Every fleet starts with one worker and random registrations never add a second, so a
    /// hold pins its fleet's only worker until quiescence.
    Singletons,
}

/// Runs 500 random steps on `topology`, then quiesces.
/// A soak fleet of one worker per fleet, with the class cache of the placement scans on or off.
fn cached_soak_fleet(seed: u64, class_limit: usize) -> Sim {
    let mut policy = sim_policy(seed);
    policy.dispatch_class_limit = class_limit;
    let mut sim = Sim::new(seed, multi_fleet_catalog(), policy);
    sim.vary_capacity = true;
    sim.fleet_worker_cap = 1;
    for fleet_idx in 0..sim.catalog.len() {
        let inst = Arc::new(InstanceId::try_new(format!("i-f{fleet_idx}-0")).expect("instance"));
        sim.register_new_worker(fleet_idx, inst, false, false, None)
            .expect("initial register");
    }
    sim
}

/// Everything a scan decides, as the soak sees it: the effects of the step, why each queued
/// action waits, and who holds what.
fn decisions(sim: &Sim) -> String {
    let queue = sim.scheduler.queue();
    let holds: Vec<_> = (0..queue.fleet_count())
        .map(|fleet| queue.headrooms(fleet).collect::<Vec<_>>())
        .collect();
    let cells: Vec<_> = queue.pending_cells().collect();
    format!("{:?}\n{holds:?}\n{cells:?}", sim.effects)
}

#[test]
fn a_scan_with_the_entry_class_cache_decides_what_a_scan_without_it_does() {
    for seed in 21_u64..=60 {
        let mut cached = cached_soak_fleet(seed, gang_scheduler::DEFAULT_CLASSES);
        let mut plain = cached_soak_fleet(seed, 0);
        for step in 0..500 {
            cached.rolled_out = step >= 250;
            plain.rolled_out = step >= 250;
            cached.step_random();
            plain.step_random();
            assert_eq!(
                decisions(&cached),
                decisions(&plain),
                "seed={seed} step={step}: the cache changed a decision"
            );
        }
    }
}

fn soak_seed(seed: u64, topology: Topology) -> SimMetrics {
    let mut sim = Sim::new(seed, multi_fleet_catalog(), sim_policy(seed));
    sim.vary_capacity = true;
    let workers_per_fleet = match topology {
        Topology::Pairs => 2,
        Topology::Singletons => {
            sim.fleet_worker_cap = 1;
            1
        }
    };
    for fleet_idx in 0..sim.catalog.len() {
        for slot in 0..workers_per_fleet {
            let inst =
                Arc::new(InstanceId::try_new(format!("i-f{fleet_idx}-{slot}")).expect("instance"));
            sim.register_new_worker(fleet_idx, inst, false, false, None)
                .expect("initial register");
        }
    }
    for step in 0..500 {
        sim.rolled_out = step >= 250;
        sim.step_random();
    }
    sim.run_to_quiescence();
    sim.metrics
}
