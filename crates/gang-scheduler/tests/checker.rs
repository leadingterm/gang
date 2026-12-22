//! Oracle tests for the incremental simulation invariant checker and read-API projections.
//!
//! Two properties are established here:
//!
//! 1. **Changed-set completeness and full-oracle agreement:** across bounded prefixes of the
//!    `soak` (both `Pairs` and `Singletons` topologies, including varied capacity, rootfs
//!    rollout, cordons, replacements, and worker losses), `mixed`, and speculative backfill
//!    trajectories, every entity whose invariant-relevant projection changes during an event is
//!    present in `Dirty`, and the incremental checker agrees with `check_full` after every event.
//! 2. **Read-API projection parity:** `Scheduler::snapshot()` and `Scheduler::actions()` are pure
//!    projections over scheduler state with no derived indices of their own, so they are not
//!    transition invariants and do not run in the per-event loop. Instead, they are verified
//!    directly against independent state walks across states drawn from real scenario
//!    trajectories (plus scenario checkpoints via `Sim::check_full`).

#![cfg(test)]

mod support;

use std::sync::Arc;

use gang_scheduler::{CompletionStatus, WorkerCompleted, WorkerEvent};
use gang_spi::ListingLimits;
use gang_types::InstanceId;
use support::{
    DrainFleet, Sim, easy_fixture, multi_fleet_catalog, release_compute, running_attempt,
    sim_policy, submit_backfill,
};

fn build_soak_sim(seed: u64, singletons: bool, enable_oracle: bool) -> Sim {
    let mut sim = Sim::new(seed, multi_fleet_catalog(), sim_policy(seed));
    sim.vary_capacity = true;
    let workers_per_fleet = if singletons {
        sim.fleet_worker_cap = 1;
        1
    } else {
        2
    };
    if enable_oracle {
        sim.enable_oracle();
    }
    for fleet_idx in 0..sim.catalog.len() {
        for slot in 0..workers_per_fleet {
            let inst =
                Arc::new(InstanceId::try_new(format!("i-f{fleet_idx}-{slot}")).expect("instance"));
            sim.register_new_worker(fleet_idx, inst, false, false, None)
                .expect("initial register");
        }
    }
    sim
}

#[test]
fn incremental_checker_matches_full_oracle_and_changed_set_is_complete() {
    // 1. Multi-fleet Pairs soak prefixes (capacity variance, rootfs rollout, cordons, worker loss).
    for seed in 1_u64..=4 {
        let mut sim = build_soak_sim(seed, false, true);
        for step in 0..120 {
            sim.rolled_out = step >= 60;
            sim.step_random();
        }
        sim.run_to_quiescence();
    }

    // 2. Singleton soak prefixes (every fleet has one worker, so holds pin the only worker).
    for seed in 21_u64..=24 {
        let mut sim = build_soak_sim(seed, true, true);
        for step in 0..120 {
            sim.rolled_out = step >= 60;
            sim.step_random();
        }
        sim.run_to_quiescence();
    }

    // 3. Mixed-size saturated fleet prefixes (large queues, scan cursor wraparound, repins,
    //    speculative backfill, multi-tier weighted dispatch).
    for seed in 1_u64..=2 {
        let mut fleet = DrainFleet::mixed(seed);
        fleet.sim.enable_oracle();
        // Run 25 simulated minutes (~350 events per seed), exercising head holds, backfill,
        // scan-limit wraparound, and first Gate head dispatches under the full oracle.
        fleet.run_until(fleet.started_ms + 25 * 60_000);
        fleet.sim.check_full("mixed oracle prefix end");
    }

    // 4. Speculative backfill cleanup-grace and late-kill fencing under the full oracle.
    let (mut sim, worker, _head, blocker) = easy_fixture(true);
    sim.enable_oracle();
    let fill = submit_backfill(&mut sim, "operations/oracle-fill", "ShortBackfill", 100);
    let (_, attempt) = running_attempt(&sim, fill);
    if let Some(lease) = support::lease(&sim, fill) {
        sim.advance_to_tick(lease.shadow);
        sim.advance_clock(100, false);
        sim.action_timer_sweep();
        release_compute(&mut sim, worker, blocker);
        sim.deliver_worker_event(
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id: attempt,
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            }),
            "oracle backfill complete",
            true,
        );
    }
}

fn check_projections(sim: &mut Sim, context: &str) {
    sim.check_snapshot_parity(context);
    sim.check_listing_parity(context);
    let expected_executing = sim.count_listed_running();
    let total_queued = sim.scheduler.queue().len();
    sim.check_full_listing(expected_executing, total_queued);

    // Also verify bounded listing edge cases: empty limits, single-item limits, and multi-item
    // limits beyond the three priority tiers.
    for limits in [
        ListingLimits {
            running: 0,
            queued: 0,
            waiters: 4,
        },
        ListingLimits {
            running: 1,
            queued: 1,
            waiters: 4,
        },
        ListingLimits {
            running: 4,
            queued: 6,
            waiters: 4,
        },
    ] {
        sim.scheduler.actions(limits, &mut sim.view);
        assert_eq!(
            sim.view.running.len(),
            expected_executing.min(limits.running),
            "{context}: running limit {limits:?}"
        );
        assert_eq!(
            sim.view.running.len() + usize::try_from(sim.view.truncated_running).expect("fits"),
            expected_executing,
            "{context}: truncated_running {limits:?}"
        );
        assert_eq!(
            sim.view.queued.len(),
            total_queued.min(limits.queued),
            "{context}: queued limit {limits:?}"
        );
        assert_eq!(
            sim.view.queued.len() + usize::try_from(sim.view.truncated_queued).expect("fits"),
            total_queued,
            "{context}: truncated_queued {limits:?}"
        );
    }
}

#[test]
fn read_api_projections_match_state_across_scenario_trajectories() {
    // Draw intermediate states across Pairs and Singletons soak trajectories.
    for (seed, singletons) in [(1, false), (7, false), (21, true), (33, true)] {
        let mut sim = build_soak_sim(seed, singletons, false);
        check_projections(&mut sim, "soak initial");
        for step in 0..300 {
            sim.rolled_out = step >= 150;
            sim.step_random();
            if step % 15 == 0 {
                check_projections(&mut sim, "soak trajectory state");
            }
        }
        sim.run_to_quiescence();
        check_projections(&mut sim, "soak quiesced");
    }

    // Draw intermediate states across a mixed-size saturated trajectory (large queues across
    // multiple tiers, active holds, backfill, draining to empty).
    let mut mixed = DrainFleet::mixed(1);
    check_projections(&mut mixed.sim, "mixed initial");
    for minutes in [5, 10, 15, 25, 40, 60, 180] {
        mixed.run_until(mixed.started_ms + minutes * 60_000);
        check_projections(&mut mixed.sim, "mixed trajectory state");
    }

    // Draw intermediate states across a Gate shard cohort + Interactive trajectory.
    let mut cohort = DrainFleet::shard_cohort(true);
    check_projections(&mut cohort.sim, "cohort initial");
    for minutes in [5, 15, 30, 60] {
        cohort.run_until(cohort.started_ms + minutes * 60_000);
        check_projections(&mut cohort.sim, "cohort trajectory state");
    }
}
