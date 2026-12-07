//! Cooperative hand-off, rehome and drain convergence under adversarial interleavings.

#![cfg(test)]

mod support;

use std::sync::Arc;

use gang_scheduler::{AttemptPhase, Effect, ExecuteError, RegisterError, RehomeReason, WorkerKey};
use gang_spi::ControllerDrain;
use gang_types::{AttemptId, InstanceId};
use support::{Sim, multi_fleet_catalog, quiesce_event_for, sim_policy};

fn run_handoff_seed(seed: u64) {
    let catalog = multi_fleet_catalog();
    let policy = sim_policy(seed);
    let mut sim = Sim::new(seed, catalog, policy);

    for fleet_idx in 0..sim.catalog.len() {
        let shared = Arc::new(InstanceId::try_new(format!("i-f{fleet_idx}-0")).expect("instance"));
        let idle = Arc::new(InstanceId::try_new(format!("i-f{fleet_idx}-1")).expect("instance"));
        for _ in 0..2 {
            sim.register_new_worker(fleet_idx, Arc::clone(&shared), false, false, None)
                .expect("gen register");
        }
        sim.register_new_worker(fleet_idx, idle, false, false, None)
            .expect("idle register");
    }

    for _ in 0..120 {
        sim.step_random();
    }

    let mut drain = ControllerDrain::default();
    sim.capture_pre_workers();
    let now = sim.now();
    sim.effects.clear();
    sim.scheduler
        .hand_off(now, false, &mut drain, &mut sim.effects)
        .expect("hand_off succeeds");
    sim.verify_effects("hand_off_begin", false);
    sim.check_invariants("hand_off_begin");

    assert!(!drain.complete);
    let req = sim.build_random_request();
    sim.effects.clear();
    assert_eq!(
        sim.scheduler.execute(now, req, &mut sim.effects),
        Err(ExecuteError::HandingOff)
    );
    let reg = sim.make_worker_reg(
        0,
        Arc::new(InstanceId::try_new("i-new").expect("id")),
        false,
        false,
        None,
    );
    assert_eq!(
        sim.scheduler.register(now, reg, &mut sim.effects),
        Err(RegisterError::HandingOff)
    );
    for (_, worker) in sim.scheduler.workers().workers_sorted() {
        assert!(worker.drain().is_draining() && !worker.is_available_for_dispatch());
    }
    for pair in drain.workers.windows(2) {
        assert!((&pair[0].fleet, &pair[0].instance) < (&pair[1].fleet, &pair[1].instance));
    }

    let fleet0 = sim.fleet_name(0);
    let inst0 = InstanceId::try_new("i-f0-0").expect("id");
    sim.effects.clear();
    sim.scheduler
        .set_draining(now, &fleet0, &inst0, false, &mut sim.effects)
        .expect("set_draining");
    assert!(sim.effects.is_empty());

    drain_handoff_attempts(&mut sim, seed);

    sim.effects.clear();
    let final_now = sim.now();
    sim.scheduler
        .hand_off(final_now, true, &mut drain, &mut sim.effects)
        .expect("final handoff");
    assert!(drain.workers.is_empty());
    assert!(drain.complete);
    let rehome_count = sim
        .effects
        .iter()
        .filter(|e| matches!(e, Effect::RehomeWorker { .. }))
        .count();
    assert_eq!(rehome_count, sim.scheduler.workers().worker_count());
    sim.check_invariants("handoff_complete");
}

fn drain_handoff_attempts(sim: &mut Sim, seed: u64) {
    for _ in 0..200 {
        let live: Vec<(WorkerKey, AttemptId, AttemptPhase)> = sim
            .scheduler
            .attempts()
            .iter()
            .map(|(_, a)| (a.worker, a.id.clone(), a.phase))
            .collect();
        if live.is_empty() {
            break;
        }
        sim.advance_clock(200, false);
        for (worker, attempt_id, phase) in live {
            if sim.scheduler.workers().get(worker).is_none() {
                continue;
            }
            let event = quiesce_event_for(phase, attempt_id, sim.wall_ms);
            sim.capture_pre_workers();
            let step_now = sim.now();
            sim.effects.clear();
            sim.scheduler
                .on_worker(step_now, worker, event, &mut sim.effects);
            if phase == AttemptPhase::Running {
                assert!(
                    !sim.effects.iter().any(|e| matches!(
                        e,
                        Effect::RehomeWorker { worker: w, .. } if *w == worker
                    )),
                    "seed={seed}: worker {worker:?} rehomed early on Executed"
                );
            }
            for e in &sim.effects {
                if let Effect::RehomeWorker {
                    worker: w,
                    reason: RehomeReason::Idle,
                } = e
                {
                    assert!(sim.scheduler.attempts().worker_attempts(*w).is_empty());
                }
            }
            sim.verify_effects("handoff_drain_step", false);
        }
        sim.check_invariants("handoff_drain_tick");
    }
}

#[test]
fn adversarial_handoff_rehome_and_drain_convergence() {
    for seed in 100_u64..108 {
        run_handoff_seed(seed);
    }
}
