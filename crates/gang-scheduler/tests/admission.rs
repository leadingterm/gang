//! Admission: bounded placement scans, distributed placement, dedup promotion and escalation.

#![cfg(test)]

mod support;

use std::collections::HashSet;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use gang_scheduler::{
    AttemptUsage, CompletionStatus, DeclineReason, Effect, KillCause, OperationKey, OperationStage,
    RetryCounts, Termination, WorkerCompleted, WorkerEvent, WorkerExecuted, WorkerKey,
    weight_for_reservation,
};
use gang_types::{AttemptId, Bytes, InstanceId, Mnemonic, TargetLabel};
use support::{
    Liveness, Sim, headroom_catalog, headroom_request, multi_fleet_catalog, release_compute,
    running_attempt, sim_policy, simple_request,
};

/// Four workers full of fillers, two blocked tiers and a watched action last in the second,
/// with the fillers of the workers that hold nothing in the order they are to be released.
fn two_blocked_tiers(
    limit: usize,
    watched_gib: u64,
) -> (Sim, OperationKey, Vec<(WorkerKey, AttemptId)>) {
    let mut policy = sim_policy(93);
    policy.worker_timeout = Duration::from_mins(30);
    policy.attempt_budget = Duration::from_mins(30);
    policy.dispatch_ack_timeout = Duration::from_mins(30);
    policy.client_action_timeout = Duration::from_mins(30);
    policy.dispatch_scan_limit = limit;
    let mut sim = Sim::new(93, headroom_catalog(), policy);
    for index in 0..4 {
        sim.register_new_worker(
            0,
            Arc::new(InstanceId::try_new(format!("i-worker-{index}")).expect("instance")),
            false,
            false,
            None,
        )
        .expect("worker");
    }
    // Seven fillers of 2 CPUs and 8 GiB fill each 15-CPU, 60 GiB worker to within 1 CPU and
    // 4 GiB. The blocked actions need 55 GiB, which fits only when seven fillers of a worker
    // are gone, and the watched one 12 GiB, which fits after the first.
    let fillers: Vec<_> = (0..28)
        .map(|index| {
            let name = format!("operations/filler-{index}");
            let key = sim
                .execute_request(headroom_request(&name, 10, 8))
                .expect("filler");
            running_attempt(&sim, key)
        })
        .collect();
    let gate = limit + 2;
    let interactive = 2 * limit + 5;
    for (tier, priority, count) in [("gate", 200, gate), ("interactive", 100, interactive)] {
        for index in 0..count {
            sim.execute_request(headroom_request(
                &format!("operations/{tier}-{index}"),
                priority,
                55,
            ))
            .expect("blocked");
        }
    }
    let watched = sim
        .execute_request(headroom_request("operations/watched", 100, watched_gib))
        .expect("watched");
    // Each tier holds a worker, as the EASY rule intends, so capacity the watched action can
    // use appears only on the other two.
    let held: HashSet<WorkerKey> = sim
        .scheduler
        .queue()
        .headrooms(0)
        .map(|(_, worker)| worker)
        .collect();
    assert!(!held.is_empty(), "a blocked head holds a worker");
    let mut open: Vec<Vec<(WorkerKey, AttemptId)>> = Vec::new();
    for filler in fillers
        .into_iter()
        .filter(|(worker, _)| !held.contains(worker))
    {
        match open.iter_mut().find(|group| group[0].0 == filler.0) {
            Some(group) => group.push(filler),
            None => open.push(vec![filler]),
        }
    }
    // Release round-robin over the open workers, so no worker frees enough for the blocked
    // actions before the watched one has had every chance.
    let releases: Vec<_> = (0..7)
        .flat_map(|round| {
            open.iter()
                .filter_map(move |group| group.get(round))
                .cloned()
        })
        .collect();
    (sim, watched, releases)
}

/// A fleet scan inspects at most `dispatch_scan_limit` blocked entries per segment, so an
/// action that fits a worker with room is reached within `2 * ceil(N / L)` scans, where `N`
/// counts every entry queued with it, ahead or behind, and the arrivals that join the queue
/// before the cursor wraps: the cursor may have just passed it. The invariant is checked
/// after every step: scans keep coming after the bound, so a scan that never reaches the
/// action fails there, not only in the final assertion.
///
/// Two tiers are blocked: `L + 2` Gate and `2L + 5` Interactive actions, with the watched
/// action last in Interactive. `churn` adds a stream of more urgent arrivals and scans that
/// follow a directly placed action, each of which restarts the tier rotation.
fn assert_placeable_work_is_reached_behind_two_blocked_tiers(churn: bool, watched_gib: u64) {
    let limit = 4;
    let (mut sim, watched, releases) = two_blocked_tiers(limit, watched_gib);
    let (gate, interactive) = (limit + 2, 2 * limit + 5);
    let arrivals = if churn { releases.len() } else { 0 };
    let bound = 2 * (gate + interactive + 1 + arrivals).div_ceil(limit);
    sim.liveness = Some(Liveness {
        operation: watched,
        placeable_scans: 0,
        bound,
    });
    let is_running = |sim: &Sim| {
        sim.scheduler
            .operations()
            .get(watched)
            .is_some_and(|op| op.stage == OperationStage::Running)
    };

    for (index, (worker, attempt_id)) in releases.into_iter().enumerate() {
        if is_running(&sim) {
            break;
        }
        release_compute(&mut sim, worker, attempt_id);
        if churn {
            // More urgent work arrives ahead of everything the cursor has inspected.
            sim.execute_request(headroom_request(
                &format!("operations/urgent-{index}"),
                150,
                55,
            ))
            .expect("urgent");
        }
    }
    // Scans that follow a placed action restart the rotation, and they keep coming.
    for index in 0..(3 * bound).saturating_mul(usize::from(churn)) {
        if is_running(&sim) {
            break;
        }
        let tiny = sim
            .execute_request(headroom_request(&format!("operations/tiny-{index}"), 10, 1))
            .expect("tiny");
        let (worker, attempt_id) = running_attempt(&sim, tiny);
        release_compute(&mut sim, worker, attempt_id);
    }

    assert!(
        is_running(&sim),
        "a fitting action behind {} blocked ones was never placed",
        gate + interactive
    );
}

#[test]
fn placeable_work_behind_two_blocked_tiers_is_placed_in_bounded_scans() {
    assert_placeable_work_is_reached_behind_two_blocked_tiers(false, 12);
}

#[test]
fn placeable_work_is_placed_in_bounded_scans_when_every_scan_restarts_the_rotation() {
    assert_placeable_work_is_reached_behind_two_blocked_tiers(true, 12);
}

/// The watched action fits only after four releases on a worker, by which time the cursor
/// has been through the whole queue and wrapped, so only a cleared cursor reaches it again.
#[test]
fn placeable_work_the_cursor_already_passed_is_reached_again_after_the_wrap() {
    assert_placeable_work_is_reached_behind_two_blocked_tiers(false, 32);
}

fn cordon_all_named(sim: &mut Sim, names: &[&str], draining: bool) {
    for fleet_idx in 0..sim.catalog.len() {
        let fleet = sim.fleet_name(fleet_idx);
        for &inst_name in names {
            let inst = InstanceId::try_new(inst_name).expect("id");
            sim.capture_pre_workers();
            sim.effects.clear();
            let _ =
                sim.scheduler
                    .set_draining(sim.now(), &fleet, &inst, draining, &mut sim.effects);
            sim.verify_effects("cordon_batch", false);
        }
    }
    sim.check_invariants("cordon_batch");
}

fn verify_even_spread_and_cordon(sim: &mut Sim) {
    let mut small_workers = Vec::new();
    for slot in 0..3 {
        let inst = Arc::new(InstanceId::try_new(format!("i-spread-{slot}")).expect("id"));
        small_workers.push(
            sim.register_new_worker(0, inst, false, false, None)
                .expect("register"),
        );
    }
    let large_w = sim
        .register_new_worker(
            2,
            Arc::new(InstanceId::try_new("i-large-0").expect("id")),
            false,
            false,
            None,
        )
        .expect("register large");

    for i in 0..6 {
        let req = simple_request(
            &format!("operations/spread-{i}"),
            format!("spread-{i}").as_bytes(),
            100,
            false,
            None,
            None,
        );
        sim.execute_request(req).expect("execute spread");
    }
    for &wk in &small_workers {
        let w = sim.scheduler.workers().get(wk).expect("worker");
        assert_eq!(w.inflight_attempts, 2);
        assert_eq!(w.ledger.reserved().cpu_millicores, 2_000);
    }
    assert_eq!(
        sim.scheduler
            .workers()
            .get(large_w)
            .expect("large")
            .inflight_attempts,
        0
    );
    cordon_all_named(
        sim,
        &["i-spread-0", "i-spread-1", "i-spread-2", "i-large-0"],
        true,
    );
}

fn exec_simple(
    sim: &mut Sim,
    name: &str,
    digest: &[u8],
    priority: i32,
    skip_cache: bool,
) -> OperationKey {
    sim.execute_request(simple_request(
        name, digest, priority, skip_cache, None, None,
    ))
    .expect(name)
}

#[test]
fn adversarial_distributed_placement_and_dedup_promotion() {
    let mut policy = sim_policy(42);
    policy.actions.cold_start.cpu_millicores = NonZeroU32::new(1_000).expect("nonzero");
    let mut sim = Sim::new(42, multi_fleet_catalog(), policy);
    verify_even_spread_and_cordon(&mut sim);

    let op1 = exec_simple(&mut sim, "operations/p1", b"d1", 100, false);
    let op2 = exec_simple(&mut sim, "operations/p2", b"d2", 10, false);
    let op3 = exec_simple(&mut sim, "operations/p3", b"d3", 100, false);
    let seq2 = sim.scheduler.operations().get(op2).expect("op2").seq;

    assert_eq!(
        exec_simple(&mut sim, "operations/p2-d1", b"d2", 100, false),
        op2
    );
    assert_eq!(sim.scheduler.operations().get(op2).expect("op2").seq, seq2);
    let order: Vec<OperationKey> = sim.scheduler.queue().global_iter().map(|q| q.key).collect();
    assert_eq!(order, vec![op1, op2, op3]);

    // Lower priority must not demote; Gate priority (250) promotes to front with CpuWeight::GATE.
    assert_eq!(
        exec_simple(&mut sim, "operations/p2-lo", b"d2", -50, false),
        op2
    );
    assert_eq!(
        sim.scheduler.operations().get(op2).expect("op2").priority,
        100
    );
    assert_eq!(
        exec_simple(&mut sim, "operations/p2-gt", b"d2", 250, false),
        op2
    );
    let op2_res = sim
        .scheduler
        .operations()
        .get(op2)
        .expect("op2")
        .reservation;
    assert_eq!(
        sim.scheduler.operations().get(op2).expect("op2").cpu_weight,
        weight_for_reservation(250, op2_res.cpu_millicores)
    );
    assert_ne!(
        exec_simple(&mut sim, "operations/p2-nc", b"d2", 250, true),
        op2
    );

    // Uncordon small workers, promote Running op1 to Gate (260), then disconnect its worker.
    // Regression for priority-ordered requeue on worker loss: op1 (priority 260) MUST take a
    // free slot on the remaining workers ahead of lower-priority (100) ops from the same host!
    cordon_all_named(&mut sim, &["i-spread-0", "i-spread-1", "i-spread-2"], false);
    assert_eq!(
        exec_simple(&mut sim, "operations/p1-gt", b"d1", 260, false),
        op1
    );
    let op1_worker = sim
        .scheduler
        .attempts()
        .active_for_operation(op1)
        .and_then(|ak| sim.scheduler.attempts().get(ak))
        .expect("op1 active attempt")
        .worker;
    sim.capture_pre_workers();
    sim.effects.clear();
    sim.scheduler
        .on_worker_lost(sim.now(), op1_worker, &mut sim.effects);
    let op1_res = sim
        .scheduler
        .operations()
        .get(op1)
        .expect("op1")
        .reservation;
    let expected_op1_weight = weight_for_reservation(260, op1_res.cpu_millicores);
    assert!(sim.effects.iter().any(|e| matches!(
        e,
        Effect::AssignWorker { operation, cpu_weight, .. }
            if *operation == op1 && *cpu_weight == expected_op1_weight
    )));
    sim.verify_effects("promoted_worker_loss", false);
    sim.check_invariants("promoted_worker_loss");
    sim.run_to_quiescence();
}

fn exercise_disk_shortage_decline(
    sim: &mut Sim,
    w_small: WorkerKey,
    w_large: WorkerKey,
    op: OperationKey,
) -> AttemptId {
    let att1 = sim
        .scheduler
        .attempts()
        .active_for_operation(op)
        .and_then(|ak| sim.scheduler.attempts().get(ak))
        .expect("att1");
    assert_eq!(att1.worker, w_small);
    let att1_id = att1.id.clone();

    sim.deliver_worker_event(
        w_small,
        WorkerEvent::Decline {
            attempt_id: att1_id,
            reason: DeclineReason::DiskShortage,
        },
        "decline_disk",
        true,
    );
    assert!(
        sim.scheduler
            .workers()
            .get(w_small)
            .expect("small")
            .has_disk_hold()
    );
    assert_eq!(
        sim.scheduler.operations().get(op).expect("op").retry_counts,
        RetryCounts::default()
    );
    let att2 = sim
        .scheduler
        .attempts()
        .active_for_operation(op)
        .and_then(|ak| sim.scheduler.attempts().get(ak))
        .expect("att2 on large");
    assert_eq!(att2.worker, w_large);
    let att2_id = att2.id.clone();

    sim.deliver_worker_event(
        w_small,
        WorkerEvent::KeepAlive {
            cache: None,
            memory_capacity: None,
            load: None,
            attempt_cpu: None,
            inflight: Vec::new(),
        },
        "clear_disk_hold",
        true,
    );
    assert!(
        !sim.scheduler
            .workers()
            .get(w_small)
            .expect("small")
            .has_disk_hold()
    );
    att2_id
}

#[test]
fn adversarial_escalation_kill_sample_and_disk_shortage_cycles() {
    let mut sim = Sim::new(77, multi_fleet_catalog(), sim_policy(77));
    let w_small = sim
        .register_new_worker(
            0,
            Arc::new(InstanceId::try_new("i-esc-small").expect("id")),
            false,
            false,
            None,
        )
        .expect("small");
    let w_large = sim
        .register_new_worker(
            2,
            Arc::new(InstanceId::try_new("i-esc-large").expect("id")),
            false,
            false,
            None,
        )
        .expect("large");

    let target = Some(TargetLabel::try_new("//heavy:link").expect("target"));
    let mnemonic = Some(Mnemonic::try_new("Link").expect("mnemonic"));
    let op = sim
        .execute_request(simple_request(
            "operations/esc-mem",
            b"esc-mem",
            100,
            false,
            target.clone(),
            mnemonic.clone(),
        ))
        .expect("execute");
    let att2_id = exercise_disk_shortage_decline(&mut sim, w_small, w_large, op);

    // OOM kill with peak 18 GiB escalates reservation and records a kill sample in the sketch.
    sim.deliver_worker_event(
        w_large,
        WorkerEvent::Executed(WorkerExecuted {
            attempt_id: att2_id.clone(),
            usage: AttemptUsage {
                cpu_pressure: None,
                io_pressure: None,
                cpu_starved: false,
                peak_memory: Some(Bytes::gib(18)),
                peak_disk: Some(Bytes::gib(2)),
                cpu_time: Some(Duration::from_secs(2)),
                wall_time: Duration::from_secs(2),
                oom_kills: 1,
            },
            termination: Termination::Killed(KillCause::Oom),
            side_channel_memory_failure: false,
        }),
        "oom_escalate",
        true,
    );
    assert_eq!(
        sim.scheduler
            .operations()
            .get(op)
            .expect("op")
            .retry_counts
            .memory_steps,
        1
    );
    sim.deliver_worker_event(
        w_large,
        WorkerEvent::Completed(WorkerCompleted {
            attempt_id: att2_id,
            status: CompletionStatus::Ok,
            execution_timestamps: None,
        }),
        "old_att_completed",
        true,
    );

    let op2 = sim
        .execute_request(simple_request(
            "operations/esc-mem-next",
            b"esc-mem-next",
            100,
            false,
            target,
            mnemonic,
        ))
        .expect("execute op2");
    assert!(
        sim.scheduler
            .operations()
            .get(op2)
            .expect("op2")
            .reservation
            .memory
            >= Bytes::gib(18)
    );
    sim.run_to_quiescence();
}

/// Runs a 160 -> 600 MiB memory step through the full scheduler under `half_life_hours`,
/// returning the fitted memory reservation for the key 24 hours after the step begins.
fn run_memory_step_simulation(half_life_hours: u64) -> Bytes {
    let mut policy = sim_policy(229);
    policy.worker_timeout = Duration::from_hours(120);
    policy.attempt_budget = Duration::from_hours(1);
    policy.client_action_timeout = Duration::from_hours(1);
    policy.completion_timeout = Duration::from_hours(1);
    policy.actions.history_window = gang_config::HistoryWindow::from_units(7);
    policy.actions.history_half_life = gang_config::HistoryHalfLife::from_units(half_life_hours);

    let mut sim = Sim::new(229, multi_fleet_catalog(), policy);
    let worker = sim
        .register_new_worker(
            0,
            Arc::new(InstanceId::try_new("i-step-worker").expect("id")),
            false,
            false,
            None,
        )
        .expect("worker");
    let target = Some(TargetLabel::try_new("//app:step_mem").expect("target"));
    let mnemonic = Some(Mnemonic::try_new("Rustc").expect("mnemonic"));

    let mut seq = 0_u64;
    let mut run_one = |sim: &mut Sim, peak_mib: u64| -> Bytes {
        seq += 1;
        let name = format!("operations/step-{seq}");
        let digest = format!("step-action-{seq}");
        let op = sim
            .execute_request(simple_request(
                &name,
                digest.as_bytes(),
                100,
                false,
                target.clone(),
                mnemonic.clone(),
            ))
            .expect("execute");
        let reserved = sim
            .scheduler
            .operations()
            .get(op)
            .expect("op")
            .reservation
            .memory;
        let (assigned_worker, attempt_id) = running_attempt(sim, op);
        assert_eq!(assigned_worker, worker);
        sim.deliver_worker_event(
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: attempt_id.clone(),
                usage: AttemptUsage {
                    cpu_starved: false,
                    peak_memory: Some(Bytes::mib(peak_mib)),
                    peak_disk: Some(Bytes::mib(32)),
                    cpu_time: Some(Duration::from_secs(1)),
                    wall_time: Duration::from_secs(1),
                    oom_kills: 0,
                    cpu_pressure: None,
                    io_pressure: None,
                },
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
            "step_executed",
            false,
        );
        sim.deliver_worker_event(
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            }),
            "step_completed",
            false,
        );
        reserved
    };

    // Phase 1: 200 operations at 160 MiB spread over 48 hours (all inside the first 84 h half).
    for _ in 0..200 {
        run_one(&mut sim, 160);
        sim.advance_clock(864_000, false);
    }
    let baseline = run_one(&mut sim, 160);
    assert!(
        baseline <= Bytes::mib(256),
        "baseline reservation after 160 MiB phase: {baseline:?}"
    );

    // Phase 2: 6 operations at 600 MiB (~2.9% of total count) spread over the next 24 hours.
    // At 24 h half-life they carry ~7.4% of total weight (p95 converges to 600 MiB); at 168 h
    // half-life they carry ~3.4% of total weight (p95 stays at 160 MiB).
    for _ in 0..6 {
        sim.advance_clock(14_400_000, false);
        run_one(&mut sim, 600);
    }

    // Observe the reservation fitted for the next operation at +24 h after the step.
    run_one(&mut sim, 600)
}

#[test]
fn memory_step_160_to_600_mib_converges_at_24h_with_configured_half_life() {
    let at_24h = run_memory_step_simulation(24);
    assert!(
        at_24h >= Bytes::mib(600),
        "24 h half-life must converge a 160 -> 600 MiB step within 24 h; got {at_24h:?}"
    );
    let at_168h = run_memory_step_simulation(168);
    assert!(
        at_168h < Bytes::mib(600),
        "168 h half-life keeps old samples dominant at < 5% new count; got {at_168h:?}"
    );
}
