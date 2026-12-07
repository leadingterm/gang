//! Headroom and aged holds: backfill cannot reset a gate worker's drain or starve a head.

#![cfg(test)]

mod support;

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use gang_config::WholeKib;
use gang_scheduler::{AttemptUsage, OperationStage, PriorityTier, WorkerEvent, WorkerExecuted};
use gang_types::{
    Bytes, FleetActionPolicy, FleetCatalog, FleetName, FleetProperties, InstanceId, Isa, Resources,
    property,
};
use support::{
    Sim, headroom_catalog, headroom_policy, headroom_request, occupied_headroom_fleet,
    occupy_headroom_workers, release_compute, running_attempt, sim_policy, simple_request,
};

#[test]
fn whole_worker_action_survives_a_stream_of_small_actions() {
    for worker_count in [1, 2] {
        let catalog = FleetCatalog::try_new(vec![FleetProperties::new(
            &FleetName::try_new("workers").expect("fleet"),
            Isa::X86_64,
            &"bwrap",
            &"host:sim".parse().expect("env"),
            Resources {
                vcpus: 15,
                memory: Bytes::gib(60),
                disk: Bytes::gib(1_000),
            },
            &FleetActionPolicy::default(),
            std::iter::empty(),
        )])
        .expect("catalog");
        let mut policy = sim_policy(91);
        policy.actions.cold_start.cpu_millicores = NonZeroU32::new(890).expect("cpu");
        policy.actions.cold_start.memory = WholeKib::from_units(10 * 1024);
        policy.actions.cold_start.disk = WholeKib::from_units(1024 * 1024);
        let mut sim = Sim::new(91, catalog, policy);
        for index in 0..worker_count {
            sim.register_new_worker(
                0,
                Arc::new(InstanceId::try_new(format!("i-stream-{index}")).expect("instance")),
                false,
                false,
                None,
            )
            .expect("worker");
        }
        for index in 0..worker_count * 16 {
            let name = format!("operations/small-{index}");
            sim.execute_request(simple_request(
                &name,
                name.as_bytes(),
                100,
                false,
                None,
                None,
            ))
            .expect("small");
        }
        let attempts = sim.scheduler.attempts();
        let initial: Vec<_> = attempts
            .iter()
            .map(|(_, a)| (a.worker, a.id.clone()))
            .collect();
        let mut large = simple_request("operations/whole", b"whole", 200, false, None, None);
        large.platform_properties.insert(
            property::MEMORY_KB.to_owned(),
            (60_u64 * 1024 * 1024).to_string(),
        );
        let large = sim.execute_request(large).expect("large");
        // Complete all initial attempts in discrete event order; a fresh small action arrives
        // after every release. At least one worker must drain instead of accepting backfill.
        for (index, (worker, attempt_id)) in initial.into_iter().enumerate() {
            sim.advance_clock(1, false);
            sim.deliver_worker_event(
                worker,
                WorkerEvent::Executed(WorkerExecuted {
                    attempt_id,
                    usage: AttemptUsage::default(),
                    kill: None,
                    side_channel_memory_failure: false,
                    deadline_exceeded: false,
                }),
                "small finished",
                true,
            );
            let name = format!("operations/stream-{index}");
            sim.execute_request(simple_request(
                &name,
                name.as_bytes(),
                100,
                false,
                None,
                None,
            ))
            .expect("stream");
        }
        assert_eq!(
            sim.scheduler.operations().get(large).expect("large").stage,
            OperationStage::Running,
            "large action starved under continuous 890 mCPU arrivals"
        );
        let attempt = sim
            .scheduler
            .attempts()
            .active_for_operation(large)
            .expect("large attempt");
        assert_eq!(
            sim.scheduler
                .attempts()
                .get(attempt)
                .expect("attempt")
                .reservation
                .cpu_millicores,
            15_000
        );
        sim.run_to_quiescence();
    }
}

#[test]
fn aged_interactive_head_drains_while_a_gate_waits_and_other_workers_backfill() {
    let (mut sim, blockers) = occupied_headroom_fleet();
    let gate = sim
        .execute_request(headroom_request("operations/gate", 200, 60))
        .expect("gate");
    let interactive = sim
        .execute_request(headroom_request("operations/large", 100, 60))
        .expect("large");
    assert!(
        sim.scheduler
            .attempts()
            .active_for_operation(gate)
            .is_none()
    );
    let (head, gate_worker) = sim.scheduler.queue().headroom(0).expect("eager gate hold");
    assert_eq!(head.key, gate);
    assert_eq!(sim.scheduler.queue().headrooms(0).count(), 1);
    sim.advance_clock(30_000, false);
    assert_eq!(sim.scheduler.next_deadline(), Some(sim.now().tick));
    sim.action_timer_sweep();
    let worker = sim
        .scheduler
        .queue()
        .headrooms(0)
        .find_map(|(head, worker)| (head.key == interactive).then_some(worker))
        .expect("interactive ages while gate still holds a worker");
    assert_ne!(worker, gate_worker);
    let small = sim
        .execute_request(headroom_request("operations/refill", 199, 4))
        .expect("refill");
    let attempts = sim.scheduler.attempts();
    let refill = attempts
        .get(attempts.active_for_operation(small).expect("refill runs"))
        .expect("refill ledger");
    assert_ne!(refill.worker, gate_worker);
    assert_ne!(refill.worker, worker);

    let (_, attempt_id) = blockers
        .into_iter()
        .find(|(key, _)| *key == worker)
        .expect("blocker");
    sim.deliver_worker_event(
        worker,
        WorkerEvent::Executed(WorkerExecuted {
            attempt_id,
            usage: AttemptUsage::default(),
            kill: None,
            side_channel_memory_failure: false,
            deadline_exceeded: false,
        }),
        "interactive worker released",
        true,
    );
    // With two hold slots, Gate and Interactive have one each: the Interactive hold is within
    // its share, so the waiting Gate head cannot preempt it.
    assert_eq!(
        running_attempt(&sim, interactive).0,
        worker,
        "the Interactive head takes the worker its hold drained"
    );
    assert_eq!(
        sim.scheduler.operations().get(gate).expect("gate").stage,
        OperationStage::Queued
    );
    assert_eq!(
        sim.scheduler
            .queue()
            .headrooms(0)
            .find_map(|(head, pinned)| (head.key == gate).then_some(pinned)),
        Some(gate_worker),
        "the Gate head keeps draining its own worker"
    );
    let events = sim.headroom[PriorityTier::Interactive.dispatch_index()];
    assert_eq!((events.displaced, events.repinned), (0, 0));
    sim.run_to_quiescence();
}

#[test]
fn long_running_backfill_cannot_reset_the_gate_workers_drain() {
    let (mut sim, blockers) = occupied_headroom_fleet();
    let gate = sim
        .execute_request(headroom_request("operations/gate", 200, 60))
        .expect("gate");
    let (_, gate_worker) = sim.scheduler.queue().headroom(0).expect("eager gate hold");
    for index in 0..2 {
        sim.execute_request(headroom_request(
            &format!("operations/fill-{index}"),
            100,
            20,
        ))
        .expect("fill unheld worker");
    }
    sim.advance_clock(120_000, false);
    sim.action_timer_sweep();
    assert_eq!(
        sim.scheduler.queue().headroom(0).map(|(_, worker)| worker),
        Some(gate_worker),
        "gate retains its worker beyond the aged hold interval"
    );
    let after_expiry = sim
        .execute_request(headroom_request("operations/after-expiry", 100, 25))
        .expect("after expiry");
    assert!(
        sim.scheduler
            .attempts()
            .active_for_operation(after_expiry)
            .is_none()
    );
    let (_, attempt_id) = blockers
        .into_iter()
        .find(|(worker, _)| *worker == gate_worker)
        .expect("gate blocker");
    sim.advance_clock(1_000, false);
    sim.deliver_worker_event(
        gate_worker,
        WorkerEvent::Executed(WorkerExecuted {
            attempt_id,
            usage: AttemptUsage::default(),
            kill: None,
            side_channel_memory_failure: false,
            deadline_exceeded: false,
        }),
        "last gate blocker released at 121s",
        true,
    );
    assert!(
        sim.scheduler
            .attempts()
            .active_for_operation(gate)
            .is_some(),
        "the gate must start in the same dispatch pass that frees its worker"
    );
    sim.run_to_quiescence();
}

#[test]
fn aged_hold_stays_pinned_through_long_drain() {
    let (mut sim, blockers) = occupied_headroom_fleet();
    let gate = sim
        .execute_request(headroom_request("operations/gate", 200, 60))
        .expect("gate");
    let mut small_blockers = Vec::new();
    for index in 0..2 {
        let refill = sim
            .execute_request(headroom_request(
                &format!("operations/small-{index}"),
                10,
                8,
            ))
            .expect("backfill");
        small_blockers.push(running_attempt(&sim, refill));
    }
    let interactive = sim
        .execute_request(headroom_request("operations/aged", 100, 60))
        .expect("aged");
    sim.advance_clock(30_000, false);
    sim.action_timer_sweep();
    let pinned = |sim: &Sim| {
        sim.scheduler
            .queue()
            .headrooms(0)
            .find_map(|(head, worker)| (head.key == interactive).then_some(worker))
    };
    let held = pinned(&sim).expect("aged hold");
    let (_, short) = small_blockers
        .into_iter()
        .find(|(worker, _)| *worker == held)
        .expect("part of drain");
    let (_, long) = blockers
        .into_iter()
        .find(|(worker, _)| *worker == held)
        .expect("last blocker");

    sim.advance_clock(110_000, false);
    release_compute(&mut sim, held, short);
    sim.advance_clock(10_000, false);
    sim.action_timer_sweep();
    assert_eq!(pinned(&sim), Some(held));

    sim.advance_clock(110_000, false);
    sim.action_timer_sweep();
    assert_eq!(pinned(&sim), Some(held));
    let ages: Vec<_> = sim
        .scheduler
        .queue()
        .headroom_ages(0, PriorityTier::Interactive, sim.now().tick)
        .collect();
    assert_eq!(
        ages,
        [Duration::from_secs(230)],
        "the pinned hold retains its original age through partial drain"
    );
    let refill = sim
        .execute_request(headroom_request("operations/new-refill", 199, 16))
        .expect("refill");
    assert_ne!(
        running_attempt(&sim, refill).0,
        held,
        "a long drain did not allow refill"
    );
    sim.advance_clock(1_000, false);
    release_compute(&mut sim, held, long);
    // With two hold slots, Gate and Interactive have one each: the aged Interactive hold is
    // within its share, so the waiting Gate head cannot preempt it.
    assert_eq!(
        running_attempt(&sim, interactive).0,
        held,
        "at 261 s the drained worker goes to the aged Interactive hold's head"
    );
    assert_eq!(
        sim.scheduler.operations().get(gate).expect("gate").stage,
        OperationStage::Queued
    );
    sim.run_to_quiescence();
}

#[test]
fn headroom_ranks_drain_last_under_gate_stream() {
    let (mut sim, blockers) = occupied_headroom_fleet();
    let head = sim
        .execute_request(headroom_request("operations/interactive-drain", 100, 60))
        .expect("interactive");
    let (_, pinned) = sim.scheduler.queue().headroom(0).expect("interactive hold");
    for index in 0..8 {
        sim.advance_clock(1_000, false);
        let gate = sim
            .execute_request(headroom_request(
                &format!("operations/gate-{index}"),
                200,
                6,
            ))
            .expect("incoming gate");
        let (worker, attempt) = running_attempt(&sim, gate);
        if worker != pinned {
            release_compute(&mut sim, worker, attempt);
        }
    }
    let (_, blocker) = blockers
        .into_iter()
        .find(|(worker, _)| *worker == pinned)
        .expect("blocker");
    release_compute(&mut sim, pinned, blocker);
    assert!(
        sim.scheduler
            .attempts()
            .active_for_operation(head)
            .is_some(),
        "gate arrivals prevented the pinned head dispatching when its original blocker cleared at 8s"
    );
    sim.run_to_quiescence();
}

#[test]
fn losing_the_unheld_worker_never_hands_the_held_worker_to_a_requeued_peer() {
    let mut sim = Sim::new(93, headroom_catalog(), headroom_policy(93));
    let blockers = occupy_headroom_workers(&mut sim, "i-f0", 2);
    let head = sim
        .execute_request(headroom_request("operations/head", 100, 60))
        .expect("head");
    let (_, pinned) = sim.scheduler.queue().headroom(0).expect("eager hold");
    let (other, _) = blockers
        .into_iter()
        .find(|(worker, _)| *worker != pinned)
        .expect("unheld worker");
    let mut peers = Vec::new();
    for index in 0..2 {
        let name = format!("operations/peer-{index}");
        peers.push(
            sim.execute_request(headroom_request(&name, 100, 8))
                .expect("peer"),
        );
    }
    let background = sim
        .execute_request(headroom_request("operations/background", 10, 20))
        .expect("background waits: the head keeps its credit and the other worker is full");
    peers.push(
        sim.execute_request(headroom_request("operations/peer-2", 100, 8))
            .expect("the last peer spends the head's credit"),
    );
    for &peer in &peers {
        assert_eq!(running_attempt(&sim, peer).0, other);
    }
    assert!(
        sim.scheduler
            .attempts()
            .active_for_operation(background)
            .is_none()
    );

    sim.lose_worker(other);

    assert_eq!(
        running_attempt(&sim, background).0,
        pinned,
        "the hold yields to credited Background work once its worker is the fleet's only one"
    );
    for &peer in &peers {
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(peer)
                .is_none(),
            "a requeued peer took the worker its tier's head holds"
        );
    }
    let hold = sim
        .scheduler
        .queue()
        .headroom(0)
        .map(|(entry, worker)| (entry.key, worker));
    assert_eq!(hold, Some((head, pinned)));
    sim.run_to_quiescence();
}
