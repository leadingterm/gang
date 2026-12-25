//! Scheduler replacement: configuration rollout, cordons, clocks and term-boundary learning.

#![cfg(test)]

mod support;

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use gang_config::ScalingConfig;
use gang_scheduler::{
    AttemptUsage, CancelCause, Census, CompletionStatus, Learned, LiveUsage, OperationUpdate,
    SketchKey, Termination, WorkerCompleted, WorkerEvent, WorkerExecuted, WorkerKey,
};
use gang_spi::{LearnedChange, LearnedHistory, ReplacementReason, SchedulerSnapshot};
use gang_types::{Bytes, FleetActionPolicy, InstanceId, Isa, Mnemonic, NonZeroBytes, TargetLabel};
use support::{Sim, multi_fleet_catalog, sim_policy, simple_request};

fn replace_for_rollout(sim: &mut Sim, fleet: &gang_types::FleetName, instance: &InstanceId) {
    sim.scheduler
        .replace_instance(
            sim.now(),
            fleet,
            instance,
            ReplacementReason::Rollout,
            &mut sim.effects,
        )
        .expect("replace");
}

#[test]
fn configuration_rollout_uses_real_scheduler_replacement_cordon() {
    use gang_config::{FleetPolicy, HistoryWindow, InstanceBounds};
    use gang_reconciler::{Action, FleetPass, HostedSnapshot, Plan, Reconciler, SourceProfiles};
    use gang_spi::{FleetInstance, InstanceGeneration};
    use gang_types::InstanceLifecycle;

    let mut sim = Sim::new(42, multi_fleet_catalog(), sim_policy(42));
    let name = sim.fleet_name(0);
    let old = Arc::new(InstanceId::try_new("i-old").expect("id"));
    sim.register_new_worker(0, Arc::clone(&old), false, false, None)
        .expect("old worker");
    let policy = FleetPolicy {
        name: name.clone(),
        isa: Isa::X86_64,
        action_environment: "host:sim".parse().expect("environment"),
        instances: InstanceBounds::try_new(1, NonZeroU32::MIN).expect("bounds"),
        vcpus_per_instance: NonZeroU32::new(4).expect("vcpus"),
        memory_per_instance: NonZeroBytes::gib(8),
        disk_per_instance: NonZeroBytes::gib(40),
        idle_timeout: Duration::from_mins(1),
        max_drain_wait: Duration::from_mins(1),
        boot_grace: Duration::from_secs(30),
        instance_types: [].into(),
        actions: FleetActionPolicy::default(),
    };
    let scaling = Arc::new(ScalingConfig::default());
    let profiles = SourceProfiles::new(&scaling, HistoryWindow::from_units(1));
    let mut reconciler = Reconciler::new(std::slice::from_ref(&policy), scaling, profiles);
    let mut fleets = [FleetPass::new(policy)];
    fleets[0].supply.desired = 1;
    fleets[0].supply.instances.push(FleetInstance {
        id: old.as_ref().clone(),
        lifecycle: InstanceLifecycle::InService,
        generation: InstanceGeneration::Stale,
        launched_at: sim.now().wall,
        release_first: false,
    });
    let mut hosted = HostedSnapshot::default();
    let mut plan = Plan::new();
    let mut snapshot = SchedulerSnapshot::default();
    reconcile_snapshot(
        &mut sim,
        &mut hosted,
        &mut snapshot,
        &mut reconciler,
        &mut fleets,
        &mut plan,
    );
    sim.advance_clock(60_000, false);
    reconcile_snapshot(
        &mut sim,
        &mut hosted,
        &mut snapshot,
        &mut reconciler,
        &mut fleets,
        &mut plan,
    );
    assert!(
        plan.steps
            .iter()
            .any(|step| matches!(step.action, Action::ScaleOut { to: 2, .. }))
    );
    assert!(!sim.scheduler.cordons().is_replacing(0, &old));
    fleets[0].supply.desired = 2;
    let new = Arc::new(InstanceId::try_new("i-new").expect("id"));
    sim.register_new_worker(0, Arc::clone(&new), false, false, None)
        .expect("new worker");
    fleets[0].supply.instances.push(FleetInstance {
        id: new.as_ref().clone(),
        lifecycle: InstanceLifecycle::InService,
        generation: InstanceGeneration::Current,
        launched_at: sim.now().wall,
        release_first: false,
    });
    reconcile_snapshot(
        &mut sim,
        &mut hosted,
        &mut snapshot,
        &mut reconciler,
        &mut fleets,
        &mut plan,
    );
    assert!(
        plan.steps
            .iter()
            .any(|step| matches!(&step.action, Action::ReplaceInstance(id) if id == old.as_ref()))
    );
    replace_for_rollout(&mut sim, &name, &old);
    assert!(sim.scheduler.cordons().is_replacing(0, &old));
    reconcile_snapshot(
        &mut sim,
        &mut hosted,
        &mut snapshot,
        &mut reconciler,
        &mut fleets,
        &mut plan,
    );
    assert!(plan.steps.iter().any(|step| matches!(&step.action, Action::Terminate { instance, mode: gang_spi::TerminationMode::ScaleIn, .. } if instance == old.as_ref())));
}

fn reconcile_snapshot(
    sim: &mut Sim,
    hosted: &mut gang_reconciler::HostedSnapshot,
    snapshot: &mut SchedulerSnapshot,
    reconciler: &mut gang_reconciler::Reconciler,
    fleets: &mut [gang_reconciler::FleetPass],
    plan: &mut gang_reconciler::Plan,
) {
    sim.scheduler.snapshot(sim.now(), snapshot);
    hosted.replace(snapshot);
    let now = sim.now();
    reconciler.reconcile(
        fleets,
        hosted,
        gang_reconciler::PassTime {
            now: now.tick,
            wall: now.wall,
        },
        plan,
    );
}

#[test]
fn adversarial_cordons_overlapping_generations_and_backward_wall_clock() {
    let mut sim = Sim::new(99, multi_fleet_catalog(), sim_policy(99));
    let inst = Arc::new(InstanceId::try_new("i-overlap").expect("id"));
    let fleet0 = sim.fleet_name(0);

    let gen1 = sim
        .register_new_worker(0, Arc::clone(&inst), false, false, None)
        .expect("gen1");
    let gen2 = sim
        .register_new_worker(0, Arc::clone(&inst), false, false, None)
        .expect("gen2");
    replace_for_rollout(&mut sim, &fleet0, &inst);
    // A generation registering while the replacement cordon holds must join it.
    let gen3 = sim
        .register_new_worker(0, Arc::clone(&inst), false, false, None)
        .expect("gen3");
    for wk in [gen1, gen2, gen3] {
        let w = sim.scheduler.workers().get(wk).expect("worker");
        assert!(
            w.drain().is_cordoned() && w.drain().is_draining() && !w.is_available_for_dispatch()
        );
    }
    assert!(sim.scheduler.cordons().is_replacing(0, &inst));

    sim.effects.clear();
    sim.scheduler
        .set_draining(sim.now(), &fleet0, &inst, false, &mut sim.effects)
        .expect("set_draining");
    assert!(sim.scheduler.cordons().is_replacing(0, &inst));
    sim.check_invariants("replacement_survives_uncordon");

    let empty_census = Census::new(Vec::new());
    let present_census = Census::new(vec![(fleet0, Arc::clone(&inst))]);
    let grace = Duration::from_secs(10);

    sim.scheduler.retain_drains(
        sim.now(),
        sim.now().tick,
        grace,
        &empty_census,
        &mut sim.effects,
    );
    assert!(sim.scheduler.cordons().contains(0, &inst));
    sim.advance_clock(5_000, false);
    sim.scheduler.retain_drains(
        sim.now(),
        sim.now().tick,
        grace,
        &present_census,
        &mut sim.effects,
    );
    assert_eq!(sim.scheduler.cordons().absent_since(0, &inst), None);

    // Jump wall clock backward by 2 hours while monotonic tick advances.
    sim.wall_ms = sim.wall_ms.saturating_sub(2 * 3_600 * 1_000);
    sim.advance_clock(1_000, false);
    sim.scheduler.retain_drains(
        sim.now(),
        sim.now().tick,
        grace,
        &empty_census,
        &mut sim.effects,
    );
    assert!(sim.scheduler.cordons().contains(0, &inst));
    sim.advance_clock(11_000, false);
    sim.scheduler.retain_drains(
        sim.now(),
        sim.now().tick,
        grace,
        &empty_census,
        &mut sim.effects,
    );
    assert!(!sim.scheduler.cordons().contains(0, &inst));
    sim.check_invariants("after_backward_wall_and_cordon_prune");

    let healthy = sim
        .register_new_worker(
            0,
            Arc::new(InstanceId::try_new("i-healthy").expect("id")),
            false,
            false,
            None,
        )
        .expect("healthy");
    assert!(
        sim.scheduler
            .workers()
            .get(healthy)
            .expect("h")
            .is_available_for_dispatch()
    );
    for _ in 0..80 {
        sim.wall_ms = sim.wall_ms.saturating_sub(5_000).max(120_000);
        sim.step_random();
    }
    sim.run_to_quiescence();
}

#[test]
fn regression_redundant_unwatch_does_not_delay_client_less_expiry() {
    let mut sim = Sim::new(314, multi_fleet_catalog(), sim_policy(314));
    let mut req = simple_request(
        "operations/unwatch-reg",
        b"unwatch-reg",
        100,
        false,
        None,
        None,
    );
    req.initial_watchers = 0;

    let op = sim.execute_request(req).expect("admit zero-watcher op");
    let original_deadline = sim
        .scheduler
        .next_deadline()
        .expect("client-less timer armed");

    // Halfway through client_action_timeout, a redundant unwatch must NOT push the deadline back.
    sim.advance_clock(6_000, false);
    sim.effects.clear();
    sim.scheduler.unwatch(sim.now(), op, None, &mut sim.effects);
    assert_eq!(sim.scheduler.next_deadline(), Some(original_deadline));

    sim.advance_to_tick(original_deadline);
    sim.action_timer_sweep();
    assert!(
        sim.scheduler.operations().get(op).is_none(),
        "client-less queued op must expire at original deadline despite redundant unwatch"
    );
    assert_eq!(
        sim.terminal_events.get(&op),
        Some(&OperationUpdate::Cancelled(CancelCause::ClientLessExpiry)),
        "expired queued operation must release actor-owned state through a terminal event"
    );
}

fn record_term1_sample(sim: &mut Sim, worker: WorkerKey, target: TargetLabel, mnemonic: Mnemonic) {
    let op1 = sim
        .execute_request(simple_request(
            "operations/term1-a",
            b"term1-a",
            100,
            false,
            Some(target),
            Some(mnemonic),
        ))
        .expect("op1");
    let att1 = sim
        .scheduler
        .attempts()
        .active_for_operation(op1)
        .and_then(|ak| sim.scheduler.attempts().get(ak))
        .expect("att1")
        .id
        .clone();
    let start_wall = sim.now().wall;
    sim.advance_clock(3_500, false);
    let end_wall = sim.now().wall;

    sim.deliver_worker_event(
        worker,
        WorkerEvent::Accept {
            attempt_id: att1.clone(),
        },
        "term1_accept",
        true,
    );
    sim.deliver_worker_event(
        worker,
        WorkerEvent::Executed(WorkerExecuted {
            attempt_id: att1.clone(),
            usage: AttemptUsage {
                cpu_pressure: None,
                io_pressure: None,
                cpu_starved: false,
                peak_memory: Some(Bytes::gib(10)),
                peak_disk: Some(Bytes::gib(12)),
                cpu_time: Some(Duration::from_secs(14)),
                wall_time: Duration::from_millis(3_500),
                oom_kills: 0,
            },
            termination: Termination::Exited,
            side_channel_memory_failure: false,
        }),
        "term1_executed",
        true,
    );
    sim.deliver_worker_event(
        worker,
        WorkerEvent::Completed(WorkerCompleted {
            attempt_id: att1,
            status: CompletionStatus::Ok,
            execution_timestamps: Some((start_wall, end_wall)),
        }),
        "term1_completed",
        true,
    );
}

#[test]
fn term_boundary_learned_preservation_across_scheduler_terms() {
    let catalog = multi_fleet_catalog();
    let policy = sim_policy(2026);
    let mut sim1 = Sim::new(2026, catalog.clone(), policy.clone());
    let w1 = sim1
        .register_new_worker(
            2,
            Arc::new(InstanceId::try_new("i-term1").expect("id")),
            false,
            false,
            None,
        )
        .expect("term1 worker");

    let target = TargetLabel::try_new("//core:compiler").expect("target");
    let mnemonic = Mnemonic::try_new("Rustc").expect("mnemonic");
    record_term1_sample(&mut sim1, w1, target.clone(), mnemonic.clone());

    let snapshot_wall = sim1.now().wall;
    let mut learned1 = sim1.scheduler.into_learned();
    let byte_limit = learned1.byte_limit().get();
    let mut changes = Vec::new();
    learned1.drain_changes(snapshot_wall, &mut changes);
    let records: Vec<LearnedHistory> = changes
        .into_iter()
        .filter_map(|change| match change {
            LearnedChange::Put(record) => Some(record),
            LearnedChange::Delete(_) => None,
        })
        .collect();
    assert!(!records.is_empty());
    assert!(records.iter().all(|r| r.body.len() <= byte_limit));

    let mut learned2 =
        Learned::new(&policy.actions, &policy.scaling, catalog.len()).expect("fresh learned2");
    learned2
        .restore(snapshot_wall + Duration::from_secs(1), &records)
        .expect("restore v1 records");

    let key = SketchKey::for_attempt(Some(target.as_str()), Some(mnemonic.as_str()), "");
    let entry = learned2
        .histories_mut()
        .resource_mut()
        .lookup(&key, (snapshot_wall.as_unix_millis() / 1000) + 1)
        .expect("restored sketch entry");
    let shaped = learned2
        .histories()
        .resource()
        .shape(&entry, LiveUsage::default());
    assert!(shaped.memory_kb >= 10 * 1024 * 1024);
    assert!(shaped.disk_kb >= 12 * 1024 * 1024);

    let mut sim2 = Sim::with_learned(2027, catalog, policy, learned2);
    sim2.wall_ms = snapshot_wall.as_unix_millis() + 2_000;
    sim2.register_new_worker(
        2,
        Arc::new(InstanceId::try_new("i-term2").expect("id")),
        false,
        false,
        None,
    )
    .expect("term2 worker");

    let op2 = sim2
        .execute_request(simple_request(
            "operations/term2-a",
            b"term2-a",
            100,
            false,
            Some(target),
            Some(mnemonic),
        ))
        .expect("term2 execute");
    let rec = sim2.scheduler.operations().get(op2).expect("op2");
    assert!(rec.reservation.memory >= Bytes::gib(10));
    assert!(rec.reservation.disk >= Bytes::gib(12));

    let mut snap = SchedulerSnapshot::default();
    sim2.scheduler.snapshot(sim2.now(), &mut snap);
    assert_eq!(snap.executing.len(), 1);
    assert_eq!(
        snap.executing[0].expected,
        Some(Duration::from_millis(3_500))
    );

    for _ in 0..100 {
        sim2.step_random();
    }
    sim2.run_to_quiescence();
}
