//! EASY backfill: shadow leases, speculative offers and the fences that bound them.

#![cfg(test)]

mod support;

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use gang_clock::Tick;
use gang_scheduler::{
    AttemptUsage, CompletionStatus, DeclineReason, Effect, OperationKey, OperationUpdate,
    PriorityTier, Termination, WorkerCompleted, WorkerEvent, WorkerExecuted, WorkerFailure,
    WorkerFailureCode, WorkerKey,
};
use gang_spi::{ListingLimits, ReplacementReason};
use gang_types::{AttemptId, InstanceId, Mnemonic};
use support::{
    Sim, backfill_request, easy_fixture, easy_fixture_with_policy, easy_fixture_with_timeouts,
    headroom_request, lease, release_compute, running_attempt, submit_backfill,
};

#[test]
fn releasing_hold_without_successor_disarms_backfill_without_preempting() {
    let (mut sim, _, head, _) = easy_fixture(true);
    let short = submit_backfill(&mut sim, "operations/released-lease", "ShortBackfill", 100);
    let old = lease(&sim, short).expect("speculative assignment");
    sim.cancel_operation(head);
    assert!(sim.scheduler.queue().headroom(0).is_none());
    assert!(lease(&sim, short).is_none());
    sim.advance_to_tick(old.shadow);
    sim.action_timer_sweep();
    assert!(
        !sim.effects
            .iter()
            .any(|effect| matches!(effect, Effect::KillWorker { .. }))
    );
    assert!(
        sim.scheduler
            .attempts()
            .active_for_operation(short)
            .is_some()
    );
    assert!(
        !sim.effects
            .iter()
            .any(|effect| matches!(effect, Effect::BackfillPreemptions { .. }))
    );
}

#[test]
fn a_late_blocker_grants_no_lease() {
    let (mut sim, _, _, _) = easy_fixture(true);
    sim.advance_clock(13_000, false);
    let fill = submit_backfill(&mut sim, "operations/after-mean", "ShortBackfill", 100);
    assert!(
        sim.scheduler
            .attempts()
            .active_for_operation(fill)
            .is_none(),
        "the blocker outlived its 12 s mean, so the head's projected fit rests on a guess"
    );
    let (holder, _) = sim.scheduler.queue().headroom(0).expect("hold");
    assert_eq!(sim.scheduler.queue().backfill_shadow(0, holder), None);
}

#[test]
fn a_late_successor_keeps_inherited_lease_deadlines() {
    let (mut sim, worker, _, _) = easy_fixture_with_policy(true, 100, Duration::from_secs(20));
    let quick = sim
        .execute_request(backfill_request("operations/quick", "Quick", 200, 20))
        .expect("Gate passes the Interactive hold");
    assert_eq!(running_attempt(&sim, quick).0, worker);
    let fill = submit_backfill(&mut sim, "operations/leased", "ShortBackfill", 10);
    let old = lease(&sim, fill).expect("a lease up to the blocker's 12 s mean");
    sim.advance_clock(2_000, false);
    // The Gate head would fit once the quick attempt, now past its 1.6 s mean, ends at its
    // 4.095 s p90 bound; only the blocker and the lease, both on time at 12 s, back a shadow.
    let gate = sim
        .execute_request(headroom_request("operations/late-successor", 200, 20))
        .expect("Gate queues");
    let (holder, pinned) = sim.scheduler.queue().headroom(0).expect("Gate hold");
    assert_eq!((holder.key, pinned), (gate, worker));
    assert_eq!(
        lease(&sim, fill),
        Some(gang_scheduler::BackfillLease {
            holder: gate,
            shadow: old.shadow,
        }),
        "a guess about the late attempt must not pull the inherited deadline in"
    );
    assert_eq!(
        sim.scheduler.queue().backfill_shadow(0, holder),
        Some(old.shadow),
        "the shadow comes from the on-time blocker and lease alone"
    );
}

#[test]
fn gate_displacement_transfers_the_lease_without_extending_it() {
    let (mut sim, worker, head, _) = easy_fixture_with_policy(true, 100, Duration::from_secs(20));
    let short = submit_backfill(&mut sim, "operations/inherited-lease", "ShortBackfill", 10);
    let old = lease(&sim, short).expect("speculative assignment");
    assert_eq!(old.holder, head);
    sim.advance_clock(1_000, false);
    let gate = sim
        .execute_request(headroom_request("operations/displacing-gate", 200, 60))
        .expect("Gate queues");
    assert_eq!(sim.scheduler.queue().headroom(0).unwrap().0.key, gate);
    let new = lease(&sim, short).expect("lease still protects the Gate holder");
    assert_eq!(new.holder, gate);
    assert!(new.shadow <= old.shadow);
    let (_, attempt) = running_attempt(&sim, short);
    sim.advance_to_tick(new.shadow);
    sim.action_timer_sweep();
    assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::KillWorker { worker: key, attempt_id, .. } if *key == worker && *attempt_id == attempt)));
}

#[test]
fn the_last_completed_lease_allows_a_fresh_shadow() {
    let (mut sim, worker, head, _) = easy_fixture_with_policy(true, 100, Duration::from_secs(20));
    let first = submit_backfill(&mut sim, "operations/first-lease", "ShortBackfill", 100);
    let old = lease(&sim, first).expect("first lease");
    let (_, attempt_id) = running_attempt(&sim, first);
    sim.advance_clock(1_000, false);
    let ordinary = submit_backfill(&mut sim, "operations/later-blocker", "OriginalBlocker", 200);
    assert!(lease(&sim, ordinary).is_none());
    assert_eq!(running_attempt(&sim, ordinary).0, worker);
    assert_eq!(lease(&sim, first), Some(old));
    sim.deliver_worker_event(
        worker,
        WorkerEvent::Completed(WorkerCompleted {
            attempt_id,
            status: CompletionStatus::Ok,
            execution_timestamps: None,
        }),
        "first lease completed",
        true,
    );
    let second = submit_backfill(&mut sim, "operations/new-shadow", "ShortBackfill", 100);
    let next = lease(&sim, second).expect("fresh projection");
    assert_eq!(next.holder, head);
    assert_eq!(next.shadow, old.shadow + Duration::from_secs(1));
}

#[test]
fn unprojectable_successor_inherits_deadlines_but_cannot_grant_new_leases() {
    let (mut sim, worker, _, _) = easy_fixture_with_policy(true, 100, Duration::from_secs(20));
    let first = submit_backfill(&mut sim, "operations/first", "ShortBackfill", 10);
    let old = lease(&sim, first).expect("original lease");
    let unknown = submit_backfill(&mut sim, "operations/uncertain-blocker", "UnknownGate", 200);
    assert_eq!(running_attempt(&sim, unknown).0, worker);

    let gate = sim
        .execute_request(headroom_request("operations/unknown-drain", 200, 60))
        .unwrap();
    let (holder, pinned) = sim.scheduler.queue().headroom(0).unwrap();
    assert_eq!((holder.key, pinned), (gate, worker));
    let inherited = lease(&sim, first).expect("inherited lease");
    assert_eq!((inherited.holder, inherited.shadow), (gate, old.shadow));
    assert_eq!(sim.scheduler.queue().backfill_shadow(0, holder), None);

    let new = submit_backfill(&mut sim, "operations/no-projection", "ShortBackfill", 100);
    assert!(sim.scheduler.attempts().active_for_operation(new).is_none());
}

#[test]
fn speculative_offers_keep_the_ack_timeout_and_the_reservation() {
    let ack_timeout = Duration::from_secs(3);
    let (mut sim, worker, _, blocker) =
        easy_fixture_with_timeouts(true, 200, Duration::from_secs(20), ack_timeout);
    sim.deliver_worker_event(
        worker,
        WorkerEvent::Accept {
            attempt_id: blocker,
        },
        "original blocker acknowledged",
        true,
    );
    let fill = submit_backfill(
        &mut sim,
        "operations/unacknowledged-fill",
        "ShortBackfill",
        100,
    );
    let initial = lease(&sim, fill).expect("speculative assignment");
    let (_, attempt) = running_attempt(&sim, fill);
    let reserved = sim
        .scheduler
        .workers()
        .get(worker)
        .unwrap()
        .ledger
        .reserved();
    sim.advance_to_tick(sim.now().tick + ack_timeout);
    assert!(sim.now().tick < initial.shadow);
    sim.action_timer_sweep();
    assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::KillWorker { attempt_id, reason: gang_spi::KillReason::AckTimeout, .. } if *attempt_id == attempt)));
    assert!(sim.effects.iter().any(|effect| matches!(
        effect,
        Effect::BackfillPreemptions {
            reason: gang_scheduler::BackfillStop::AckTimeout,
            count: 1
        }
    )));
    assert_eq!(
        sim.scheduler
            .workers()
            .get(worker)
            .unwrap()
            .ledger
            .reserved(),
        reserved
    );
    sim.deliver_worker_event(
        worker,
        WorkerEvent::Decline {
            attempt_id: attempt.clone(),
            reason: DeclineReason::Draining,
        },
        "unacknowledged offer declined",
        true,
    );
    assert_ne!(running_attempt(&sim, fill).1, attempt);
    assert!(
        lease(&sim, fill).is_some(),
        "an unacknowledged offer must not spend the speculative chance"
    );
}

#[test]
fn easy_backfill_improves_utilization_without_moving_head_start() {
    let run = |known| {
        let (mut sim, worker, head, blocker) = easy_fixture(known);
        let started = sim.tick_ms;
        let long = submit_backfill(&mut sim, "operations/long", "LongBackfill", 100);
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(long)
                .is_none()
        );
        let mut busy_gib_ms = 0;
        for (index, priority) in [100, 100, 100, 10].into_iter().enumerate() {
            let candidate = submit_backfill(
                &mut sim,
                &format!("operations/short-{index}"),
                "ShortBackfill",
                priority,
            );
            let active = sim
                .scheduler
                .attempts()
                .active_for_operation(candidate)
                .is_some();
            sim.advance_clock(2_000, false);
            if active {
                let (_, attempt) = running_attempt(&sim, candidate);
                busy_gib_ms += 8 * 2_000;
                release_compute(&mut sim, worker, attempt);
            }
        }
        sim.advance_clock(4_000, false);
        release_compute(&mut sim, worker, blocker);
        let active = sim
            .scheduler
            .attempts()
            .active_for_operation(head)
            .expect("head starts when the original blocker clears");
        let dispatched = sim
            .scheduler
            .attempts()
            .get(active)
            .expect("head attempt")
            .dispatched_at
            .tick;
        assert_eq!(
            dispatched,
            Tick::from_elapsed(Duration::from_millis(started + 12_000))
        );
        busy_gib_ms
    };
    assert_eq!(
        run(false),
        0,
        "unknown runtimes preserve the no-backfill baseline"
    );
    assert_eq!(
        run(true),
        64_000,
        "four short fills add 64 GiB seconds without delaying the head"
    );
}

#[test]
fn easy_pending_state_identifies_the_holder_and_counts_the_decision() {
    let (mut sim, worker, _head, _blocker) = easy_fixture(false);
    submit_backfill(&mut sim, "operations/waits-for-hold", "ShortBackfill", 100);
    sim.scheduler.actions(
        ListingLimits {
            running: 0,
            queued: 2,
            waiters: 0,
        },
        &mut sim.view,
    );
    assert!(sim.view.queued.iter().any(|row| {
        row.info.op == "operations/waits-for-hold" && matches!(
            &row.pending_reason,
            Some(gang_spi::PendingReason::HeldBy { operation }) if operation.as_str() == "operations/easy-head"
        )
    }));
    assert!(
        sim.scheduler
            .queue()
            .pending_cells()
            .any(|(tier, reason, count, _)| {
                tier == PriorityTier::Interactive && reason == "held_by" && count == 1
            })
    );
    sim.advance_clock(1_000, false);
    let now = sim.now();
    sim.scheduler.snapshot(now, &mut sim.snap);
    let worker_id = &sim.scheduler.workers().get(worker).expect("worker").id;
    let hold = sim
        .snap
        .workers
        .iter()
        .find(|record| &record.id == worker_id)
        .and_then(|record| record.placement.headroom.as_ref())
        .expect("worker reports its hold");
    assert_eq!(hold.operation.as_str(), "operations/easy-head");
    assert_eq!(hold.tier, gang_spi::HeadroomTier::Gate);
    assert_eq!(hold.age, Duration::from_secs(1));
}

#[test]
fn easy_backfill_does_not_slide_when_an_attempt_overruns() {
    let (mut sim, worker, head, blocker) = easy_fixture(true);
    let short = submit_backfill(&mut sim, "operations/mispredicted", "ShortBackfill", 100);
    let (_, overrun) = running_attempt(&sim, short);
    sim.advance_clock(12_000, false);
    release_compute(&mut sim, worker, blocker);
    assert!(
        sim.scheduler
            .attempts()
            .active_for_operation(head)
            .is_none()
    );
    let late = submit_backfill(&mut sim, "operations/late", "ShortBackfill", 100);
    assert!(
        sim.scheduler
            .attempts()
            .active_for_operation(late)
            .is_none(),
        "the original reservation cutoff cannot slide"
    );

    sim.action_timer_sweep();
    assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::KillWorker { attempt_id, .. } if *attempt_id == overrun)), "the overrun is killed at the original shadow");
    assert!(
        sim.scheduler
            .attempts()
            .active_for_operation(head)
            .is_none(),
        "kill is not cleanup"
    );
    let wasted = Duration::from_secs(7);
    release_overrun_compute(&mut sim, worker, head, &overrun, wasted);
    assert!(
        sim.scheduler
            .attempts()
            .active_for_operation(late)
            .is_none()
    );
    sim.cancel_operation(late);
    let mut next_blocker = headroom_request("operations/next-blocker", 200, 32);
    next_blocker.mnemonic = Some(Mnemonic::try_new("OriginalBlocker").expect("mnemonic"));
    let next_blocker = sim.execute_request(next_blocker).expect("next blocker");
    assert_eq!(
        sim.scheduler
            .queue()
            .headroom(0)
            .expect("blocker hold")
            .0
            .key,
        next_blocker
    );
    let next_head = sim
        .execute_request(headroom_request("operations/next-head", 200, 60))
        .expect("next head");

    sim.deliver_worker_event(
        worker,
        WorkerEvent::Completed(WorkerCompleted {
            attempt_id: overrun,
            status: CompletionStatus::Failed(WorkerFailure {
                code: WorkerFailureCode::Permanent(1),
                message: String::new(),
                details: Vec::new(),
            }),
            execution_timestamps: None,
        }),
        "speculative release",
        true,
    );
    assert!(
        sim.effects
            .iter()
            .any(|effect| matches!(effect, Effect::BackfillWastedCpu(cpu) if *cpu == wasted))
    );
    assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::NotifyWatchers { operation, event: OperationUpdate::Preempted } if *operation == short)));

    assert_speculation_cap(&mut sim, worker, head, next_blocker, next_head, short);
}

fn release_overrun_compute(
    sim: &mut Sim,
    worker: WorkerKey,
    head: OperationKey,
    overrun: &AttemptId,
    wasted: Duration,
) {
    sim.advance_clock(2_000, false);
    sim.deliver_worker_event(
        worker,
        WorkerEvent::Executed(WorkerExecuted {
            attempt_id: overrun.clone(),
            usage: AttemptUsage {
                cpu_time: Some(wasted),
                ..AttemptUsage::default()
            },
            termination: Termination::Exited,
            side_channel_memory_failure: false,
        }),
        "speculative cleanup",
        true,
    );
    assert_eq!(
        running_attempt(sim, head).0,
        worker,
        "the head dispatches as soon as the overrun releases compute"
    );
    assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::BackfillHeadStarted { overrun, .. } if *overrun == Duration::from_secs(2))));
}

fn assert_speculation_cap(
    sim: &mut Sim,
    worker: WorkerKey,
    head: OperationKey,
    next_blocker: OperationKey,
    next_head: OperationKey,
    short: OperationKey,
) {
    let (_, head_attempt) = running_attempt(sim, head);
    release_compute(sim, worker, head_attempt);
    assert_eq!(running_attempt(sim, next_blocker).0, worker);
    assert_eq!(
        sim.scheduler.queue().headroom(0).expect("new hold").0.key,
        next_head
    );

    let fresh = submit_backfill(sim, "operations/fresh-fill", "ShortBackfill", 100);
    assert_eq!(running_attempt(sim, fresh).0, worker);
    let (_, fresh_attempt) = running_attempt(sim, fresh);
    release_compute(sim, worker, fresh_attempt);
    assert!(
        sim.scheduler
            .attempts()
            .active_for_operation(short)
            .is_none(),
        "a preempted action cannot take another speculative lease after reaching the cap"
    );
}

#[test]
fn easy_backfill_fences_after_an_earlier_upload_timeout() {
    let (mut sim, worker, _, _) = easy_fixture_with_policy(true, 200, Duration::from_secs(3));
    let short = submit_backfill(&mut sim, "operations/upload-stalls", "ShortBackfill", 100);
    let (_, attempt) = running_attempt(&sim, short);
    release_compute(&mut sim, worker, attempt.clone());
    sim.advance_clock(3_000, false);
    sim.action_timer_sweep();
    assert!(sim.effects.iter().any(
        |effect| matches!(effect, Effect::KillWorker { attempt_id, .. } if *attempt_id == attempt)
    ));

    sim.advance_clock(9_000, false);
    sim.action_timer_sweep();
    assert!(sim.scheduler.workers().get(worker).is_some());
    assert!(!sim.effects.iter().any(
        |effect| matches!(effect, Effect::KillWorker { attempt_id, .. } if *attempt_id == attempt)
    ));

    let grace = sim.scheduler.policy().actions.backfill_cleanup_grace();
    sim.advance_clock(
        u64::try_from(grace.as_millis()).expect("finite grace"),
        false,
    );
    sim.action_timer_sweep();
    assert!(sim.scheduler.workers().get(worker).is_none());
}

#[test]
fn higher_tier_admission_does_not_extend_or_inherit_a_backfill_lease() {
    let (mut sim, worker, head, blocker) =
        easy_fixture_with_policy(true, 100, Duration::from_secs(20));
    let short = submit_backfill(&mut sim, "operations/leased", "ShortBackfill", 10);
    let (_, leased) = running_attempt(&sim, short);
    sim.advance_clock(12_000, false);
    sim.action_timer_sweep();
    assert!(sim.effects.iter().any(
        |effect| matches!(effect, Effect::KillWorker { attempt_id, .. } if *attempt_id == leased)
    ));

    let gate = submit_backfill(&mut sim, "operations/ordinary-gate", "UnlearnedGate", 200);
    let (_, gate_attempt) = running_attempt(&sim, gate);
    assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::AssignWorker { operation, backfill: None, .. } if *operation == gate)));
    release_compute(&mut sim, worker, blocker);
    release_compute(&mut sim, worker, leased);
    assert!(
        sim.scheduler
            .attempts()
            .active_for_operation(head)
            .is_none()
    );
    release_compute(&mut sim, worker, gate_attempt);
    assert_eq!(running_attempt(&sim, head).0, worker);
}

#[test]
fn speculative_assignments_preserve_the_background_dispatch_bound() {
    let (mut sim, worker, _, _) = easy_fixture(true);
    let name = "operations/first-gate-fill";
    let request = backfill_request(name, "ShortBackfill", 200, 28);
    let first = sim.execute_request(request).expect("first fill");
    assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::AssignWorker { operation, backfill: Some(gang_scheduler::BackfillKind::Speculative { .. }), .. } if *operation == first)));
    let background = submit_backfill(&mut sim, "operations/credited-bg", "ShortBackfill", 10);
    assert!(
        sim.scheduler
            .attempts()
            .active_for_operation(background)
            .is_none()
    );
    for (priority, count) in [(200, 16), (100, 6)] {
        for index in 0..count {
            submit_backfill(
                &mut sim,
                &format!("operations/credited-{priority}-{index}"),
                "ShortBackfill",
                priority,
            );
        }
    }
    let mut running = VecDeque::from([running_attempt(&sim, first).1]);
    let mut assignments = 0;
    while let Some(attempt) = running.pop_front() {
        release_compute(&mut sim, worker, attempt);
        for effect in &sim.effects {
            let Effect::AssignWorker {
                operation,
                attempt_id,
                backfill,
                ..
            } = effect
            else {
                continue;
            };
            assert!(matches!(
                backfill,
                Some(gang_scheduler::BackfillKind::Speculative { .. })
            ));
            if *operation == background {
                assert!(
                    assignments > 0,
                    "use the weighted quantum before Background"
                );
                return;
            }
            assignments += 1;
            assert!(
                assignments <= 13,
                "Background waited past the weighted bound"
            );
            running.push_back(attempt_id.clone());
        }
    }
    panic!("credited Background never dispatched while backfill was active");
}

/// The reason `instance` is cordoned for replacement, if it is.
fn replacement_reason(sim: &Sim, instance: &InstanceId) -> Option<ReplacementReason> {
    let mut cordons = Vec::new();
    sim.scheduler.cordons().snapshot_into(&mut cordons);
    cordons
        .iter()
        .find(|cordon| *cordon.instance == *instance)
        .and_then(|cordon| cordon.replacing)
}

#[test]
fn easy_backfill_fences_a_connected_worker_that_never_cleans_up() {
    let (mut sim, worker, head, blocker) = easy_fixture(true);
    sim.silence_worker(worker);
    let short = submit_backfill(&mut sim, "operations/never-finishes", "ShortBackfill", 100);
    let (_, overrun) = running_attempt(&sim, short);
    sim.advance_clock(12_000, false);
    release_compute(&mut sim, worker, blocker);
    sim.action_timer_sweep();
    assert!(sim.effects.iter().any(
        |effect| matches!(effect, Effect::KillWorker { attempt_id, .. } if *attempt_id == overrun)
    ));
    let instance = Arc::clone(
        &sim.scheduler
            .workers()
            .get(worker)
            .expect("worker")
            .instance,
    );
    assert_eq!(replacement_reason(&sim, &instance), None);
    let grace = sim.scheduler.policy().actions.backfill_cleanup_grace();
    sim.advance_clock(
        u64::try_from(grace.as_millis()).expect("finite grace") - 1,
        false,
    );
    sim.action_timer_sweep();
    assert!(sim.scheduler.workers().get(worker).is_some());
    sim.advance_clock(1, false);
    sim.action_timer_sweep();
    assert!(
        sim.effects
            .iter()
            .any(|effect| matches!(effect, Effect::CloseWorker { worker: key } if *key == worker))
    );
    assert!(sim.scheduler.workers().get(worker).is_none());
    assert_eq!(
        replacement_reason(&sim, &instance),
        Some(ReplacementReason::BackfillFence),
        "the fenced instance is cordoned for the fence, not for a rollout"
    );
    let replacement = sim
        .register_new_worker(
            0,
            Arc::new(InstanceId::try_new("i-easy-replacement").expect("instance")),
            false,
            false,
            None,
        )
        .expect("replacement");
    assert_eq!(running_attempt(&sim, head).0, replacement);
}
