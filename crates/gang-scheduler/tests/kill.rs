//! The fake worker's kill contract: the same cases `gang-engine` runs against the real worker
//! (`worker.rs`, `kill_*`), so the stand-in cannot drift from what it stands in for.
//!
//! A worker told to kill an attempt it runs reports `Executed` with the reason's termination,
//! then `Completed` failed with the reason's status code (`KillReason::acknowledgement`), within
//! `actions.kill_grace`. It latches the first kill of an attempt, and says nothing for an attempt
//! that already ended or that it never had.

#![cfg(test)]

mod support;

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use gang_scheduler::{
    AttemptUsage, CompletionStatus, Effect, OperationKey, OperationStage, Termination,
    WorkerCompleted, WorkerEvent, WorkerExecuted, WorkerFailureCode, WorkerKey,
};
use gang_spi::{KillReason, KillTermination};
use gang_testkit::kill_contract::{ExecutionStop, KillTarget, Outcome, Report, kill_contract};
use gang_types::{AttemptId, InstanceId};
use support::{
    KILL_ACK_MS, Sim, easy_fixture, headroom_catalog, headroom_policy, headroom_request,
    running_attempt, submit_backfill,
};

/// One worker with `attempt` assigned and, if `accepted`, running.
fn assigned(accepted: bool) -> (Sim, WorkerKey, OperationKey, AttemptId) {
    let mut policy = headroom_policy(7);
    // The worker keeps alive for as long as the deadline scenario waits.
    policy.worker_timeout = Duration::from_hours(1);
    let mut sim = Sim::new(7, headroom_catalog(), policy);
    let worker = sim
        .register_new_worker(
            0,
            Arc::new(InstanceId::try_new("i-kill").expect("instance")),
            false,
            false,
            None,
        )
        .expect("worker");
    let operation = sim
        .execute_request(headroom_request("operations/victim", 10, 8))
        .expect("victim");
    let (_, attempt) = running_attempt(&sim, operation);
    if accepted {
        sim.deliver_worker_event(
            worker,
            WorkerEvent::Accept {
                attempt_id: attempt.clone(),
            },
            "accept",
            true,
        );
    }
    (sim, worker, operation, attempt)
}

/// Provokes a `KillWorker` of `attempt` for `reason`, through the path that issues it.
fn provoke(sim: &mut Sim, reason: KillReason, operation: OperationKey, attempt: &AttemptId) {
    match reason {
        KillReason::Cancelled => sim.cancel_operation(operation),
        KillReason::DeadlineExceeded => {
            let budget = sim.scheduler.policy().attempt_budget;
            sim.advance_clock(u64::try_from(budget.as_millis()).expect("fits"), false);
            sim.action_timer_sweep();
        }
        KillReason::AckTimeout => {
            let ack = sim.scheduler.policy().dispatch_ack_timeout;
            sim.advance_clock(u64::try_from(ack.as_millis()).expect("fits"), false);
            sim.action_timer_sweep();
        }
    }
    assert!(
        sim.effects.iter().any(|effect| matches!(
            effect,
            Effect::KillWorker { attempt_id, reason: issued, .. }
                if attempt_id == attempt && *issued == reason
        )),
        "{reason:?} must issue a kill of the attempt"
    );
}

/// Gives the worker the time to acknowledge.
fn settle(sim: &mut Sim) {
    sim.advance_clock(KILL_ACK_MS, false);
    sim.action_timer_sweep();
}

fn assert_worker_kept(sim: &Sim, worker: WorkerKey, context: &str) {
    assert!(
        sim.scheduler.workers().get(worker).is_some(),
        "{context}: the worker was fenced"
    );
    assert!(
        !sim.effects
            .iter()
            .any(|effect| matches!(effect, Effect::CloseWorker { .. })),
        "{context}: a worker that acknowledges its kill is never closed"
    );
}

#[test]
fn a_killed_running_attempt_ends_and_its_worker_stays() {
    for reason in KillReason::ALL {
        let accepted = reason != KillReason::AckTimeout;
        let (mut sim, worker, operation, attempt) = assigned(accepted);
        provoke(&mut sim, reason, operation, &attempt);
        settle(&mut sim);
        assert!(
            sim.scheduler.attempts().lookup_id(&attempt).is_none(),
            "{reason:?}: the acknowledged attempt must be retired"
        );
        assert_worker_kept(&sim, worker, &format!("{reason:?}"));
        if reason != KillReason::AckTimeout {
            // An ack timeout requeues the operation, which the free worker takes again.
            assert_eq!(
                sim.scheduler
                    .workers()
                    .get(worker)
                    .map(|w| w.inflight_attempts),
                Some(0)
            );
        }
    }
}

#[test]
fn a_kill_of_an_attempt_not_yet_accepted_is_acknowledged_after_its_accept() {
    let (mut sim, worker, operation, attempt) = assigned(false);
    provoke(&mut sim, KillReason::Cancelled, operation, &attempt);
    settle(&mut sim);
    assert!(sim.scheduler.attempts().lookup_id(&attempt).is_none());
    assert_worker_kept(&sim, worker, "offered");
}

#[test]
fn a_kill_racing_the_natural_exit_leaves_the_exit_standing() {
    let (mut sim, worker, operation, attempt) = assigned(true);
    provoke(&mut sim, KillReason::Cancelled, operation, &attempt);
    sim.deliver_worker_event(
        worker,
        WorkerEvent::Executed(WorkerExecuted {
            attempt_id: attempt.clone(),
            usage: AttemptUsage::default(),
            termination: Termination::Exited,
            side_channel_memory_failure: false,
        }),
        "natural exit",
        true,
    );
    settle(&mut sim);
    assert!(
        sim.scheduler.workers().get(worker).is_some(),
        "an attempt that exited first has nothing left to kill"
    );
}

#[test]
fn a_repeated_kill_is_acknowledged_once() {
    let (mut sim, worker, operation, attempt) = assigned(true);
    provoke(&mut sim, KillReason::Cancelled, operation, &attempt);
    sim.receive_kill(worker, attempt.clone(), KillReason::DeadlineExceeded);
    assert_eq!(
        sim.pending_kills
            .iter()
            .filter(|kill| kill.attempt_id == attempt)
            .count(),
        1,
        "the first kill latches"
    );
    settle(&mut sim);
    assert_worker_kept(&sim, worker, "repeated");
}

#[test]
fn a_kill_of_a_lost_workers_attempt_is_dropped() {
    let (mut sim, worker, operation, attempt) = assigned(true);
    provoke(&mut sim, KillReason::Cancelled, operation, &attempt);
    let now = sim.now();
    sim.capture_pre_workers();
    sim.effects.clear();
    sim.scheduler.on_worker_lost(now, worker, &mut sim.effects);
    sim.verify_effects("worker lost", false);
    settle(&mut sim);
    assert!(sim.scheduler.workers().get(worker).is_none());
    assert!(sim.pending_kills.is_empty());
}

#[test]
fn a_lease_overrun_is_killed_without_fencing_its_worker() {
    let (mut sim, worker, head, blocker) = easy_fixture(true);
    let short = submit_backfill(&mut sim, "operations/overruns", "ShortBackfill", 100);
    let (_, overrun) = running_attempt(&sim, short);
    sim.advance_clock(12_000, false);
    support::release_compute(&mut sim, worker, blocker);
    sim.action_timer_sweep();
    assert!(sim.effects.iter().any(
        |effect| matches!(effect, Effect::KillWorker { attempt_id, .. } if *attempt_id == overrun)
    ));
    let grace = sim.scheduler.policy().actions.backfill_cleanup_grace();
    sim.advance_clock(
        u64::try_from(grace.as_millis()).expect("finite grace") + 1,
        false,
    );
    sim.action_timer_sweep();
    assert!(
        sim.scheduler.workers().get(worker).is_some(),
        "a worker that acknowledged the kill within the grace must not be fenced"
    );
    assert!(sim.scheduler.attempts().lookup_id(&overrun).is_none());
    assert_eq!(running_attempt(&sim, head).0, worker);
    assert_eq!(
        sim.scheduler.operations().get(short).map(|op| op.stage),
        Some(OperationStage::Queued)
    );
}

struct FakeKillTarget {
    sim: Sim,
    worker: WorkerKey,
    seq: u64,
}

impl FakeKillTarget {
    fn new() -> Self {
        let mut policy = headroom_policy(7);
        policy.worker_timeout = Duration::from_hours(1);
        policy.attempt_budget = Duration::from_hours(1);
        policy.dispatch_ack_timeout = Duration::from_hours(1);
        let mut sim = Sim::new(7, headroom_catalog(), policy);
        let worker = sim
            .register_new_worker(
                0,
                Arc::new(InstanceId::try_new("i-kill-contract").expect("instance")),
                false,
                false,
                None,
            )
            .expect("worker");
        Self {
            sim,
            worker,
            seq: 0,
        }
    }

    fn offer(&mut self) -> AttemptId {
        self.seq += 1;
        let operation = self
            .sim
            .execute_request(headroom_request(
                &format!("operations/contract-{}", self.seq),
                10,
                1,
            ))
            .expect("admit contract operation");
        let (worker, attempt) = running_attempt(&self.sim, operation);
        assert_eq!(worker, self.worker);
        attempt
    }
}

fn event_to_report(event: WorkerEvent) -> Report {
    match event {
        WorkerEvent::Accept { .. } => Report::Accepted,
        WorkerEvent::Executed(executed) => Report::Executed(match executed.termination {
            Termination::Exited => ExecutionStop::Exited,
            Termination::Cancelled => ExecutionStop::Killed(KillTermination::Cancelled),
            Termination::DeadlineExceeded => {
                ExecutionStop::Killed(KillTermination::DeadlineExceeded)
            }
            Termination::Killed(cause) => {
                panic!("unexpected resource kill in kill contract: {cause:?}")
            }
        }),
        WorkerEvent::Completed(completed) => Report::Completed(match completed.status {
            CompletionStatus::Ok => Outcome::Succeeded,
            CompletionStatus::Failed(failure) => {
                let code = match failure.code {
                    WorkerFailureCode::Retryable(code) | WorkerFailureCode::Permanent(code) => code,
                    WorkerFailureCode::DiskShortage => 8,
                };
                Outcome::Failed(code)
            }
            other => panic!("unexpected completion status in kill contract: {other:?}"),
        }),
        other => panic!("unexpected worker event in kill contract: {other:?}"),
    }
}

impl KillTarget for FakeKillTarget {
    fn start(&mut self) -> impl Future<Output = AttemptId> {
        let attempt = self.offer();
        self.sim.deliver_worker_event(
            self.worker,
            WorkerEvent::Accept {
                attempt_id: attempt.clone(),
            },
            "contract accept",
            true,
        );
        std::future::ready(attempt)
    }

    fn assign(&mut self) -> impl Future<Output = AttemptId> {
        std::future::ready(self.offer())
    }

    fn kill(&mut self, attempt: &AttemptId, reason: KillReason) -> impl Future<Output = ()> {
        self.sim.receive_kill(self.worker, attempt.clone(), reason);
        std::future::ready(())
    }

    fn exit(&mut self, attempt: &AttemptId) -> impl Future<Output = ()> {
        self.sim.report(
            self.worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: attempt.clone(),
                usage: AttemptUsage::default(),
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
            "contract natural exit",
        );
        self.sim.report(
            self.worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id: attempt.clone(),
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            }),
            "contract natural completion",
        );
        std::future::ready(())
    }

    fn stranger(&mut self) -> AttemptId {
        AttemptId::try_new("00000000-0000-4000-8000-00000000ffff").expect("stranger attempt id")
    }

    fn reports(&mut self, attempt: &AttemptId) -> impl Future<Output = Vec<Report>> {
        self.sim.advance_clock(KILL_ACK_MS, false);
        self.sim.action_timer_sweep();
        let mut reports = Vec::new();
        let mut rest = Vec::new();
        for (id, event) in std::mem::take(&mut self.sim.outbox) {
            if &id == attempt {
                reports.push(event_to_report(event));
            } else {
                rest.push((id, event));
            }
        }
        self.sim.outbox = rest;
        std::future::ready(reports)
    }
}

fn poll_ready<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("fake kill contract future must resolve synchronously"),
    }
}

#[test]
fn fake_worker_satisfies_kill_contract() {
    let mut target = FakeKillTarget::new();
    poll_ready(kill_contract(&mut target));
}
