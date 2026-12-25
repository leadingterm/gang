//! Controller actor lifecycle handle and term-spanning [`LearnedSlot`] (`§5.10`, `§6.1`).
//!
//! [`spawn_controller`] binds a [`Scheduler`] to a single Tokio task with 3 priority-biased
//! bounded inboxes and attaches its control sender to [`LearnedSlot`]. When the actor exits,
//! [`Scheduler::into_learned`] is stored back into [`LearnedSlot`] as `Retained` before any
//! receiver drops, guaranteeing post-drain persistence flushes never lose learned state.

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::Poll;
use std::time::Duration;

use gang_clock::{Clock, Tick, Timestamp};
use gang_scheduler::{
    Census, ExecuteError, Learned, OperationKey, RegisterError, Scheduler, WorkerEvent, WorkerKey,
    WorkerRegistration,
};
use gang_spi::{
    ActionsView, ControllerDrain, FleetSupply, LearnedChange, LearnedHistory, ListingLimits,
    Origin, PortError, ReplacementReason, RetirementSupport, SchedulerSnapshot, WorkerAdmission,
};
use gang_types::{Ec2InstanceArn, FleetName, InstanceId, NonZeroDuration, OperationName, WorkerId};
use parking_lot::Mutex;
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::acquisition::Acquisition;
use crate::actor::{
    ActorConfig, ActorInboxes, ClientMsg, CompletionPayload, ControlMsg, ControllerRuntime,
    ExecuteSpec, OperationWatch, RegisteredWorker, WorkerMsg, run_actor,
};

/// Error returned when the controller actor has stopped and can no longer accept commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("controller actor is closed")]
pub struct ControllerClosed;

/// Errors returned by [`ControllerHandle::execute`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ControllerExecuteError {
    /// Controller actor has exited.
    #[error("controller actor is closed")]
    Closed,
    /// Scheduler rejected the execution request.
    #[error(transparent)]
    Execute(#[from] ExecuteError),
}

/// Errors returned when a worker session is registered with the controller.
#[derive(Debug, Error)]
pub enum ControllerRegisterError {
    /// Controller actor has exited.
    #[error("controller actor is closed")]
    Closed,
    /// Scheduler rejected the worker registration.
    #[error(transparent)]
    Register(#[from] RegisterError),
    /// The provisioner or durable lifecycle record cannot admit this worker.
    #[error("worker admission failed: {0}")]
    Admission(#[source] PortError),
}

#[derive(Debug, Error)]
#[error("resuming a draining session requires a bound worker certificate")]
struct WorkerAdmissionProofRequired;

#[derive(Debug)]
enum LearnedSlotState {
    Empty,
    Retained(Box<Learned>),
    Live(mpsc::Sender<ControlMsg>),
}

/// Thread-safe holder for controller learned state across actor terms (`§6.1`).
///
/// Holds `Retained(Learned)` before start and after actor exit, and `Live(control_tx)` while a
/// controller term is serving. The internal [`parking_lot::Mutex`] is never held across `.await`:
/// readers clone `Live(tx)`, release the lock, send their request, and on send/reply failure due
/// to a concurrent actor exit, re-lock and fall back to `Retained(learned)`.
#[derive(Debug, Clone)]
pub struct LearnedSlot {
    state: Arc<Mutex<LearnedSlotState>>,
    byte_limit: Arc<OnceLock<NonZeroUsize>>,
    /// What the actor handed out that no caller has yet returned.
    outstanding: Arc<Mutex<Outstanding>>,
}

/// Changes the actor has forgotten, on their way to a caller, and the request for more.
#[derive(Debug, Default)]
struct Outstanding {
    /// Answers received, oldest first, not yet returned by a call.
    received: Vec<LearnedChange>,
    /// A request the actor has not yet answered.
    request: Option<oneshot::Receiver<Vec<LearnedChange>>>,
}

impl Default for LearnedSlot {
    fn default() -> Self {
        Self::empty()
    }
}

impl LearnedSlot {
    /// Creates an empty [`LearnedSlot`] before controller readiness.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            state: Arc::new(Mutex::new(LearnedSlotState::Empty)),
            byte_limit: Arc::new(OnceLock::new()),
            outstanding: Arc::default(),
        }
    }

    /// Creates a [`LearnedSlot`] holding a retained [`Learned`] bundle and records its byte limit.
    #[must_use]
    pub fn new(learned: Learned) -> Self {
        let byte_limit = Arc::new(OnceLock::new());
        let _ = byte_limit.set(learned.byte_limit());
        Self {
            state: Arc::new(Mutex::new(LearnedSlotState::Retained(Box::new(learned)))),
            byte_limit,
            outstanding: Arc::default(),
        }
    }

    /// Attaches a live actor control sender and ensures `byte_limit` is recorded.
    pub fn attach_live(&self, control_tx: mpsc::Sender<ControlMsg>, byte_limit: NonZeroUsize) {
        let _ = self.byte_limit.set(byte_limit);
        *self.state.lock() = LearnedSlotState::Live(control_tx);
    }

    /// Stores a [`Learned`] bundle as `Retained` (replacing any live sender).
    pub fn retain(&self, learned: Learned) {
        let _ = self.byte_limit.set(learned.byte_limit());
        *self.state.lock() = LearnedSlotState::Retained(Box::new(learned));
    }

    /// Takes a currently `Retained` [`Learned`] bundle so a new controller term can own it.
    #[must_use]
    pub fn take_retained(&self) -> Option<Learned> {
        let mut guard = self.state.lock();
        if matches!(*guard, LearnedSlotState::Retained(_)) {
            match std::mem::replace(&mut *guard, LearnedSlotState::Empty) {
                LearnedSlotState::Retained(learned) => Some(*learned),
                LearnedSlotState::Empty | LearnedSlotState::Live(_) => None,
            }
        } else {
            None
        }
    }

    /// Returns the synchronous maximum encoded byte size of one [`LearnedHistory`] record (`§6.1`).
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if the controller has not yet initialized learned state.
    pub fn learned_history_byte_limit(&self) -> Result<NonZeroUsize, PortError> {
        self.byte_limit
            .get()
            .copied()
            .ok_or_else(|| PortError::unavailable("controller learned history is not initialized"))
    }

    /// Replaces `into` with every learned-history change made up to now since the previous
    /// call or restore, oldest first, handling live-to-retained exit races cleanly without
    /// holding any lock across `.await` (`§6.1`).
    ///
    /// The actor forgets the changes it hands out, so what it answers is kept in the slot until
    /// a call has returned it: a call dropped while it waits leaves its request under way, or
    /// the answer to it received, in the slot. The next call collects those first, then asks
    /// once more, so it returns the answer to the abandoned request and everything noted since.
    /// One caller at a time.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if no learned state is live or retained.
    pub async fn learned_history_changes(
        &self,
        now: Timestamp,
        into: &mut Vec<LearnedChange>,
    ) -> Result<(), PortError> {
        into.clear();
        self.finish_request().await;
        let live_tx = match &*self.state.lock() {
            LearnedSlotState::Live(tx) => Some(tx.clone()),
            LearnedSlotState::Retained(_) => None,
            LearnedSlotState::Empty => {
                return Err(PortError::unavailable(
                    "controller learned state is not initialized",
                ));
            }
        };
        let mut answered = false;
        if let Some(live_tx) = live_tx {
            // Reserve the queue slot first: from here to the send nothing awaits, so the changes
            // the actor hands out always have an owner, this slot or the caller.
            if let Ok(permit) = live_tx.reserve_owned().await {
                let (reply, receiver) = oneshot::channel();
                self.outstanding.lock().request = Some(receiver);
                permit.send(ControlMsg::LearnedChanges { now, reply });
                answered = self.finish_request().await;
            }
        }

        // Nothing awaits from here: what the slot holds moves to the caller in one step. When
        // the actor exited before it answered, the retained state holds the rest.
        let mut state = self.state.lock();
        let mut outstanding = self.outstanding.lock();
        match &mut *state {
            LearnedSlotState::Retained(learned) => {
                into.append(&mut outstanding.received);
                learned.drain_changes(now, into);
                Ok(())
            }
            LearnedSlotState::Live(_) if answered => {
                into.append(&mut outstanding.received);
                Ok(())
            }
            LearnedSlotState::Live(_) | LearnedSlotState::Empty => Err(PortError::unavailable(
                "controller actor exited without retaining learned state",
            )),
        }
    }

    /// Waits for the request under way, if there is one, and keeps what the actor answered in
    /// the slot. Returns whether an answer arrived. The receiver stays in the slot while this
    /// waits, so dropping this future loses nothing.
    async fn finish_request(&self) -> bool {
        std::future::poll_fn(|cx| {
            let mut outstanding = self.outstanding.lock();
            let Some(receiver) = outstanding.request.as_mut() else {
                return Poll::Ready(false);
            };
            match Pin::new(receiver).poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(answer) => {
                    outstanding.request = None;
                    Poll::Ready(answer.is_ok_and(|mut changes| {
                        outstanding.received.append(&mut changes);
                        true
                    }))
                }
            }
        })
        .await
    }

    /// Restores compatible live learned histories, handling live-to-retained exit races cleanly
    /// without holding any lock across `.await` (`§6.1`). Resource records in a format this
    /// controller does not read are discarded and logged.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if no learned state is live or retained, or
    /// [`PortError::Backend`] if the sketch rejects the batch.
    pub async fn restore_learned_history(
        &self,
        now: Timestamp,
        records: &[LearnedHistory],
    ) -> Result<(), PortError> {
        // What the actor handed out for an earlier state is not a change to the restored one.
        *self.outstanding.lock() = Outstanding::default();
        let undecodable = self.restore_counting_undecodable(now, records).await?;
        if undecodable > 0 {
            tracing::warn!(
                undecodable,
                "learned history records in a format this controller does not read were discarded"
            );
        }
        Ok(())
    }

    async fn restore_counting_undecodable(
        &self,
        now: Timestamp,
        records: &[LearnedHistory],
    ) -> Result<usize, PortError> {
        let live_tx = {
            let mut guard = self.state.lock();
            match &mut *guard {
                LearnedSlotState::Live(tx) => tx.clone(),
                LearnedSlotState::Retained(learned) => {
                    return learned.restore(now, records).map_err(PortError::backend);
                }
                LearnedSlotState::Empty => {
                    return Err(PortError::unavailable(
                        "controller learned state is not initialized",
                    ));
                }
            }
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        if live_tx
            .send(ControlMsg::RestoreLearnedHistory {
                now,
                records: records.to_vec(),
                reply: reply_tx,
            })
            .await
            .is_ok()
            && let Ok(result) = reply_rx.await
        {
            return result.map_err(PortError::backend);
        }

        // Actor exited between cloning `live_tx` and receiving the reply: re-lock and restore Retained.
        let mut guard = self.state.lock();
        match &mut *guard {
            LearnedSlotState::Retained(learned) => {
                learned.restore(now, records).map_err(PortError::backend)
            }
            LearnedSlotState::Live(_) | LearnedSlotState::Empty => Err(PortError::unavailable(
                "controller actor exited without retaining learned state",
            )),
        }
    }
}

/// Cheaply cloneable async handle to a running controller actor (`§5.10`, `§6.1`).
///
/// Routes requests to the appropriate priority lane (`control_tx` > `worker_tx` > `client_tx`)
/// and delegates learned-history queries through [`LearnedSlot`].
#[derive(Clone)]
pub struct ControllerHandle {
    control_tx: mpsc::Sender<ControlMsg>,
    worker_tx: mpsc::Sender<WorkerMsg>,
    client_tx: mpsc::Sender<ClientMsg>,
    learned: LearnedSlot,
    clock: Arc<dyn Clock>,
    control_acquire_timeout: Option<NonZeroDuration>,
    worker_admission: Option<Arc<dyn WorkerAdmission>>,
}

impl std::fmt::Debug for ControllerHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ControllerHandle")
            .field("learned", &self.learned)
            .field("control_acquire_timeout", &self.control_acquire_timeout)
            .finish_non_exhaustive()
    }
}

impl ControllerHandle {
    pub(crate) fn set_worker_admission(&mut self, admission: Option<Arc<dyn WorkerAdmission>>) {
        self.worker_admission = admission;
    }

    /// Returns a reference to the shared [`LearnedSlot`].
    #[must_use]
    pub const fn learned_slot(&self) -> &LearnedSlot {
        &self.learned
    }

    async fn reserve_control(&self) -> Result<mpsc::Permit<'_, ControlMsg>, PortError> {
        if let Some(bound) = self.control_acquire_timeout {
            let acquisition = Acquisition::new(self.clock.as_ref(), bound);
            acquisition
                .wait(self.control_tx.reserve())
                .await?
                .map_err(|_| PortError::unavailable(ControllerClosed))
        } else {
            self.control_tx
                .reserve()
                .await
                .map_err(|_| PortError::unavailable(ControllerClosed))
        }
    }

    // ---- Client-plane methods (WP D4: reapi_execution.rs) ----

    /// Admits or deduplicates a client `Execute` request and returns an [`OperationWatch`].
    ///
    /// # Errors
    ///
    /// Returns [`ControllerExecuteError::Closed`] if the actor has stopped, or
    /// [`ControllerExecuteError::Execute`] if admission was refused or handoff is active.
    pub async fn execute(
        &self,
        spec: ExecuteSpec,
    ) -> Result<OperationWatch, ControllerExecuteError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.client_tx
            .send(ClientMsg::Execute {
                spec: Box::new(spec),
                reply: reply_tx,
            })
            .await
            .map_err(|_| ControllerExecuteError::Closed)?;
        reply_rx
            .await
            .map_err(|_| ControllerExecuteError::Closed)?
            .map_err(ControllerExecuteError::Execute)
    }

    /// Attaches a watcher to an existing operation by canonical name. A watcher with an `origin`
    /// counts as a waiter of its build until it detaches.
    ///
    /// # Errors
    ///
    /// Returns [`ControllerClosed`] if the actor has stopped.
    pub async fn watch(
        &self,
        operation: OperationName,
        origin: Option<Origin>,
    ) -> Result<Option<OperationWatch>, ControllerClosed> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.client_tx
            .send(ClientMsg::Watch {
                operation,
                origin,
                reply: reply_tx,
            })
            .await
            .map_err(|_| ControllerClosed)?;
        reply_rx.await.map_err(|_| ControllerClosed)
    }

    /// Cancels `operation` immediately.
    ///
    /// # Errors
    ///
    /// Returns [`ControllerClosed`] if the actor has stopped.
    pub async fn cancel(&self, operation: OperationKey) -> Result<(), ControllerClosed> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.client_tx
            .send(ClientMsg::Cancel {
                operation,
                reply: reply_tx,
            })
            .await
            .map_err(|_| ControllerClosed)?;
        reply_rx.await.map_err(|_| ControllerClosed)
    }

    // ---- Worker-plane methods (WP D5: worker_service.rs) ----

    /// Registers a newly connected worker generation and binds its bounded outbound channel.
    ///
    /// # Errors
    ///
    /// Returns [`ControllerRegisterError::Closed`] if the actor has stopped, or
    /// [`ControllerRegisterError::Register`] on unknown fleet, invalid ID, or active handoff.
    #[cfg(test)]
    pub async fn register_worker(
        &self,
        registration: WorkerRegistration,
    ) -> Result<RegisteredWorker, ControllerRegisterError> {
        self.register_session(
            registration,
            RetirementSupport::Negotiated,
            None,
            None,
            None,
        )
        .await
    }

    pub(crate) async fn register_session(
        &self,
        registration: WorkerRegistration,
        retirement: RetirementSupport,
        admission: Option<gang_reapi::leadingterm::gang::worker::v1::AdmissionState>,
        instance_proof: Option<(Ec2InstanceArn, Timestamp)>,
        role_only_expires: Option<Timestamp>,
    ) -> Result<RegisteredWorker, ControllerRegisterError> {
        if self.worker_admission.is_some()
            && admission.as_ref().is_some_and(|state| {
                state.retiring
                    || state.evacuating()
                        != gang_reapi::leadingterm::gang::worker::v1::EvacuationReason::Unspecified
            })
            && instance_proof.is_none()
        {
            return Err(ControllerRegisterError::Admission(PortError::unavailable(
                WorkerAdmissionProofRequired,
            )));
        }
        let session_version = match &self.worker_admission {
            Some(gate) => Some(
                gate.admit(
                    &registration.fleet,
                    &registration.instance,
                    instance_proof.as_ref().map(|(instance, _)| instance),
                    retirement,
                )
                .await
                .map_err(ControllerRegisterError::Admission)?,
            ),
            None => None,
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        self.worker_tx
            .send(WorkerMsg::Register {
                registration: Box::new(registration),
                admission,
                instance_proof,
                role_only_expires,
                session_version,
                reply: reply_tx,
            })
            .await
            .map_err(|_| ControllerRegisterError::Closed)?;
        reply_rx
            .await
            .map_err(|_| ControllerRegisterError::Closed)?
            .map_err(ControllerRegisterError::Register)
    }

    pub(crate) async fn worker_retired(
        &self,
        worker: WorkerKey,
        acknowledgment: gang_reapi::leadingterm::gang::worker::v1::Retirement,
    ) -> Result<(), ControllerClosed> {
        self.worker_tx
            .send(WorkerMsg::Retired {
                worker,
                acknowledgment,
            })
            .await
            .map_err(|_| ControllerClosed)
    }

    pub(crate) async fn report_worker_admission(
        &self,
        worker: WorkerKey,
        evacuation: Option<gang_spi::WorkerEvacuation>,
        admission: Option<gang_reapi::leadingterm::gang::worker::v1::AdmissionState>,
    ) -> Result<(), ControllerClosed> {
        self.worker_tx
            .send(WorkerMsg::Admission {
                worker,
                evacuation,
                admission,
            })
            .await
            .map_err(|_| ControllerClosed)
    }

    pub(crate) async fn retire_worker(
        &self,
        worker: &gang_types::WorkerId,
        incarnation: Timestamp,
    ) -> Result<Option<gang_spi::WorkerRetirementApproval>, PortError> {
        let permit = self.reserve_control().await?;
        let (reply, result) = oneshot::channel();
        permit.send(ControlMsg::RetireWorker {
            worker: worker.clone(),
            incarnation,
            reply,
        });
        result
            .await
            .map_err(|_| PortError::unavailable(ControllerClosed))
    }

    /// Delivers one inbound worker protocol event (`Accept`, `Decline`, `Executed`, `Completed`,
    /// `KeepAlive`, or `GoingAway`).
    ///
    /// # Errors
    ///
    /// Returns [`ControllerClosed`] if the actor has stopped.
    pub async fn worker_event(
        &self,
        worker: WorkerKey,
        event: WorkerEvent,
    ) -> Result<(), ControllerClosed> {
        self.worker_tx
            .send(WorkerMsg::Event {
                worker,
                event,
                completion: None,
            })
            .await
            .map_err(|_| ControllerClosed)
    }

    /// Delivers one inbound worker protocol event alongside a shell-side [`CompletionPayload`].
    ///
    /// # Errors
    ///
    /// Returns [`ControllerClosed`] if the actor has stopped.
    pub async fn worker_event_with_completion(
        &self,
        worker: WorkerKey,
        event: WorkerEvent,
        completion: CompletionPayload,
    ) -> Result<(), ControllerClosed> {
        self.worker_tx
            .send(WorkerMsg::Event {
                worker,
                event,
                completion: Some(Box::new(completion)),
            })
            .await
            .map_err(|_| ControllerClosed)
    }

    /// Reports that `worker` disconnected.
    ///
    /// # Errors
    ///
    /// Returns [`ControllerClosed`] if the actor has stopped.
    pub async fn worker_lost(&self, worker: WorkerKey) -> Result<(), ControllerClosed> {
        self.worker_tx
            .send(WorkerMsg::Lost { worker })
            .await
            .map_err(|_| ControllerClosed)
    }

    /// Looks up live or retained attribution on the execution client lane.
    ///
    /// # Errors
    /// Returns [`PortError::Unavailable`] if the controller cannot answer.
    pub async fn operation_attribution(
        &self,
        id: gang_types::OperationId,
    ) -> Result<Option<gang_spi::OperationAttribution>, PortError> {
        let (reply, response) = oneshot::channel();
        self.client_tx
            .send(ClientMsg::OperationAttribution { id, reply })
            .await
            .map_err(|_| PortError::unavailable(ControllerClosed))?;
        response
            .await
            .map_err(|_| PortError::unavailable(ControllerClosed))
    }

    // ---- Control-plane methods (WP D6: engine.rs / SchedulerPort) ----

    /// Projects current scheduler state into `into`, reusing its buffers.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if the actor has stopped or enqueueing times out.
    pub async fn snapshot(&self, into: &mut SchedulerSnapshot) -> Result<(), PortError> {
        let permit = self.reserve_control().await?;
        let buffer = std::mem::take(into);
        let (reply_tx, reply_rx) = oneshot::channel();
        permit.send(ControlMsg::Snapshot {
            into: buffer,
            reply: reply_tx,
        });
        *into = reply_rx
            .await
            .map_err(|_| PortError::unavailable(ControllerClosed))?;
        Ok(())
    }

    /// Projects running and queued actions bounded by `limits` into `into`, reusing its buffers.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if the actor has stopped or enqueueing times out.
    pub async fn actions(
        &self,
        limits: ListingLimits,
        into: &mut ActionsView,
    ) -> Result<(), PortError> {
        let permit = self.reserve_control().await?;
        let buffer = std::mem::take(into);
        let (reply_tx, reply_rx) = oneshot::channel();
        permit.send(ControlMsg::Actions {
            limits,
            into: buffer,
            reply: reply_tx,
        });
        *into = reply_rx
            .await
            .map_err(|_| PortError::unavailable(ControllerClosed))?;
        Ok(())
    }

    /// Sets or clears persistent physical drain intent for `(fleet, instance)`.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if the actor has stopped or enqueueing times out, or
    /// [`PortError::Backend`] if `fleet` is unknown. Returns [`PortError::Rejected`] if
    /// retirement prevents the worker from resuming assignments.
    pub async fn set_draining(
        &self,
        fleet: &FleetName,
        instance: &InstanceId,
        draining: bool,
    ) -> Result<(), PortError> {
        let permit = self.reserve_control().await?;
        let (reply_tx, reply_rx) = oneshot::channel();
        permit.send(ControlMsg::SetDraining {
            fleet: fleet.clone(),
            instance: instance.clone(),
            draining,
            reply: reply_tx,
        });
        reply_rx
            .await
            .map_err(|_| PortError::unavailable(ControllerClosed))?
    }

    /// Installs permanent physical replacement intent.
    ///
    /// # Errors
    /// Returns a port error if the controller cannot apply the intent.
    pub async fn replace_instance(
        &self,
        fleet: &FleetName,
        instance: &InstanceId,
        standby: Option<&WorkerId>,
        reason: ReplacementReason,
    ) -> Result<(), PortError> {
        let permit = self.reserve_control().await?;
        let (reply, result) = oneshot::channel();
        permit.send(ControlMsg::ReplaceInstance {
            fleet: fleet.clone(),
            instance: instance.clone(),
            standby: standby.cloned(),
            reason,
            reply,
        });
        result
            .await
            .map_err(|_| PortError::unavailable(ControllerClosed))?
            .map_err(PortError::backend)
    }

    /// Retains physical cordons present in `census`, pruning entries absent longer than `grace`.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if the actor has stopped or enqueueing times out.
    pub async fn retain_drains(
        &self,
        now: Tick,
        grace: Duration,
        census: Census,
    ) -> Result<(), PortError> {
        let permit = self.reserve_control().await?;
        let (reply_tx, reply_rx) = oneshot::channel();
        permit.send(ControlMsg::RetainDrains {
            now,
            grace,
            census,
            reply: reply_tx,
        });
        reply_rx
            .await
            .map_err(|_| PortError::unavailable(ControllerClosed))
    }

    /// Builds a compact [`Census`] from borrowed provider supply snapshots and calls
    /// [`Self::retain_drains`].
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if the actor has stopped or enqueueing times out.
    pub async fn retain_drains_from_supply(
        &self,
        now: Tick,
        grace: Duration,
        live: &[(&FleetName, &FleetSupply)],
    ) -> Result<(), PortError> {
        let census = Census::from_supply(live);
        self.retain_drains(now, grace, census).await
    }

    /// Begins or refreshes cooperative leadership handoff, filling `into`.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if the actor has stopped or enqueueing times out, or
    /// [`PortError::Backend`] if drain computation fails.
    pub async fn hand_off(
        &self,
        public_complete: bool,
        into: &mut ControllerDrain,
    ) -> Result<(), PortError> {
        let permit = self.reserve_control().await?;
        let buffer = std::mem::take(into);
        let (reply_tx, reply_rx) = oneshot::channel();
        permit.send(ControlMsg::HandOff {
            public_complete,
            into: buffer,
            reply: reply_tx,
        });
        *into = reply_rx
            .await
            .map_err(|_| PortError::unavailable(ControllerClosed))?
            .map_err(PortError::backend)?;
        Ok(())
    }

    /// Refreshes drain progress into `into` without activating handoff if inactive.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if the actor has stopped or enqueueing times out, or
    /// [`PortError::Backend`] if drain computation fails.
    pub async fn refresh_drain(
        &self,
        public_complete: bool,
        into: &mut ControllerDrain,
    ) -> Result<(), PortError> {
        let permit = self.reserve_control().await?;
        let buffer = std::mem::take(into);
        let (reply_tx, reply_rx) = oneshot::channel();
        permit.send(ControlMsg::RefreshDrain {
            public_complete,
            into: buffer,
            reply: reply_tx,
        });
        *into = reply_rx
            .await
            .map_err(|_| PortError::unavailable(ControllerClosed))?
            .map_err(PortError::backend)?;
        Ok(())
    }

    /// Returns the synchronous maximum encoded byte size of one [`LearnedHistory`] record.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if learned state has not been initialized.
    pub fn learned_history_byte_limit(&self) -> Result<NonZeroUsize, PortError> {
        self.learned.learned_history_byte_limit()
    }

    /// Drains the learned-history changes via [`LearnedSlot`] (with post-exit fallback).
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if no learned state is live or retained.
    pub async fn learned_history_changes(
        &self,
        now: Timestamp,
        into: &mut Vec<LearnedChange>,
    ) -> Result<(), PortError> {
        self.learned.learned_history_changes(now, into).await
    }

    /// Restores compatible live learned histories via [`LearnedSlot`] (with post-exit fallback).
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if no learned state is live or retained, or
    /// [`PortError::Backend`] if restoration fails.
    pub async fn restore_learned_history(
        &self,
        now: Timestamp,
        records: &[LearnedHistory],
    ) -> Result<(), PortError> {
        self.learned.restore_learned_history(now, records).await
    }

    /// Cooperatively stops the actor, ensuring [`Scheduler::into_learned`] is stored in
    /// [`LearnedSlot`] before returning.
    ///
    /// # Errors
    ///
    /// Returns [`ControllerClosed`] if the actor has already exited.
    pub async fn shutdown(&self) -> Result<(), ControllerClosed> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.control_tx
            .send(ControlMsg::Shutdown { reply: reply_tx })
            .await
            .map_err(|_| ControllerClosed)?;
        reply_rx.await.map_err(|_| ControllerClosed)
    }

    /// Exposes the raw `control_tx` channel for white-box bias tests.
    #[cfg(test)]
    pub(crate) fn control_sender(&self) -> mpsc::Sender<ControlMsg> {
        self.control_tx.clone()
    }

    /// Exposes the raw `worker_tx` channel for white-box bias tests.
    #[cfg(test)]
    pub(crate) fn worker_sender(&self) -> mpsc::Sender<WorkerMsg> {
        self.worker_tx.clone()
    }

    /// Exposes the raw `client_tx` channel for white-box bias tests.
    #[cfg(test)]
    pub(crate) fn client_sender(&self) -> mpsc::Sender<ClientMsg> {
        self.client_tx.clone()
    }
}

/// Spawns the single-owner controller actor on the current Tokio runtime (`§5.10`, `§6.1`).
///
/// Attaches the actor's `control_tx` and [`Scheduler::learned_history_byte_limit`] into
/// `learned_slot` before returning. Call [`ControllerHandle::shutdown`] to terminate the actor
/// cooperatively and retain its [`Learned`] bundle in `learned_slot`.
#[must_use]
pub fn spawn_controller<C>(
    scheduler: Scheduler,
    clock: C,
    config: ActorConfig,
    learned_slot: LearnedSlot,
    runtime: ControllerRuntime,
) -> (ControllerHandle, JoinHandle<()>)
where
    C: Clock + Send + Sync + 'static,
{
    let depth = config.scheduler_queue_depth.get();
    let (control_tx, control_rx) = mpsc::channel(depth);
    let (worker_tx, worker_rx) = mpsc::channel(depth);
    let (client_tx, client_rx) = mpsc::channel(depth);

    let byte_limit = scheduler.learned_history_byte_limit();
    learned_slot.attach_live(control_tx.clone(), byte_limit);

    let clock = Arc::new(clock);
    let clock_for_handle = Arc::clone(&clock);
    let dyn_clock: Arc<dyn Clock> = clock_for_handle;
    let control_acquire_timeout = runtime.control_acquire_timeout;

    let handle = ControllerHandle {
        control_tx,
        worker_tx,
        client_tx: client_tx.clone(),
        learned: learned_slot.clone(),
        clock: dyn_clock,
        control_acquire_timeout,
        worker_admission: None,
    };

    let inboxes = ActorInboxes {
        control_rx,
        worker_rx,
        client_rx,
        client_tx,
    };

    let task = tokio::spawn(run_actor(
        scheduler,
        clock,
        config,
        learned_slot,
        runtime,
        inboxes,
    ));

    (handle, task)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::num::{NonZeroU32, NonZeroUsize};
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes as RawBytes;
    use gang_clock::{TestClock, Timestamp};
    use gang_config::{ActionsConfig, MetricsConfig, WholeKib};
    use gang_reapi::build::bazel::remote::execution::v2::ActionResult;
    use gang_reapi::leadingterm::gang::worker::v1 as proto;
    use gang_scheduler::{
        AdmissionRequest, AttemptUsage, CompletionStatus, Learned, OperationUpdate, Scheduler,
        SchedulerPolicy, TerminalFailure, Termination, WorkerCompleted, WorkerEvent,
        WorkerExecuted, WorkerRegistration,
    };
    use gang_spi::{Observation, ObservationSink, Origin, SchedulerSnapshot};
    use gang_types::{
        ActionResources, AttemptId, BuildId, BuildKey, Bytes, CpuWeight, Digest, FleetActionPolicy,
        FleetCatalog, FleetName, FleetProperties, Identity, InstanceId, InvocationId, Isa,
        Mnemonic, Principal, ProviderName, Resources, SourceId, TargetLabel, property,
    };
    use tokio::sync::oneshot;

    use super::*;
    use crate::actor::{
        ActorConfig, ClientMsg, CompletionPayload, ControlMsg, ControllerRuntime, ExecuteSpec,
        InlineActionPayload, WorkerMsg, WorkerOutbound, select_inline_payload,
    };

    fn fleet_props(name: &str, mem_gib: u64) -> FleetProperties {
        FleetProperties::new(
            &FleetName::try_new(name).expect("fleet"),
            Isa::X86_64,
            &"bwrap",
            &"host:test".parse().expect("env"),
            Resources {
                vcpus: 8,
                memory: Bytes::gib(mem_gib),
                disk: Bytes::gib(100),
            },
            &FleetActionPolicy::default(),
            std::iter::empty(),
        )
    }

    fn single_fleet_catalog() -> FleetCatalog {
        FleetCatalog::try_new(vec![fleet_props("small", 8)]).expect("catalog")
    }

    fn test_policy() -> SchedulerPolicy {
        let mut actions = ActionsConfig::default();
        actions.cold_start.cpu_millicores = NonZeroU32::new(2_000).expect("2000");
        actions.cold_start.memory = WholeKib::from_units(2 * 1024 * 1024);
        actions.cold_start.disk = WholeKib::from_units(4 * 1024 * 1024);
        SchedulerPolicy {
            actions,
            expected_gang_version: "0.3.9".to_owned(),
            dispatch_ack_timeout: Duration::from_secs(5),
            worker_timeout: Duration::from_secs(10),
            client_action_timeout: Duration::from_secs(15),
            attempt_budget: Duration::from_secs(30),
            ..SchedulerPolicy::default()
        }
    }

    fn make_scheduler(policy: SchedulerPolicy) -> Scheduler {
        let catalog = single_fleet_catalog();
        let learned =
            Learned::new(&policy.actions, &policy.scaling, catalog.len()).expect("learned");
        Scheduler::new(policy, &catalog, learned).expect("scheduler")
    }

    fn worker_reg(instance: &str, seed: u8) -> WorkerRegistration {
        WorkerRegistration {
            effective_max_inflight: None,
            instance: Arc::new(InstanceId::try_new(instance).expect("instance")),
            instance_type: None,
            fleet: FleetName::try_new("small").expect("fleet"),
            gang_version: "0.3.9".to_owned(),
            properties: BTreeMap::new(),
            capacity: ActionResources {
                cpu_millicores: 16_000,
                memory: Bytes::gib(8),
                disk: Bytes::gib(100),
            },
            ceilings: ActionResources {
                cpu_millicores: 8_000,
                memory: Bytes::gib(8),
                disk: Bytes::gib(100),
            },
            max_inflight: None,
            single_use: false,
            environment: Some("host:test".parse().expect("env")),
            uuid_bytes: [seed; 16],
        }
    }

    fn exec_req(name: &str, digest_seed: &[u8], priority: i32) -> AdmissionRequest {
        AdmissionRequest {
            name: crate::actor::test_operation_name(name),
            action_digest: Digest::from_bytes(digest_seed),
            command_digest: format!("cmd-{name}"),
            platform_properties: [
                (property::ISA.to_owned(), "x86-64".to_owned()),
                (
                    property::ACTION_ENVIRONMENT.to_owned(),
                    "host:test".to_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            skip_cache_lookup: false,
            do_not_cache: false,
            source: SourceId::from_identity_str("github-actions:alice"),
            build: Some("12rsfjsg79g6h7f3".parse::<BuildId>().expect("build")),
            target: Some(TargetLabel::try_new("//app:bin").expect("target")),
            mnemonic: Some(Mnemonic::try_new("Rustc").expect("mnemonic")),
            priority,
            initial_watchers: 1,
        }
    }

    fn test_identity() -> Arc<Identity> {
        Arc::new(Identity::new(
            ProviderName::try_new("github-actions").expect("provider"),
            Principal::try_new("alice").expect("principal"),
        ))
    }

    fn test_origin(identity: Arc<Identity>) -> Origin {
        Origin {
            build: BuildKey {
                principal: identity,
                invocation: InvocationId::try_new("inv-1").expect("inv"),
            },
            correlated: None,
            tool: None,
            target: Some(TargetLabel::try_new("//app:bin").expect("target")),
            mnemonic: Some(Mnemonic::try_new("Rustc").expect("mnemonic")),
        }
    }

    #[test]
    fn assign_inline_payload_is_all_or_nothing_at_limit() {
        let pair = InlineActionPayload {
            action: RawBytes::from_static(b"1234"),
            command: RawBytes::from_static(b"5678"),
        };
        let (a, c) = select_inline_payload(Some(&pair), Bytes::new(8));
        assert_eq!(a.as_deref(), Some(&b"1234"[..]));
        assert_eq!(c.as_deref(), Some(&b"5678"[..]));

        let (a, c) = select_inline_payload(Some(&pair), Bytes::new(7));
        assert!(a.is_none());
        assert!(c.is_none());

        let (a, c) = select_inline_payload(None, Bytes::new(64));
        assert!(a.is_none());
        assert!(c.is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn operation_attribution_does_not_wait_on_the_control_inbox() {
        let (control_tx, _control_rx) = mpsc::channel(1);
        let (worker_tx, _worker_rx) = mpsc::channel(1);
        let (client_tx, mut client_rx) = mpsc::channel(1);
        let (reply, _response) = oneshot::channel();
        control_tx
            .try_send(ControlMsg::Shutdown { reply })
            .expect("fill control inbox");
        let handle = ControllerHandle {
            control_tx,
            worker_tx,
            client_tx,
            learned: LearnedSlot::empty(),
            clock: Arc::new(TestClock::new(Timestamp::UNIX_EPOCH)),
            control_acquire_timeout: None,
            worker_admission: None,
        };
        let requested = gang_types::OperationId::from_random_bytes([1; 16]);
        let response = handle.operation_attribution(requested);
        tokio::pin!(response);
        assert!(futures::poll!(&mut response).is_pending());
        let ClientMsg::OperationAttribution { id, reply } =
            client_rx.try_recv().expect("lookup on client lane")
        else {
            panic!("expected attribution request");
        };
        assert_eq!(id, requested);
        reply.send(None).expect("send absent attribution");
        assert!(response.await.expect("lookup response").is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn three_lane_bias_prioritizes_control_and_worker_over_flooded_client_inbox() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let config = ActorConfig {
            scheduler_queue_depth: NonZeroUsize::new(64).expect("64"),
            scheduler_batch: NonZeroUsize::new(2).expect("2"),
            worker_outbound_depth: NonZeroUsize::new(32).expect("32"),
            assign_inline_max: Bytes::kib(64),
        };
        let (handle, task) = spawn_controller(
            make_scheduler(test_policy()),
            Arc::clone(&clock),
            config,
            LearnedSlot::empty(),
            crate::actor::test_runtime(),
        );

        // Register a worker and dispatch one initial action so we have a live attempt to Accept.
        let mut worker = handle
            .register_worker(worker_reg("i-bias", 1))
            .await
            .expect("register");
        let mut watch = handle
            .execute(ExecuteSpec::new(exec_req(
                "operations/first",
                b"first",
                100,
            )))
            .await
            .expect("execute first");
        let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
            panic!("expected initial Assign");
        };
        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt id");

        // Flood client_rx to full capacity (64 messages) BEFORE yielding to the single-threaded
        // actor task, then enqueue a worker Accept and a control Snapshot while client_rx is full.
        let client_tx = handle.client_sender();
        let worker_tx = handle.worker_sender();
        let control_tx = handle.control_sender();

        let mut client_replies = Vec::with_capacity(64);
        for i in 0..64_u32 {
            let (reply_tx, reply_rx) = oneshot::channel();
            let mut req = exec_req(&format!("operations/flood-{i}"), &i.to_le_bytes(), 100);
            req.skip_cache_lookup = true;
            client_tx
                .try_send(ClientMsg::Execute {
                    spec: Box::new(ExecuteSpec::new(req)),
                    reply: reply_tx,
                })
                .expect("fill client_rx to capacity");
            client_replies.push(reply_rx);
        }
        // Prove client_rx is genuinely full.
        assert_eq!(client_tx.capacity(), 0);

        // Enqueue worker Accept and control Snapshot while client_rx is saturated.
        worker_tx
            .try_send(WorkerMsg::Event {
                worker: worker.key,
                event: WorkerEvent::Accept { attempt_id },
                completion: None,
            })
            .expect("enqueue worker accept");
        let (snap_tx, snap_rx) = oneshot::channel();
        control_tx
            .try_send(ControlMsg::Snapshot {
                into: SchedulerSnapshot::default(),
                reply: snap_tx,
            })
            .expect("enqueue snapshot");

        // Control snapshot MUST run BEFORE any of the 64 flooded client_rx Execute messages!
        let snap = snap_rx.await.expect("snapshot reply");
        assert_eq!(
            snap.queued.len(),
            0,
            "control_rx must preempt all 64 flooded client_rx messages"
        );
        assert_eq!(snap.executing.len(), 1);

        // Worker Accept MUST also run ahead of the client flood (delivering Executing update).
        let state = watch.changed().await.expect("executing update");
        assert!(matches!(state.update, OperationUpdate::Executing { .. }));

        // Confirm flooded client messages are eventually drained too.
        for reply in client_replies {
            let _ = reply.await.expect("flood reply").expect("admitted");
        }

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn full_worker_outbound_channel_evicts_stalled_worker_and_requeues_attempt() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let config = ActorConfig {
            worker_outbound_depth: NonZeroUsize::new(1).expect("1"),
            ..ActorConfig::default()
        };
        let (handle, task) = spawn_controller(
            make_scheduler(test_policy()),
            Arc::clone(&clock),
            config,
            LearnedSlot::empty(),
            crate::actor::test_runtime(),
        );

        let mut stalled = handle
            .register_worker(worker_reg("i-stalled", 1))
            .await
            .expect("register stalled");

        // First Execute fills stalled worker's depth-1 outbound channel (we intentionally do NOT
        // read from `stalled.outbound`).
        let watch1 = handle
            .execute(ExecuteSpec::new(exec_req("operations/op1", b"op1", 100)))
            .await
            .expect("op1");
        // Second Execute tries to Assign onto `stalled`, hits `TrySendError::Full`, MUST NOT block
        // the actor, evicts `stalled` via `on_worker_lost`, and requeues both attempts!
        let watch2 = handle
            .execute(ExecuteSpec::new(exec_req("operations/op2", b"op2", 100)))
            .await
            .expect("op2");

        // Snapshot proves the actor remained responsive, evicted `stalled`, and requeued both ops.
        let mut snap = SchedulerSnapshot::default();
        handle.snapshot(&mut snap).await.expect("snapshot");
        assert!(snap.workers.is_empty(), "stalled worker must be evicted");
        assert_eq!(snap.queued.len(), 2, "both operations must be requeued");

        // Stalled worker's channel had 1 buffered Assign followed by EOF (sender dropped on eviction).
        assert!(matches!(
            stalled.outbound.recv().await,
            Some(WorkerOutbound::Assign(_))
        ));
        assert!(
            stalled.outbound.recv().await.is_none(),
            "evicted worker outbound channel must close"
        );

        // Register a healthy worker with max_inflight = 1 (matching depth 1) -> requeued attempt 1
        // dispatches immediately while attempt 2 stays queued.
        let mut healthy_reg = worker_reg("i-healthy", 2);
        healthy_reg.max_inflight = Some(NonZeroU32::new(1).expect("1"));
        let mut healthy = handle
            .register_worker(healthy_reg)
            .await
            .expect("register healthy");
        let a1 = healthy.outbound.recv().await.expect("requeued assign 1");
        assert!(matches!(a1, WorkerOutbound::Assign(_)));
        handle
            .snapshot(&mut snap)
            .await
            .expect("snapshot after healthy");
        assert_eq!(snap.workers.len(), 1);
        assert_eq!(snap.executing.len(), 1);
        assert_eq!(snap.queued.len(), 1);

        // Both watchers still observe Queued (no spurious failure).
        assert_eq!(watch1.current().update, OperationUpdate::Queued);
        assert_eq!(watch2.current().update, OperationUpdate::Queued);
        let _ = (watch1.close().await, watch2.close().await);

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    async fn complete_attempt_ok(
        handle: &ControllerHandle,
        clock: &TestClock,
        worker: WorkerKey,
        attempt_id: AttemptId,
        watch: &mut OperationWatch,
        exec_secs: u64,
        completion: Option<CompletionPayload>,
    ) -> crate::actor::OperationWatchState {
        let exec_start = clock.wall();
        handle
            .worker_event(
                worker,
                WorkerEvent::Accept {
                    attempt_id: attempt_id.clone(),
                },
            )
            .await
            .expect("accept");
        let executing = watch.changed().await.expect("executing update");
        assert!(matches!(
            executing.update,
            OperationUpdate::Executing {
                attempt_id: ref id,
                worker: w,
            } if id == &attempt_id && w == worker
        ));

        clock.advance(Duration::from_secs(exec_secs));
        let exec_end = clock.wall();
        handle
            .worker_event(
                worker,
                WorkerEvent::Executed(WorkerExecuted {
                    attempt_id: attempt_id.clone(),
                    usage: AttemptUsage {
                        cpu_pressure: None,
                        io_pressure: None,
                        cpu_starved: false,
                        peak_memory: Some(Bytes::mib(256)),
                        peak_disk: Some(Bytes::mib(32)),
                        cpu_time: Some(Duration::from_secs(exec_secs)),
                        wall_time: Duration::from_secs(exec_secs),
                        oom_kills: 0,
                    },
                    termination: Termination::Exited,
                    side_channel_memory_failure: false,
                }),
            )
            .await
            .expect("executed");
        clock.advance(Duration::from_secs(1));
        let event = WorkerEvent::Completed(WorkerCompleted {
            attempt_id,
            status: CompletionStatus::Ok,
            execution_timestamps: Some((exec_start, exec_end)),
        });
        match completion {
            Some(payload) => handle
                .worker_event_with_completion(worker, event, payload)
                .await
                .expect("completed"),
            None => handle.worker_event(worker, event).await.expect("completed"),
        }
        watch.changed().await.expect("completed update")
    }

    /// A bursty attempt's usage as the worker measures it and sends it sizes the next attempt of
    /// its key from its lifetime average plus headroom, not its peak. A 1,010 s run at 2 cores
    /// with 100 s at 12 cores (~10% burst) averages 2,990 m (reserving ~3,588 m), whereas v0.4.11's
    /// p95 trailing-window quantile would land inside the burst and reserve up to 8,000 m.
    #[tokio::test(flavor = "current_thread")]
    async fn a_bursty_attempt_sizes_the_next_one_from_its_baseline() {
        capture_operation_logs();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(5_000)));
        let (handle, task) = spawn_controller(
            make_scheduler(test_policy()),
            Arc::clone(&clock),
            ActorConfig::default(),
            LearnedSlot::empty(),
            crate::actor::test_runtime(),
        );
        let mut worker = handle
            .register_worker(worker_reg("i-bursty", 3))
            .await
            .expect("register");

        // 1,010 s at 2 cores with a 12-core burst for 100 s: 3,020 CPU-seconds over 1,010 s.
        let cpu = Duration::from_secs(910 * 2 + 100 * 12);
        let measured = AttemptUsage {
            cpu_pressure: None,
            io_pressure: None,
            cpu_starved: false,
            peak_memory: Some(Bytes::mib(256)),
            peak_disk: Some(Bytes::mib(32)),
            cpu_time: Some(cpu),
            wall_time: Duration::from_secs(1_010),
            oom_kills: 0,
        };

        let mut watch = handle
            .execute(ExecuteSpec::new(exec_req(
                "operations/burst-1",
                b"burst-1",
                100,
            )))
            .await
            .expect("execute");
        let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
            panic!("expected Assign");
        };
        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt id");
        handle
            .worker_event(
                worker.key,
                WorkerEvent::Accept {
                    attempt_id: attempt_id.clone(),
                },
            )
            .await
            .expect("accept");
        watch.changed().await.expect("executing");
        let executed = WorkerExecuted {
            attempt_id: attempt_id.clone(),
            usage: measured,
            termination: Termination::Exited,
            side_channel_memory_failure: false,
        };
        handle
            .worker_event(worker.key, WorkerEvent::Executed(executed))
            .await
            .expect("executed");
        handle
            .worker_event(
                worker.key,
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id: attempt_id.clone(),
                    status: CompletionStatus::Ok,
                    execution_timestamps: None,
                }),
            )
            .await
            .expect("completed");

        let _next = handle
            .execute(ExecuteSpec::new(exec_req(
                "operations/burst-2",
                b"burst-2",
                100,
            )))
            .await
            .expect("execute sibling");
        let Some(WorkerOutbound::Assign(next)) = worker.outbound.recv().await else {
            panic!("expected the sibling's Assign");
        };
        let reserved = next.reservation.expect("reservation").cpu_millicores;
        assert!(
            (3_200..=3_900).contains(&reserved),
            "the lifetime mean plus headroom, not the burst quantile, must be reserved, got {reserved}m"
        );

        assert_attempt_end_line(&assign);

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn starved_cpu_samples_increment_metric_only_when_below_assigned() {
        use opentelemetry::metrics::MeterProvider as _;

        let exports = Exports::default();
        let provider = exports.provider();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(5_000)));
        let (handle, task) = spawn_controller(
            make_scheduler(test_policy()),
            Arc::clone(&clock),
            ActorConfig::default(),
            LearnedSlot::empty(),
            ControllerRuntime {
                meter: provider.meter("gang.scheduler"),
                ..crate::actor::test_runtime()
            },
        );
        let mut worker = handle
            .register_worker(worker_reg("i-starve", 4))
            .await
            .expect("register");

        // Request an explicit 2-core floor so assigned CPU is 2,000 m.
        // 5 s / 10 s = 500 m (< 2,000 m) is dropped and counted; 40 s / 10 s = 4,000 m (>= 2,000 m)
        // learns upward and does not increment the counter.
        for (name, seed, cpu_secs) in [
            ("operations/starve-low", b"starve-low".as_slice(), 5_u64),
            ("operations/starve-high", b"starve-high".as_slice(), 40_u64),
        ] {
            let mut req = exec_req(name, seed, 100);
            req.platform_properties
                .insert("cpu_count".into(), "2".into());
            let mut watch = handle
                .execute(ExecuteSpec::new(req))
                .await
                .expect("execute");
            let assign = next_assign(&mut worker).await;
            let aid: AttemptId = assign.attempt.parse().expect("attempt id");
            handle
                .worker_event(
                    worker.key,
                    WorkerEvent::Accept {
                        attempt_id: aid.clone(),
                    },
                )
                .await
                .expect("accept");
            watch.changed().await.expect("executing");
            handle
                .worker_event(
                    worker.key,
                    WorkerEvent::Executed(WorkerExecuted {
                        attempt_id: aid.clone(),
                        usage: AttemptUsage {
                            cpu_time: Some(Duration::from_secs(cpu_secs)),
                            wall_time: Duration::from_secs(10),
                            cpu_pressure: None,
                            io_pressure: None,
                            cpu_starved: true,
                            peak_memory: Some(Bytes::mib(256)),
                            peak_disk: Some(Bytes::mib(32)),
                            oom_kills: 0,
                        },
                        termination: Termination::Exited,
                        side_channel_memory_failure: false,
                    }),
                )
                .await
                .expect("executed");
            handle
                .worker_event(
                    worker.key,
                    WorkerEvent::Completed(WorkerCompleted {
                        attempt_id: aid,
                        status: CompletionStatus::Ok,
                        execution_timestamps: None,
                    }),
                )
                .await
                .expect("completed");
        }

        provider.force_flush().expect("flush");
        let points = exports.latest("gang.scheduler.cpu.starved_samples");
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].value, Reading::Count(1));

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    /// A controller whose learned state lives in a slot, and a worker that completes actions.
    struct Learning {
        clock: Arc<TestClock>,
        slot: LearnedSlot,
        handle: ControllerHandle,
        task: tokio::task::JoinHandle<()>,
        worker: RegisteredWorker,
    }

    impl Learning {
        async fn start() -> Self {
            let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(10_000)));
            let policy = test_policy();
            let catalog = single_fleet_catalog();
            let learned =
                Learned::new(&policy.actions, &policy.scaling, catalog.len()).expect("learned");
            let slot = LearnedSlot::new(learned);
            let sched = Scheduler::new(
                policy,
                &catalog,
                slot.take_retained().expect("take retained"),
            )
            .expect("scheduler");
            let (handle, task) = spawn_controller(
                sched,
                Arc::clone(&clock),
                ActorConfig::default(),
                slot.clone(),
                crate::actor::test_runtime(),
            );
            let worker = handle
                .register_worker(worker_reg("i-changes", 1))
                .await
                .expect("register");
            Self {
                clock,
                slot,
                handle,
                task,
                worker,
            }
        }

        /// Runs one action to completion, which teaches the controller its history.
        async fn learn(&mut self, name: &str, seed: &[u8]) {
            let mut watch = self
                .handle
                .execute(ExecuteSpec::new(exec_req(name, seed, 100)))
                .await
                .expect("execute");
            let Some(WorkerOutbound::Assign(assign)) = self.worker.outbound.recv().await else {
                panic!("expected Assign");
            };
            let attempt_id: AttemptId = assign.attempt.parse().expect("attempt id");
            complete_attempt_ok(
                &self.handle,
                &self.clock,
                self.worker.key,
                attempt_id,
                &mut watch,
                2,
                None,
            )
            .await;
        }

        async fn changes(&self) -> Vec<LearnedChange> {
            let mut changes = Vec::new();
            self.slot
                .learned_history_changes(self.clock.wall(), &mut changes)
                .await
                .expect("changes");
            changes
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn learned_slot_hands_over_each_change_once_live_and_across_the_exit_race() {
        let mut learning = Learning::start().await;
        learning.learn("operations/first", b"first").await;
        let handed = learning.changes().await;
        assert!(
            !handed.is_empty() && handed.iter().all(|c| matches!(c, LearnedChange::Put(_))),
            "everything learned is a change: {handed:?}"
        );
        assert!(learning.changes().await.is_empty(), "handed over once");

        // Shutdown queued ahead of the request: `LearnedSlot` clones `Live(tx)` right before the
        // actor exits and drops `control_rx`, so the fallback hands over the retained state's
        // changes, which are neither lost nor handed over twice.
        learning.learn("operations/second", b"second").await;
        let (shut_tx, shut_rx) = oneshot::channel();
        learning
            .handle
            .control_sender()
            .try_send(ControlMsg::Shutdown { reply: shut_tx })
            .expect("queue shutdown");
        let (raced, shut) = tokio::join!(learning.changes(), shut_rx);
        shut.expect("shutdown acknowledged");
        assert!(!raced.is_empty(), "the exit-race changes survive");
        let Learning {
            slot, clock, task, ..
        } = learning;
        task.await.expect("actor joined");
        let mut again = Vec::new();
        slot.learned_history_changes(clock.wall(), &mut again)
            .await
            .expect("post-exit changes");
        assert!(
            again.is_empty(),
            "the exit-race changes were handed over once"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_caller_that_stopped_waiting_loses_no_change() {
        let mut learning = Learning::start().await;
        learning.learn("operations/first", b"first").await;
        let mut abandoned_into = Vec::new();
        {
            // The request is sent and the caller leaves before the actor answers it, as a flush
            // dropped at a lease change does.
            let mut abandoned = Box::pin(
                learning
                    .slot
                    .learned_history_changes(learning.clock.wall(), &mut abandoned_into),
            );
            assert!(futures::poll!(abandoned.as_mut()).is_pending());
        }
        // The actor answers the caller that left, then more is learned: the final flush before
        // a release must return both, the answer first.
        tokio::task::yield_now().await;
        learning.learn("operations/second", b"second").await;
        let handed = learning.changes().await;
        let mut by_key: std::collections::BTreeMap<_, Vec<&LearnedHistory>> =
            std::collections::BTreeMap::new();
        for change in &handed {
            let LearnedChange::Put(record) = change else {
                panic!("only puts are expected: {change:?}");
            };
            by_key.entry(record.key).or_default().push(record);
        }
        let twice = by_key
            .values()
            .find(|records| records.len() == 2)
            .expect("a key learned before and after the answer comes twice, oldest first");
        assert_ne!(twice[0].body, twice[1].body);
        assert!(
            twice[0].expires_at <= twice[1].expires_at,
            "the older change comes first"
        );
        assert!(learning.changes().await.is_empty(), "and only once");

        // Changes made after the call are the next call's, not lost either.
        learning.learn("operations/third", b"third").await;
        assert!(!learning.changes().await.is_empty());
        learning.handle.shutdown().await.expect("shutdown");
        learning.task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_clock_drives_ack_timeout_attempt_deadline_and_client_less_expiry() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let mut policy = test_policy();
        policy.actions.max_worker_loss_retries = NonZeroU32::new(1).expect("1");
        policy.dispatch_ack_timeout = Duration::from_secs(5);
        policy.attempt_budget = Duration::from_secs(20);
        policy.client_action_timeout = Duration::from_secs(8);
        policy.worker_timeout = Duration::from_mins(1);

        let (handle, task) = spawn_controller(
            make_scheduler(policy),
            Arc::clone(&clock),
            ActorConfig::default(),
            LearnedSlot::empty(),
            crate::actor::test_runtime(),
        );

        let mut worker = handle
            .register_worker(worker_reg("i-timers", 1))
            .await
            .expect("register");

        // 1. Ack timeout: dispatch op_ack and never send Accept.
        let mut watch_ack = handle
            .execute(ExecuteSpec::new(exec_req("operations/ack", b"ack", 100)))
            .await
            .expect("exec ack");
        let Some(WorkerOutbound::Assign(first_assign)) = worker.outbound.recv().await else {
            panic!("expected Assign for op_ack");
        };

        // Advance past dispatch_ack_timeout (5s): actor sends Kill(Cancelled) and retries once.
        clock.advance(Duration::from_secs(5));
        let kill = worker.outbound.recv().await.expect("ack timeout kill");
        assert!(matches!(
            kill,
            WorkerOutbound::Kill(proto::Kill { attempt, reason })
                if attempt == first_assign.attempt && reason == proto::KillReason::Cancelled as i32
        ));
        let Some(WorkerOutbound::Assign(retry_assign)) = worker.outbound.recv().await else {
            panic!("expected retry Assign after ack timeout");
        };
        assert_ne!(retry_assign.attempt, first_assign.attempt);

        // 2. Attempt deadline: Accept the retry, then advance past attempt_budget (20s).
        let retry_id = retry_assign.attempt.parse().expect("retry id");
        handle
            .worker_event(
                worker.key,
                WorkerEvent::Accept {
                    attempt_id: retry_id,
                },
            )
            .await
            .expect("accept retry");
        let executing = watch_ack.changed().await.expect("executing");
        assert!(matches!(
            executing.update,
            OperationUpdate::Executing { .. }
        ));

        clock.advance(Duration::from_secs(20));
        let deadline_kill = worker.outbound.recv().await.expect("deadline kill");
        assert!(matches!(
            deadline_kill,
            WorkerOutbound::Kill(proto::Kill { attempt, reason })
                if attempt == retry_assign.attempt
                    && reason == proto::KillReason::DeadlineExceeded as i32
        ));
        let failed = watch_ack.changed().await.expect("deadline failed");
        assert!(matches!(
            failed.update,
            OperationUpdate::Failed(TerminalFailure::DeadlineExceeded { .. })
        ));

        // 3. Client-less expiry: execute op_orphan, accept it, then drop its OperationWatch!
        let watch_orphan = handle
            .execute(ExecuteSpec::new(exec_req(
                "operations/orphan",
                b"orphan",
                100,
            )))
            .await
            .expect("exec orphan");
        let Some(WorkerOutbound::Assign(orphan_assign)) = worker.outbound.recv().await else {
            panic!("expected Assign for orphan");
        };
        let orphan_id = orphan_assign.attempt.parse().expect("orphan id");
        handle
            .worker_event(
                worker.key,
                WorkerEvent::Accept {
                    attempt_id: orphan_id,
                },
            )
            .await
            .expect("accept orphan");

        // Dropping OperationWatch automatically sends Unwatch -> arms client_action_timeout (8s).
        drop(watch_orphan);
        // Yield once via a snapshot so Unwatch is guaranteed processed before advancing clock.
        let mut snap = SchedulerSnapshot::default();
        handle.snapshot(&mut snap).await.expect("sync unwatch");

        clock.advance(Duration::from_secs(8));
        let orphan_kill = worker.outbound.recv().await.expect("client-less kill");
        assert!(matches!(
            orphan_kill,
            WorkerOutbound::Kill(proto::Kill { attempt, reason })
                if attempt == orphan_assign.attempt
                    && reason == proto::KillReason::Cancelled as i32
        ));

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    async fn assert_dispatch_wait_observed(observations: &mut gang_spi::Observations) {
        let Some(Observation::Queued(wait)) = observations
            .next()
            .await
            .expect("queue wait")
            .into_observation()
        else {
            panic!("expected the queue wait before the execution");
        };
        assert_eq!(wait.end, gang_spi::QueueEnd::Dispatched);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn gate_tier_end_to_end_assign_accept_executed_completed_delivers_stream_and_observation()
    {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(5_000)));
        let (sink, mut observations) =
            ObservationSink::channel(NonZeroUsize::new(8).expect("8"), NonZeroUsize::MIN);
        let runtime = ControllerRuntime {
            observations: Some(sink),
            ..crate::actor::test_runtime()
        };
        let (handle, task) = spawn_controller(
            make_scheduler(test_policy()),
            Arc::clone(&clock),
            ActorConfig::default(),
            LearnedSlot::empty(),
            runtime,
        );

        let mut worker = handle
            .register_worker(worker_reg("i-e2e", 7))
            .await
            .expect("register");

        let caller = test_identity();
        let origin = test_origin(Arc::clone(&caller));
        let spec = ExecuteSpec {
            request: exec_req("operations/gate-e2e", b"gate-e2e", 250),
            caller: Some(caller),
            origin: Some(origin),
            inline: Some(InlineActionPayload {
                action: RawBytes::from_static(b"action-proto"),
                command: RawBytes::from_static(b"command-proto"),
            }),
            timeout: Some(Duration::from_secs(42)),
        };

        let mut watch = handle.execute(spec).await.expect("execute");
        assert_eq!(
            watch.name(),
            &crate::actor::test_operation_name("operations/gate-e2e")
        );
        assert_eq!(watch.current().update, OperationUpdate::Queued);

        // Verify Assign frame carries inline pair, cpu_weight == GATE, and keeps platform clean.
        let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
            panic!("expected Assign");
        };
        assert_eq!(assign.operation, watch.name().as_str());
        assert_eq!(
            assign.cpu_weight,
            CpuWeight::for_priority_and_millicores(250, 2_000).get()
        );
        assert_eq!(assign.action.as_deref(), Some(&b"action-proto"[..]));
        assert_eq!(assign.command.as_deref(), Some(&b"command-proto"[..]));
        assert_eq!(assign.timeout.as_ref().map(|d| d.seconds), Some(42));
        assert!(
            !assign.platform.contains_key("cpu_weight"),
            "cpu_weight must never enter Assign.platform"
        );

        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt id");
        let action_result = ActionResult {
            exit_code: 0,
            stdout_raw: RawBytes::from_static(b"ok"),
            ..ActionResult::default()
        };
        let completed = complete_attempt_ok(
            &handle,
            &clock,
            worker.key,
            attempt_id,
            &mut watch,
            3,
            Some(CompletionPayload {
                result: Some(action_result.clone()),
                exit_code: 0,
                error: false,
                ..CompletionPayload::default()
            }),
        )
        .await;
        assert_eq!(completed.update, OperationUpdate::Completed);
        assert_eq!(completed.result, Some(action_result));
        assert!(completed.is_terminal());

        assert_dispatch_wait_observed(&mut observations).await;
        let delivery = observations.next().await.expect("recorded observation");
        let Some(Observation::Executed(obs)) = delivery.into_observation() else {
            panic!("expected Executed observation");
        };
        assert_eq!(obs.worker, Some(worker.worker_id));
        assert_eq!(obs.exit_code, 0);
        assert!(!obs.error);
        assert_eq!(
            obs.times.executing.map(|p| p.duration()),
            Some(Duration::from_secs(3))
        );

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_while_queued_reports_how_long_it_waited() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(5_000)));
        let (sink, mut observations) =
            ObservationSink::channel(NonZeroUsize::new(8).expect("8"), NonZeroUsize::MIN);
        let runtime = ControllerRuntime {
            observations: Some(sink),
            ..crate::actor::test_runtime()
        };
        let (handle, task) = spawn_controller(
            make_scheduler(test_policy()),
            Arc::clone(&clock),
            ActorConfig::default(),
            LearnedSlot::empty(),
            runtime,
        );
        let caller = test_identity();
        let watch = handle
            .execute(ExecuteSpec {
                request: exec_req("operations/never-ran", b"never-ran", 100),
                caller: Some(Arc::clone(&caller)),
                origin: Some(test_origin(caller)),
                inline: None,
                timeout: None,
            })
            .await
            .expect("execute");
        assert_eq!(watch.current().update, OperationUpdate::Queued);

        clock.advance(Duration::from_mins(40));
        handle.cancel(watch.key()).await.expect("cancel");

        let delivery = tokio::time::timeout(Duration::from_secs(5), observations.next())
            .await
            .expect("an action cancelled in the queue must still be observed")
            .expect("observation");
        let Some(Observation::Queued(wait)) = delivery.into_observation() else {
            panic!("expected a queue wait");
        };
        assert_eq!(wait.end, gang_spi::QueueEnd::Cancelled);
        assert_eq!(wait.wait.duration(), Duration::from_mins(40));
        assert_eq!(wait.origin.build.invocation.as_str(), "inv-1");
        sync(&handle).await;
        assert!(
            next_observation_is_pending(&mut observations),
            "a wait is reported once"
        );

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    fn next_observation_is_pending(observations: &mut gang_spi::Observations) -> bool {
        use std::future::Future as _;

        let mut next = std::pin::pin!(observations.next());
        next.as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn every_wait_a_scan_ends_is_reported_even_if_the_worker_is_evicted_in_the_same_batch() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(5_000)));
        let (sink, mut observations) =
            ObservationSink::channel(NonZeroUsize::new(8).expect("8"), NonZeroUsize::MIN);
        let (handle, task) = spawn_controller(
            make_scheduler(test_policy()),
            Arc::clone(&clock),
            ActorConfig {
                worker_outbound_depth: NonZeroUsize::MIN,
                ..ActorConfig::default()
            },
            LearnedSlot::empty(),
            ControllerRuntime {
                observations: Some(sink),
                ..crate::actor::test_runtime()
            },
        );
        let caller = test_identity();
        let mut waiting = Vec::new();
        for name in ["first", "second"] {
            waiting.push(
                handle
                    .execute(ExecuteSpec {
                        request: sized_request(&format!("operations/{name}"), 3),
                        caller: Some(Arc::clone(&caller)),
                        origin: Some(test_origin(Arc::clone(&caller))),
                        inline: None,
                        timeout: None,
                    })
                    .await
                    .expect("execute"),
            );
        }
        clock.advance(Duration::from_secs(30));

        // One scan assigns both to the worker, whose outbound channel holds one message: the
        // second assignment evicts the worker and removes both attempts.
        let _worker = handle
            .register_worker(worker_reg("i-evicted", 1))
            .await
            .expect("register");
        sync(&handle).await;

        for _ in 0..2 {
            let delivery = tokio::time::timeout(Duration::from_secs(5), observations.next())
                .await
                .expect("both waits are reported")
                .expect("observation");
            let Some(Observation::Queued(wait)) = delivery.into_observation() else {
                panic!("expected a queue wait");
            };
            assert_eq!(wait.end, gang_spi::QueueEnd::Dispatched);
            assert_eq!(wait.wait.duration(), Duration::from_secs(30));
        }
        assert!(next_observation_is_pending(&mut observations));

        drop(waiting);
        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    /// Every data point of every export, one `Vec` per export.
    #[derive(Clone, Default)]
    struct Exports(Arc<parking_lot::Mutex<Vec<Vec<Point>>>>);

    #[derive(Debug, Clone, PartialEq)]
    struct Point {
        name: String,
        attributes: BTreeMap<String, String>,
        value: Reading,
    }

    /// A gauge reading: a count, or a duration in seconds.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Reading {
        Count(u64),
        Seconds(Duration),
    }

    impl Reading {
        fn is_zero(self) -> bool {
            self == Self::Count(0) || self == Self::Seconds(Duration::ZERO)
        }
    }

    impl Exports {
        fn provider(&self) -> opentelemetry_sdk::metrics::SdkMeterProvider {
            opentelemetry_sdk::metrics::SdkMeterProvider::builder()
                .with_reader(
                    opentelemetry_sdk::metrics::PeriodicReader::builder(self.clone())
                        .with_interval(Duration::from_hours(1))
                        .build(),
                )
                .build()
        }

        /// The data points of the most recent export of `name`.
        fn latest(&self, name: &str) -> Vec<Point> {
            self.0
                .lock()
                .last()
                .map(|export| {
                    export
                        .iter()
                        .filter(|point| point.name == name)
                        .cloned()
                        .collect()
                })
                .unwrap_or_default()
        }
    }

    impl opentelemetry_sdk::metrics::exporter::PushMetricExporter for Exports {
        fn export(
            &self,
            metrics: &opentelemetry_sdk::metrics::data::ResourceMetrics,
        ) -> impl std::future::Future<Output = opentelemetry_sdk::error::OTelSdkResult> + Send
        {
            use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};

            let attributes = |attributes: &mut dyn Iterator<Item = &opentelemetry::KeyValue>| {
                attributes
                    .map(|pair| (pair.key.to_string(), pair.value.to_string()))
                    .collect::<BTreeMap<_, _>>()
            };
            let mut points = Vec::new();
            for metric in metrics
                .scope_metrics()
                .flat_map(opentelemetry_sdk::metrics::data::ScopeMetrics::metrics)
            {
                let name = metric.name().to_owned();
                match metric.data() {
                    AggregatedMetrics::U64(MetricData::Gauge(gauge)) => {
                        for point in gauge.data_points() {
                            points.push(Point {
                                name: name.clone(),
                                attributes: attributes(&mut point.attributes()),
                                value: Reading::Count(point.value()),
                            });
                        }
                    }
                    AggregatedMetrics::F64(MetricData::Gauge(gauge)) => {
                        for point in gauge.data_points() {
                            points.push(Point {
                                name: name.clone(),
                                attributes: attributes(&mut point.attributes()),
                                value: Reading::Seconds(Duration::from_secs_f64(point.value())),
                            });
                        }
                    }
                    AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                        for point in sum.data_points() {
                            points.push(Point {
                                name: name.clone(),
                                attributes: attributes(&mut point.attributes()),
                                value: Reading::Count(point.value()),
                            });
                        }
                    }
                    _ => {}
                }
            }
            self.0.lock().push(points);
            std::future::ready(Ok(()))
        }

        fn force_flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
            Ok(())
        }

        fn shutdown_with_timeout(&self, _: Duration) -> opentelemetry_sdk::error::OTelSdkResult {
            Ok(())
        }

        fn temporality(&self) -> opentelemetry_sdk::metrics::Temporality {
            opentelemetry_sdk::metrics::Temporality::Delta
        }
    }

    /// A controller with one 8 GiB worker that runs one 6 GiB action while a second waits,
    /// measured through a delta exporter. Nothing times out for hours.
    struct Waiting {
        exports: Exports,
        provider: opentelemetry_sdk::metrics::SdkMeterProvider,
        clock: Arc<TestClock>,
        handle: ControllerHandle,
        task: tokio::task::JoinHandle<()>,
        queued: OperationWatch,
        running: OperationWatch,
        running_attempt: AttemptId,
        worker: crate::actor::RegisteredWorker,
    }

    async fn controller_with_a_waiting_action() -> Waiting {
        use opentelemetry::metrics::MeterProvider as _;

        let exports = Exports::default();
        let provider = exports.provider();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(5_000)));
        let runtime = ControllerRuntime {
            meter: provider.meter("gang.scheduler"),
            ..crate::actor::test_runtime()
        };
        let hours = Duration::from_hours(3);
        let (handle, task) = spawn_controller(
            make_scheduler(SchedulerPolicy {
                worker_timeout: hours,
                dispatch_ack_timeout: hours,
                attempt_budget: hours,
                client_action_timeout: hours,
                ..test_policy()
            }),
            Arc::clone(&clock),
            ActorConfig::default(),
            LearnedSlot::empty(),
            runtime,
        );
        let mut worker = handle
            .register_worker(worker_reg("i-small", 1))
            .await
            .expect("register");
        let running = handle
            .execute(ExecuteSpec::new(sized_request("operations/running", 6)))
            .await
            .expect("execute");
        let running_attempt = next_assign(&mut worker).await.attempt.parse().expect("id");
        // The 8 GiB worker has no room left for a second 6 GiB action, so this one waits.
        let queued = handle
            .execute(ExecuteSpec::new(sized_request("operations/waiting", 6)))
            .await
            .expect("execute");
        Waiting {
            exports,
            provider,
            clock,
            handle,
            task,
            queued,
            running,
            running_attempt,
            worker,
        }
    }

    /// The `[metrics] interval` of [`crate::actor::test_runtime`].
    fn metrics_interval() -> Duration {
        MetricsConfig::default().interval.into()
    }

    /// Returns once the actor has handled everything sent before, timers that are due included.
    async fn sync(handle: &ControllerHandle) {
        handle
            .snapshot(&mut SchedulerSnapshot::default())
            .await
            .expect("sync");
    }

    fn only_point(exports: &Exports, name: &str) -> Point {
        let mut points = exports.latest(name);
        points.retain(|point| !point.value.is_zero());
        assert_eq!(points.len(), 1, "{name}: {points:?}");
        points.remove(0)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pending_gauges_age_at_collection_and_vanish_when_dispatch_freezes() {
        let Waiting {
            exports,
            provider,
            clock,
            handle,
            task,
            ..
        } = controller_with_a_waiting_action().await;

        clock.advance(Duration::from_mins(40));
        provider.force_flush().expect("flush");
        let count = only_point(&exports, "gang.scheduler.pending.actions");
        assert_eq!(count.value, Reading::Count(1));
        assert_eq!(count.attributes["tier"], "interactive");
        let age = only_point(&exports, "gang.scheduler.pending.oldest_age");
        assert_eq!(age.attributes, count.attributes);
        assert_eq!(
            age.value,
            Reading::Seconds(Duration::from_mins(40)),
            "the age is computed when metrics are collected, not when the queue last changed"
        );

        clock.advance(Duration::from_mins(5));
        provider.force_flush().expect("flush");
        assert_eq!(
            only_point(&exports, "gang.scheduler.pending.oldest_age").value,
            Reading::Seconds(Duration::from_mins(45))
        );

        // Dispatch freezes: the queue now belongs to the next controller.
        handle
            .hand_off(true, &mut gang_spi::ControllerDrain::default())
            .await
            .expect("hand off");
        provider.force_flush().expect("flush");
        assert!(
            exports.latest("gang.scheduler.pending.actions").is_empty()
                && exports
                    .latest("gang.scheduler.pending.oldest_age")
                    .is_empty(),
            "a controller that no longer dispatches must stop reporting a queue it does not own"
        );

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pending_gauges_vanish_when_the_controller_stops() {
        let Waiting {
            exports,
            provider,
            clock,
            handle,
            task,
            ..
        } = controller_with_a_waiting_action().await;
        clock.advance(Duration::from_mins(1));
        provider.force_flush().expect("flush");
        assert_eq!(
            only_point(&exports, "gang.scheduler.pending.oldest_age").value,
            Reading::Seconds(Duration::from_mins(1))
        );

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");

        provider.force_flush().expect("flush");
        assert!(
            exports
                .latest("gang.scheduler.pending.oldest_age")
                .is_empty()
        );
        assert!(exports.latest("gang.scheduler.pending.actions").is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dispatches_are_counted_by_the_scan_segment_that_found_them() {
        use opentelemetry::metrics::MeterProvider as _;

        let exports = Exports::default();
        let provider = exports.provider();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(5_000)));
        let (handle, task) = spawn_controller(
            make_scheduler(test_policy()),
            Arc::clone(&clock),
            ActorConfig::default(),
            LearnedSlot::empty(),
            ControllerRuntime {
                meter: provider.meter("gang.scheduler"),
                ..crate::actor::test_runtime()
            },
        );
        let mut worker = handle
            .register_worker(worker_reg("i-seg", 2))
            .await
            .expect("register");
        let _watch = handle
            .execute(ExecuteSpec::new(exec_req("operations/fits", b"fits", 100)))
            .await
            .expect("execute");
        let Some(WorkerOutbound::Assign(_)) = worker.outbound.recv().await else {
            panic!("expected the action to be dispatched");
        };

        provider.force_flush().expect("flush");
        let dispatched = exports.latest("gang.scheduler.dispatch.segment");
        assert_eq!(dispatched.len(), 1, "{dispatched:?}");
        assert_eq!(dispatched[0].attributes["segment"], "head");
        assert_eq!(dispatched[0].value, Reading::Count(1));

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    /// The line of the finished attempt of the bursty scenario puts what the worker measured next
    /// to what it was assigned: a 256 MiB peak and 3,020 CPU-seconds over 1,010 s (2,990 m mean),
    /// with no retired `cpu_window_millicores` field.
    fn assert_attempt_end_line(assign: &gang_reapi::leadingterm::gang::worker::v1::Assign) {
        let assigned_cpu = assign
            .reservation
            .as_ref()
            .expect("reservation")
            .cpu_millicores;
        let events = LOGGED.lock().clone();
        let ended = events
            .iter()
            .find(|event| {
                event
                    .get("event")
                    .is_some_and(|event| event == "attempt_ended")
                    && event
                        .get("operation")
                        .is_some_and(|name| *name == assign.operation)
            })
            .unwrap_or_else(|| panic!("the attempt's end is logged: {events:?}"));
        for (field, expected) in [
            ("peak_memory_bytes", "268435456"),
            ("cpu_mean_millicores", "2990"),
            ("wall_ms", "1010000"),
            ("oom_kills", "0"),
            ("assigned_cpu_millicores", &assigned_cpu.to_string()),
        ] {
            assert_eq!(ended[field], expected, "{field} of {ended:?}");
        }
        assert!(
            !ended.contains_key("cpu_window_millicores"),
            "retired cpu_window_millicores must not be logged: {ended:?}"
        );
    }

    /// The fields of every `gang::scheduler::operation` event logged by any test in this process.
    static LOGGED: parking_lot::Mutex<Vec<BTreeMap<String, String>>> =
        parking_lot::Mutex::new(Vec::new());

    /// Records operation events. It is the process-wide subscriber because a scoped one would
    /// race with the other tests for tracing's per-callsite interest cache.
    struct Capture;

    struct Fields(BTreeMap<String, String>);

    impl tracing::field::Visit for Fields {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name().to_owned(), format!("{value:?}"));
        }

        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().to_owned(), value.to_owned());
        }
    }

    impl tracing::Subscriber for Capture {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            metadata.target() == "gang::scheduler::operation"
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            let mut fields = Fields(BTreeMap::new());
            event.record(&mut fields);
            LOGGED.lock().push(fields.0);
        }

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    fn capture_operation_logs() {
        static INSTALL: std::sync::Once = std::sync::Once::new();
        INSTALL.call_once(|| {
            tracing::subscriber::set_global_default(Capture)
                .expect("no other test installs a subscriber");
        });
    }

    fn sized_request(name: &str, gib: u64) -> AdmissionRequest {
        let mut request = exec_req(name, name.as_bytes(), 100);
        request.platform_properties.insert(
            property::MEMORY_KB.to_owned(),
            (gib * 1024 * 1024).to_string(),
        );
        request
    }

    async fn next_assign(worker: &mut crate::actor::RegisteredWorker) -> proto::Assign {
        let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
            panic!("expected an Assign");
        };
        *assign
    }

    /// Registers a worker that runs two 3 GiB actions, leaving 2 GiB. Returns the first of them,
    /// to be completed later, with its attempt.
    async fn worker_running_two_actions(
        handle: &ControllerHandle,
        name: &str,
        seed: u8,
    ) -> (crate::actor::RegisteredWorker, OperationWatch, AttemptId) {
        let mut worker = handle
            .register_worker(worker_reg(name, seed))
            .await
            .expect("register");
        let first = handle
            .execute(ExecuteSpec::new(sized_request(
                &format!("operations/{name}-first"),
                3,
            )))
            .await
            .expect("execute");
        let attempt = next_assign(&mut worker).await.attempt.parse().expect("id");
        let _second = handle
            .execute(ExecuteSpec::new(sized_request(
                &format!("operations/{name}-second"),
                3,
            )))
            .await
            .expect("execute");
        next_assign(&mut worker).await;
        (worker, first, attempt)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_dispatch_found_by_the_resume_segment_is_logged_and_counted_as_one() {
        use opentelemetry::metrics::MeterProvider as _;

        capture_operation_logs();
        let exports = Exports::default();
        let provider = exports.provider();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(5_000)));
        let (handle, task) = spawn_controller(
            make_scheduler(SchedulerPolicy {
                dispatch_scan_limit: 2,
                ..test_policy()
            }),
            Arc::clone(&clock),
            ActorConfig::default(),
            LearnedSlot::empty(),
            ControllerRuntime {
                meter: provider.meter("gang.scheduler"),
                ..crate::actor::test_runtime()
            },
        );
        let (mut first, mut released_first, first_attempt) =
            worker_running_two_actions(&handle, "i-first", 1).await;
        let (mut second, mut released_second, second_attempt) =
            worker_running_two_actions(&handle, "i-second", 2).await;
        // Three actions that need a whole worker are queued ahead of one that needs 3 GiB. The
        // first of them holds a worker, and with a scan limit of two only the resume segment
        // reaches the fourth.
        for index in 0..3 {
            let _whole = handle
                .execute(ExecuteSpec::new(sized_request(
                    &format!("operations/whole-{index}"),
                    8,
                )))
                .await
                .expect("execute");
        }
        let fits = handle
            .execute(ExecuteSpec::new(sized_request("operations/resume-fits", 3)))
            .await
            .expect("execute");
        assert_eq!(fits.current().update, OperationUpdate::Queued);

        for (worker, attempt, watch) in [
            (first.key, first_attempt, &mut released_first),
            (second.key, second_attempt, &mut released_second),
        ] {
            complete_attempt_ok(&handle, &clock, worker, attempt, watch, 1, None).await;
        }

        let assign = tokio::select! {
            assign = next_assign(&mut first) => assign,
            assign = next_assign(&mut second) => assign,
        };
        assert_eq!(assign.operation, fits.name().as_str());
        provider.force_flush().expect("flush");
        let resumed = exports
            .latest("gang.scheduler.dispatch.segment")
            .into_iter()
            .find(|point| point.attributes["segment"] == "resume")
            .expect("a resume dispatch is counted");
        assert_eq!(resumed.value, Reading::Count(1));
        let resume_placed = exports
            .latest("gang.scheduler.scan.entries")
            .into_iter()
            .find(|point| {
                point.attributes["segment"] == "resume" && point.attributes["outcome"] == "placed"
            })
            .expect("the resume segment's placement is counted as an evaluated entry");
        assert_eq!(resume_placed.value, Reading::Count(1));
        let events = LOGGED.lock().clone();
        let dispatch = events
            .iter()
            .find(|event| {
                event
                    .get("event")
                    .is_some_and(|event| event == "dispatched")
                    && event
                        .get("operation")
                        .is_some_and(|name| *name == assign.operation)
            })
            .unwrap_or_else(|| panic!("the dispatch is logged: {events:?}"));
        assert_eq!(dispatch["segment"], "resume");

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    fn ages(exports: &Exports) -> Vec<Point> {
        let mut points = exports.latest("gang.scheduler.pending.oldest_age");
        points.retain(|point| !point.value.is_zero());
        points
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_two_hour_wait_that_dispatches_stops_being_exported_at_once() {
        let Waiting {
            exports,
            provider,
            clock,
            handle,
            task,
            mut running,
            running_attempt,
            worker,
            ..
        } = controller_with_a_waiting_action().await;
        clock.advance(Duration::from_hours(2));
        provider.force_flush().expect("flush");
        assert_eq!(
            only_point(&exports, "gang.scheduler.pending.oldest_age").value,
            Reading::Seconds(Duration::from_hours(2))
        );

        // The running action completes and the waiting one takes its place.
        complete_attempt_ok(
            &handle,
            &clock,
            worker.key,
            running_attempt,
            &mut running,
            1,
            None,
        )
        .await;
        sync(&handle).await;
        provider.force_flush().expect("flush");

        assert!(
            ages(&exports).is_empty(),
            "the action that was the oldest is running, so no age may be reported: {:?}",
            ages(&exports)
        );
        assert!(
            exports
                .latest("gang.scheduler.pending.actions")
                .iter()
                .all(|point| point.value.is_zero())
        );

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_age_that_stopped_being_true_is_absent_until_the_queue_is_walked_again() {
        let Waiting {
            exports,
            provider,
            clock,
            handle,
            task,
            queued: first,
            ..
        } = controller_with_a_waiting_action().await;
        let mut waiting = Vec::new();
        for name in ["second", "third"] {
            clock.advance(Duration::from_secs(1));
            waiting.push(
                handle
                    .execute(ExecuteSpec::new(sized_request(
                        &format!("operations/{name}"),
                        6,
                    )))
                    .await
                    .expect("execute"),
            );
        }
        let [second, third] = <[_; 2]>::try_from(waiting).expect("two");
        provider.force_flush().expect("flush");
        assert_eq!(
            only_point(&exports, "gang.scheduler.pending.oldest_age").value,
            Reading::Seconds(Duration::from_secs(2)),
            "the first waiting action, queued at the start, defines the oldest"
        );

        // The first leaves. Nothing was walked before, so the queue is walked at once.
        handle.cancel(first.key()).await.expect("cancel");
        sync(&handle).await;
        provider.force_flush().expect("flush");
        assert_eq!(
            only_point(&exports, "gang.scheduler.pending.oldest_age").value,
            Reading::Seconds(Duration::from_secs(1)),
            "the second, queued a second in, is now the oldest"
        );

        // The second leaves a moment after the walk, within the interval. Until the next walk
        // there is no age: not the second's, which is two seconds by now.
        clock.advance(Duration::from_secs(1));
        handle.cancel(second.key()).await.expect("cancel");
        sync(&handle).await;
        provider.force_flush().expect("flush");
        assert_eq!(
            only_point(&exports, "gang.scheduler.pending.actions").value,
            Reading::Count(1),
            "the count is exact at once"
        );
        assert!(
            ages(&exports).is_empty(),
            "an age that has stopped being true must be absent: {:?}",
            ages(&exports)
        );

        clock.advance(metrics_interval());
        sync(&handle).await;
        provider.force_flush().expect("flush");
        assert_eq!(
            only_point(&exports, "gang.scheduler.pending.oldest_age").value,
            Reading::Seconds(metrics_interval() + Duration::from_secs(1)),
            "the next walk finds the third, queued eleven seconds ago"
        );

        drop(third);
        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    /// The lines logged for the client `invocation` with `event`, in order.
    fn logged(invocation: &str, event: &str) -> Vec<BTreeMap<String, String>> {
        LOGGED
            .lock()
            .iter()
            .filter(|line| {
                line.get("invocation").is_some_and(|id| id == invocation)
                    && line.get("event").is_some_and(|name| name == event)
            })
            .cloned()
            .collect()
    }

    /// The only line logged for the client `invocation` with `event`.
    fn only_line(invocation: &str, event: &str) -> BTreeMap<String, String> {
        let mut lines = logged(invocation, event);
        assert_eq!(lines.len(), 1, "{event} for {invocation}: {lines:?}");
        lines.remove(0)
    }

    /// An `Execute` from the client `invocation` of an action of the given seed.
    fn execute_from_client(
        invocation: &str,
        name: &str,
        seed: &[u8],
        priority: i32,
    ) -> ExecuteSpec {
        let caller = test_identity();
        let mut origin = test_origin(Arc::clone(&caller));
        origin.build.invocation = InvocationId::try_new(invocation).expect("invocation");
        ExecuteSpec {
            request: exec_req(name, seed, priority),
            caller: Some(caller),
            origin: Some(origin),
            inline: None,
            timeout: Some(Duration::from_secs(42)),
        }
    }

    /// Returns once the client lane has handled everything sent before: the lane is ordered, and
    /// a cancel replies when it has been applied.
    async fn client_lane_barrier(handle: &ControllerHandle) {
        static BARRIERS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let number = BARRIERS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let watch = handle
            .execute(ExecuteSpec::new(exec_req(
                &format!("operations/barrier-{number}"),
                format!("barrier-{number}").as_bytes(),
                10,
            )))
            .await
            .expect("execute");
        handle.cancel(watch.key()).await.expect("cancel");
    }

    type Started = (
        ControllerHandle,
        tokio::task::JoinHandle<()>,
        Arc<TestClock>,
    );

    fn controller_with_clock() -> Started {
        controller_with_policy(test_policy())
    }

    fn controller_with_policy(policy: SchedulerPolicy) -> Started {
        controller_with(policy, crate::actor::test_runtime())
    }

    fn controller_with(policy: SchedulerPolicy, runtime: ControllerRuntime) -> Started {
        capture_operation_logs();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(5_000)));
        let (handle, task) = spawn_controller(
            make_scheduler(policy),
            Arc::clone(&clock),
            ActorConfig::default(),
            LearnedSlot::empty(),
            runtime,
        );
        (handle, task, clock)
    }

    /// A policy under which nothing times out for hours, except what a test sets.
    fn patient_policy() -> SchedulerPolicy {
        let hours = Duration::from_hours(3);
        SchedulerPolicy {
            worker_timeout: hours,
            dispatch_ack_timeout: hours,
            attempt_budget: hours,
            client_action_timeout: hours,
            ..test_policy()
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn admission_is_logged_once_and_a_joining_execute_names_the_joined_operation() {
        let (handle, task, _clock) = controller_with_clock();
        let with_floors = |mut spec: ExecuteSpec| {
            spec.request.platform_properties.extend([
                (property::CPU_MILLICORES.to_owned(), "2500".to_owned()),
                (
                    property::MEMORY_KB.to_owned(),
                    (3 * 1024 * 1024).to_string(),
                ),
            ]);
            spec
        };
        let first = handle
            .execute(with_floors(execute_from_client(
                "adm",
                "operations/adm-first",
                b"adm",
                250,
            )))
            .await
            .expect("execute");
        let second = handle
            .execute(with_floors(execute_from_client(
                "adm-joiner",
                "operations/adm-second",
                b"adm",
                250,
            )))
            .await
            .expect("a second Execute of the same action joins the first");
        assert_eq!(first.key(), second.key());

        let admitted = only_line("adm", "admitted");
        assert_eq!(admitted["operation"], first.name().to_string());
        assert_eq!(admitted["digest"], Digest::from_bytes(b"adm").to_string());
        assert_eq!(admitted["target"], "//app:bin");
        assert_eq!(admitted["mnemonic"], "Rustc");
        assert_eq!(admitted["tier"], "gate");
        assert_eq!(admitted["priority"], "250");
        assert_eq!(admitted["candidates"], "small");
        assert_eq!(admitted["timeout_ms"], "42000");
        assert_eq!(admitted["floor_cpu_millicores"], "2500");
        assert_eq!(admitted["floor_memory_kb"], (3 * 1024 * 1024).to_string());
        assert!(!admitted.contains_key("floor_disk_kb"), "{admitted:?}");
        assert_eq!(admitted["memory_bytes"], (3_u64 << 30).to_string());
        for field in ["cpu_millicores", "disk_bytes"] {
            assert!(
                admitted[field].parse::<u64>().is_ok_and(|value| value > 0),
                "{field}: {admitted:?}"
            );
        }
        assert!(
            !admitted.contains_key("learned_cpu_millicores"),
            "nothing was learned for a new action: {admitted:?}"
        );
        assert!(logged("adm-joiner", "admitted").is_empty());

        let joined = only_line("adm", "joined");
        assert_eq!(
            joined["joiner"],
            crate::actor::test_operation_name("operations/adm-second").to_string()
        );
        assert_eq!(joined["joiner_invocation"], "adm-joiner");
        assert_eq!(joined["watchers"], "2");
        assert_eq!(joined["digest"], admitted["digest"]);

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_action_that_needed_more_than_it_fit_is_admitted_with_its_learned_reservation() {
        let (handle, task, clock) = controller_with_clock();
        let mut worker = handle
            .register_worker(worker_reg("i-learned", 5))
            .await
            .expect("register");
        let mut watch = handle
            .execute(execute_from_client("lr", "operations/lr-first", b"lr", 100))
            .await
            .expect("execute");
        let assign = next_assign(&mut worker).await;
        let attempt: AttemptId = assign.attempt.parse().expect("attempt id");
        assert!(
            !only_line("lr", "admitted").contains_key("learned_cpu_millicores"),
            "nothing was learned for a new action"
        );

        handle
            .worker_event(
                worker.key,
                WorkerEvent::Accept {
                    attempt_id: attempt.clone(),
                },
            )
            .await
            .expect("accept");
        watch.changed().await.expect("executing update");
        clock.advance(Duration::from_secs(3));
        // 40 s of CPU in 3 s is far more than the 2 cores of the worker.
        handle
            .worker_event(
                worker.key,
                WorkerEvent::Executed(WorkerExecuted {
                    attempt_id: attempt.clone(),
                    usage: AttemptUsage {
                        cpu_pressure: None,
                        io_pressure: None,
                        cpu_starved: false,
                        peak_memory: Some(Bytes::mib(256)),
                        peak_disk: Some(Bytes::mib(32)),
                        cpu_time: Some(Duration::from_secs(40)),
                        wall_time: Duration::from_secs(3),
                        oom_kills: 0,
                    },
                    termination: Termination::Exited,
                    side_channel_memory_failure: false,
                }),
            )
            .await
            .expect("executed");
        handle
            .worker_event(
                worker.key,
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id: attempt,
                    status: CompletionStatus::Ok,
                    execution_timestamps: None,
                }),
            )
            .await
            .expect("completed");
        watch.changed().await.expect("completed update");

        let _second = handle
            .execute(execute_from_client(
                "lr-again",
                "operations/lr-second",
                b"lr",
                100,
            ))
            .await
            .expect("the same action runs again once the first completed");

        let admitted = only_line("lr-again", "admitted");
        let number = |field: &str| -> u64 {
            admitted
                .get(field)
                .unwrap_or_else(|| panic!("{field} missing: {admitted:?}"))
                .parse()
                .unwrap_or_else(|_| panic!("{field} is not a number: {admitted:?}"))
        };
        assert!(
            number("learned_cpu_millicores") > number("cpu_millicores"),
            "the learned demand exceeds what could be reserved: {admitted:?}"
        );
        assert!(number("learned_memory_bytes") > 0, "{admitted:?}");
        assert!(admitted.contains_key("learned_disk_bytes"), "{admitted:?}");

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn each_watcher_that_leaves_is_named_and_the_last_arms_the_client_less_timer() {
        let (handle, task, _clock) = controller_with_clock();
        let first = handle
            .execute(execute_from_client("wl", "operations/wl-first", b"wl", 100))
            .await
            .expect("execute");
        let second = handle
            .execute(execute_from_client(
                "wl-joiner",
                "operations/wl-second",
                b"wl",
                100,
            ))
            .await
            .expect("execute");
        let key = first.key();

        drop(second);
        client_lane_barrier(&handle).await;
        let left = only_line("wl", "watcher_left");
        assert_eq!(left["waiter"], "wl-joiner");
        assert_eq!(left["watchers"], "1");
        assert_eq!(left["release"], "client");
        assert!(logged("wl", "client_less_armed").is_empty());

        drop(first);
        client_lane_barrier(&handle).await;
        let lines = logged("wl", "watcher_left");
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert_eq!(lines[1]["waiter"], "wl");
        assert_eq!(lines[1]["watchers"], "0");
        assert_eq!(only_line("wl", "client_less_armed")["timeout_ms"], "15000");

        handle.cancel(key).await.expect("cancel");
        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    /// An Execute from `invocation`, whose request names the build its origin derives, as the
    /// REAPI service does.
    fn execute_as_build(invocation: &str, name: &str, seed: &[u8]) -> ExecuteSpec {
        let mut spec = execute_from_client(invocation, name, seed, 100);
        spec.request.build = spec.origin.as_ref().map(|origin| origin.build.id());
        spec
    }

    async fn running_builds(handle: &ControllerHandle) -> Vec<BuildId> {
        let mut view = ActionsView::default();
        handle
            .actions(
                ListingLimits {
                    running: 8,
                    queued: 8,
                },
                &mut view,
            )
            .await
            .expect("actions");
        assert_eq!(view.running.len(), 1, "one execution runs");
        view.waiting
            .iter()
            .filter(|row| row.running > 0)
            .map(|row| row.build)
            .collect()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_running_action_counts_the_builds_that_submitted_or_joined_it_while_they_wait() {
        let (handle, task, _clock) = controller_with_policy(patient_policy());
        let mut worker = handle
            .register_worker(worker_reg("i-wait", 7))
            .await
            .expect("register");
        let first_spec = execute_as_build("wt-a", "operations/wt-first", b"wt");
        let first_build = first_spec.request.build.expect("build");
        let first = handle.execute(first_spec).await.expect("execute");
        let second_spec = execute_as_build("wt-b", "operations/wt-second", b"wt");
        let second_build = second_spec.request.build.expect("build");
        let second = handle.execute(second_spec).await.expect("joins");
        assert_eq!(first.key(), second.key());
        let assign = next_assign(&mut worker).await;
        let attempt: AttemptId = assign.attempt.parse().expect("attempt id");
        handle
            .worker_event(
                worker.key,
                WorkerEvent::Accept {
                    attempt_id: attempt,
                },
            )
            .await
            .expect("accept");
        client_lane_barrier(&handle).await;

        let mut both = vec![first_build, second_build];
        both.sort();
        assert_eq!(running_builds(&handle).await, both);

        drop(second);
        client_lane_barrier(&handle).await;
        assert_eq!(
            running_builds(&handle).await,
            [first_build],
            "a joiner that disconnected no longer waits"
        );

        // Bazel retries a dropped stream with WaitExecution, carrying the same build.
        let origin = execute_as_build("wt-a", "operations/unused", b"unused")
            .origin
            .expect("origin");
        let retry = handle
            .watch(first.name().clone(), Some(origin))
            .await
            .expect("controller")
            .expect("live operation");
        drop(first);
        client_lane_barrier(&handle).await;
        assert_eq!(
            running_builds(&handle).await,
            [first_build],
            "the retried stream keeps the build waiting, once"
        );
        drop(retry);
        client_lane_barrier(&handle).await;
        assert!(running_builds(&handle).await.is_empty());

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_watcher_that_leaves_during_a_handoff_says_so() {
        let handoff = crate::handoff::HandOff::new();
        let (handle, task, _clock) = controller_with(
            test_policy(),
            crate::actor::test_runtime().with_handoff(handoff.clone()),
        );
        let watch = handle
            .execute(execute_from_client("ho", "operations/ho", b"ho", 100))
            .await
            .expect("execute");
        handoff.begin();

        drop(watch);
        client_lane_barrier(&handle).await;

        assert_eq!(only_line("ho", "watcher_left")["release"], "handoff");

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_cancelled_operation_logs_who_cancelled_and_one_terminal_line() {
        let (handle, task, _clock) = controller_with_clock();
        let watch = handle
            .execute(execute_from_client(
                "cc",
                "operations/cc-client",
                b"cc",
                100,
            ))
            .await
            .expect("execute");

        handle.cancel(watch.key()).await.expect("cancel");

        let finished = only_line("cc", "finished");
        assert_eq!(finished["outcome"], "cancelled");
        assert_eq!(finished["status"], "CANCELLED");
        assert_eq!(finished["cause"], "client_cancel");
        assert_eq!(finished["digest"], Digest::from_bytes(b"cc").to_string());
        assert!(!finished.contains_key("exit_code"));
        assert!(!finished.contains_key("kind"), "{finished:?}");
        assert_eq!(only_line("cc", "left_queue")["end"], "cancelled");

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_queued_operation_nobody_watches_expires_with_its_cause() {
        let (handle, task, clock) = controller_with_clock();
        let watch = handle
            .execute(execute_from_client(
                "cl",
                "operations/cl-expiry",
                b"cl",
                100,
            ))
            .await
            .expect("execute");
        drop(watch);
        client_lane_barrier(&handle).await;

        clock.advance(Duration::from_secs(15));
        sync(&handle).await;

        let finished = only_line("cl", "finished");
        assert_eq!(finished["outcome"], "cancelled");
        assert_eq!(finished["cause"], "client_less_expiry");
        assert_eq!(only_line("cl", "left_queue")["end"], "dropped");

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_dispatch_a_loss_and_a_completion_are_each_logged_once_with_their_fields() {
        let (handle, task, clock) = controller_with_clock();
        let mut worker = handle
            .register_worker(worker_reg("i-lifecycle", 3))
            .await
            .expect("register");
        let mut watch = handle
            .execute(execute_from_client("lc", "operations/lc-run", b"lc", 100))
            .await
            .expect("execute");
        let first = next_assign(&mut worker).await;

        let dispatched = only_line("lc", "dispatched");
        assert_eq!(dispatched["attempt"], first.attempt);
        assert!(
            dispatched["worker"].starts_with("i-lifecycle"),
            "{dispatched:?}"
        );
        assert_eq!(dispatched["segment"], "head");
        assert_eq!(dispatched["guaranteed"], "false");
        assert_eq!(dispatched["attempt_deadline_ms"], "30000");
        for field in ["cpu_millicores", "memory_bytes", "disk_bytes"] {
            assert!(
                dispatched[field]
                    .parse::<u64>()
                    .is_ok_and(|value| value > 0),
                "{field}: {dispatched:?}"
            );
        }
        assert_eq!(only_line("lc", "left_queue")["end"], "dispatched");

        handle.worker_lost(worker.key).await.expect("lost");
        sync(&handle).await;
        let requeued = only_line("lc", "requeued");
        assert_eq!(requeued["cause"], "worker_loss");
        assert_eq!(requeued["digest"], Digest::from_bytes(b"lc").to_string());
        for field in ["cpu_millicores", "memory_bytes", "disk_bytes"] {
            assert_eq!(
                requeued[field], dispatched[field],
                "the reservation is unchanged"
            );
        }

        let mut worker = handle
            .register_worker(worker_reg("i-lifecycle-2", 4))
            .await
            .expect("register");
        let second = next_assign(&mut worker).await;
        assert_ne!(second.attempt, first.attempt);
        let attempt: AttemptId = second.attempt.parse().expect("id");
        complete_attempt_ok(
            &handle,
            &clock,
            worker.key,
            attempt,
            &mut watch,
            1,
            Some(CompletionPayload {
                exit_code: 3,
                ..CompletionPayload::default()
            }),
        )
        .await;

        let finished = only_line("lc", "finished");
        assert_eq!(finished["outcome"], "completed");
        assert_eq!(finished["status"], "OK");
        assert_eq!(finished["exit_code"], "3");
        assert_eq!(finished["attempts"], "2");
        assert!(!finished.contains_key("kind"), "{finished:?}");
        assert!(!finished.contains_key("cause"), "{finished:?}");
        assert_eq!(logged("lc", "dispatched").len(), 2);
        assert_eq!(logged("lc", "attempt_ended").len(), 2);

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_gate_dispatch_is_guaranteed_and_two_requeues_in_one_batch_log_two_causes() {
        let (handle, task, _clock) = controller_with_clock();
        let mut worker = handle
            .register_worker(worker_reg("i-two", 7))
            .await
            .expect("register");
        let with_floor = |mut spec: ExecuteSpec| {
            spec.request
                .platform_properties
                .insert(property::CPU_MILLICORES.to_owned(), "2000".to_owned());
            spec
        };
        let _first = handle
            .execute(with_floor(execute_from_client(
                "rq",
                "operations/rq-first",
                b"rq-1",
                250,
            )))
            .await
            .expect("execute");
        let _second = handle
            .execute(with_floor(execute_from_client(
                "rq",
                "operations/rq-second",
                b"rq-2",
                250,
            )))
            .await
            .expect("execute");
        next_assign(&mut worker).await;
        next_assign(&mut worker).await;
        let dispatched = logged("rq", "dispatched");
        assert_eq!(dispatched.len(), 2);
        assert!(
            dispatched.iter().all(|line| line["guaranteed"] == "true"),
            "gate actions are guaranteed their CPU: {dispatched:?}"
        );

        // One worker loss requeues both in one batch, before anything is drained.
        handle.worker_lost(worker.key).await.expect("lost");
        sync(&handle).await;

        let requeued = logged("rq", "requeued");
        assert_eq!(requeued.len(), 2, "{requeued:?}");
        assert!(requeued.iter().all(|line| line["cause"] == "worker_loss"));
        assert!(
            requeued.iter().all(|line| !line.contains_key("reason")),
            "only a decline has a reason: {requeued:?}"
        );
        let operations: std::collections::BTreeSet<_> = requeued
            .iter()
            .map(|line| line["operation"].clone())
            .collect();
        assert_eq!(operations.len(), 2, "one line per operation");

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_decline_logs_why_the_worker_refused() {
        for (reason, label) in [
            (gang_scheduler::DeclineReason::CpuPressure, "cpu_pressure"),
            (gang_scheduler::DeclineReason::DiskShortage, "disk_shortage"),
            (gang_scheduler::DeclineReason::Draining, "draining"),
        ] {
            let (handle, task, _clock) = controller_with_clock();
            let subject = format!("dc-{label}");
            let mut worker = handle
                .register_worker(worker_reg(&format!("i-{subject}"), 9))
                .await
                .expect("register");
            let _watch = handle
                .execute(execute_from_client(
                    &subject,
                    &format!("operations/{subject}"),
                    subject.as_bytes(),
                    250,
                ))
                .await
                .expect("execute");
            let assign = next_assign(&mut worker).await;
            handle
                .worker_event(
                    worker.key,
                    WorkerEvent::Decline {
                        attempt_id: assign.attempt.parse().expect("id"),
                        reason,
                    },
                )
                .await
                .expect("decline");
            sync(&handle).await;
            let requeued = only_line(&subject, "requeued");
            assert_eq!(requeued["cause"], "decline", "{requeued:?}");
            assert_eq!(requeued["reason"], label, "{requeued:?}");
            handle.shutdown().await.expect("shutdown");
            task.await.expect("actor joined");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_attempt_past_its_deadline_logs_its_status_and_failure_kind() {
        let (handle, task, clock) = controller_with_policy(SchedulerPolicy {
            worker_timeout: Duration::from_hours(3),
            ..test_policy()
        });
        let mut worker = handle
            .register_worker(worker_reg("i-deadline", 5))
            .await
            .expect("register");
        let mut watch = handle
            .execute(execute_from_client("dl", "operations/dl-run", b"dl", 100))
            .await
            .expect("execute");
        let assign = next_assign(&mut worker).await;
        handle
            .worker_event(
                worker.key,
                WorkerEvent::Accept {
                    attempt_id: assign.attempt.parse().expect("id"),
                },
            )
            .await
            .expect("accept");
        watch.changed().await.expect("executing");

        // The attempt budget is 30 s from the dispatch.
        clock.advance(Duration::from_secs(30));
        let failed = watch.changed().await.expect("failed");
        assert!(
            matches!(failed.update, OperationUpdate::Failed(_)),
            "{:?}",
            failed.update
        );

        let finished = only_line("dl", "finished");
        assert_eq!(finished["outcome"], "failed");
        assert_eq!(finished["status"], "DEADLINE_EXCEEDED");
        assert_eq!(finished["kind"], "deadline_exceeded");
        assert!(!finished.contains_key("cause"), "{finished:?}");

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    /// A worker running a 6 GiB action, and a second 6 GiB action waiting for it.
    async fn blocked_operation(
        invocation: &str,
        policy: SchedulerPolicy,
    ) -> (
        Started,
        crate::actor::RegisteredWorker,
        AttemptId,
        OperationWatch,
    ) {
        let (handle, task, clock) = controller_with_policy(policy);
        let mut worker = handle
            .register_worker(worker_reg("i-blocked", 6))
            .await
            .expect("register");
        let running = ExecuteSpec {
            request: sized_request(&format!("operations/{invocation}-run"), 6),
            ..execute_from_client(
                invocation,
                &format!("operations/{invocation}-run"),
                b"run",
                100,
            )
        };
        let _running = handle.execute(running).await.expect("execute");
        let attempt = next_assign(&mut worker).await.attempt.parse().expect("id");
        let waiting = ExecuteSpec {
            request: sized_request(&format!("operations/{invocation}-wait"), 6),
            ..execute_from_client(
                invocation,
                &format!("operations/{invocation}-wait"),
                b"wait",
                100,
            )
        };
        let waiting = handle.execute(waiting).await.expect("execute");
        ((handle, task, clock), worker, attempt, waiting)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_blocked_operation_logs_its_reason_once_and_still_queued_only_at_the_interval() {
        let ((handle, task, clock), _worker, _attempt, waiting) =
            blocked_operation("bq", patient_policy()).await;
        let operation = waiting.name().to_string();
        let pending = only_line("bq", "pending");
        assert_eq!(pending["operation"], operation);
        assert_eq!(pending["reason"], "no_fitting_worker");
        assert_eq!(pending["queued_age_ms"], "0");
        assert_eq!(pending["tier"], "interactive");
        assert!(!pending.contains_key("holder"), "{pending:?}");

        let still_queued = || logged("bq", "still_queued").len();
        let minutes = Duration::from_mins;
        clock.advance(minutes(4));
        sync(&handle).await;
        assert_eq!(still_queued(), 0, "not before the interval");
        clock.advance(minutes(1));
        sync(&handle).await;
        assert_eq!(still_queued(), 1, "once the interval has passed");
        let line = only_line("bq", "still_queued");
        assert_eq!(line["operation"], operation);
        assert_eq!(line["reason"], "no_fitting_worker");
        assert_eq!(line["queued_age_ms"], "300000");
        clock.advance(minutes(4));
        sync(&handle).await;
        assert_eq!(still_queued(), 1, "not faster than the interval");
        clock.advance(minutes(1));
        sync(&handle).await;
        assert_eq!(still_queued(), 2);

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn operations_requeued_after_an_empty_sweep_are_still_logged_at_the_interval() {
        let (handle, task, clock) = controller_with_policy(patient_policy());
        let mut worker = handle
            .register_worker(worker_reg("i-empty", 8))
            .await
            .expect("register");
        let _running = handle
            .execute(execute_from_client("es", "operations/es-run", b"es", 100))
            .await
            .expect("execute");
        next_assign(&mut worker).await;

        // The sweep finds nothing queued; the worker is lost at the same instant, and the
        // operation is queued again.
        clock.advance(Duration::from_mins(5));
        sync(&handle).await;
        handle.worker_lost(worker.key).await.expect("lost");
        sync(&handle).await;
        assert_eq!(logged("es", "requeued").len(), 1);
        assert!(logged("es", "still_queued").is_empty());

        clock.advance(Duration::from_mins(5));
        sync(&handle).await;

        assert_eq!(
            logged("es", "still_queued").len(),
            1,
            "a requeue after an empty sweep must not go silent"
        );

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_held_by_pending_operation_logs_its_holder() {
        capture_operation_logs();
        let (handle, task, _clock) = controller_with_policy(patient_policy());
        let mut worker = handle
            .register_worker(worker_reg("i-held", 8))
            .await
            .expect("register");

        let _running = handle
            .execute(ExecuteSpec {
                request: sized_request("operations/hb-run", 6),
                ..execute_from_client("hb", "operations/hb-run", b"hb-run", 100)
            })
            .await
            .expect("execute running");
        next_assign(&mut worker).await;

        let holder = handle
            .execute(ExecuteSpec {
                request: sized_request("operations/hb-gate", 8),
                ..execute_from_client("hb", "operations/hb-gate", b"hb-gate", 250)
            })
            .await
            .expect("execute gate");
        let waiting = handle
            .execute(ExecuteSpec {
                request: sized_request("operations/hb-wait", 1),
                ..execute_from_client("hb", "operations/hb-wait", b"hb-wait", 100)
            })
            .await
            .expect("execute waiting");
        sync(&handle).await;

        let pending = logged("hb", "pending")
            .into_iter()
            .find(|event| {
                event
                    .get("operation")
                    .is_some_and(|op| op == waiting.name().as_str())
            })
            .expect("pending line for held_by waiter");
        assert_eq!(pending.get("reason").map(String::as_str), Some("held_by"));
        assert_eq!(
            pending.get("holder").map(String::as_str),
            Some(holder.name().as_str())
        );

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    async fn finish_attempt_with_psi(
        handle: &ControllerHandle,
        worker: WorkerKey,
        id: AttemptId,
        cpu_pressure: Option<Duration>,
        io_pressure: Option<Duration>,
    ) {
        handle
            .worker_event(
                worker,
                WorkerEvent::Executed(WorkerExecuted {
                    attempt_id: id.clone(),
                    usage: AttemptUsage {
                        cpu_pressure,
                        io_pressure,
                        cpu_time: Some(Duration::from_secs(1)),
                        wall_time: Duration::from_secs(1),
                        ..AttemptUsage::default()
                    },
                    termination: Termination::Exited,
                    side_channel_memory_failure: false,
                }),
            )
            .await
            .expect("executed");
        handle
            .worker_event(
                worker,
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id: id,
                    status: CompletionStatus::Ok,
                    execution_timestamps: None,
                }),
            )
            .await
            .expect("completed");
    }

    async fn start_attempt_on(
        handle: &ControllerHandle,
        worker: &mut RegisteredWorker,
        op: &str,
        seed: &[u8],
    ) -> (OperationWatch, String, AttemptId) {
        let watch = handle
            .execute(execute_from_client("psi", op, seed, 100))
            .await
            .expect("execute");
        let assign = next_assign(worker).await;
        let id: AttemptId = assign.attempt.parse().expect("attempt id");
        handle
            .worker_event(
                worker.key,
                WorkerEvent::Accept {
                    attempt_id: id.clone(),
                },
            )
            .await
            .expect("accept");
        (watch, assign.operation, id)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn attempt_ended_logs_io_pressure_only_when_present() {
        capture_operation_logs();
        let (handle, task, _clock) = controller_with_policy(test_policy());
        let mut worker = handle
            .register_worker(worker_reg("i-io", 9))
            .await
            .expect("register");
        let mut ops = Vec::new();
        for (name, seed, io) in [
            ("operations/io-1", b"io-1", Some(Duration::from_secs(22))),
            ("operations/io-2", b"io-2", Some(Duration::ZERO)),
            ("operations/io-3", b"io-3", None),
        ] {
            let (_watch, op, id) = start_attempt_on(&handle, &mut worker, name, seed).await;
            finish_attempt_with_psi(&handle, worker.key, id, None, io).await;
            ops.push(op);
        }
        sync(&handle).await;

        let ended = logged("psi", "attempt_ended");
        let line_for = |op: &str| {
            ended
                .iter()
                .find(|event| event.get("operation").is_some_and(|name| name == op))
                .unwrap_or_else(|| panic!("missing attempt_ended for {op}: {ended:?}"))
        };
        assert_eq!(
            line_for(&ops[0]).get("io_pressure_ms").map(String::as_str),
            Some("22000")
        );
        assert_eq!(
            line_for(&ops[1]).get("io_pressure_ms").map(String::as_str),
            Some("0")
        );
        let unmeasured = line_for(&ops[2]);
        assert!(
            !unmeasured.contains_key("io_pressure_ms"),
            "absent PSI must omit io_pressure_ms, never log 0: {unmeasured:?}"
        );
        assert!(
            !unmeasured.contains_key("cpu_pressure_ms"),
            "the two pressures are independent: {unmeasured:?}"
        );

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn attempt_ended_logs_cpu_pressure_only_when_present_and_coresident_count() {
        capture_operation_logs();
        let (handle, task, _clock) = controller_with_policy(test_policy());
        let mut worker = handle
            .register_worker(worker_reg("i-psi", 8))
            .await
            .expect("register");

        // Two overlapping attempts on the same worker: positive PSI and explicit zero PSI.
        let (_w1, op1, id1) =
            start_attempt_on(&handle, &mut worker, "operations/psi-1", b"psi-1").await;
        let (_w2, op2, id2) =
            start_attempt_on(&handle, &mut worker, "operations/psi-2", b"psi-2").await;
        finish_attempt_with_psi(
            &handle,
            worker.key,
            id1,
            Some(Duration::from_millis(75)),
            None,
        )
        .await;
        finish_attempt_with_psi(&handle, worker.key, id2, Some(Duration::ZERO), None).await;

        // Third attempt runs alone with PSI absent (None): cpu_pressure_ms must be omitted.
        let (_w3, op3, id3) =
            start_attempt_on(&handle, &mut worker, "operations/psi-3", b"psi-3").await;
        finish_attempt_with_psi(&handle, worker.key, id3, None, None).await;
        sync(&handle).await;

        let ended = logged("psi", "attempt_ended");
        let line_for = |op: &str| {
            ended
                .iter()
                .find(|event| event.get("operation").is_some_and(|name| name == op))
                .unwrap_or_else(|| panic!("missing attempt_ended for {op}: {ended:?}"))
        };

        let first = line_for(&op1);
        assert_eq!(first.get("cpu_pressure_ms").map(String::as_str), Some("75"));
        assert_eq!(
            first.get("coresident_attempts").map(String::as_str),
            Some("1")
        );

        let second = line_for(&op2);
        assert_eq!(second.get("cpu_pressure_ms").map(String::as_str), Some("0"));
        assert_eq!(
            second.get("coresident_attempts").map(String::as_str),
            Some("1")
        );

        let third = line_for(&op3);
        assert!(
            !third.contains_key("cpu_pressure_ms"),
            "absent PSI must omit cpu_pressure_ms, never log 0: {third:?}"
        );
        assert_eq!(
            third.get("coresident_attempts").map(String::as_str),
            Some("0")
        );

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn admission_refusals_are_counted_by_typed_reason() {
        use gang_scheduler::AdmissionError;
        use opentelemetry::metrics::MeterProvider as _;

        let exports = Exports::default();
        let provider = exports.provider();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(5_000)));
        let runtime = ControllerRuntime {
            meter: provider.meter("gang.scheduler"),
            ..crate::actor::test_runtime()
        };
        let (handle, task) = spawn_controller(
            make_scheduler(test_policy()),
            clock,
            ActorConfig::default(),
            LearnedSlot::empty(),
            runtime,
        );

        let request = |name: &str, properties: BTreeMap<String, String>| {
            let mut req = exec_req(name, name.as_bytes(), 100);
            req.platform_properties = properties;
            ExecuteSpec::new(req)
        };

        let unpinned = handle
            .execute(request(
                "operations/unpinned",
                BTreeMap::from([("ISA".to_owned(), "x86-64".to_owned())]),
            ))
            .await
            .expect_err("unpinned refused");
        assert!(matches!(
            unpinned,
            ControllerExecuteError::Execute(ExecuteError::Admission(AdmissionError::Refused(
                gang_types::Refusal::Unpinned
            )))
        ));

        let unknown_identity = handle
            .execute(request(
                "operations/unknown",
                BTreeMap::from([
                    ("ISA".to_owned(), "x86-64".to_owned()),
                    (
                        gang_types::property::ACTION_ENVIRONMENT.to_owned(),
                        "host:retired".to_owned(),
                    ),
                ]),
            ))
            .await
            .expect_err("unknown identity refused");
        assert!(matches!(
            unknown_identity,
            ControllerExecuteError::Execute(ExecuteError::Admission(AdmissionError::Refused(
                gang_types::Refusal::Environment { .. }
            )))
        ));

        let invalid_identity = handle
            .execute(request(
                "operations/invalid",
                BTreeMap::from([
                    ("ISA".to_owned(), "x86-64".to_owned()),
                    (
                        gang_types::property::ACTION_ENVIRONMENT.to_owned(),
                        "identity-roots-v1".to_owned(),
                    ),
                ]),
            ))
            .await
            .expect_err("legacy label refused as invalid");
        assert!(matches!(
            invalid_identity,
            ControllerExecuteError::Execute(ExecuteError::Admission(AdmissionError::Refused(
                gang_types::Refusal::InvalidEnvironment { .. }
            )))
        ));

        provider.force_flush().expect("flush");
        let refusals = |reason: &str| {
            exports
                .0
                .lock()
                .iter()
                .flatten()
                .filter(|point| {
                    point.name == "gang.scheduler.admission.refusals"
                        && point.attributes.get("reason").map(String::as_str) == Some(reason)
                })
                .map(|point| match point.value {
                    Reading::Count(count) => count,
                    Reading::Seconds(_) => 0,
                })
                .sum::<u64>()
        };
        assert_eq!(refusals("unpinned"), 1);
        assert_eq!(refusals("unknown_identity"), 1);
        assert_eq!(refusals("invalid_identity"), 1);

        handle.shutdown().await.expect("shutdown");
        task.await.expect("actor joined");
        let _ = provider.shutdown();
    }
}
