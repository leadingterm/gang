use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures::future::BoxFuture;
use gang_clock::{Clock, Interval, Tick, Timestamp};
use gang_config::{Fleets, PluginSet, WorkerLifecycleConfig};
use gang_spi::{
    ApplyRecords, ExpiringRecordPort, Fence, FleetIncarnation, Lease, LeaseLapsed, PortError,
    ProvisionerPort, Record, RecordChange, RecordId, RecordKey, RecordKind, RecordVersion,
    RecoveryHealth, RecoveryMember, Rejection, RemovalCause, RemovalIntent, RemovalProgress,
    RetirementSupport, TerminationMode, WorkerAdmission,
};
use gang_types::{Ec2InstanceArn, FleetName, InstanceId, NonZeroDuration};
use opentelemetry::KeyValue;
use opentelemetry::metrics::Counter;
use serde::{Deserialize, Serialize};

use crate::core::Core;
use crate::deployment::Deployment;
use crate::records::{self, RecordOrder, Stored};

pub(crate) struct Presence {
    pub(crate) at: Tick,
    pub(crate) wall: Timestamp,
    pub(crate) live: HashSet<(FleetName, InstanceId)>,
}

type RecoveryKey = (FleetName, InstanceId, Timestamp);

struct ObservedAbsence {
    since: Tick,
    stranded: Option<(RemovalCause, Tick)>,
}

impl ObservedAbsence {
    fn observe_stranded(
        &mut self,
        reason: Option<RemovalCause>,
        at: Tick,
        limit: Duration,
    ) -> Option<(RemovalCause, Duration)> {
        let previous = std::mem::replace(&mut self.stranded, reason.map(|reason| (reason, at)));
        let (previous_reason, previous_at) = previous?;
        let elapsed = at.saturating_duration_since(previous_at);
        (reason == Some(previous_reason) && !elapsed.is_zero() && elapsed <= limit)
            .then_some((previous_reason, elapsed))
    }
}

fn observe_absence<'a>(
    absence: &'a mut HashMap<RecoveryKey, ObservedAbsence>,
    member: RecoveryKey,
    presence: Option<&Presence>,
    now: Tick,
    freshness: Duration,
) -> Option<(Tick, Timestamp, &'a mut ObservedAbsence)> {
    let presence = presence?;
    if now.saturating_duration_since(presence.at) > freshness {
        return None;
    }
    if presence
        .live
        .contains(&(member.0.clone(), member.1.clone()))
    {
        absence.remove(&member);
        return None;
    }
    let observation = absence.entry(member).or_insert(ObservedAbsence {
        since: presence.at,
        stranded: None,
    });
    Some((presence.at, presence.wall, observation))
}

fn stranded_reason(cause: RemovalCause) -> Option<&'static str> {
    match cause {
        RemovalCause::ProviderDead => Some("provider_dead"),
        RemovalCause::NeverRegistered => Some("never_registered"),
        _ => None,
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum State {
    Serving { registered_at: Timestamp },
    Retiring(RemovalIntent),
    Removed,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct WorkerRecord {
    pub(crate) incarnation: FleetIncarnation,
    pub(crate) state: State,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) retiring_at: Option<Timestamp>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum LifecycleError {
    #[error("worker incarnation is retiring or removed")]
    Retired,
    #[error("worker lifecycle changed during authorization")]
    Changed,
}

pub(crate) struct WorkerLifecycle {
    order: Arc<RecordOrder>,
    lease: OnceLock<Lease>,
    fence: Fence,
    clock: Arc<dyn Clock>,
    settings: WorkerLifecycleConfig,
    retirements: Counter<u64>,
    losses: Counter<u64>,
    unbound_sessions: Counter<u64>,
    retirement_unsupported: Counter<u64>,
    stranded_capacity: Counter<f64>,
    decode_failures: Counter<u64>,
}

pub(crate) struct AdmissionGate<D: Deployment> {
    pub(crate) core: Arc<Core<D>>,
    pub(crate) provisioner: Arc<D::Provisioner>,
    pub(crate) lifecycle: Arc<WorkerLifecycle>,
}

impl<D: Deployment> WorkerAdmission for AdmissionGate<D> {
    fn admit<'a>(
        &'a self,
        fleet: &'a FleetName,
        instance: &'a InstanceId,
        identity: Option<&'a Ec2InstanceArn>,
        retirement: RetirementSupport,
    ) -> BoxFuture<'a, Result<RecordVersion, PortError>> {
        Box::pin(async move {
            if retirement == RetirementSupport::Unsupported {
                self.lifecycle.retirement_unsupported.add(1, &[]);
                tracing::warn!(
                    %fleet,
                    %instance,
                    "worker refused: it does not negotiate irreversible retirement"
                );
                return Err(PortError::refused(Rejection::RetirementUnsupported));
            }
            self.lifecycle.lease()?;
            let incarnation = self
                .provisioner
                .prepare_worker(&self.lifecycle.fence, fleet, instance, identity)
                .await?;
            let version = self
                .lifecycle
                .admit(&self.core.host.repository, incarnation)
                .await?;
            if identity.is_none() {
                self.lifecycle.unbound_sessions.add(1, &[]);
            }
            Ok(version)
        })
    }
}

impl WorkerLifecycle {
    pub(crate) fn new(
        order: Arc<RecordOrder>,
        fence: Fence,
        clock: Arc<dyn Clock>,
        settings: WorkerLifecycleConfig,
    ) -> Self {
        let meter = opentelemetry::global::meter("gang.control");
        Self {
            order,
            lease: OnceLock::new(),
            fence,
            clock,
            settings,
            retirements: meter.u64_counter("gang.control.worker.retirements").build(),
            losses: meter.u64_counter("gang.control.worker.losses").build(),
            unbound_sessions: meter
                .u64_counter("gang.control.worker.unbound_sessions")
                .build(),
            retirement_unsupported: meter
                .u64_counter("gang.control.worker.retirement_unsupported")
                .with_unit("{session}")
                .with_description(
                    "Worker sessions refused at admission because they did not negotiate irreversible retirement",
                )
                .build(),
            stranded_capacity: meter
                .f64_counter("gang.control.worker.stranded_capacity")
                .with_unit("s")
                .build(),
            decode_failures: meter
                .u64_counter("gang.control.worker.lifecycle_decode_failures")
                .build(),
        }
    }

    pub(crate) fn start(&self, lease: Lease) {
        let _ = self.lease.set(lease);
    }

    fn lease(&self) -> Result<&Lease, PortError> {
        self.lease
            .get()
            .filter(|lease| self.fence.active_epoch() == Some(lease.epoch))
            .ok_or_else(|| LeaseLapsed.into())
    }

    pub(crate) async fn store_rollout<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        change: RecordChange<'_>,
        now: Timestamp,
    ) -> Result<(), PortError> {
        let lease = self.lease()?;
        let outcome = self
            .fence
            .run(async |held| {
                held.check()?;
                self.order.apply(repository, lease, now, &[change]).await
            })
            .await
            .map_err(PortError::from)?;
        if outcome != ApplyRecords::Applied {
            return Err(LeaseLapsed.into());
        }
        Ok(())
    }

    pub(crate) async fn status<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        incarnation: &FleetIncarnation,
    ) -> Result<Option<Stored<WorkerRecord>>, PortError> {
        records::get(repository, &record_key(incarnation)?, self.clock.wall()).await
    }

    /// Whether the incarnation's retirement is already committed or finished.
    pub(crate) async fn retirement_committed<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        incarnation: &FleetIncarnation,
    ) -> Result<bool, PortError> {
        Ok(self
            .status(repository, incarnation)
            .await?
            .is_some_and(|record| !matches!(record.value.state, State::Serving { .. })))
    }

    pub(crate) async fn timed_retirements<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        into: &mut Vec<(FleetIncarnation, Timestamp)>,
    ) -> Result<(), PortError> {
        let mut cursor = None;
        let mut page = Vec::new();
        loop {
            cursor = self.read_page(repository, cursor, &mut page).await?;
            for (id, _) in page.drain(..) {
                let key = RecordKey {
                    kind: RecordKind::WorkerLifecycle,
                    id,
                };
                if let Some(record) = self.load_retirement(repository, &key).await?
                    && let Some(at) = record.value.retiring_at
                {
                    into.push((record.value.incarnation, at));
                }
            }
            if cursor.is_none() {
                return Ok(());
            }
        }
    }

    async fn load_retirement<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        key: &RecordKey,
    ) -> Result<Option<Stored<WorkerRecord>>, PortError> {
        let now = self.clock.wall();
        let Some(raw) = repository.get(key, now).await? else {
            return Ok(None);
        };
        let mut value: WorkerRecord = match serde_json::from_slice(&raw.body) {
            Ok(value) => value,
            Err(error) => {
                self.decode_failures.add(1, &[]);
                tracing::warn!(?key, %error, "cannot decode worker lifecycle record");
                return Ok(None);
            }
        };
        let State::Retiring(_) = value.state else {
            return Ok(None);
        };
        let mut version = raw.version;
        if value.retiring_at.is_none() {
            value.retiring_at = Some(now);
            let Some(updated) = self
                .write_transition(repository, *key, Some(version), &value, now)
                .await?
            else {
                return Ok(None);
            };
            version = updated;
        }
        Ok(Some(Stored {
            value,
            version,
            expires_at: raw.expires_at,
        }))
    }

    pub(crate) async fn admit<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        incarnation: FleetIncarnation,
    ) -> Result<RecordVersion, PortError> {
        self.lease()?;
        let current = self.status(repository, &incarnation).await?;
        if current
            .as_ref()
            .is_some_and(|record| !matches!(record.value.state, State::Serving { .. }))
        {
            return Err(PortError::unavailable(LifecycleError::Retired));
        }
        let state = State::Serving {
            registered_at: self.clock.wall(),
        };
        self.transition(
            repository,
            incarnation,
            current.map(|record| record.version),
            state,
        )
        .await?
        .ok_or_else(|| PortError::unavailable(LifecycleError::Changed))
    }

    pub(crate) async fn can_resume<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        incarnation: &FleetIncarnation,
    ) -> Result<bool, PortError> {
        let lease = self.lease()?;
        let outcome = self
            .fence
            .run(async |held| {
                held.check()?;
                self.order
                    .apply(repository, lease, self.clock.wall(), &[])
                    .await
            })
            .await
            .map_err(PortError::from)?;
        if outcome != ApplyRecords::Applied {
            return Err(LeaseLapsed.into());
        }
        Ok(self
            .status(repository, incarnation)
            .await?
            .is_some_and(|record| matches!(record.value.state, State::Serving { .. })))
    }

    pub(crate) async fn retire<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        incarnation: FleetIncarnation,
        observed_serving: Option<RecordVersion>,
        intent: RemovalIntent,
    ) -> Result<bool, PortError> {
        if self.lease()?.epoch != intent.epoch {
            return Err(LeaseLapsed.into());
        }
        let current = self.status(repository, &incarnation).await?;
        let authorized = match (intent.cause, current.as_ref(), observed_serving) {
            (RemovalCause::NeverRegistered | RemovalCause::ProviderDead, None, None) => true,
            (RemovalCause::NeverRegistered, _, _) => false,
            (_, Some(record), Some(version)) => {
                record.version == version && matches!(record.value.state, State::Serving { .. })
            }
            _ => false,
        };
        if !authorized {
            return Ok(false);
        }
        let committed = self
            .transition(
                repository,
                incarnation,
                observed_serving,
                State::Retiring(intent),
            )
            .await?
            .is_some();
        if committed {
            let (instrument, reason) = match intent.cause {
                RemovalCause::Acknowledged => (&self.retirements, "ack"),
                RemovalCause::ProviderDead => (&self.losses, "provider_dead"),
                RemovalCause::NeverRegistered => (&self.losses, "never_registered"),
                RemovalCause::SpotInterruption => (&self.losses, "spot_interruption"),
            };
            instrument.add(1, &[KeyValue::new("reason", reason)]);
            tracing::info!(reason, "worker retirement committed");
        }
        Ok(committed)
    }

    pub(crate) async fn run<P, F, R>(
        &self,
        fleets: &Fleets<P>,
        provisioner: &F,
        repository: &R,
        presence: tokio::sync::watch::Receiver<Option<Presence>>,
        interval: NonZeroDuration,
        start: Tick,
    ) -> Infallible
    where
        P: PluginSet<FleetOptions = F::FleetOptions>,
        F: ProvisionerPort,
        R: ExpiringRecordPort,
    {
        let recovery =
            self.discover_failures(fleets, provisioner, repository, presence, interval, start);
        let removal = self.finish_retirements(fleets, provisioner, repository, interval, start);
        let cleanup = self.reap_missing_workers(provisioner, repository, interval, start);
        tokio::select! { never = recovery => never, never = removal => never, never = cleanup => never }
    }

    async fn discover_failures<P, F, R>(
        &self,
        fleets: &Fleets<P>,
        provisioner: &F,
        repository: &R,
        presence: tokio::sync::watch::Receiver<Option<Presence>>,
        interval: NonZeroDuration,
        start: Tick,
    ) -> Infallible
    where
        P: PluginSet<FleetOptions = F::FleetOptions>,
        F: ProvisionerPort,
        R: ExpiringRecordPort,
    {
        let Some(grace) = provisioner.registration_grace() else {
            return std::future::pending().await;
        };
        let mut ticks = Interval::new(self.clock.as_ref(), start, interval);
        let mut absent = HashMap::new();
        let mut observed = Vec::new();
        let freshness = interval.get().saturating_mul(2);
        loop {
            ticks.tick().await;
            let mut current = HashSet::new();
            for fleet in fleets.iter() {
                if let Err(error) = provisioner
                    .recovery_members(fleet.fleet(), &mut observed)
                    .await
                {
                    tracing::warn!(%error, fleet = %fleet.policy.name, "cannot observe worker recovery candidates");
                    continue;
                }
                for member in observed.drain(..) {
                    let id = (
                        member.incarnation.fleet.clone(),
                        member.incarnation.instance.clone(),
                        member.incarnation.launched_at,
                    );
                    current.insert(id.clone());
                    let Some((at, wall, observation)) = observe_absence(
                        &mut absent,
                        id,
                        presence.borrow().as_ref(),
                        self.clock.monotonic(),
                        freshness,
                    ) else {
                        continue;
                    };
                    let no_stream_for = at.saturating_duration_since(observation.since);
                    let stranded = match self
                        .recover(repository, member, wall, no_stream_for, grace)
                        .await
                    {
                        Ok(cause) => cause,
                        Err(error) => {
                            tracing::warn!(%error, "cannot authorize worker recovery");
                            None
                        }
                    };
                    if let Some((cause, elapsed)) =
                        observation.observe_stranded(stranded, at, freshness)
                        && let Some(reason) = stranded_reason(cause)
                    {
                        self.stranded_capacity
                            .add(elapsed.as_secs_f64(), &[KeyValue::new("reason", reason)]);
                    }
                }
            }
            absent.retain(|id, _| current.contains(id));
        }
    }

    async fn recover<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        member: RecoveryMember,
        wall: Timestamp,
        no_stream_for: Duration,
        grace: NonZeroDuration,
    ) -> Result<Option<RemovalCause>, PortError> {
        let epoch = self.lease()?.epoch;
        if member.health == RecoveryHealth::Healthy && no_stream_for < grace.get() {
            return Ok(None);
        }
        let current = self.status(repository, &member.incarnation).await?;
        let age = wall.saturating_duration_since(member.incarnation.launched_at);
        let lost_stream_grace = self.settings.lost_stream_grace.get();
        let cause = match (
            member.health,
            current.as_ref().map(|record| record.value.state),
        ) {
            (RecoveryHealth::Healthy, None) if age >= grace.get() => RemovalCause::NeverRegistered,
            (RecoveryHealth::Dead, None) if age >= lost_stream_grace => RemovalCause::ProviderDead,
            (RecoveryHealth::Dead, Some(State::Serving { registered_at }))
                if no_stream_for >= lost_stream_grace
                    && wall.saturating_duration_since(registered_at) >= lost_stream_grace =>
            {
                RemovalCause::ProviderDead
            }
            (_, Some(State::Retiring(intent))) if stranded_reason(intent.cause).is_some() => {
                return Ok(Some(intent.cause));
            }
            _ => return Ok(None),
        };
        let intent = RemovalIntent {
            epoch,
            mode: TerminationMode::Replace,
            cause,
        };
        let committed = self
            .retire(
                repository,
                member.incarnation,
                current.map(|record| record.version),
                intent,
            )
            .await?;
        Ok(committed.then_some(cause))
    }

    async fn reap_missing_workers<F: ProvisionerPort, R: ExpiringRecordPort>(
        &self,
        provisioner: &F,
        repository: &R,
        interval: NonZeroDuration,
        start: Tick,
    ) -> Infallible {
        let Some(grace) = provisioner.registration_grace() else {
            return std::future::pending().await;
        };
        let mut ticks = Interval::new(self.clock.as_ref(), start, interval);
        let mut cursor = None;
        let mut page = Vec::new();
        let mut missing = HashMap::new();
        loop {
            ticks.tick().await;
            let now = self.clock.monotonic();
            let result = self
                .read_page_of_kind(repository, RecordKind::WorkerLifecycle, cursor, &mut page)
                .await;
            let Ok(next) = result else {
                missing.clear();
                continue;
            };
            cursor = next;
            for (id, record) in page.drain(..) {
                let Ok(worker) = serde_json::from_slice::<WorkerRecord>(&record.body) else {
                    missing.remove(&id);
                    continue;
                };
                if !matches!(worker.state, State::Serving { .. })
                    || !matches!(
                        provisioner
                            .confirms_worker_absent(&worker.incarnation)
                            .await,
                        Ok(true)
                    )
                {
                    missing.remove(&id);
                    continue;
                }
                let (version, since) = missing.entry(id).or_insert((record.version, now));
                if *version != record.version {
                    *version = record.version;
                    *since = now;
                }
                if now.saturating_duration_since(*since) < grace.get() {
                    continue;
                }
                if let Err(error) = self
                    .transition(
                        repository,
                        worker.incarnation,
                        Some(record.version),
                        State::Removed,
                    )
                    .await
                {
                    tracing::warn!(%error, "cannot collect a missing worker lifecycle record");
                    continue;
                }
                missing.remove(&id);
            }
        }
    }

    async fn finish_retirements<P, F, R>(
        &self,
        fleets: &Fleets<P>,
        provisioner: &F,
        repository: &R,
        interval: NonZeroDuration,
        start: Tick,
    ) -> Infallible
    where
        P: PluginSet<FleetOptions = F::FleetOptions>,
        F: ProvisionerPort,
        R: ExpiringRecordPort,
    {
        let mut ticks = Interval::new(self.clock.as_ref(), start, interval);
        let mut cursor = None;
        let mut page = Vec::new();
        loop {
            ticks.tick().await;
            let next = self.read_page(repository, cursor, &mut page).await;
            match next {
                Ok(next) => cursor = next,
                Err(error) => {
                    tracing::warn!(%error, "cannot read committed worker retirements");
                    continue;
                }
            }
            for (id, _) in page.drain(..) {
                let key = RecordKey {
                    kind: RecordKind::WorkerLifecycle,
                    id,
                };
                let record = match self.load_retirement(repository, &key).await {
                    Ok(Some(record)) => record,
                    Ok(None) => continue,
                    Err(error) => {
                        tracing::warn!(%error, "cannot load committed worker retirement");
                        continue;
                    }
                };
                let State::Retiring(intent) = record.value.state else {
                    continue;
                };
                let Some(fleet) = fleets
                    .position(&record.value.incarnation.fleet)
                    .and_then(|position| fleets.get(position))
                else {
                    continue;
                };
                match provisioner
                    .reconcile_removal(
                        &self.fence,
                        fleet.fleet(),
                        &record.value.incarnation,
                        intent,
                    )
                    .await
                {
                    Ok(RemovalProgress::Removed) => {
                        if let Err(error) = self.removed(repository, record).await {
                            tracing::warn!(%error, "cannot commit worker removal");
                        }
                    }
                    Ok(RemovalProgress::Pending) => {}
                    Err(error) => {
                        tracing::warn!(%error, instance = %record.value.incarnation.instance, "cannot reconcile worker removal");
                    }
                }
            }
        }
    }

    async fn read_page<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        cursor: Option<RecordId>,
        page: &mut Vec<(RecordId, Record)>,
    ) -> Result<Option<RecordId>, PortError> {
        self.read_page_of_kind(repository, RecordKind::WorkerRetirement, cursor, page)
            .await
    }

    async fn read_page_of_kind<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        kind: RecordKind,
        cursor: Option<RecordId>,
        page: &mut Vec<(RecordId, Record)>,
    ) -> Result<Option<RecordId>, PortError> {
        const SIZE: NonZeroUsize = NonZeroUsize::MIN.saturating_add(31);
        let more = repository
            .records(kind, cursor, SIZE, self.clock.wall(), page)
            .await?;
        if !more {
            return Ok(None);
        }
        page.last()
            .map(|(id, _)| Some(*id))
            .ok_or_else(|| PortError::backend("empty worker lifecycle page"))
    }

    pub(crate) async fn removed<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        record: Stored<WorkerRecord>,
    ) -> Result<(), PortError> {
        if matches!(record.value.state, State::Retiring(_)) {
            self.transition(
                repository,
                record.value.incarnation,
                Some(record.version),
                State::Removed,
            )
            .await?;
        }
        Ok(())
    }

    async fn transition<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        incarnation: FleetIncarnation,
        expected: Option<RecordVersion>,
        state: State,
    ) -> Result<Option<RecordVersion>, PortError> {
        let now = self.clock.wall();
        let key = record_key(&incarnation)?;
        let value = WorkerRecord {
            incarnation,
            state,
            retiring_at: matches!(state, State::Retiring(_)).then_some(now),
        };
        self.write_transition(repository, key, expected, &value, now)
            .await
    }

    async fn write_transition<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        key: RecordKey,
        expected: Option<RecordVersion>,
        value: &WorkerRecord,
        now: Timestamp,
    ) -> Result<Option<RecordVersion>, PortError> {
        let lease = self.lease()?;
        let state = value.state;
        let expires_at = if matches!(state, State::Removed) {
            now + self.settings.removed_retention.get()
        } else {
            Timestamp::END_OF_TIME
        };
        let body = serde_json::to_vec(value).map_err(PortError::backend)?;
        let version = RecordVersion::fresh().map_err(PortError::backend)?;
        let conditional = RecordChange::PutIfVersion {
            key,
            expected,
            body: &body,
            expires_at,
        };
        let index = RecordKey {
            kind: RecordKind::WorkerRetirement,
            id: key.id,
        };
        let changes = [
            conditional,
            match state {
                State::Serving { .. } => conditional,
                State::Retiring(_) => RecordChange::Put {
                    key: index,
                    body: b"{}",
                    expires_at,
                },
                State::Removed => RecordChange::Delete { key: index },
            },
        ];
        let changes = if matches!(state, State::Serving { .. }) {
            &changes[..1]
        } else {
            &changes[..]
        };
        let outcome = self
            .fence
            .run(async |held| {
                held.check()?;
                self.order
                    .apply_version(repository, lease, version, now, changes)
                    .await
            })
            .await
            .map_err(PortError::from)?;
        Ok((outcome == ApplyRecords::Applied).then_some(version))
    }
}

fn record_key(incarnation: &FleetIncarnation) -> Result<RecordKey, PortError> {
    let identity = serde_json::to_vec(incarnation).map_err(PortError::backend)?;
    Ok(records::key(RecordKind::WorkerLifecycle, &identity))
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::control::{ControlLoop, ControlPorts, ControlSettings, PassOutcome};
    use gang_clock::TestClock;
    use gang_config::{DashboardConfig, ScalingConfig};
    use gang_reconciler::SourceProfiles;
    use gang_spi::{
        Acquisition, CandidateGeneration, CandidatePriority, ControllerId, FleetInstance,
        FleetSupply, InstanceGeneration, Keeper, LeaderLeasePort, LeaseCandidate, SchedulerPort,
        SchedulerSnapshot, Takeover, WorkerRetirementApproval,
    };
    use gang_testkit::{FakeProvisioner, FakeRepository, FakeScheduler, TestResult, TestSigner};
    use gang_types::InstanceLifecycle;

    use super::*;
    use crate::host::Host;
    use crate::principals::{PrincipalSightings, RevokedPrincipals};
    use crate::security::Security;
    use crate::test_support_deployment::PlainDeployment;

    struct ProductionDrain {
        fleet: &'static str,
        instance: &'static str,
        launch: u64,
        cap: u32,
        surge: bool,
        generation: gang_spi::InstanceGeneration,
    }

    const ARM_DRAIN: ProductionDrain = ProductionDrain {
        fleet: "build-worker-aarch64",
        instance: "i-06ff0fc8a9b7a8289",
        launch: 1_796_487_037_000,
        cap: 4,
        surge: false,
        generation: gang_spi::InstanceGeneration::Stale,
    };
    const X86_DRAIN: ProductionDrain = ProductionDrain {
        fleet: "build-worker-x86-64",
        instance: "i-0423af158d20e0e2d",
        launch: 1_796_481_723_000,
        cap: 12,
        surge: true,
        generation: gang_spi::InstanceGeneration::Stale,
    };

    impl ProductionDrain {
        fn snapshot(
            &self,
            victim: &FleetIncarnation,
            now: Timestamp,
            takeover: bool,
        ) -> TestResult<(gang_spi::FleetSupply, gang_spi::SchedulerSnapshot)> {
            use gang_spi::{
                FleetInstance, FleetSupply, InstanceCordon, InstanceGeneration, SchedulerSnapshot,
            };
            let desired = self.cap + u32::from(self.surge);
            let mut supply = FleetSupply {
                desired,
                requested: Some(desired),
                target_generation: Some(test_generation()),
                ..FleetSupply::default()
            };
            let mut snapshot = SchedulerSnapshot::default();
            for index in 0..desired {
                let instance = if index == 0 {
                    victim.instance.clone()
                } else {
                    InstanceId::try_new(format!("i-{index:017x}"))?
                };
                let standby = takeover && self.surge && index == self.cap;
                let mut worker = rollout_worker(&victim.fleet, &instance, now)?;
                worker.draining = index == 0 && !takeover;
                worker.running_actions = u32::from(index != 0 && !standby);
                worker.placement.standby = standby;
                snapshot.workers.push(worker);
                supply.instances.push(FleetInstance {
                    id: instance,
                    lifecycle: gang_types::InstanceLifecycle::InService,
                    generation: if index == 0 {
                        self.generation
                    } else {
                        InstanceGeneration::Current
                    },
                    launched_at: if index == 0 { victim.launched_at } else { now },
                    release_first: false,
                });
            }
            if !takeover {
                snapshot.cordons.push(InstanceCordon {
                    fleet: 0,
                    instance: Arc::new(victim.instance.clone()),
                    replacing: false,
                });
            }
            let candidates = gang_types::FleetSet::prefix(1)?;
            snapshot.queued = (0..81)
                .map(|_| {
                    let mut demand = crate::test_support::queued_demand(candidates);
                    demand.resources.cpu_millicores = 4_000;
                    demand
                })
                .collect();
            Ok((supply, snapshot))
        }
    }

    async fn production_drain(case: ProductionDrain) -> TestResult {
        let fleets = crate::test_support::fleets_of(vec![(case.fleet, case.cap)]);
        let victim = FleetIncarnation {
            fleet: FleetName::try_new(case.fleet)?,
            instance: InstanceId::try_new(case.instance)?,
            launched_at: Timestamp::from_unix_millis(case.launch),
        };
        for takeover in [false, true]
            .into_iter()
            .filter(|takeover| !takeover || case.generation == InstanceGeneration::Stale)
        {
            let repository = FakeRepository::default();
            let clock = crate::test_support::clock_at(1_796_490_000_000);
            let (leader, lease, keeper) = term(&repository, &clock, "first").await?;
            leader.admit(&repository, victim.clone()).await?;
            let (leader, lease, _keeper) = if takeover {
                keeper.revoke();
                repository.release(&lease).await?;
                term(&repository, &clock, "successor").await?
            } else {
                (leader, lease, keeper)
            };
            let session_version = leader.admit(&repository, victim.clone()).await?;
            let approval = WorkerRetirementApproval {
                instance: Ec2InstanceArn::try_from(
                    format!(
                        "arn:aws:ec2:us-east-1:123456789012:instance/{}",
                        victim.instance
                    )
                    .as_str(),
                )?,
                incarnation: victim.launched_at,
                epoch: lease.epoch,
                session_version,
                evacuation: None,
            };
            let provisioner = FakeProvisioner::default();
            provisioner.require_retirement_approval();
            let scheduler = FakeScheduler::new()?;
            scheduler.set_fleets(vec![victim.fleet.clone()]);
            scheduler.refuse_drain_cancellation(victim.fleet.clone(), victim.instance.clone());
            let (supply, snapshot) = case.snapshot(&victim, clock.wall(), takeover)?;
            provisioner.set_supply(&victim.fleet, supply);
            scheduler.set_snapshot(snapshot);
            let scaling = Arc::new(ScalingConfig {
                max_cordons: 1,
                ..ScalingConfig::default()
            });
            let profiles = SourceProfiles::new(
                &scaling,
                gang_config::ActionsConfig::default().history_window,
            );
            let (presence, _) = tokio::sync::watch::channel(None);
            let ports = ControlPorts {
                provisioner: &provisioner,
                scheduler: &scheduler,
                repository: &repository,
                clock: &clock,
            };
            let control = ControlLoop::new(
                &fleets,
                ControlSettings::new(NonZeroDuration::from_secs(1), &DashboardConfig::default()),
                scaling,
                profiles,
                &ports,
                leader.fence.clone(),
            )
            .with_worker_lifecycle(&leader, presence);
            let expected = if case.surge || takeover {
                TerminationMode::ScaleIn
            } else {
                TerminationMode::Replace
            };
            assert_managed_convergence(
                control, &ports, &leader, &fleets, &victim, approval, expected,
            )
            .await?;
        }
        Ok(())
    }

    type ManagedPorts<'a> =
        ControlPorts<'a, FakeProvisioner, FakeScheduler, FakeRepository, Arc<TestClock>>;
    type ManagedLoop<'a> = ControlLoop<
        'a,
        gang_testkit::TestPlugins,
        FakeProvisioner,
        FakeScheduler,
        FakeRepository,
        Arc<TestClock>,
    >;

    #[tokio::test]
    async fn role_only_victim_waits_for_expiry_then_retires_after_reenrollment() -> TestResult {
        use crate::control_tests::{hub, publisher};

        let case = X86_DRAIN;
        let fleets = crate::test_support::fleets_of(vec![(case.fleet, case.cap)]);
        let victim = FleetIncarnation {
            fleet: FleetName::try_new(case.fleet)?,
            instance: InstanceId::try_new(case.instance)?,
            launched_at: Timestamp::from_unix_millis(case.launch),
        };
        let repository = FakeRepository::default();
        let clock = crate::test_support::clock_at(1_796_490_000_000);
        let (leader, lease, _keeper) = term(&repository, &clock, "leader").await?;
        let first_version = leader.admit(&repository, victim.clone()).await?;
        let provisioner = FakeProvisioner::default();
        provisioner.require_retirement_approval();
        let scheduler = FakeScheduler::new()?;
        scheduler.set_fleets(vec![victim.fleet.clone()]);
        let (supply, mut snapshot) = case.snapshot(&victim, clock.wall(), false)?;
        let certificate_lifetime = fleets.policies()[0].max_drain_wait;
        snapshot.workers[0].placement.instance_bound = Some(false);
        snapshot.workers[0].placement.role_only_expires = Some(clock.wall() + certificate_lifetime);
        provisioner.set_supply(&victim.fleet, supply);
        scheduler.set_snapshot(snapshot.clone());
        let scaling = Arc::new(ScalingConfig {
            max_cordons: 1,
            ..ScalingConfig::default()
        });
        let profiles = SourceProfiles::new(
            &scaling,
            gang_config::ActionsConfig::default().history_window,
        );
        let ports = ControlPorts {
            provisioner: &provisioner,
            scheduler: &scheduler,
            repository: &repository,
            clock: &clock,
        };
        let (presence, _) = tokio::sync::watch::channel(None);
        let hub = hub();
        let mut control = ControlLoop::new(
            &fleets,
            ControlSettings::new(NonZeroDuration::from_secs(1), &DashboardConfig::default()),
            scaling,
            profiles,
            &ports,
            leader.fence.clone(),
        )
        .with_worker_lifecycle(&leader, presence)
        .with_publisher(publisher(&hub));
        assert_role_only_waits(&mut control, &ports, &hub, certificate_lifetime).await?;
        let session_version = leader.admit(&repository, victim.clone()).await?;
        assert_ne!(session_version, first_version);
        let worker = &mut snapshot.workers[0];
        worker.id = gang_types::WorkerId::try_new(format!(
            "{}6c5e4f3a-9b1d-4e2a-8f7c-000000000002",
            victim.instance.worker_name()
        ))?;
        worker.placement.instance_bound = Some(true);
        worker.placement.role_only_expires = None;
        worker.last_seen = clock.wall();
        let new_worker = worker.id.clone();
        reapply_cordon(&mut control, &scheduler, &victim, snapshot).await?;
        let record = leader
            .status(&repository, &victim)
            .await?
            .ok_or("missing admission")?;
        assert!(matches!(record.value.state, State::Serving { .. }));
        let approval = WorkerRetirementApproval {
            instance: Ec2InstanceArn::try_from(
                format!(
                    "arn:aws:ec2:us-east-1:123456789012:instance/{}",
                    victim.instance
                )
                .as_str(),
            )?,
            incarnation: victim.launched_at,
            epoch: lease.epoch,
            session_version,
            evacuation: None,
        };
        scheduler.set_retirement_approval(new_worker, approval.clone());
        assert_managed_convergence(
            control,
            &ports,
            &leader,
            &fleets,
            &victim,
            approval,
            TerminationMode::ScaleIn,
        )
        .await
    }

    async fn assert_role_only_waits(
        control: &mut ManagedLoop<'_>,
        ports: &ManagedPorts<'_>,
        hub: &crate::hub::StateHub,
        certificate_lifetime: Duration,
    ) -> TestResult {
        use gang_wire::RolloutStallReason;

        for (advance, reason) in [
            (Duration::ZERO, None),
            (
                certificate_lifetime.saturating_sub(Duration::from_secs(1)),
                None,
            ),
            (Duration::from_secs(1), None),
            (
                crate::rollout::CERTIFICATE_RECONNECT_GRACE.saturating_sub(Duration::from_secs(1)),
                None,
            ),
            (
                Duration::from_secs(1),
                Some(RolloutStallReason::UnboundWorker),
            ),
        ] {
            ports.clock.advance(advance);
            assert!(matches!(
                control.pass().await,
                PassOutcome::Completed { failed: 0, .. }
            ));
            let state = crate::control_tests::served(hub);
            let stall = state.fleets[0]
                .rollout
                .as_ref()
                .ok_or("missing rollout")?
                .stalled
                .as_ref();
            assert_eq!(stall.map(|entry| &entry.reason), reason.as_ref());
            assert!(ports.provisioner.termination_calls().is_empty());
        }
        Ok(())
    }

    async fn reapply_cordon(
        control: &mut ManagedLoop<'_>,
        scheduler: &FakeScheduler,
        victim: &FleetIncarnation,
        mut snapshot: SchedulerSnapshot,
    ) -> TestResult {
        snapshot.workers[0].draining = false;
        scheduler.set_snapshot(snapshot.clone());
        let prior = scheduler.draining_calls().len();
        assert!(matches!(
            control.pass().await,
            PassOutcome::Completed { failed: 0, .. }
        ));
        assert_eq!(
            &scheduler.draining_calls()[prior..],
            &[(victim.fleet.clone(), victim.instance.clone(), true)]
        );
        snapshot.workers[0].draining = true;
        scheduler.set_snapshot(snapshot);
        Ok(())
    }

    /// The provider leaves the group before it terminates the member, so the committed
    /// retirement is in flight across control passes; none may fail or revisit the approval.
    async fn assert_removal_in_flight(
        control: &mut ManagedLoop<'_>,
        ports: &ManagedPorts<'_>,
        leader: &WorkerLifecycle,
        victim: &FleetIncarnation,
        recovery: &mut (impl std::future::Future<Output = Infallible> + Unpin),
    ) -> TestResult {
        for round in 0..4 {
            assert!(futures::poll!(&mut *recovery).is_pending());
            let record = leader
                .status(ports.repository, victim)
                .await?
                .ok_or("missing lifecycle")?;
            if matches!(record.value.state, State::Removed) {
                return Ok(());
            }
            assert!(round < 3, "the removal did not finish");
            let outcome = control.pass().await;
            assert!(
                matches!(outcome, PassOutcome::Completed { failed: 0, .. }),
                "a committed retirement in flight failed a control pass",
            );
            ports.clock.advance(Duration::from_secs(1));
        }
        Ok(())
    }

    async fn assert_managed_convergence(
        mut control: ManagedLoop<'_>,
        ports: &ManagedPorts<'_>,
        leader: &WorkerLifecycle,
        fleets: &Fleets<gang_testkit::TestPlugins>,
        victim: &FleetIncarnation,
        approval: WorkerRetirementApproval,
        expected: TerminationMode,
    ) -> TestResult {
        let &ControlPorts {
            provisioner,
            scheduler,
            repository,
            clock,
        } = ports;
        let mut recovery = std::pin::pin!(leader.finish_retirements(
            fleets,
            provisioner,
            repository,
            NonZeroDuration::from_secs(1),
            clock.monotonic(),
        ));
        let fleet = fleets.get(0).ok_or("missing fleet")?.fleet();
        let mut supply = FleetSupply::default();
        for _ in 0..6 {
            assert!(matches!(
                control.pass().await,
                PassOutcome::Completed { failed: 0, .. }
            ));
            let record = leader
                .status(repository, victim)
                .await?
                .ok_or("missing lifecycle")?;
            if matches!(record.value.state, State::Retiring(_)) {
                break;
            }
            let mut observed = SchedulerSnapshot::default();
            scheduler.snapshot(&mut observed).await?;
            provisioner.supply(fleet, &mut supply).await?;
            if add_rollout_launch(
                &mut supply,
                &mut observed,
                &victim.fleet,
                clock.wall(),
                true,
            )? {
                provisioner.set_supply(&victim.fleet, supply.clone());
                scheduler.set_snapshot(observed.clone());
            }
            if let Some(worker) = observed
                .workers
                .iter()
                .find(|worker| victim.instance.hosts(&worker.id) && worker.draining)
            {
                scheduler.set_retirement_approval(worker.id.clone(), approval.clone());
            }
            clock.advance(gang_types::health::CLIENT_REROUTE_BOUND);
        }
        assert_removal_in_flight(&mut control, ports, leader, victim, &mut recovery).await?;
        assert_eq!(
            provisioner.termination_calls(),
            [(victim.instance.clone(), expected)],
            "{} epoch={} ",
            victim.fleet,
            approval.epoch.get(),
        );
        assert!(matches!(
            leader
                .status(repository, victim)
                .await?
                .ok_or("missing tombstone")?
                .value
                .state,
            State::Removed
        ));
        provisioner.supply(fleet, &mut supply).await?;
        let mut observed = SchedulerSnapshot::default();
        scheduler.snapshot(&mut observed).await?;
        observed
            .workers
            .retain(|worker| !victim.instance.hosts(&worker.id));
        observed
            .cordons
            .retain(|cordon| *cordon.instance != victim.instance);
        add_rollout_launch(
            &mut supply,
            &mut observed,
            &victim.fleet,
            clock.wall(),
            false,
        )?;
        provisioner.set_supply(&victim.fleet, supply.clone());
        scheduler.set_snapshot(observed);
        assert!(matches!(
            control.pass().await,
            PassOutcome::Completed { failed: 0, .. }
        ));
        assert!(
            supply
                .instances
                .iter()
                .all(|member| member.generation == InstanceGeneration::Current)
        );
        assert_eq!(supply.desired as usize, supply.instances.len());
        Ok(())
    }

    fn add_rollout_launch(
        supply: &mut gang_spi::FleetSupply,
        snapshot: &mut gang_spi::SchedulerSnapshot,
        fleet: &FleetName,
        now: Timestamp,
        standby: bool,
    ) -> TestResult<bool> {
        if supply.desired as usize <= supply.instances.len() {
            return Ok(false);
        }
        assert_eq!(supply.desired as usize, supply.instances.len() + 1);
        let id = InstanceId::try_new("i-123456789012abcde")?;
        let mut worker = rollout_worker(fleet, &id, now)?;
        worker.placement.standby = standby;
        snapshot.workers.push(worker);
        supply.instances.push(gang_spi::FleetInstance {
            id,
            lifecycle: gang_types::InstanceLifecycle::InService,
            launched_at: now,
            release_first: false,
            generation: gang_spi::InstanceGeneration::Current,
        });
        Ok(true)
    }

    #[tokio::test]
    async fn arm_cordon_retires_without_spending_desired_capacity() -> TestResult {
        production_drain(ARM_DRAIN).await
    }

    #[tokio::test]
    async fn x86_cordon_retires_and_spends_the_existing_surge() -> TestResult {
        production_drain(X86_DRAIN).await
    }

    #[tokio::test]
    async fn refused_current_generation_cancel_finishes_the_surplus_drain() -> TestResult {
        production_drain(ProductionDrain {
            generation: gang_spi::InstanceGeneration::Current,
            ..ARM_DRAIN
        })
        .await
    }

    const GRACE: NonZeroDuration = NonZeroDuration::from_secs(90);

    fn test_generation() -> std::collections::BTreeMap<String, gang_spi::LaunchTemplateVersion> {
        [(
            "worker-fleet".to_owned(),
            gang_spi::LaunchTemplateVersion {
                id: "lt-target".to_owned(),
                version: 8,
            },
        )]
        .into()
    }

    #[test]
    fn stranded_capacity_counts_only_consecutive_fresh_observations() {
        let clock = TestClock::new(Timestamp::from_unix_millis(200_000));
        let mut absence = ObservedAbsence {
            since: clock.monotonic(),
            stranded: None,
        };
        let limit = Duration::from_secs(4);
        let cause = RemovalCause::ProviderDead;
        assert_eq!(
            absence.observe_stranded(Some(cause), clock.monotonic(), limit),
            None
        );
        clock.advance(Duration::from_secs(2));
        assert_eq!(
            absence.observe_stranded(Some(cause), clock.monotonic(), limit),
            Some((cause, Duration::from_secs(2)))
        );
        clock.advance(Duration::from_secs(5));
        assert_eq!(
            absence.observe_stranded(Some(cause), clock.monotonic(), limit),
            None
        );
        clock.advance(Duration::from_secs(1));
        assert_eq!(
            absence.observe_stranded(None, clock.monotonic(), limit),
            None
        );
        assert_eq!(
            absence.observe_stranded(Some(cause), clock.monotonic(), limit),
            None
        );
    }

    pub(crate) async fn term(
        repository: &FakeRepository,
        clock: &Arc<TestClock>,
        name: &str,
    ) -> TestResult<(WorkerLifecycle, Lease, Keeper)> {
        let now = clock.wall();
        let Acquisition::Acquired(lease) = repository
            .acquire(
                &LeaseCandidate {
                    holder: ControllerId::new(name),
                    priority: CandidatePriority::registered(CandidateGeneration::default()),
                },
                now,
                now,
                now + Duration::from_mins(10),
                Takeover::Observe,
            )
            .await?
        else {
            return Err("expected acquired lease".into());
        };
        let (fence, keeper) = Fence::lease(clock.clone(), NonZeroDuration::from_secs(1));
        keeper.bind_epoch(lease.epoch);
        keeper.extend_to(clock.monotonic() + Duration::from_mins(10));
        let lifecycle = WorkerLifecycle::new(
            Arc::new(RecordOrder::default()),
            fence,
            clock.clone(),
            WorkerLifecycleConfig::default(),
        );
        lifecycle.start(lease.clone());
        Ok((lifecycle, lease, keeper))
    }

    fn member(health: RecoveryHealth) -> TestResult<RecoveryMember> {
        Ok(RecoveryMember {
            incarnation: FleetIncarnation {
                fleet: FleetName::try_new("workers")?,
                instance: InstanceId::try_new("i-0123456789abcdef0")?,
                launched_at: Timestamp::from_unix_millis(100_000),
            },
            health,
        })
    }

    #[tokio::test]
    async fn slow_control_pass_freezes_recovery_without_resetting_absence() -> TestResult {
        let repository = FakeRepository::default();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(200_000)));
        let (lifecycle, _, _keeper) = term(&repository, &clock, "leader").await?;
        let worker = member(RecoveryHealth::Healthy)?;
        let key = (
            worker.incarnation.fleet.clone(),
            worker.incarnation.instance.clone(),
            worker.incarnation.launched_at,
        );
        let mut absent = HashMap::new();
        let freshness = Duration::from_secs(4);
        let snapshot = || Presence {
            at: clock.monotonic(),
            wall: clock.wall(),
            live: HashSet::new(),
        };
        let first = snapshot();
        observe_absence(&mut absent, key.clone(), Some(&first), first.at, freshness)
            .ok_or("initial absence was not observed")?;
        clock.advance(GRACE.get().saturating_sub(Duration::from_secs(2)));
        let last = snapshot();
        observe_absence(&mut absent, key.clone(), Some(&last), last.at, freshness)
            .ok_or("absence was not observed before the slow pass")?;
        clock.advance(Duration::from_secs(5));
        assert!(
            observe_absence(
                &mut absent,
                key.clone(),
                Some(&last),
                clock.monotonic(),
                freshness
            )
            .is_none()
        );

        let fresh = snapshot();
        let (at, wall, observation) =
            observe_absence(&mut absent, key, Some(&fresh), fresh.at, freshness)
                .ok_or("absence was not observed after the slow pass")?;
        assert_eq!(
            lifecycle
                .recover(
                    &repository,
                    worker,
                    wall,
                    at.saturating_duration_since(observation.since),
                    GRACE
                )
                .await?,
            Some(RemovalCause::NeverRegistered)
        );
        Ok(())
    }

    #[tokio::test]
    async fn takeover_preserves_rollout_deadline_and_replacement_witness() -> TestResult {
        use gang_reconciler::{FleetPass, HostedSnapshot};
        use gang_spi::{FleetInstance, InstanceGeneration, SchedulerSnapshot};

        let repository = FakeRepository::default();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(200_000)));
        let (first, lease, keeper) = term(&repository, &clock, "first").await?;
        let policies = crate::test_support_fleet::fleets();
        let mut fleet = FleetPass::new(policies.policies()[0].clone());
        fleet.supply.target_generation = Some(test_generation());
        for (id, generation) in [
            ("i-old", InstanceGeneration::Stale),
            ("i-older", InstanceGeneration::Stale),
            ("i-current", InstanceGeneration::Current),
            ("i-replacement", InstanceGeneration::Current),
        ] {
            fleet.supply.instances.push(FleetInstance {
                id: InstanceId::try_new(id)?,
                lifecycle: if id == "i-replacement" {
                    gang_types::InstanceLifecycle::Pending
                } else {
                    gang_types::InstanceLifecycle::InService
                },
                launched_at: clock.wall(),
                release_first: false,
                generation,
            });
        }
        let mut hosted = HostedSnapshot::default();
        let original = InstanceId::try_new("i-current")?;
        let mut snapshot = SchedulerSnapshot {
            workers: vec![rollout_worker(&fleet.policy.name, &original, clock.wall())?],
            ..SchedulerSnapshot::default()
        };
        hosted.replace(&mut snapshot);
        let mut progress = crate::rollout::Rollouts::new(1, 1);
        progress
            .observe(
                &repository,
                &first,
                std::slice::from_mut(&mut fleet),
                &hosted,
                clock.wall(),
            )
            .await?;
        let deadline = fleet.rollout.as_ref().ok_or("missing rollout")?.deadline;
        keeper.revoke();
        repository.release(&lease).await?;

        clock.advance(Duration::from_secs(30));
        let (successor, _, _keeper) = term(&repository, &clock, "successor").await?;
        fleet.supply.instances.remove(0);
        let replacement = InstanceId::try_new("i-replacement")?;
        fleet
            .supply
            .instances
            .last_mut()
            .ok_or("missing pending surge")?
            .lifecycle = gang_types::InstanceLifecycle::InService;
        let mut standby = rollout_worker(&fleet.policy.name, &replacement, clock.wall())?;
        standby.placement.standby = true;
        let mut snapshot = SchedulerSnapshot {
            workers: vec![
                rollout_worker(
                    &fleet.policy.name,
                    &InstanceId::try_new("i-current")?,
                    clock.wall(),
                )?,
                standby,
            ],
            ..SchedulerSnapshot::default()
        };
        let mut progress = crate::rollout::Rollouts::new(1, 1);
        hosted.replace(&mut snapshot);
        progress
            .observe(
                &repository,
                &successor,
                std::slice::from_mut(&mut fleet),
                &hosted,
                clock.wall(),
            )
            .await?;
        let state = fleet.rollout.as_ref().ok_or("missing successor rollout")?;
        assert_eq!(state.deadline, deadline);
        assert_eq!(state.stale, 1);
        assert_eq!(state.current_workers, [original]);

        hosted.replace(&mut snapshot);
        snapshot.workers[1].placement.standby = false;
        hosted.replace(&mut snapshot);
        progress
            .observe(
                &repository,
                &successor,
                std::slice::from_mut(&mut fleet),
                &hosted,
                clock.wall(),
            )
            .await?;
        let state = fleet.rollout.as_ref().ok_or("missing active rollout")?;
        assert_eq!(state.current_workers, [replacement]);
        Ok(())
    }

    #[tokio::test]
    async fn takeover_without_a_cordon_starts_a_new_drain_clock_on_reswap() -> TestResult {
        use gang_reconciler::{FleetPass, HostedSnapshot, RolloutStall};
        use gang_spi::{FleetInstance, InstanceCordon, InstanceGeneration, SchedulerSnapshot};
        let repository = FakeRepository::default();
        let clock = crate::test_support::clock_at(200_000);
        let (first, lease, keeper) = term(&repository, &clock, "first").await?;
        let mut fleet = FleetPass::new(crate::test_support_fleet::fleets().policies()[0].clone());
        fleet.supply.target_generation = Some(test_generation());
        let instance = InstanceId::try_new("i-draining")?;
        fleet.supply.instances.push(FleetInstance {
            id: instance.clone(),
            lifecycle: gang_types::InstanceLifecycle::InService,
            launched_at: clock.wall(),
            release_first: false,
            generation: InstanceGeneration::Stale,
        });
        let mut hosted = HostedSnapshot::default();
        let mut progress = crate::rollout::Rollouts::new(1, 1);
        let mut busy = rollout_worker(&fleet.policy.name, &instance, clock.wall())?;
        busy.running_actions = 1;
        busy.draining = true;
        let mut cordoned = SchedulerSnapshot {
            workers: vec![busy],
            cordons: vec![InstanceCordon {
                fleet: 0,
                instance: Arc::new(instance.clone()),
                replacing: true,
            }],
            ..SchedulerSnapshot::default()
        };
        hosted.replace(&mut cordoned);
        progress
            .observe(
                &repository,
                &first,
                std::slice::from_mut(&mut fleet),
                &hosted,
                clock.wall(),
            )
            .await?;
        keeper.revoke();
        repository.release(&lease).await?;
        clock.advance(
            fleet
                .policy
                .max_drain_wait
                .saturating_sub(Duration::from_secs(1)),
        );
        let (second, _, _keeper) = term(&repository, &clock, "second").await?;

        let mut reconnected = rollout_worker(&fleet.policy.name, &instance, clock.wall())?;
        reconnected.running_actions = 1;
        let mut reconnect = SchedulerSnapshot {
            workers: vec![reconnected],
            ..SchedulerSnapshot::default()
        };
        hosted.replace(&mut reconnect);
        let mut successor = crate::rollout::Rollouts::new(1, 1);
        successor
            .observe(
                &repository,
                &second,
                std::slice::from_mut(&mut fleet),
                &hosted,
                clock.wall(),
            )
            .await?;
        clock.advance(Duration::from_secs(1));
        successor
            .start_drain(&repository, &second, &fleet, 0, &instance, clock.wall())
            .await?;
        hosted.replace(&mut reconnect);
        successor
            .observe(
                &repository,
                &second,
                std::slice::from_mut(&mut fleet),
                &hosted,
                clock.wall(),
            )
            .await?;
        assert_eq!(
            fleet.rollout.as_ref().ok_or("missing rollout")?.stalled,
            None
        );
        clock.advance(fleet.policy.max_drain_wait);
        successor
            .observe(
                &repository,
                &second,
                std::slice::from_mut(&mut fleet),
                &hosted,
                clock.wall(),
            )
            .await?;
        assert_eq!(
            fleet.rollout.ok_or("missing rollout")?.stalled,
            Some(RolloutStall::Drain(instance))
        );
        Ok(())
    }

    #[tokio::test]
    async fn corrupt_rollout_checkpoint_is_rebuilt_at_its_stored_version() -> TestResult {
        use gang_reconciler::{FleetPass, HostedSnapshot};
        let repository = FakeRepository::default();
        let clock = crate::test_support::clock_at(200_000);
        let (leader, _, _keeper) = term(&repository, &clock, "leader").await?;
        let mut fleet = FleetPass::new(crate::test_support::fleets().policies()[0].clone());
        fleet.supply.target_generation = Some(test_generation());
        let key = crate::rollout::checkpoint_key(&fleet);
        let corrupted = RecordVersion::fresh()?;
        assert_eq!(
            ExpiringRecordPort::insert(
                &repository,
                &[(key, b"invalid")],
                corrupted,
                clock.wall(),
                Timestamp::END_OF_TIME
            )
            .await?,
            gang_spi::Insert::Inserted
        );
        crate::rollout::Rollouts::new(1, 1)
            .observe(
                &repository,
                &leader,
                std::slice::from_mut(&mut fleet),
                &HostedSnapshot::default(),
                clock.wall(),
            )
            .await?;
        assert_eq!(fleet.rollout.ok_or("missing rollout")?.stale, 0);
        let raw = repository
            .get(&key, clock.wall())
            .await?
            .ok_or("missing checkpoint")?;
        assert_ne!(raw.version, corrupted);
        assert!(serde_json::from_slice::<serde_json::Value>(&raw.body)?.is_object());
        Ok(())
    }

    #[tokio::test]
    async fn retirement_scan_skips_bad_records_and_stamps_intent_once() -> TestResult {
        let repository = FakeRepository::default();
        let clock = crate::test_support::clock_at(200_000);
        let (leader, lease, keeper) = term(&repository, &clock, "leader").await?;
        let incarnation = member(RecoveryHealth::Healthy)?.incarnation;
        let key = record_key(&incarnation)?;
        let bad = RecordKey {
            kind: RecordKind::WorkerLifecycle,
            id: RecordId::new([1; 32]),
        };
        let index = |key: RecordKey| RecordKey {
            kind: RecordKind::WorkerRetirement,
            id: key.id,
        };
        let intent = RemovalIntent {
            epoch: lease.epoch,
            mode: TerminationMode::ScaleIn,
            cause: RemovalCause::Acknowledged,
        };
        let body = serde_json::to_vec(&WorkerRecord {
            incarnation: incarnation.clone(),
            state: State::Retiring(intent),
            retiring_at: None,
        })?;
        assert_eq!(
            ExpiringRecordPort::insert(
                &repository,
                &[
                    (bad, b"invalid"),
                    (index(bad), b"{}"),
                    (key, &body),
                    (index(key), b"{}")
                ],
                RecordVersion::fresh()?,
                clock.wall(),
                Timestamp::END_OF_TIME,
            )
            .await?,
            gang_spi::Insert::Inserted
        );
        let mut observed = Vec::new();
        let first_seen = clock.wall();
        leader.timed_retirements(&repository, &mut observed).await?;
        assert_eq!(observed, [(incarnation.clone(), first_seen)]);
        keeper.revoke();
        repository.release(&lease).await?;
        clock.advance(Duration::from_secs(30));
        let (successor, _, _keeper) = term(&repository, &clock, "successor").await?;
        observed.clear();
        successor
            .timed_retirements(&repository, &mut observed)
            .await?;
        assert_eq!(observed, [(incarnation.clone(), first_seen)]);
        let record = successor
            .status(&repository, &incarnation)
            .await?
            .ok_or("missing committed retirement")?;
        assert!(matches!(record.value.state, State::Retiring(original) if original == intent));
        Ok(())
    }

    #[tokio::test]
    async fn cause_written_by_v0_4_10_legacy_path_resumes_as_acknowledged() -> TestResult {
        let repository = FakeRepository::default();
        let clock = crate::test_support::clock_at(200_000);
        let (leader, lease, _keeper) = term(&repository, &clock, "leader").await?;
        let incarnation = member(RecoveryHealth::Healthy)?.incarnation;
        let key = record_key(&incarnation)?;
        let intent = RemovalIntent {
            epoch: lease.epoch,
            mode: TerminationMode::ScaleIn,
            cause: RemovalCause::Acknowledged,
        };
        let record = WorkerRecord {
            incarnation: incarnation.clone(),
            state: State::Retiring(intent),
            retiring_at: None,
        };
        let body = serde_json::to_string(&record)?;
        let legacy = body.replace("\"cause\":\"acknowledged\"", "\"cause\":\"legacy\"");
        assert_ne!(
            body, legacy,
            "the stored intent must carry the v0.4.10 cause"
        );
        assert_eq!(
            ExpiringRecordPort::insert(
                &repository,
                &[
                    (key, legacy.as_bytes()),
                    (
                        RecordKey {
                            kind: RecordKind::WorkerRetirement,
                            id: key.id,
                        },
                        b"{}",
                    ),
                ],
                RecordVersion::fresh()?,
                clock.wall(),
                Timestamp::END_OF_TIME,
            )
            .await?,
            gang_spi::Insert::Inserted
        );
        let stored = leader
            .status(&repository, &incarnation)
            .await?
            .ok_or("missing legacy retirement")?;
        assert!(matches!(stored.value.state, State::Retiring(found) if found == intent));
        leader.removed(&repository, stored).await?;
        assert!(matches!(
            leader
                .status(&repository, &incarnation)
                .await?
                .map(|record| record.value.state),
            Some(State::Removed)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn inherited_idle_stale_cordon_alarms_at_the_drain_bound_on_both_fleets() -> TestResult {
        use gang_reconciler::{FleetPass, HostedSnapshot, RolloutStall};
        use gang_spi::{FleetInstance, InstanceCordon, InstanceGeneration, SchedulerSnapshot};
        for (cap, physical) in [(4, 4), (12, 13)] {
            let repository = FakeRepository::default();
            let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(200_000)));
            let (leader, _, _keeper) = term(&repository, &clock, "leader").await?;
            let mut policy = crate::test_support_fleet::fleets().policies()[0].clone();
            policy.instances = gang_config::InstanceBounds::try_new(
                cap,
                std::num::NonZeroU32::new(cap).ok_or("zero cap")?,
            )?;
            let mut fleet = FleetPass::new(policy);
            fleet.supply.desired = physical;
            fleet.supply.target_generation = Some(test_generation());
            let mut snapshot = SchedulerSnapshot::default();
            for index in 0..physical {
                let id = InstanceId::try_new(format!("i-worker-{index}"))?;
                let mut worker = rollout_worker(&fleet.policy.name, &id, clock.wall())?;
                worker.running_actions = u32::from(index != 0);
                worker.draining = index == 0;
                worker.placement.instance_bound = Some(true);
                snapshot.workers.push(worker);
                fleet.supply.instances.push(FleetInstance {
                    id,
                    lifecycle: gang_types::InstanceLifecycle::InService,
                    launched_at: clock.wall(),
                    release_first: false,
                    generation: if index == 0 {
                        InstanceGeneration::Stale
                    } else {
                        InstanceGeneration::Current
                    },
                });
            }
            let instance = InstanceId::try_new("i-worker-0")?;
            snapshot.cordons.push(InstanceCordon {
                fleet: 0,
                instance: Arc::new(instance.clone()),
                replacing: false,
            });
            let mut hosted = HostedSnapshot::default();
            hosted.replace(&mut snapshot);
            let mut progress = crate::rollout::Rollouts::new(1, 1);
            for elapsed in [
                Duration::ZERO,
                fleet
                    .policy
                    .max_drain_wait
                    .saturating_sub(Duration::from_secs(1)),
                Duration::from_secs(1),
            ] {
                clock.advance(elapsed);
                progress
                    .observe(
                        &repository,
                        &leader,
                        std::slice::from_mut(&mut fleet),
                        &hosted,
                        clock.wall(),
                    )
                    .await?;
                let expected = (elapsed == Duration::from_secs(1))
                    .then(|| RolloutStall::Drain(instance.clone()));
                assert_eq!(
                    fleet.rollout.as_ref().ok_or("missing rollout")?.stalled,
                    expected
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn committed_retirement_stall_clock_survives_takeover() -> TestResult {
        use gang_reconciler::{FleetPass, HostedSnapshot, RolloutStall};
        use gang_spi::{FleetInstance, InstanceGeneration};
        let repository = FakeRepository::default();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(200_000)));
        let (first, lease, keeper) = term(&repository, &clock, "first").await?;
        let mut fleet = FleetPass::new(crate::test_support_fleet::fleets().policies()[0].clone());
        fleet.supply.target_generation = Some(test_generation());
        let mut worker = member(RecoveryHealth::Healthy)?;
        worker.incarnation.fleet.clone_from(&fleet.policy.name);
        fleet.supply.instances.push(FleetInstance {
            id: worker.incarnation.instance.clone(),
            lifecycle: gang_types::InstanceLifecycle::InService,
            launched_at: worker.incarnation.launched_at,
            release_first: false,
            generation: InstanceGeneration::Stale,
        });
        let hosted = HostedSnapshot::default();
        let mut progress = crate::rollout::Rollouts::new(1, 1);
        progress
            .observe(
                &repository,
                &first,
                std::slice::from_mut(&mut fleet),
                &hosted,
                clock.wall(),
            )
            .await?;
        let version = first.admit(&repository, worker.incarnation.clone()).await?;
        assert!(
            first
                .retire(
                    &repository,
                    worker.incarnation.clone(),
                    Some(version),
                    RemovalIntent {
                        epoch: lease.epoch,
                        mode: TerminationMode::ScaleIn,
                        cause: RemovalCause::Acknowledged,
                    }
                )
                .await?
        );
        keeper.revoke();
        repository.release(&lease).await?;
        clock.advance(
            fleet
                .policy
                .max_drain_wait
                .saturating_sub(Duration::from_secs(1)),
        );
        let (second, _, _keeper) = term(&repository, &clock, "second").await?;
        let mut progress = crate::rollout::Rollouts::new(1, 1);
        progress
            .observe(
                &repository,
                &second,
                std::slice::from_mut(&mut fleet),
                &hosted,
                clock.wall(),
            )
            .await?;
        assert_eq!(
            fleet.rollout.as_ref().ok_or("missing rollout")?.stalled,
            None
        );
        clock.advance(Duration::from_secs(1));
        progress
            .observe(
                &repository,
                &second,
                std::slice::from_mut(&mut fleet),
                &hosted,
                clock.wall(),
            )
            .await?;
        assert_eq!(
            fleet.rollout.ok_or("missing rollout")?.stalled,
            Some(RolloutStall::Removal(worker.incarnation.instance))
        );
        Ok(())
    }

    fn rollout_worker(
        fleet: &FleetName,
        instance: &InstanceId,
        now: Timestamp,
    ) -> TestResult<gang_spi::WorkerState> {
        Ok(gang_spi::WorkerState {
            id: gang_testkit::worker_on(instance)?,
            fleet: fleet.clone(),
            environment: None,
            current_build: true,
            running_actions: 0,
            max_inflight_actions: None,
            capacity: None,
            reserved: None,
            cache: None,
            draining: false,
            paused: false,
            placement: gang_spi::WorkerPlacement::default(),
            last_seen: now,
        })
    }

    #[tokio::test]
    async fn successor_cannot_classify_an_admitted_worker_as_bootstrap_failure() -> TestResult {
        let repository = FakeRepository::default();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(200_000)));
        let (first, lease, keeper) = term(&repository, &clock, "first").await?;
        let worker = member(RecoveryHealth::Healthy)?;
        let version = first.admit(&repository, worker.incarnation.clone()).await?;
        keeper.revoke();
        repository.release(&lease).await?;
        clock.advance(Duration::from_mins(2));
        let (successor, _, _) = term(&repository, &clock, "successor").await?;
        successor
            .recover(
                &repository,
                worker.clone(),
                clock.wall(),
                GRACE.get(),
                GRACE,
            )
            .await?;
        let current = successor
            .status(&repository, &worker.incarnation)
            .await?
            .ok_or("missing serving record")?;
        assert!(matches!(current.value.state, State::Serving { .. }));
        assert_eq!(current.version, version);
        Ok(())
    }

    #[tokio::test]
    async fn expired_bootstrap_removal_wins_before_registration_and_survives_takeover() -> TestResult
    {
        let repository = FakeRepository::default();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(200_000)));
        let (first, lease, keeper) = term(&repository, &clock, "first").await?;
        let worker = member(RecoveryHealth::Healthy)?;
        first
            .recover(
                &repository,
                worker.clone(),
                clock.wall(),
                GRACE.get(),
                GRACE,
            )
            .await?;
        keeper.revoke();
        repository.release(&lease).await?;
        let (successor, _, _) = term(&repository, &clock, "successor").await?;
        assert!(
            matches!(successor.admit(&repository, worker.incarnation.clone()).await,
            Err(PortError::Unavailable(error)) if error.is::<LifecycleError>())
        );
        let current = successor
            .status(&repository, &worker.incarnation)
            .await?
            .ok_or("missing retirement")?;
        assert!(matches!(
            current.value.state,
            State::Retiring(RemovalIntent {
                cause: RemovalCause::NeverRegistered,
                mode: TerminationMode::Replace,
                ..
            })
        ));
        let mut queued = Vec::new();
        successor.read_page(&repository, None, &mut queued).await?;
        assert_eq!(
            queued.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            [record_key(&worker.incarnation)?.id]
        );
        let retired_version = current.version;
        successor.removed(&repository, current).await?;
        successor.read_page(&repository, None, &mut queued).await?;
        assert!(
            queued.is_empty(),
            "removal leaves a tombstone but no active retirement"
        );
        assert_eq!(
            successor
                .transition(
                    &repository,
                    worker.incarnation.clone(),
                    Some(retired_version),
                    State::Retiring(RemovalIntent {
                        epoch: successor.lease()?.epoch,
                        mode: TerminationMode::Replace,
                        cause: RemovalCause::NeverRegistered,
                    }),
                )
                .await?,
            None,
            "a delayed transition cannot overwrite the removal tombstone"
        );
        assert!(
            matches!(successor.admit(&repository, worker.incarnation.clone()).await,
            Err(PortError::Unavailable(error)) if error.is::<LifecycleError>())
        );
        assert!(matches!(
            successor
                .status(&repository, &worker.incarnation)
                .await?
                .map(|record| record.value.state),
            Some(State::Removed)
        ));
        Ok(())
    }

    /// A managed gate over the real `admit`, with the fakes the test inspects afterwards.
    async fn managed_gate(
        repository: &FakeRepository,
        provisioner: &FakeProvisioner,
    ) -> TestResult<(AdmissionGate<PlainDeployment>, Keeper)> {
        let clock = crate::test_support::clock_at(200_000);
        let (lifecycle, _, keeper) = term(repository, &clock, "leader").await?;
        let (providers, _) = crate::test_support_deployment::providers();
        let core = Core::<PlainDeployment>::new(
            Host {
                proxy_protocol: None,
                repository: repository.clone(),
                signer: Arc::new(TestSigner::authority().expect("the test signer builds")),
                security: Security::Plaintext,
                providers,
                clock: clock.clone(),
                endpoint: crate::test_support_deployment::endpoint("https://gang.example.test"),
                revoked_principals: RevokedPrincipals::new(),
                sightings: PrincipalSightings::new(
                    Duration::from_mins(1),
                    NonZeroUsize::new(10).expect("ten is non-zero"),
                ),
            },
            crate::test_support_deployment::anonymous(),
            crate::test_support_deployment::anonymous(),
        );
        let gate = AdmissionGate {
            core,
            provisioner: Arc::new(provisioner.clone()),
            lifecycle: Arc::new(lifecycle),
        };
        Ok((gate, keeper))
    }

    #[tokio::test]
    async fn managed_admission_refuses_a_session_without_retirement_negotiation() -> TestResult {
        let repository = FakeRepository::default();
        let provisioner = FakeProvisioner::default();
        let (gate, _keeper) = managed_gate(&repository, &provisioner).await?;
        let incarnation = member(RecoveryHealth::Healthy)?.incarnation;
        let refusal = WorkerAdmission::admit(
            &gate,
            &incarnation.fleet,
            &incarnation.instance,
            None,
            RetirementSupport::Unsupported,
        )
        .await;
        assert!(matches!(
            refusal,
            Err(PortError::Rejected {
                reason: Rejection::RetirementUnsupported,
                ..
            })
        ));
        assert!(
            provisioner.prepare_calls().is_empty(),
            "a refused session reaches no provider"
        );
        assert!(
            gate.lifecycle
                .status(&repository, &incarnation)
                .await?
                .is_none(),
            "a refused session writes no lifecycle record"
        );
        Ok(())
    }

    #[tokio::test]
    async fn managed_admission_admits_a_negotiating_session() -> TestResult {
        let repository = FakeRepository::default();
        let provisioner = FakeProvisioner::default();
        let (gate, _keeper) = managed_gate(&repository, &provisioner).await?;
        let incarnation = member(RecoveryHealth::Healthy)?.incarnation;
        provisioner.set_supply(
            &incarnation.fleet,
            FleetSupply {
                instances: vec![FleetInstance {
                    generation: InstanceGeneration::Current,
                    id: incarnation.instance.clone(),
                    lifecycle: InstanceLifecycle::InService,
                    launched_at: incarnation.launched_at,
                    release_first: false,
                }],
                ..FleetSupply::default()
            },
        );
        let version = WorkerAdmission::admit(
            &gate,
            &incarnation.fleet,
            &incarnation.instance,
            None,
            RetirementSupport::Negotiated,
        )
        .await?;
        assert_eq!(
            provisioner.prepare_calls(),
            [(incarnation.fleet.clone(), incarnation.instance.clone())],
            "the negotiating session reaches the provider exactly once"
        );
        let stored = gate
            .lifecycle
            .status(&repository, &incarnation)
            .await?
            .ok_or("admitted session has no lifecycle record")?;
        assert_eq!(stored.version, version);
        assert!(matches!(stored.value.state, State::Serving { .. }));
        Ok(())
    }

    #[tokio::test]
    async fn reconnect_invalidates_an_old_approval() -> TestResult {
        let repository = FakeRepository::default();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(200_000)));
        let (lifecycle, lease, _) = term(&repository, &clock, "first").await?;
        let worker = member(RecoveryHealth::Healthy)?.incarnation;
        let idle_version = lifecycle.admit(&repository, worker.clone()).await?;
        let reconnected = lifecycle.admit(&repository, worker.clone()).await?;
        let intent = RemovalIntent {
            epoch: lease.epoch,
            mode: TerminationMode::ScaleIn,
            cause: RemovalCause::Acknowledged,
        };
        assert!(
            !lifecycle
                .retire(&repository, worker.clone(), Some(idle_version), intent)
                .await?
        );
        let current = lifecycle
            .status(&repository, &worker)
            .await?
            .ok_or("missing reconnected worker")?;
        assert!(matches!(current.value.state, State::Serving { .. }));
        assert_eq!(current.version, reconnected);
        Ok(())
    }

    #[tokio::test]
    async fn checks_both_bootstrap_graces_but_replaces_a_dead_first_boot() -> TestResult {
        let repository = FakeRepository::default();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(115_000)));
        let (lifecycle, _, _) = term(&repository, &clock, "first").await?;
        let worker = member(RecoveryHealth::Healthy)?;
        lifecycle
            .recover(
                &repository,
                worker.clone(),
                clock.wall(),
                GRACE.get(),
                GRACE,
            )
            .await?;
        assert!(
            lifecycle
                .status(&repository, &worker.incarnation)
                .await?
                .is_none()
        );
        clock.advance(Duration::from_secs(100));
        lifecycle
            .recover(
                &repository,
                worker.clone(),
                clock.wall(),
                Duration::from_secs(1),
                GRACE,
            )
            .await?;
        assert!(
            lifecycle
                .status(&repository, &worker.incarnation)
                .await?
                .is_none()
        );
        let dead = RecoveryMember {
            health: RecoveryHealth::Dead,
            ..worker
        };
        lifecycle
            .recover(
                &repository,
                dead.clone(),
                clock.wall(),
                Duration::ZERO,
                GRACE,
            )
            .await?;
        assert!(matches!(
            lifecycle
                .status(&repository, &dead.incarnation)
                .await?
                .map(|record| record.value.state),
            Some(State::Retiring(RemovalIntent {
                cause: RemovalCause::ProviderDead,
                mode: TerminationMode::Replace,
                ..
            }))
        ));
        Ok(())
    }
}
