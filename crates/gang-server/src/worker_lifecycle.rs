use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures::future::BoxFuture;
use gang_clock::{Clock, Interval, Tick, Timestamp};
use gang_config::{Fleets, PluginSet};
use gang_spi::{
    ApplyRecords, ExpiringRecordPort, Fence, FleetIncarnation, Lease, LeaseLapsed, PortError,
    ProvisionerPort, Record, RecordChange, RecordId, RecordKey, RecordKind, RecordVersion,
    RecoveryHealth, RecoveryMember, RemovalCause, RemovalIntent, RemovalProgress, TerminationMode,
    WorkerAdmission,
};
use gang_types::{Ec2InstanceArn, FleetName, InstanceId, NonZeroDuration};
use serde::{Deserialize, Serialize};

use crate::core::Core;
use crate::deployment::Deployment;
use crate::records::{self, RecordOrder, Stored};

const REMOVED_RETENTION: Duration = Duration::from_secs(86_400);
const LOST_STREAM_GRACE: Duration = Duration::from_secs(10);

pub(crate) struct Presence {
    pub(crate) at: Tick,
    pub(crate) wall: Timestamp,
    pub(crate) live: HashSet<(FleetName, InstanceId)>,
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
    ) -> BoxFuture<'a, Result<RecordVersion, PortError>> {
        Box::pin(async move {
            self.lifecycle.lease()?;
            let incarnation = self
                .provisioner
                .prepare_worker(&self.lifecycle.fence, fleet, instance, identity)
                .await?;
            self.lifecycle
                .admit(&self.core.host.repository, incarnation)
                .await
        })
    }
}

impl WorkerLifecycle {
    pub(crate) fn new(order: Arc<RecordOrder>, fence: Fence, clock: Arc<dyn Clock>) -> Self {
        Self {
            order,
            lease: OnceLock::new(),
            fence,
            clock,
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

    pub(crate) async fn status<R: ExpiringRecordPort>(
        &self,
        repository: &R,
        incarnation: &FleetIncarnation,
    ) -> Result<Option<Stored<WorkerRecord>>, PortError> {
        records::get(repository, &record_key(incarnation)?, self.clock.wall()).await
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
            return Ok(false);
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
        Ok(self
            .transition(
                repository,
                incarnation,
                observed_serving,
                State::Retiring(intent),
            )
            .await?
            .is_some())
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
        tokio::select! { never = recovery => never, never = removal => never }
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
                    let visible = presence.borrow().as_ref().map(|state| {
                        (
                            state.at,
                            state.wall,
                            state.live.contains(&(id.0.clone(), id.1.clone())),
                        )
                    });
                    let Some((at, wall, false)) = visible else {
                        absent.remove(&id);
                        continue;
                    };
                    if self.clock.monotonic().saturating_duration_since(at)
                        > interval.get().saturating_mul(2)
                    {
                        absent.remove(&id);
                        continue;
                    }
                    let since = *absent.entry(id).or_insert(at);
                    let no_stream_for = at.saturating_duration_since(since);
                    if let Err(error) = self
                        .recover(repository, member, wall, no_stream_for, grace)
                        .await
                    {
                        tracing::warn!(%error, "cannot authorize worker recovery");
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
    ) -> Result<(), PortError> {
        let epoch = self.lease()?.epoch;
        if member.health == RecoveryHealth::Healthy && no_stream_for < grace.get() {
            return Ok(());
        }
        let current = self.status(repository, &member.incarnation).await?;
        let age = wall.saturating_duration_since(member.incarnation.launched_at);
        let (cause, reason) = match (
            member.health,
            current.as_ref().map(|record| record.value.state),
        ) {
            (RecoveryHealth::Healthy, None) if age >= grace.get() => {
                (RemovalCause::NeverRegistered, "never_registered")
            }
            (RecoveryHealth::Dead, None) if age >= LOST_STREAM_GRACE => {
                (RemovalCause::ProviderDead, "provider_dead")
            }
            (RecoveryHealth::Dead, Some(State::Serving { registered_at }))
                if no_stream_for >= LOST_STREAM_GRACE
                    && wall.saturating_duration_since(registered_at) >= LOST_STREAM_GRACE =>
            {
                (RemovalCause::ProviderDead, "provider_dead")
            }
            _ => return Ok(()),
        };
        let intent = RemovalIntent {
            epoch,
            mode: TerminationMode::Replace,
            cause,
        };
        if self
            .retire(
                repository,
                member.incarnation,
                current.map(|record| record.version),
                intent,
            )
            .await?
        {
            tracing::info!(
                reason,
                involuntary_worker_losses = 1,
                "worker recovery committed"
            );
        }
        Ok(())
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
            for (_, record) in page.drain(..) {
                let value: WorkerRecord = match serde_json::from_slice(&record.body) {
                    Ok(value) => value,
                    Err(error) => {
                        tracing::error!(%error, "invalid durable worker lifecycle record");
                        continue;
                    }
                };
                let State::Retiring(intent) = value.state else {
                    continue;
                };
                let Some(fleet) = fleets
                    .position(&value.incarnation.fleet)
                    .and_then(|position| fleets.get(position))
                else {
                    continue;
                };
                match provisioner
                    .reconcile_removal(&self.fence, fleet.fleet(), &value.incarnation, intent)
                    .await
                {
                    Ok(RemovalProgress::Removed) => {
                        if let Err(error) = self
                            .removed(
                                repository,
                                Stored {
                                    value,
                                    version: record.version,
                                    expires_at: record.expires_at,
                                },
                            )
                            .await
                        {
                            tracing::warn!(%error, "cannot commit worker removal");
                        }
                    }
                    Ok(RemovalProgress::Pending) => {}
                    Err(error) => {
                        tracing::warn!(%error, instance = %value.incarnation.instance, "cannot reconcile worker removal")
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
        const SIZE: NonZeroUsize = NonZeroUsize::MIN.saturating_add(31);
        let more = repository
            .records(
                RecordKind::WorkerLifecycle,
                cursor,
                SIZE,
                self.clock.wall(),
                page,
            )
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
        let lease = self.lease()?;
        let now = self.clock.wall();
        let expires_at = if matches!(state, State::Removed) {
            now + REMOVED_RETENTION
        } else {
            Timestamp::END_OF_TIME
        };
        let key = record_key(&incarnation)?;
        let body =
            serde_json::to_vec(&WorkerRecord { incarnation, state }).map_err(PortError::backend)?;
        let version = RecordVersion::fresh().map_err(PortError::backend)?;
        let changes = [RecordChange::PutIfVersion {
            key,
            expected,
            body: &body,
            expires_at,
        }];
        let outcome = self
            .fence
            .run(async |held| {
                held.check()?;
                self.order
                    .apply_version(repository, lease, version, now, &changes)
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
mod tests {
    use gang_clock::TestClock;
    use gang_spi::{
        Acquisition, CandidatePriority, ControllerId, Keeper, LeaderLeasePort, LeaseCandidate,
        Takeover,
    };
    use gang_testkit::{FakeRepository, TestResult};

    use super::*;

    const GRACE: NonZeroDuration = NonZeroDuration::from_secs(90);

    async fn term(
        repository: &FakeRepository,
        clock: &Arc<TestClock>,
        name: &str,
    ) -> TestResult<(WorkerLifecycle, Lease, Keeper)> {
        let now = clock.wall();
        let Acquisition::Acquired(lease) = repository
            .acquire(
                &LeaseCandidate {
                    holder: ControllerId::new(name),
                    priority: CandidatePriority::registered(Default::default()),
                },
                now,
                now,
                now + Duration::from_secs(600),
                Takeover::Observe,
            )
            .await?
        else {
            return Err("expected acquired lease".into());
        };
        let (fence, keeper) = Fence::lease(clock.clone(), NonZeroDuration::from_secs(1));
        keeper.bind_epoch(lease.epoch);
        keeper.extend_to(clock.monotonic() + Duration::from_secs(600));
        let lifecycle =
            WorkerLifecycle::new(Arc::new(RecordOrder::default()), fence, clock.clone());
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
    async fn successor_cannot_classify_an_admitted_worker_as_bootstrap_failure() -> TestResult {
        let repository = FakeRepository::default();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(200_000)));
        let (first, lease, keeper) = term(&repository, &clock, "first").await?;
        let worker = member(RecoveryHealth::Healthy)?;
        let version = first.admit(&repository, worker.incarnation.clone()).await?;
        keeper.revoke();
        repository.release(&lease).await?;
        clock.advance(Duration::from_secs(120));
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
        successor.removed(&repository, current).await?;
        assert!(matches!(
            successor
                .status(&repository, &worker.incarnation)
                .await?
                .map(|record| record.value.state),
            Some(State::Removed)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn reconnect_invalidates_an_old_legacy_approval() -> TestResult {
        let repository = FakeRepository::default();
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(200_000)));
        let (lifecycle, lease, _) = term(&repository, &clock, "first").await?;
        let worker = member(RecoveryHealth::Healthy)?.incarnation;
        let idle_version = lifecycle.admit(&repository, worker.clone()).await?;
        let reconnected = lifecycle.admit(&repository, worker.clone()).await?;
        let intent = RemovalIntent {
            epoch: lease.epoch,
            mode: TerminationMode::ScaleIn,
            cause: RemovalCause::Legacy,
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
