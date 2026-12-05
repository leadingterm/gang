use std::collections::BTreeMap;
use std::time::Duration;

use gang_clock::Timestamp;
use gang_reconciler::{FleetPass, FleetRollout, HostedSnapshot, RolloutStall};
use gang_spi::{
    ExpiringRecordPort, FleetIncarnation, InstanceGeneration, LaunchTemplateVersion, PortError,
    RecordChange, RecordKind,
};
use gang_types::{InstanceId, InstanceLifecycle};
use opentelemetry::KeyValue;
use opentelemetry::metrics::Gauge;
use serde::{Deserialize, Serialize};

use crate::records;
use crate::worker_lifecycle::WorkerLifecycle;

pub(crate) struct Rollouts {
    checkpoints: Vec<Option<Checkpoint>>,
    surge: u32,
    overdue: Gauge<u64>,
    retirements: Vec<(FleetIncarnation, Timestamp)>,
}

#[derive(Clone, Deserialize, Serialize)]
struct Checkpoint {
    generation: BTreeMap<String, LaunchTemplateVersion>,
    initial_stale: u32,
    initial_current: Vec<InstanceId>,
    deadline: Timestamp,
    first_replacement_deadline: Timestamp,
    #[serde(default)]
    drains: Vec<DrainStart>,
}

#[derive(Clone, Deserialize, Serialize)]
struct DrainStart {
    instance: InstanceId,
    launched_at: Timestamp,
    started_at: Timestamp,
}

impl Rollouts {
    pub(crate) fn new(fleets: usize, surge: u16) -> Self {
        Self {
            checkpoints: (0..fleets).map(|_| None).collect(),
            surge: u32::from(surge),
            overdue: opentelemetry::global::meter("gang.control")
                .u64_gauge("gang.control.worker.rollout_stalled")
                .build(),
            retirements: Vec::new(),
        }
    }

    pub(crate) async fn observe<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lifecycle: &WorkerLifecycle,
        fleets: &mut [FleetPass],
        hosted: &HostedSnapshot,
        now: Timestamp,
    ) -> Result<(), PortError> {
        self.retirements.clear();
        if fleets.iter().any(|fleet| {
            fleet.supply.target_generation.is_some()
                && fleet
                    .supply
                    .instances
                    .iter()
                    .any(|member| member.generation == InstanceGeneration::Stale)
        }) && let Err(error) = lifecycle
            .timed_retirements(repository, &mut self.retirements)
            .await
        {
            tracing::warn!(%error, "cannot read committed retirement times");
            return Err(error);
        }
        for (index, (fleet, checkpoint)) in fleets.iter_mut().zip(&mut self.checkpoints).enumerate()
        {
            let Some(generation) = fleet.supply.target_generation.as_ref().filter(|_| {
                !fleet
                    .supply
                    .instances
                    .iter()
                    .any(|member| member.generation == InstanceGeneration::Unknown)
            }) else {
                fleet.rollout = None;
                if let Some(checkpoint) = checkpoint {
                    Self::observe_drain_continuity(
                        repository, lifecycle, fleet, hosted, index, checkpoint, now,
                    )
                    .await?;
                }
                record_stalls(&self.overdue, &fleet.policy.name, None, None, None);
                continue;
            };
            let stale = u32::try_from(
                fleet
                    .supply
                    .instances
                    .iter()
                    .filter(|member| member.generation == InstanceGeneration::Stale)
                    .count(),
            )
            .unwrap_or(u32::MAX);
            let mut serving = serving_current(fleet, hosted, index);
            let replaced = checkpoint.as_ref().is_none_or(|entry| {
                entry.generation != *generation || (entry.initial_stale == 0 && stale != 0)
            });
            if replaced {
                let cycle = fleet
                    .policy
                    .max_drain_wait
                    .saturating_add(fleet.policy.boot_grace);
                let mut initial = Checkpoint::new(generation, stale, self.surge, now, cycle);
                initial.initial_current.clone_from(&serving);
                *checkpoint =
                    Some(load_or_start(repository, lifecycle, fleet, initial, now).await?);
            }
            let Some(checkpoint) = checkpoint else {
                continue;
            };
            Self::observe_drain_continuity(
                repository, lifecycle, fleet, hosted, index, checkpoint, now,
            )
            .await?;
            let drain = checkpoint.stalled_drain(&self.retirements, fleet, hosted, index, now);
            let removal = stalled_retirement(&self.retirements, fleet, now);
            let rollout = checkpoint.stall(stale, self.surge, now);
            checkpoint.retain_witnesses(stale, &mut serving);
            record_stalls(
                &self.overdue,
                &fleet.policy.name,
                drain.as_ref(),
                removal.as_ref(),
                rollout.as_ref(),
            );
            fleet.rollout = Some(FleetRollout {
                generation: generation.clone(),
                stale,
                replacement_required: checkpoint.initial_stale != 0,
                deadline: checkpoint.deadline,
                first_replacement_deadline: checkpoint.first_replacement_deadline,
                current_workers: serving,
                stalled: drain.or(removal).or(rollout),
            });
        }
        Ok(())
    }

    async fn observe_drain_continuity<R: ExpiringRecordPort>(
        repository: &R,
        lifecycle: &WorkerLifecycle,
        fleet: &FleetPass,
        hosted: &HostedSnapshot,
        index: usize,
        checkpoint: &mut Checkpoint,
        now: Timestamp,
    ) -> Result<(), PortError> {
        if let Some(next) = checkpoint.observe_drains(fleet, hosted, index, now) {
            update_checkpoint(repository, lifecycle, fleet, checkpoint, next, now).await?;
        }
        Ok(())
    }

    pub(crate) async fn start_drain<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lifecycle: &WorkerLifecycle,
        fleet: &FleetPass,
        index: usize,
        instance: &InstanceId,
        now: Timestamp,
    ) -> Result<(), PortError> {
        let Some(checkpoint) = self.checkpoints.get_mut(index).and_then(Option::as_mut) else {
            return Ok(());
        };
        let Some(member) = fleet.supply.instances.iter().find(|member| {
            member.id == *instance && member.generation == InstanceGeneration::Stale
        }) else {
            return Ok(());
        };
        if checkpoint.drains.iter().any(|entry| entry.matches(member)) {
            return Ok(());
        }
        let mut next = checkpoint.clone();
        next.drains.push(DrainStart::new(member, now));
        update_checkpoint(repository, lifecycle, fleet, checkpoint, next, now).await
    }
}

fn record_stalls(
    gauge: &Gauge<u64>,
    fleet: &gang_types::FleetName,
    drain: Option<&RolloutStall>,
    removal: Option<&RolloutStall>,
    rollout: Option<&RolloutStall>,
) {
    for (reason, stall) in [
        (
            "drain_stalled",
            drain.filter(|stall| matches!(stall, RolloutStall::Drain(_))),
        ),
        (
            "unbound_worker",
            drain.filter(|stall| matches!(stall, RolloutStall::Unbound(_))),
        ),
        ("removal_stalled", removal),
        (
            "rollout_deadline",
            rollout.filter(|stall| matches!(stall, RolloutStall::Deadline)),
        ),
        (
            "surge_disabled",
            rollout.filter(|stall| matches!(stall, RolloutStall::SurgeDisabled)),
        ),
    ] {
        let labels = [
            KeyValue::new("fleet", fleet.to_string()),
            KeyValue::new("reason", reason),
        ];
        if let Some(
            RolloutStall::Drain(instance)
            | RolloutStall::Removal(instance)
            | RolloutStall::Unbound(instance),
        ) = stall
        {
            let [fleet, reason] = labels;
            gauge.record(
                1,
                &[
                    fleet,
                    reason,
                    KeyValue::new("instance", instance.to_string()),
                ],
            );
        } else {
            gauge.record(u64::from(stall.is_some()), &labels);
        }
    }
}

fn stalled_retirement(
    retirements: &[(FleetIncarnation, Timestamp)],
    fleet: &FleetPass,
    now: Timestamp,
) -> Option<RolloutStall> {
    retirements
        .iter()
        .filter(|(incarnation, committed)| {
            incarnation.fleet == fleet.policy.name
                && now.saturating_duration_since(*committed) >= fleet.policy.max_drain_wait
                && fleet.supply.instances.iter().any(|member| {
                    member.generation == InstanceGeneration::Stale
                        && member.id == incarnation.instance
                        && member.launched_at == incarnation.launched_at
                })
        })
        .map(|(incarnation, _)| &incarnation.instance)
        .min()
        .cloned()
        .map(RolloutStall::Removal)
}

impl DrainStart {
    fn new(member: &gang_spi::FleetInstance, now: Timestamp) -> Self {
        Self {
            instance: member.id.clone(),
            launched_at: member.launched_at,
            started_at: now,
        }
    }

    fn matches(&self, member: &gang_spi::FleetInstance) -> bool {
        member.id == self.instance && member.launched_at == self.launched_at
    }
}

async fn update_checkpoint<R: ExpiringRecordPort>(
    repository: &R,
    lifecycle: &WorkerLifecycle,
    fleet: &FleetPass,
    checkpoint: &mut Checkpoint,
    next: Checkpoint,
    now: Timestamp,
) -> Result<(), PortError> {
    let key = checkpoint_key(fleet);
    let expected = repository
        .get(&key, now)
        .await?
        .map(|record| record.version);
    store_checkpoint(repository, lifecycle, key, expected, &next, now).await?;
    *checkpoint = next;
    Ok(())
}

fn serving_current(fleet: &FleetPass, hosted: &HostedSnapshot, index: usize) -> Vec<InstanceId> {
    let mut serving: Vec<_> = fleet
        .supply
        .instances
        .iter()
        .filter(|member| {
            member.generation == InstanceGeneration::Current
                && member.lifecycle == InstanceLifecycle::InService
                && !hosted.is_cordoned(index, member.id.as_str())
                && hosted
                    .workers_on(&fleet.policy.name, &member.id)
                    .any(|worker| {
                        let worker = &hosted.snapshot().workers[worker];
                        worker.protocol.is_compatible()
                            && worker.current_build
                            && !worker.paused
                            && !worker.draining
                            && !worker.placement.standby
                    })
        })
        .map(|member| member.id.clone())
        .collect();
    serving.sort_unstable();
    serving
}

async fn load_or_start<R: ExpiringRecordPort>(
    repository: &R,
    lifecycle: &WorkerLifecycle,
    fleet: &FleetPass,
    checkpoint: Checkpoint,
    now: Timestamp,
) -> Result<Checkpoint, PortError> {
    let key = checkpoint_key(fleet);
    let previous = repository.get(&key, now).await?;
    if let Some(record) = &previous {
        match serde_json::from_slice::<Checkpoint>(&record.body) {
            Ok(value)
                if value.generation == checkpoint.generation
                    && (value.initial_stale != 0 || checkpoint.initial_stale == 0) =>
            {
                return Ok(value);
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(fleet = %fleet.policy.name, %error, "rebuilding undecodable worker rollout checkpoint");
            }
        }
    }
    let expected = previous.map(|record| record.version);
    store_checkpoint(repository, lifecycle, key, expected, &checkpoint, now).await?;
    Ok(checkpoint)
}

pub(crate) fn checkpoint_key(fleet: &FleetPass) -> gang_spi::RecordKey {
    records::key(
        RecordKind::FleetRollout,
        fleet.policy.name.as_str().as_bytes(),
    )
}

async fn store_checkpoint<R: ExpiringRecordPort>(
    repository: &R,
    lifecycle: &WorkerLifecycle,
    key: gang_spi::RecordKey,
    expected: Option<gang_spi::RecordVersion>,
    checkpoint: &Checkpoint,
    now: Timestamp,
) -> Result<(), PortError> {
    let body = serde_json::to_vec(checkpoint).map_err(PortError::backend)?;
    lifecycle
        .store_rollout(
            repository,
            RecordChange::PutIfVersion {
                key,
                expected,
                body: &body,
                expires_at: Timestamp::END_OF_TIME,
            },
            now,
        )
        .await
}

impl Checkpoint {
    fn observe_drains(
        &self,
        fleet: &FleetPass,
        hosted: &HostedSnapshot,
        index: usize,
        now: Timestamp,
    ) -> Option<Self> {
        let continuing = |entry: &DrainStart| {
            hosted.is_cordoned(index, entry.instance.as_str())
                && fleet.supply.instances.iter().any(|member| {
                    member.generation == InstanceGeneration::Stale && entry.matches(member)
                })
        };
        let mut observed = fleet
            .supply
            .instances
            .iter()
            .filter(|member| {
                member.generation == InstanceGeneration::Stale
                    && hosted.is_cordoned(index, member.id.as_str())
                    && !self.drains.iter().any(|entry| entry.matches(member))
            })
            .peekable();
        if observed.peek().is_none() && self.drains.iter().all(continuing) {
            return None;
        }
        let mut next = self.clone();
        next.drains.retain(continuing);
        next.drains
            .extend(observed.map(|member| DrainStart::new(member, now)));
        Some(next)
    }

    fn stalled_drain(
        &self,
        retirements: &[(FleetIncarnation, Timestamp)],
        fleet: &FleetPass,
        hosted: &HostedSnapshot,
        index: usize,
        now: Timestamp,
    ) -> Option<RolloutStall> {
        self.drains
            .iter()
            .filter(|entry| {
                now.saturating_duration_since(entry.started_at) >= fleet.policy.max_drain_wait
                    && fleet
                        .supply
                        .instances
                        .iter()
                        .any(|member| entry.matches(member))
                    && hosted.is_cordoned(index, entry.instance.as_str())
                    && !retirements.iter().any(|(incarnation, _)| {
                        incarnation.fleet == fleet.policy.name
                            && incarnation.instance == entry.instance
                            && incarnation.launched_at == entry.launched_at
                    })
            })
            .map(|entry| {
                let workers = &hosted.snapshot().workers;
                let mut session = hosted.workers_on(&fleet.policy.name, &entry.instance);
                let idle_unbound = session.next().is_some_and(|worker| {
                    let worker = &workers[worker];
                    worker.placement.instance_bound == Some(false)
                        && worker.draining
                        && worker.running_actions == 0
                }) && session.next().is_none();
                (!idle_unbound, &entry.instance)
            })
            .min()
            .map(|(ordinary_drain, instance)| {
                if ordinary_drain {
                    RolloutStall::Drain(instance.clone())
                } else {
                    RolloutStall::Unbound(instance.clone())
                }
            })
    }
    fn retain_witnesses(&self, stale: u32, serving: &mut Vec<InstanceId>) {
        if stale >= self.initial_stale {
            serving.clear();
        } else if serving
            .iter()
            .any(|id| self.initial_current.binary_search(id).is_err())
        {
            serving.retain(|id| self.initial_current.binary_search(id).is_err());
        }
    }

    fn new(
        generation: &BTreeMap<String, LaunchTemplateVersion>,
        stale: u32,
        surge: u32,
        now: Timestamp,
        cycle: Duration,
    ) -> Self {
        let waves = stale.div_ceil(surge.max(1));
        Self {
            generation: generation.clone(),
            initial_stale: stale,
            initial_current: Vec::new(),
            deadline: now + cycle.saturating_mul(waves),
            first_replacement_deadline: now + cycle.saturating_mul(u32::from(stale != 0)),
            drains: Vec::new(),
        }
    }

    fn stall(&self, stale: u32, surge: u32, now: Timestamp) -> Option<RolloutStall> {
        if stale == 0 {
            return None;
        }
        if surge == 0 {
            return Some(RolloutStall::SurgeDisabled);
        }
        (now >= self.deadline).then_some(RolloutStall::Deadline)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use gang_clock::{Clock, TestClock};
    use gang_config::WorkerLifecycleConfig;
    use gang_spi::FleetInstance;
    use opentelemetry::metrics::SyncInstrument;
    use parking_lot::Mutex;

    use super::*;

    #[derive(Default)]
    struct Measurements(Mutex<Vec<(u64, Vec<KeyValue>)>>);

    impl SyncInstrument<u64> for Measurements {
        fn measure(&self, value: u64, attributes: &[KeyValue]) {
            self.0.lock().push((value, attributes.to_vec()));
        }
    }

    #[tokio::test]
    async fn unknown_generation_reports_zero_for_each_stall_alarm() -> gang_testkit::TestResult {
        let clock = Arc::new(TestClock::default());
        let lifecycle = WorkerLifecycle::new(
            Arc::default(),
            gang_testkit::fence::valid_fence(),
            clock.clone(),
            WorkerLifecycleConfig::default(),
        );
        let mut fleet = FleetPass::new(crate::test_support::fleets().policies()[0].clone());
        fleet.supply.target_generation = Some(BTreeMap::new());
        fleet.supply.instances.push(FleetInstance {
            id: InstanceId::try_new("i-unknown")?,
            lifecycle: InstanceLifecycle::Pending,
            launched_at: clock.wall(),
            release_first: false,
            generation: InstanceGeneration::Unknown,
        });
        let samples = Arc::new(Measurements::default());
        let mut rollouts = Rollouts::new(1, 1);
        rollouts.overdue = Gauge::new(samples.clone());
        rollouts
            .observe(
                &gang_testkit::FakeRepository::default(),
                &lifecycle,
                std::slice::from_mut(&mut fleet),
                &HostedSnapshot::default(),
                clock.wall(),
            )
            .await?;
        assert!(fleet.rollout.is_none());
        let samples = samples.0.lock();
        for reason in [
            "drain_stalled",
            "unbound_worker",
            "removal_stalled",
            "rollout_deadline",
            "surge_disabled",
        ] {
            assert!(samples.contains(&(
                0,
                vec![
                    KeyValue::new("fleet", fleet.policy.name.to_string()),
                    KeyValue::new("reason", reason),
                ]
            )));
        }
        Ok(())
    }

    #[test]
    fn last_stale_scaled_in_without_a_launch_uses_existing_serving_witness()
    -> gang_testkit::TestResult {
        let mut checkpoint = Checkpoint::new(
            &BTreeMap::new(),
            4,
            1,
            Timestamp::UNIX_EPOCH,
            Duration::from_mins(35),
        );
        let instance = InstanceId::try_new("i-serving")?;
        checkpoint.initial_current.push(instance.clone());
        let mut serving = vec![instance.clone()];
        checkpoint.retain_witnesses(0, &mut serving);
        assert_eq!(serving, [instance]);
        Ok(())
    }

    #[test]
    fn production_budget_and_stall_boundary_follow_initial_stale_count() {
        let start = Timestamp::from_unix_millis(1000);
        let checkpoint = Checkpoint::new(&BTreeMap::new(), 11, 1, start, Duration::from_mins(35));
        let deadline = start + Duration::from_mins(385);
        assert_eq!(checkpoint.deadline, deadline);
        assert_eq!(
            checkpoint.first_replacement_deadline,
            start + Duration::from_mins(35)
        );
        assert_eq!(
            checkpoint.stall(1, 1, start + Duration::from_mins(384)),
            None
        );
        assert_eq!(
            checkpoint.stall(1, 1, deadline),
            Some(RolloutStall::Deadline)
        );
        assert_eq!(checkpoint.stall(0, 1, deadline), None);
    }
}
