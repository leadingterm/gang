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
    generation_known: Gauge<u64>,
    stalled_instances: Vec<[Option<InstanceId>; INSTANCE_REASONS]>,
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

const INSTANCE_REASONS: usize = 3;

pub(crate) const CERTIFICATE_RECONNECT_GRACE: Duration = Duration::from_secs(30);

#[derive(Default)]
struct DrainStalls {
    drain: Option<InstanceId>,
    unbound: Option<InstanceId>,
}

impl DrainStalls {
    fn first(self) -> Option<RolloutStall> {
        self.unbound
            .map(RolloutStall::Unbound)
            .or_else(|| self.drain.map(RolloutStall::Drain))
    }
}

impl Rollouts {
    pub(crate) fn new(fleets: usize, surge: u16) -> Self {
        let meter = opentelemetry::global::meter("gang.control");
        Self {
            checkpoints: (0..fleets).map(|_| None).collect(),
            surge: u32::from(surge),
            overdue: meter
                .u64_gauge("gang.control.worker.rollout_stalled")
                .build(),
            generation_known: meter
                .u64_gauge("gang.control.worker.rollout_generation_known")
                .build(),
            stalled_instances: vec![[None, None, None]; fleets],
            retirements: Vec::new(),
        }
    }

    /// Evaluates every fleet's rollout and records, for each fleet on every pass, whether its
    /// target generation was known; fleet-level stall samples are meaningful only while it is.
    pub(crate) async fn observe<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lifecycle: &WorkerLifecycle,
        fleets: &mut [FleetPass],
        hosted: &HostedSnapshot,
        now: Timestamp,
    ) -> Result<(), PortError> {
        let mut known = vec![false; fleets.len()];
        let result = self
            .evaluate(repository, lifecycle, fleets, hosted, now, &mut known)
            .await;
        for (fleet, known) in fleets.iter().zip(known) {
            self.generation_known.record(
                u64::from(known),
                &[KeyValue::new("fleet", fleet.policy.name.to_string())],
            );
        }
        result
    }

    async fn evaluate<R: ExpiringRecordPort>(
        &mut self,
        repository: &R,
        lifecycle: &WorkerLifecycle,
        fleets: &mut [FleetPass],
        hosted: &HostedSnapshot,
        now: Timestamp,
        known: &mut [bool],
    ) -> Result<(), PortError> {
        self.retirements.clear();
        if fleets.iter().any(|fleet| {
            fleet.supply.target_generation.is_some()
                && fleet
                    .supply
                    .instances
                    .iter()
                    .any(|member| member.generation != InstanceGeneration::Current)
        }) && let Err(error) = lifecycle
            .timed_retirements(repository, &mut self.retirements)
            .await
        {
            tracing::warn!(%error, "cannot read committed retirement times");
            return Err(error);
        }
        let stalled_instances = &mut self.stalled_instances;
        for (index, (fleet, checkpoint)) in fleets.iter_mut().zip(&mut self.checkpoints).enumerate()
        {
            let stale = stale_count(fleet);
            if let Some(generation) = &fleet.supply.target_generation
                && (stale.is_some()
                    || fleet
                        .supply
                        .instances
                        .iter()
                        .any(|member| member.generation == InstanceGeneration::Stale))
            {
                let initial_stale = stale.unwrap_or(0);
                let replaced = checkpoint.as_ref().is_none_or(|entry| {
                    entry.generation != *generation
                        || (entry.initial_stale == 0 && initial_stale != 0)
                });
                if replaced {
                    let cycle = fleet
                        .policy
                        .max_drain_wait
                        .saturating_add(fleet.policy.boot_grace);
                    let mut initial =
                        Checkpoint::new(generation, initial_stale, self.surge, now, cycle);
                    initial.initial_current = serving_current(fleet, hosted, index);
                    *checkpoint =
                        Some(load_or_start(repository, lifecycle, fleet, initial, now).await?);
                }
            }
            let drains = if let Some(checkpoint) = checkpoint.as_mut() {
                Self::observe_drain_continuity(
                    repository, lifecycle, fleet, hosted, index, checkpoint, now,
                )
                .await?;
                checkpoint.stalled_drains(&self.retirements, fleet, hosted, index, now)
            } else {
                DrainStalls::default()
            };
            let removal = stalled_retirement(&self.retirements, fleet, now);
            record_instance_stalls(
                &self.overdue,
                &fleet.policy.name,
                &mut stalled_instances[index],
                &drains,
                removal.as_ref(),
            );
            let Some((checkpoint, stale)) = checkpoint.as_ref().zip(stale) else {
                fleet.rollout = None;
                continue;
            };
            known[index] = true;
            let rollout = checkpoint.stall(stale, self.surge, now);
            record_fleet_stalls(&self.overdue, &fleet.policy.name, rollout.as_ref());
            let mut serving = serving_current(fleet, hosted, index);
            checkpoint.retain_witnesses(stale, &mut serving);
            fleet.rollout = Some(FleetRollout {
                generation: checkpoint.generation.clone(),
                stale,
                replacement_required: checkpoint.initial_stale != 0,
                deadline: checkpoint.deadline,
                first_replacement_deadline: checkpoint.first_replacement_deadline,
                current_workers: serving,
                stalled: drains.first().or(removal).or(rollout),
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

fn stale_count(fleet: &FleetPass) -> Option<u32> {
    fleet.supply.target_generation.as_ref()?;
    let mut stale = 0u32;
    for member in &fleet.supply.instances {
        match member.generation {
            InstanceGeneration::Unknown => return None,
            InstanceGeneration::Stale => stale = stale.saturating_add(1),
            InstanceGeneration::Current => {}
        }
    }
    Some(stale)
}

fn record_fleet_stalls(
    gauge: &Gauge<u64>,
    fleet: &gang_types::FleetName,
    rollout: Option<&RolloutStall>,
) {
    for (reason, stall) in [
        (
            "rollout_deadline",
            rollout.filter(|stall| matches!(stall, RolloutStall::Deadline)),
        ),
        (
            "surge_disabled",
            rollout.filter(|stall| matches!(stall, RolloutStall::SurgeDisabled)),
        ),
    ] {
        gauge.record(
            u64::from(stall.is_some()),
            &[
                KeyValue::new("fleet", fleet.to_string()),
                KeyValue::new("reason", reason),
            ],
        );
    }
}

/// Gauges are exported cumulatively, so a series keeps its last value until
/// it is overwritten: a cleared or replaced stall must record 0 for the exact
/// instance series that last recorded 1. `live` holds that instance per reason.
/// Series cardinality per fleet and reason is the number of distinct instances
/// that have stalled in this process, plus the instance-free clear series.
fn record_instance_stalls(
    gauge: &Gauge<u64>,
    fleet: &gang_types::FleetName,
    live: &mut [Option<InstanceId>; INSTANCE_REASONS],
    drains: &DrainStalls,
    removal: Option<&RolloutStall>,
) {
    let removed = match removal {
        Some(RolloutStall::Removal(instance)) => Some(instance),
        _ => None,
    };
    let current = [drains.drain.as_ref(), drains.unbound.as_ref(), removed];
    let reasons = ["drain_stalled", "unbound_worker", "removal_stalled"];
    for ((reason, instance), live) in reasons.into_iter().zip(current).zip(live) {
        let series = |instance: Option<&InstanceId>| {
            let mut labels = vec![
                KeyValue::new("fleet", fleet.to_string()),
                KeyValue::new("reason", reason),
            ];
            labels.extend(instance.map(|id| KeyValue::new("instance", id.to_string())));
            labels
        };
        if let Some(previous) = live.as_ref().filter(|previous| Some(*previous) != instance) {
            gauge.record(0, &series(Some(previous)));
        }
        match instance {
            Some(instance) => gauge.record(1, &series(Some(instance))),
            None => gauge.record(0, &series(None)),
        }
        *live = instance.cloned();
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
                    member.generation != InstanceGeneration::Current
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
    mut checkpoint: Checkpoint,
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
            Ok(value) if value.generation == checkpoint.generation => {
                checkpoint.drains = value.drains;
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
                    member.generation != InstanceGeneration::Current && entry.matches(member)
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

    fn stalled_drains(
        &self,
        retirements: &[(FleetIncarnation, Timestamp)],
        fleet: &FleetPass,
        hosted: &HostedSnapshot,
        index: usize,
        now: Timestamp,
    ) -> DrainStalls {
        let mut stalls = DrainStalls::default();
        let drains = self.drains.iter().filter(|entry| {
            fleet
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
        });
        for entry in drains {
            let mut sessions = hosted.workers_on(&fleet.policy.name, &entry.instance);
            let role_only_expires = sessions.next().and_then(|worker| {
                (sessions.next().is_none())
                    .then(|| {
                        hosted.snapshot().workers[worker]
                            .placement
                            .role_only_expires
                    })
                    .flatten()
            });
            let slot = match role_only_expires {
                Some(expires) if now >= expires + CERTIFICATE_RECONNECT_GRACE => {
                    &mut stalls.unbound
                }
                None if now.saturating_duration_since(entry.started_at)
                    >= fleet.policy.max_drain_wait =>
                {
                    &mut stalls.drain
                }
                _ => continue,
            };
            if slot
                .as_ref()
                .is_none_or(|instance| entry.instance < *instance)
            {
                *slot = Some(entry.instance.clone());
            }
        }
        stalls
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
    async fn unknown_generation_reports_tracked_drain_without_fleet_alarm_samples()
    -> gang_testkit::TestResult {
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
        let mut checkpoint =
            Checkpoint::new(&BTreeMap::new(), 1, 1, clock.wall(), Duration::from_mins(1));
        let member = &fleet.supply.instances[0];
        checkpoint
            .drains
            .push(DrainStart::new(member, clock.wall()));
        rollouts.checkpoints[0] = Some(checkpoint);
        let mut snapshot = gang_spi::SchedulerSnapshot::default();
        snapshot.cordons.push(gang_spi::InstanceCordon {
            fleet: 0,
            instance: Arc::new(member.id.clone()),
            replacing: true,
        });
        let mut hosted = HostedSnapshot::default();
        hosted.replace(&mut snapshot);
        clock.advance(fleet.policy.max_drain_wait);
        rollouts
            .observe(
                &gang_testkit::FakeRepository::default(),
                &lifecycle,
                std::slice::from_mut(&mut fleet),
                &hosted,
                clock.wall(),
            )
            .await?;
        assert!(fleet.rollout.is_none());
        let samples = samples.0.lock();
        assert!(samples.contains(&(
            1,
            vec![
                KeyValue::new("fleet", fleet.policy.name.to_string()),
                KeyValue::new("reason", "drain_stalled"),
                KeyValue::new("instance", "i-unknown"),
            ]
        )));
        for reason in ["unbound_worker", "removal_stalled"] {
            assert!(samples.contains(&(
                0,
                vec![
                    KeyValue::new("fleet", fleet.policy.name.to_string()),
                    KeyValue::new("reason", reason),
                ]
            )));
        }
        assert_eq!(samples.len(), 3);
        Ok(())
    }

    /// Two fleets with a target generation and one member each, of the given generations.
    fn generation_fleets(
        generations: [InstanceGeneration; 2],
    ) -> gang_testkit::TestResult<Vec<FleetPass>> {
        let policies = crate::test_support::fleets_of(vec![("first", 1), ("second", 1)]);
        let mut fleets = Vec::new();
        for ((policy, id), generation) in policies
            .policies()
            .iter()
            .zip(["i-first", "i-second"])
            .zip(generations)
        {
            let mut fleet = FleetPass::new(policy.clone());
            fleet.supply.target_generation = Some(BTreeMap::new());
            fleet.supply.instances.push(FleetInstance {
                id: InstanceId::try_new(id)?,
                lifecycle: InstanceLifecycle::InService,
                launched_at: Timestamp::UNIX_EPOCH,
                release_first: false,
                generation,
            });
            fleets.push(fleet);
        }
        Ok(fleets)
    }

    /// Runs one pass and returns it with the `rollout_generation_known` samples it recorded.
    async fn observe_generation_known(
        rollouts: &mut Rollouts,
        repository: &gang_testkit::FakeRepository,
        fleets: &mut [FleetPass],
    ) -> (Result<(), PortError>, Vec<(u64, Vec<KeyValue>)>) {
        let clock = Arc::new(TestClock::default());
        let lifecycle = WorkerLifecycle::new(
            Arc::default(),
            gang_testkit::fence::valid_fence(),
            clock.clone(),
            WorkerLifecycleConfig::default(),
        );
        let samples = Arc::new(Measurements::default());
        rollouts.generation_known = Gauge::new(samples.clone());
        let result = rollouts
            .observe(
                repository,
                &lifecycle,
                fleets,
                &HostedSnapshot::default(),
                clock.wall(),
            )
            .await;
        let samples = samples.0.lock().clone();
        (result, samples)
    }

    fn generation_known_series(fleets: &[FleetPass], known: u64) -> Vec<(u64, Vec<KeyValue>)> {
        fleets
            .iter()
            .map(|fleet| {
                let labels = vec![KeyValue::new("fleet", fleet.policy.name.to_string())];
                (known, labels)
            })
            .collect()
    }

    #[tokio::test]
    async fn unknown_generation_records_generation_unknown_for_every_fleet()
    -> gang_testkit::TestResult {
        let mut fleets = generation_fleets([InstanceGeneration::Unknown; 2])?;
        fleets[1].supply.target_generation = None;
        let mut rollouts = Rollouts::new(2, 1);
        let repository = gang_testkit::FakeRepository::default();
        let (result, samples) =
            observe_generation_known(&mut rollouts, &repository, &mut fleets).await;
        result?;
        assert_eq!(samples, generation_known_series(&fleets, 0));
        Ok(())
    }

    #[tokio::test]
    async fn retirement_read_failure_records_generation_unknown() -> gang_testkit::TestResult {
        let mut fleets =
            generation_fleets([InstanceGeneration::Stale, InstanceGeneration::Current])?;
        let mut rollouts = Rollouts::new(2, 1);
        let repository = gang_testkit::FakeRepository::default();
        repository.fail_records(true);
        let (result, samples) =
            observe_generation_known(&mut rollouts, &repository, &mut fleets).await;
        assert!(result.is_err(), "the retirement read was made to fail");
        assert_eq!(samples, generation_known_series(&fleets, 0));
        Ok(())
    }

    #[tokio::test]
    async fn known_generation_records_generation_known() -> gang_testkit::TestResult {
        let mut fleets = generation_fleets([InstanceGeneration::Current; 2])?;
        let mut rollouts = Rollouts::new(2, 1);
        for checkpoint in &mut rollouts.checkpoints {
            *checkpoint = Some(Checkpoint::new(
                &BTreeMap::new(),
                1,
                1,
                Timestamp::UNIX_EPOCH,
                Duration::from_mins(1),
            ));
        }
        let repository = gang_testkit::FakeRepository::default();
        let (result, samples) =
            observe_generation_known(&mut rollouts, &repository, &mut fleets).await;
        result?;
        assert_eq!(samples, generation_known_series(&fleets, 1));
        assert!(fleets.iter().all(|fleet| fleet.rollout.is_some()));
        Ok(())
    }

    /// Cumulative export: each attribute set keeps its latest recorded value.
    /// Returns the maximum across the `{fleet, reason}` dimension set.
    fn exported_maximum(samples: &Measurements, reason: &str) -> Option<u64> {
        let mut latest: Vec<(Vec<KeyValue>, u64)> = Vec::new();
        for (value, attributes) in samples.0.lock().iter() {
            if !attributes.contains(&KeyValue::new("reason", reason.to_owned())) {
                continue;
            }
            match latest.iter_mut().find(|(seen, _)| seen == attributes) {
                Some(entry) => entry.1 = *value,
                None => latest.push((attributes.clone(), *value)),
            }
        }
        latest.into_iter().map(|(_, value)| value).max()
    }

    fn record_drain(
        gauge: &Gauge<u64>,
        live: &mut [Option<InstanceId>; INSTANCE_REASONS],
        instance: Option<&str>,
    ) -> gang_testkit::TestResult {
        let fleet = crate::test_support::fleets().policies()[0].name.clone();
        let stalls = DrainStalls {
            drain: instance.map(InstanceId::try_new).transpose()?,
            unbound: None,
        };
        record_instance_stalls(gauge, &fleet, live, &stalls, None);
        Ok(())
    }

    #[test]
    fn cleared_instance_stall_exports_zero_for_its_own_series() -> gang_testkit::TestResult {
        let samples = Arc::new(Measurements::default());
        let gauge = Gauge::new(samples.clone());
        let mut live = [None, None, None];
        record_drain(&gauge, &mut live, Some("i-a"))?;
        assert_eq!(exported_maximum(&samples, "drain_stalled"), Some(1));
        record_drain(&gauge, &mut live, None)?;
        assert_eq!(exported_maximum(&samples, "drain_stalled"), Some(0));
        let last_a = samples
            .0
            .lock()
            .iter()
            .rfind(|(_, attributes)| attributes.contains(&KeyValue::new("instance", "i-a")))
            .map(|(value, _)| *value);
        assert_eq!(last_a, Some(0));
        Ok(())
    }

    #[test]
    fn second_instance_stalling_clears_the_first_series() -> gang_testkit::TestResult {
        let samples = Arc::new(Measurements::default());
        let gauge = Gauge::new(samples.clone());
        let mut live = [None, None, None];
        record_drain(&gauge, &mut live, Some("i-a"))?;
        record_drain(&gauge, &mut live, Some("i-b"))?;
        assert_eq!(exported_maximum(&samples, "drain_stalled"), Some(1));
        record_drain(&gauge, &mut live, None)?;
        assert_eq!(exported_maximum(&samples, "drain_stalled"), Some(0));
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
