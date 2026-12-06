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
    pub(crate) generation_known: Gauge<u64>,
    observed: bool,
    logged_stalls: Vec<InstanceStalls>,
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

pub(crate) const CERTIFICATE_RECONNECT_GRACE: Duration = Duration::from_secs(30);

/// The instances of one fleet stalled for each per-instance reason, each list sorted.
#[derive(Default, PartialEq)]
struct InstanceStalls {
    drain: Vec<InstanceId>,
    unbound: Vec<InstanceId>,
    removal: Vec<InstanceId>,
}

impl InstanceStalls {
    /// The stall reported in the fleet's rollout: unbound, then drain, then removal, each
    /// naming its smallest instance.
    fn first(&self) -> Option<RolloutStall> {
        self.unbound
            .first()
            .cloned()
            .map(RolloutStall::Unbound)
            .or_else(|| self.drain.first().cloned().map(RolloutStall::Drain))
            .or_else(|| self.removal.first().cloned().map(RolloutStall::Removal))
    }

    fn by_reason(&self) -> [(&'static str, &[InstanceId]); 3] {
        [
            ("drain_stalled", self.drain.as_slice()),
            ("unbound_worker", self.unbound.as_slice()),
            ("removal_stalled", self.removal.as_slice()),
        ]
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
            observed: false,
            logged_stalls: (0..fleets).map(|_| InstanceStalls::default()).collect(),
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
        self.observed = true;
        let mut known = vec![false; fleets.len()];
        let result = self
            .evaluate(repository, lifecycle, fleets, hosted, now, &mut known)
            .await;
        self.record_generation_known(fleets, known);
        result
    }

    /// Starts a pass, which has observed no rollouts yet.
    pub(crate) fn begin_pass(&mut self) {
        self.observed = false;
    }

    /// Records every fleet's target generation as unknown when the pass ended before it observed
    /// the rollouts, so a stalled controller cannot keep exporting the last known value.
    pub(crate) fn record_unobserved(&self, fleets: &[FleetPass]) {
        if !self.observed {
            self.record_generation_known(fleets, vec![false; fleets.len()]);
        }
    }

    fn record_generation_known(&self, fleets: &[FleetPass], known: impl IntoIterator<Item = bool>) {
        for (fleet, known) in fleets.iter().zip(known) {
            self.generation_known.record(
                u64::from(known),
                &[KeyValue::new("fleet", fleet.policy.name.to_string())],
            );
        }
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
        let logged_stalls = &mut self.logged_stalls;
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
            let mut stalls = if let Some(checkpoint) = checkpoint.as_mut() {
                Self::observe_drain_continuity(
                    repository, lifecycle, fleet, hosted, index, checkpoint, now,
                )
                .await?;
                checkpoint.stalled_drains(&self.retirements, fleet, hosted, index, now)
            } else {
                InstanceStalls::default()
            };
            stalls.removal = stalled_removals(&self.retirements, fleet, now);
            let instance_stall = stalls.first();
            record_instance_stalls(
                &self.overdue,
                &fleet.policy.name,
                &mut logged_stalls[index],
                stalls,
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
                stalled: instance_stall.or(rollout),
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

/// Records the number of instances stalled per reason, one series per fleet and reason, and
/// logs a reason's stalled instances whenever they differ from those last logged.
fn record_instance_stalls(
    gauge: &Gauge<u64>,
    fleet: &gang_types::FleetName,
    logged: &mut InstanceStalls,
    current: InstanceStalls,
) {
    for (reason, instances) in current.by_reason() {
        gauge.record(
            u64::try_from(instances.len()).unwrap_or(u64::MAX),
            &[
                KeyValue::new("fleet", fleet.to_string()),
                KeyValue::new("reason", reason),
            ],
        );
    }
    if *logged == current {
        return;
    }
    let changes = current.by_reason().into_iter().zip(logged.by_reason());
    for ((reason, instances), (_, before)) in changes {
        if instances == before {
            continue;
        }
        if instances.is_empty() {
            tracing::info!(%fleet, reason, "worker rollout stall cleared");
        } else {
            tracing::warn!(
                %fleet,
                reason,
                stalled = instances.len(),
                ?instances,
                "worker rollout instances stalled"
            );
        }
    }
    *logged = current;
}

fn stalled_removals(
    retirements: &[(FleetIncarnation, Timestamp)],
    fleet: &FleetPass,
    now: Timestamp,
) -> Vec<InstanceId> {
    let mut stalled: Vec<InstanceId> = retirements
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
        .map(|(incarnation, _)| incarnation.instance.clone())
        .collect();
    stalled.sort_unstable();
    stalled.dedup();
    stalled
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
    ) -> InstanceStalls {
        let mut stalls = InstanceStalls::default();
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
            let stalled = match role_only_expires {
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
            stalled.push(entry.instance.clone());
        }
        for stalled in [&mut stalls.drain, &mut stalls.unbound] {
            stalled.sort_unstable();
            stalled.dedup();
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
        let samples = Arc::new(Measurements::default());
        let mut rollouts = Rollouts::new(1, 1);
        rollouts.overdue = Gauge::new(samples.clone());
        let mut checkpoint =
            Checkpoint::new(&BTreeMap::new(), 1, 1, clock.wall(), Duration::from_mins(1));
        let mut snapshot = gang_spi::SchedulerSnapshot::default();
        for id in ["i-unknown-a", "i-unknown-b"] {
            let member = FleetInstance {
                id: InstanceId::try_new(id)?,
                lifecycle: InstanceLifecycle::Pending,
                launched_at: clock.wall(),
                release_first: false,
                generation: InstanceGeneration::Unknown,
            };
            checkpoint
                .drains
                .push(DrainStart::new(&member, clock.wall()));
            snapshot.cordons.push(gang_spi::InstanceCordon {
                fleet: 0,
                instance: Arc::new(member.id.clone()),
                replacing: true,
            });
            fleet.supply.instances.push(member);
        }
        rollouts.checkpoints[0] = Some(checkpoint);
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
            2,
            vec![
                KeyValue::new("fleet", fleet.policy.name.to_string()),
                KeyValue::new("reason", "drain_stalled"),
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

    /// The last value recorded for `reason`; every sample must be a `{fleet, reason}` series.
    fn exported(samples: &Measurements, reason: &str) -> Option<u64> {
        let mut last = None;
        for (value, attributes) in samples.0.lock().iter() {
            assert_eq!(
                attributes.len(),
                2,
                "not a {{fleet, reason}} series: {attributes:?}"
            );
            if attributes.contains(&KeyValue::new("reason", reason.to_owned())) {
                last = Some(*value);
            }
        }
        last
    }

    fn record_drains(
        gauge: &Gauge<u64>,
        logged: &mut InstanceStalls,
        instances: &[&str],
    ) -> gang_testkit::TestResult {
        let fleet = crate::test_support::fleets().policies()[0].name.clone();
        let mut stalls = InstanceStalls::default();
        for id in instances {
            stalls.drain.push(InstanceId::try_new(*id)?);
        }
        record_instance_stalls(gauge, &fleet, logged, stalls);
        Ok(())
    }

    #[test]
    fn stalled_count_follows_the_stalled_instances() -> gang_testkit::TestResult {
        let samples = Arc::new(Measurements::default());
        let gauge = Gauge::new(samples.clone());
        let mut logged = InstanceStalls::default();
        record_drains(&gauge, &mut logged, &[])?;
        assert_eq!(exported(&samples, "drain_stalled"), Some(0));
        record_drains(&gauge, &mut logged, &["i-a", "i-b"])?;
        assert_eq!(exported(&samples, "drain_stalled"), Some(2));
        record_drains(&gauge, &mut logged, &["i-b"])?;
        assert_eq!(exported(&samples, "drain_stalled"), Some(1));
        record_drains(&gauge, &mut logged, &[])?;
        assert_eq!(exported(&samples, "drain_stalled"), Some(0));
        assert_eq!(exported(&samples, "unbound_worker"), Some(0));
        assert_eq!(exported(&samples, "removal_stalled"), Some(0));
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
