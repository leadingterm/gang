use std::time::Duration;

use gang_clock::Timestamp;
use gang_reconciler::{FleetPass, FleetRollout, HostedSnapshot, RolloutStall};
use gang_spi::{
    ExpiringRecordPort, FleetIncarnation, InstanceGeneration, PortError, RecordChange, RecordKind,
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

#[derive(Deserialize, Serialize)]
struct Checkpoint {
    generation: String,
    initial_stale: u32,
    initial_current: Vec<InstanceId>,
    deadline: Timestamp,
    first_replacement_deadline: Timestamp,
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
            let drain = stalled_retirement(&self.retirements, fleet, now);
            let stalled = checkpoint.stall(stale, drain, self.surge, now);
            checkpoint.retain_witnesses(stale, &mut serving);
            record_stall(&self.overdue, &fleet.policy.name, stalled.as_ref());
            fleet.rollout = Some(FleetRollout {
                generation: generation.clone(),
                stale,
                replacement_required: checkpoint.initial_stale != 0,
                deadline: checkpoint.deadline,
                first_replacement_deadline: checkpoint.first_replacement_deadline,
                current_workers: serving,
                stalled,
            });
        }
        Ok(())
    }
}

fn stalled_retirement<'a>(
    retirements: &'a [(FleetIncarnation, Timestamp)],
    fleet: &FleetPass,
    now: Timestamp,
) -> Option<&'a InstanceId> {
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
}

fn record_stall(gauge: &Gauge<u64>, fleet: &gang_types::FleetName, stall: Option<&RolloutStall>) {
    for reason in ["drain_deadline", "rollout_deadline", "surge_disabled"] {
        let active = matches!(
            (stall, reason),
            (Some(RolloutStall::Drain(_)), "drain_deadline")
                | (Some(RolloutStall::Deadline), "rollout_deadline")
                | (Some(RolloutStall::SurgeDisabled), "surge_disabled")
        );
        let labels = [
            KeyValue::new("fleet", fleet.to_string()),
            KeyValue::new("reason", reason),
        ];
        if let Some(RolloutStall::Drain(instance)) = stall
            && active
        {
            gauge.record(
                1,
                &[
                    labels[0].clone(),
                    labels[1].clone(),
                    KeyValue::new("instance", instance.to_string()),
                ],
            );
        } else {
            gauge.record(u64::from(active), &labels);
        }
    }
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
    let key = records::key(
        RecordKind::FleetRollout,
        fleet.policy.name.as_str().as_bytes(),
    );
    let previous = records::get::<_, Checkpoint>(repository, &key, now).await?;
    let expected = match previous {
        Some(record)
            if record.value.generation == checkpoint.generation
                && (record.value.initial_stale != 0 || checkpoint.initial_stale == 0) =>
        {
            return Ok(record.value);
        }
        Some(record) => Some(record.version),
        None => None,
    };
    let body = serde_json::to_vec(&checkpoint).map_err(PortError::backend)?;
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
        .await?;
    Ok(checkpoint)
}

impl Checkpoint {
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

    fn new(generation: &str, stale: u32, surge: u32, now: Timestamp, cycle: Duration) -> Self {
        let waves = stale.div_ceil(surge.max(1));
        Self {
            generation: generation.to_owned(),
            initial_stale: stale,
            initial_current: Vec::new(),
            deadline: now + cycle.saturating_mul(waves),
            first_replacement_deadline: now + cycle.saturating_mul(u32::from(stale != 0)),
        }
    }

    fn stall(
        &self,
        stale: u32,
        drain: Option<&InstanceId>,
        surge: u32,
        now: Timestamp,
    ) -> Option<RolloutStall> {
        if stale == 0 {
            return None;
        }
        if let Some(instance) = drain {
            return Some(RolloutStall::Drain(instance.clone()));
        }
        if surge == 0 {
            return Some(RolloutStall::SurgeDisabled);
        }
        (now >= self.deadline).then_some(RolloutStall::Deadline)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn last_stale_scaled_in_without_a_launch_uses_existing_serving_witness()
    -> gang_testkit::TestResult {
        let mut checkpoint = Checkpoint::new(
            "generation",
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
        let checkpoint = Checkpoint::new("generation", 11, 1, start, Duration::from_mins(35));
        let deadline = start + Duration::from_mins(385);
        assert_eq!(checkpoint.deadline, deadline);
        assert_eq!(
            checkpoint.first_replacement_deadline,
            start + Duration::from_mins(35)
        );
        assert_eq!(
            checkpoint.stall(1, None, 1, start + Duration::from_mins(384)),
            None
        );
        assert_eq!(
            checkpoint.stall(1, None, 1, deadline),
            Some(RolloutStall::Deadline)
        );
        assert_eq!(checkpoint.stall(0, None, 1, deadline), None);
    }
}
