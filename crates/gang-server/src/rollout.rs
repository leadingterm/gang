use std::time::Duration;

use gang_clock::Timestamp;
use gang_reconciler::{FleetPass, FleetRollout, HostedSnapshot, RolloutStall};
use gang_spi::{ExpiringRecordPort, InstanceGeneration, PortError, RecordChange, RecordKind};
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
            let replaced = checkpoint.as_ref().is_none_or(|entry| {
                entry.generation != *generation || (entry.initial_stale == 0 && stale != 0)
            });
            if replaced {
                *checkpoint = Some(
                    load_or_start(
                        repository, lifecycle, fleet, generation, stale, self.surge, now,
                    )
                    .await?,
                );
            }
            let Some(checkpoint) = checkpoint else {
                continue;
            };
            let stalled = checkpoint.stall(stale, fleet.stalled_drain.as_ref(), self.surge, now);
            let mut current_workers = Vec::new();
            if stale < checkpoint.initial_stale {
                current_workers.extend(
                    fleet
                        .supply
                        .instances
                        .iter()
                        .filter(|member| {
                            member.generation == InstanceGeneration::Current
                                && member.lifecycle == InstanceLifecycle::InService
                                && checkpoint
                                    .initial_current
                                    .binary_search(&member.id)
                                    .is_err()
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
                        .map(|member| member.id.clone()),
                );
                current_workers.sort_unstable();
            }
            self.overdue.record(
                u64::from(stalled.is_some()),
                &[KeyValue::new("fleet", fleet.policy.name.to_string())],
            );
            fleet.rollout = Some(FleetRollout {
                generation: generation.clone(),
                stale,
                replacement_required: checkpoint.initial_stale != 0,
                deadline: checkpoint.deadline,
                first_replacement_deadline: checkpoint.first_replacement_deadline,
                current_workers,
                stalled,
            });
        }
        Ok(())
    }
}

async fn load_or_start<R: ExpiringRecordPort>(
    repository: &R,
    lifecycle: &WorkerLifecycle,
    fleet: &FleetPass,
    generation: &str,
    stale: u32,
    surge: u32,
    now: Timestamp,
) -> Result<Checkpoint, PortError> {
    let key = records::key(
        RecordKind::FleetRollout,
        fleet.policy.name.as_str().as_bytes(),
    );
    let previous = records::get::<_, Checkpoint>(repository, &key, now).await?;
    let expected = match previous {
        Some(record)
            if record.value.generation == generation
                && (record.value.initial_stale != 0 || stale == 0) =>
        {
            return Ok(record.value);
        }
        Some(record) => Some(record.version),
        None => None,
    };
    let cycle = fleet
        .policy
        .max_drain_wait
        .saturating_add(fleet.policy.boot_grace);
    let mut checkpoint = Checkpoint::new(generation, stale, surge, now, cycle);
    checkpoint.initial_current.extend(
        fleet
            .supply
            .instances
            .iter()
            .filter(|member| member.generation == InstanceGeneration::Current)
            .map(|member| member.id.clone()),
    );
    checkpoint.initial_current.sort_unstable();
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
