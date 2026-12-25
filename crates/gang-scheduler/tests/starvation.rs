//! A hold opens its worker to higher tiers for one `wait` and then closes it: an aged head starts
//! within the drain of the worker it holds, however much higher-tier or lower-tier work streams
//! past it (the ARM fleet at 17:00 to 18:00Z on 22 Dec 2026, where medium Gate and Interactive
//! actions waited 50 to 60 minutes behind small Gate actions that use more CPU than they reserve).
//!
//! 15-core workers. Small Gate actions reserve 0.5 core and use 1.1 for 20 to 100 s; about twelve
//! run per worker, so every worker measures above the saturation line while its ledger has room.
//! Medium actions arrive once the fleet is full. The guarantee: once a hold is one `wait` old, no
//! action starts on its worker but the head; a head starts within `wait` (before it holds) plus
//! `wait` (the hold open) plus `ceil(position / share)` drains, a drain being at most the longest
//! small action.

#![cfg(test)]

mod support;

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::time::Duration;

use gang_config::WholeKib;
use gang_scheduler::{
    AttemptUsage, CompletionStatus, Effect, HigherTierCpuLoad, OperationKey, QueueKey, Termination,
    TierCpuLoad, WorkerCompleted, WorkerEvent, WorkerExecuted, WorkerKey, WorkerLoadSnapshot,
};
use gang_types::{AttemptId, InstanceId, Mnemonic, TargetLabel, property};
use support::{Sim, headroom_catalog, headroom_policy, simple_request};

const PHYSICAL: u64 = 15_000;
const SMALL_RESERVE: u32 = 500;
const SMALL_USE: u64 = 1_100;
/// A small action runs 20 to 100 s.
const LONGEST_SMALL_MS: u64 = 100_000;
/// `[actions.headroom] wait`: how long an action that cannot start queues before it takes a hold.
const WAIT_MS: u64 = 30_000;
/// What a singleton hold can yield to lower tiers in one credit round: Interactive 3 and Background 1.
const YIELD_ROUND: usize = 4;
const MEDIUM_AT_MS: u64 = 130_000;
const LOAD_EVERY_MS: u64 = 2_000;

struct Running {
    worker: usize,
    attempt_id: AttemptId,
    end_ms: u64,
    use_mc: u64,
    started_ms: u64,
    assign_seq: u64,
}

struct Arm {
    sim: Sim,
    workers: Vec<WorkerKey>,
    running: BTreeMap<OperationKey, Running>,
    use_by_op: BTreeMap<OperationKey, (u64, u64)>,
    observed: Vec<u64>,
    saturated: Vec<bool>,
    sample_seq: u64,
    admitted_seq: Vec<u64>,
    started: BTreeMap<OperationKey, u64>,
    queued_at: BTreeMap<OperationKey, u64>,
    /// The small Gate actions that stream past the holds, in arrival order.
    small: Vec<OperationKey>,
    next_small: u64,
    next_background: u64,
    background: bool,
    arrival_every_ms: u64,
    /// Holds standing when the step began, and what started this step on which worker.
    held_at_step_start: Vec<(QueueKey, WorkerKey)>,
    started_this_step: Vec<(WorkerKey, OperationKey)>,
    /// Actions that started on a worker after its hold was one `wait` old, but for the head.
    intrusions: Vec<OperationKey>,
}

fn request(name: &str, priority: i32, target: &str) -> gang_scheduler::AdmissionRequest {
    let mut request = simple_request(
        name,
        name.as_bytes(),
        priority,
        false,
        Some(TargetLabel::try_new(target).expect("target")),
        Some(Mnemonic::try_new("Tlc").expect("mnemonic")),
    );
    request.skip_cache_lookup = true;
    request
}

fn medium_request(name: &str, priority: i32, cpu: u64) -> gang_scheduler::AdmissionRequest {
    let mut request = request(name, priority, &format!("//arm:{name}"));
    request
        .platform_properties
        .insert(property::CPU_MILLICORES.to_owned(), cpu.to_string());
    request
}

fn percentile(sorted: &[u64], per_cent: usize) -> u64 {
    sorted
        .get((sorted.len() * per_cent / 100).min(sorted.len().saturating_sub(1)))
        .copied()
        .unwrap_or(0)
}

impl Arm {
    /// `workers` 15-core workers; the stream of small Gate actions is scaled to the fleet, and
    /// `background` adds a stream of small Background actions.
    fn new(workers: usize, background: bool) -> Self {
        let mut policy = headroom_policy(17);
        policy.actions.cold_start.cpu_millicores = NonZeroU32::new(SMALL_RESERVE).expect("nonzero");
        policy.actions.cold_start.memory = WholeKib::from_units(1024 * 1024);
        policy.actions.cold_start.disk = WholeKib::from_units(1024 * 1024);
        policy.attempt_budget = Duration::from_hours(2);
        policy.completion_timeout = Duration::from_hours(2);
        policy.dispatch_ack_timeout = Duration::from_hours(2);
        policy.worker_timeout = Duration::from_hours(2);
        policy.client_action_timeout = Duration::from_hours(4);
        let mut sim = Sim::new(17, headroom_catalog(), policy);
        let mut keys = Vec::new();
        for index in 0..workers {
            let instance = InstanceId::try_new(format!("i-arm-{index}")).expect("instance");
            keys.push(
                sim.register_new_worker(0, std::sync::Arc::new(instance), false, false, None)
                    .expect("worker"),
            );
        }
        Self {
            sim,
            workers: keys,
            running: BTreeMap::new(),
            use_by_op: BTreeMap::new(),
            observed: vec![0; workers],
            saturated: vec![false; workers],
            sample_seq: 0,
            admitted_seq: vec![0; workers],
            started: BTreeMap::new(),
            queued_at: BTreeMap::new(),
            small: Vec::new(),
            next_small: 0,
            next_background: 0,
            background,
            arrival_every_ms: 2_800 / workers as u64,
            held_at_step_start: Vec::new(),
            started_this_step: Vec::new(),
            intrusions: Vec::new(),
        }
    }

    fn event(&mut self, worker: WorkerKey, event: WorkerEvent) {
        self.sim.effects.clear();
        let now = self.sim.now();
        self.sim
            .scheduler
            .on_worker(now, worker, event, &mut self.sim.effects);
    }

    fn submit(
        &mut self,
        request: gang_scheduler::AdmissionRequest,
        use_mc: u64,
        ms: u64,
    ) -> OperationKey {
        self.sim.effects.clear();
        let now = self.sim.now();
        let key = self
            .sim
            .scheduler
            .execute(now, request, &mut self.sim.effects)
            .expect("admitted");
        self.use_by_op.insert(key, (use_mc, ms));
        self.queued_at.insert(key, self.sim.tick_ms);
        self.accept();
        key
    }

    fn accept(&mut self) {
        loop {
            let assigned: Vec<(WorkerKey, AttemptId, OperationKey, u64)> = self
                .sim
                .effects
                .iter()
                .filter_map(|effect| match effect {
                    Effect::AssignWorker {
                        worker,
                        attempt_id,
                        operation,
                        assign_seq,
                        ..
                    } => Some((*worker, attempt_id.clone(), *operation, *assign_seq)),
                    _ => None,
                })
                .collect();
            if assigned.is_empty() {
                return;
            }
            for (worker, attempt_id, operation, assign_seq) in assigned {
                let (use_mc, ms) = self.use_by_op[&operation];
                self.event(
                    worker,
                    WorkerEvent::Accept {
                        attempt_id: attempt_id.clone(),
                    },
                );
                self.started.entry(operation).or_insert(self.sim.tick_ms);
                self.started_this_step.push((worker, operation));
                let index = self
                    .workers
                    .iter()
                    .position(|&w| w == worker)
                    .expect("worker");
                self.running.insert(
                    operation,
                    Running {
                        worker: index,
                        attempt_id,
                        end_ms: self.sim.tick_ms + ms,
                        use_mc,
                        started_ms: self.sim.tick_ms,
                        assign_seq,
                    },
                );
            }
            // Accepting may place more work; the loop reads the effects of the last event.
        }
    }

    fn finish_due(&mut self) {
        let now = self.sim.tick_ms;
        let due: Vec<OperationKey> = self
            .running
            .iter()
            .filter(|(_, run)| run.end_ms <= now)
            .map(|(key, _)| *key)
            .collect();
        for key in due {
            let run = self.running.remove(&key).expect("running");
            let worker = self.workers[run.worker];
            self.event(
                worker,
                WorkerEvent::Executed(WorkerExecuted {
                    attempt_id: run.attempt_id.clone(),
                    usage: AttemptUsage::default(),
                    termination: Termination::Exited,
                    side_channel_memory_failure: false,
                }),
            );
            self.accept();
            self.event(
                worker,
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id: run.attempt_id,
                    status: CompletionStatus::Ok,
                    execution_timestamps: None,
                }),
            );
            self.accept();
        }
    }

    fn load_tick(&mut self) {
        for index in 0..self.workers.len() {
            let mut demand = 0;
            let mut seq = self.admitted_seq[index];
            for run in self.running.values().filter(|run| run.worker == index) {
                demand += run.use_mc;
                if run.started_ms + LOAD_EVERY_MS <= self.sim.tick_ms {
                    seq = seq.max(run.assign_seq);
                }
            }
            let old = self.observed[index];
            let observed = if demand >= old {
                demand
            } else {
                old - u64::try_from(u128::from(old - demand) * 2_000 / 27_000).expect("decay")
            };
            let percent = u128::from(observed.min(PHYSICAL)) * 100;
            let psi = if demand > PHYSICAL {
                u32::try_from((demand - PHYSICAL) * 100 / demand).expect("psi")
            } else {
                0
            };
            self.saturated[index] = if self.saturated[index] {
                !(percent <= u128::from(PHYSICAL) * 75 && psi <= 5)
            } else {
                percent >= u128::from(PHYSICAL) * 85 || psi >= 10
            };
            self.observed[index] = observed;
            self.admitted_seq[index] = seq;
            self.sample_seq += 1;
            let saturated = self.saturated[index];
            let tier = TierCpuLoad {
                observed_millicores: observed,
                saturated,
                elastic_millicores: observed,
                cpu_psi_percent: Some(u8::try_from(psi.min(100)).expect("percent")),
            };
            let load = WorkerLoadSnapshot {
                observed_cpu_millicores: observed,
                non_guaranteed_observed_cpu_millicores: observed,
                cpu_psi_percent: psi,
                cpu_saturated: saturated,
                reclaimable_cpu_millicores: if saturated {
                    0
                } else {
                    PHYSICAL
                        .saturating_sub(observed)
                        .saturating_sub(PHYSICAL * 15 / 100)
                },
                sample_seq: self.sample_seq,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: Some(HigherTierCpuLoad::new(tier, tier)),
            };
            let worker = self.workers[index];
            self.event(
                worker,
                WorkerEvent::KeepAlive {
                    cache: None,
                    memory_capacity: None,
                    load: Some(load),
                    inflight: Vec::new(),
                    attempt_cpu: None,
                },
            );
            self.accept();
        }
    }

    /// Plays `until_ms` of simulated time in one-second steps: arrivals, completions, load, timers.
    /// `medium` submits the scenario's own actions.
    fn run_until(&mut self, until_ms: u64, mut medium: impl FnMut(&mut Self, u64)) {
        while self.sim.tick_ms < until_ms {
            self.sim.advance_clock(1_000, false);
            let now = self.sim.tick_ms;
            self.held_at_step_start = self.holds();
            self.started_this_step.clear();
            self.finish_due();
            while self.next_small * self.arrival_every_ms + 1_000 <= now {
                let name = format!("operations/small-{}", self.next_small);
                self.next_small += 1;
                // Durations spread over 20 to 100 s (a fixed LCG) so completions do not come in lockstep.
                let ms = 20_000 + (self.next_small.wrapping_mul(2_654_435_761) % 80) * 1_000;
                let key = self.submit(request(&name, 200, "//arm:small"), SMALL_USE, ms);
                self.small.push(key);
            }
            while self.background && self.next_background * 1_500 + 1_000 <= now {
                let name = format!("operations/background-{}", self.next_background);
                self.next_background += 1;
                let ms = 20_000 + (self.next_background.wrapping_mul(2_654_435_761) % 80) * 1_000;
                self.submit(request(&name, 0, "//arm:background"), SMALL_USE, ms);
            }
            medium(self, now);
            if now.is_multiple_of(LOAD_EVERY_MS) {
                self.load_tick();
            }
            self.sim.effects.clear();
            let now_t = self.sim.now();
            self.sim.scheduler.on_timer(now_t, &mut self.sim.effects);
            self.accept();
            self.note_intrusions();
        }
    }

    /// A hold that stood at the start of the step and still stands at its end was never released,
    /// so nothing but its head may have started on its worker in between.
    fn note_intrusions(&mut self) {
        let standing = self.holds();
        for (head, worker) in &self.held_at_step_start {
            if !standing.iter().any(|(h, w)| h == head && w == worker) {
                continue;
            }
            let age = self
                .sim
                .scheduler
                .queue()
                .headroom_age(0, *head, self.sim.now().tick)
                .map_or(0, |age| u64::try_from(age.as_millis()).unwrap_or(u64::MAX));
            // Old for the whole step: a hold that turned old during it opened its worker at its start.
            if age < WAIT_MS + 1_000 {
                continue;
            }
            for (started_on, operation) in &self.started_this_step {
                if started_on != worker || *operation == head.key {
                    continue;
                }
                self.intrusions.push(*operation);
            }
        }
    }

    fn holds(&self) -> Vec<(QueueKey, WorkerKey)> {
        self.sim.scheduler.queue().headrooms(0).collect()
    }

    fn wait_ms(&self, key: OperationKey) -> Option<u64> {
        self.started.get(&key).map(|at| at - self.queued_at[&key])
    }

    /// The small Gate actions' waits: p50, p90 and worst, in milliseconds, and how many never started.
    fn small_gate_waits(&self) -> (u64, u64, u64, usize) {
        let mut waits: Vec<u64> = self
            .small
            .iter()
            .filter_map(|&key| self.wait_ms(key))
            .collect();
        waits.sort_unstable();
        let unstarted = self.small.len() - waits.len();
        (
            percentile(&waits, 50),
            percentile(&waits, 90),
            waits.last().copied().unwrap_or(0),
            unstarted,
        )
    }

    fn report(&self, scenario: &str, medium: &[(&str, OperationKey)]) {
        let (p50, p90, worst, unstarted) = self.small_gate_waits();
        let mediums: Vec<String> = medium
            .iter()
            .map(|(name, key)| format!("{name}={:?}", self.wait_ms(*key)))
            .collect();
        eprintln!(
            "SCENARIO {scenario} workers={} small_gate n={} p50_ms={p50} p90_ms={p90} worst_ms={worst} unstarted={unstarted} intrusions={} {}",
            self.workers.len(),
            self.small.len(),
            self.intrusions.len(),
            mediums.join(" ")
        );
    }
}

/// Interactive heads queued ahead of the one under test, as the Drey trial left them.
fn submit_early_interactive(arm: &mut Arm, count: usize) {
    for index in 0..count {
        arm.submit(
            medium_request(
                &format!("early-interactive-{index}"),
                100,
                8_000 + 400 * index as u64,
            ),
            3_500,
            60_000,
        );
    }
}

/// Runs the scenario: `early` Interactive heads at 120 s, then at 130 s a 6-core Gate head and the
/// 5-core Interactive action under test. Returns the arm and the two actions.
fn scenario(
    name: &str,
    workers: usize,
    background: bool,
    early: usize,
) -> (Arm, OperationKey, OperationKey) {
    let mut arm = Arm::new(workers, background);
    let mut gate = None;
    let mut interactive = None;
    arm.run_until(MEDIUM_AT_MS + 600_000, |arm, now| {
        if now == 120_000 {
            submit_early_interactive(arm, early);
        }
        if now == MEDIUM_AT_MS {
            gate = Some(arm.submit(medium_request("gate-6core", 200, 6_000), 4_000, 60_000));
            interactive = Some(arm.submit(
                medium_request("interactive-5core", 100, 5_000),
                4_000,
                60_000,
            ));
        }
    });
    let (gate, interactive) = (gate.expect("gate"), interactive.expect("interactive"));
    arm.report(
        name,
        &[
            ("gate_6core_ms", gate),
            ("interactive_5core_ms", interactive),
        ],
    );
    (arm, gate, interactive)
}

fn assert_closed(arm: &Arm) {
    assert!(
        arm.intrusions.is_empty(),
        "{} actions started on a worker after its hold was one wait old; first {:?}",
        arm.intrusions.len(),
        arm.intrusions.first()
    );
}

/// The ARM case: Interactive heads hold workers while a Gate stream arrives. The hold closes after
/// one wait, and the head starts within a wait, the hold open for a wait, and the drains its position
/// allows: two Interactive heads share one slot at a limit of two (Gate keeps the other), so at most
/// two drains.
#[test]
fn an_interactive_head_starts_within_a_wait_and_the_drains_of_its_position() {
    let (arm, gate, interactive) = scenario("arm", 4, false, 1);
    assert_closed(&arm);
    let bound = 2 * WAIT_MS + 2 * LONGEST_SMALL_MS;
    let wait = arm.wait_ms(interactive);
    assert!(
        wait.is_some_and(|ms| ms <= bound),
        "the 5-core Interactive action waited {wait:?} ms against {bound}"
    );
    // The Gate head holds from its own wait (it has credit here), so it has the same bound as an
    // Interactive head. No bound is claimed for a Gate head that has no credit to start a hold.
    let gate_wait = arm.wait_ms(gate);
    assert!(
        gate_wait.is_some_and(|ms| ms <= bound),
        "the 6-core Gate action waited {gate_wait:?} ms against {bound}"
    );
}

/// A steady Background stream gives the credit round a refill with every dispatch. The hold still
/// closes after one wait: it does not depend on credit.
#[test]
fn a_steady_background_stream_does_not_refill_a_held_worker() {
    let (arm, _, interactive) = scenario("background", 4, true, 1);
    assert_closed(&arm);
    let bound = 2 * WAIT_MS + 2 * LONGEST_SMALL_MS;
    let wait = arm.wait_ms(interactive);
    assert!(
        wait.is_some_and(|ms| ms <= bound),
        "the 5-core Interactive action waited {wait:?} ms against {bound}"
    );
}

/// Two workers hold one: the other keeps running Gate work, and the head starts within a wait and
/// the drain of the worker it holds.
#[test]
fn on_two_workers_a_hold_leaves_the_other_worker_open() {
    let (arm, _, interactive) = scenario("two-workers", 2, false, 0);
    assert_closed(&arm);
    let bound = 2 * WAIT_MS + LONGEST_SMALL_MS;
    let wait = arm.wait_ms(interactive);
    assert!(
        wait.is_some_and(|ms| ms <= bound),
        "the 5-core Interactive action waited {wait:?} ms against {bound}"
    );
    let started_meanwhile = arm
        .small
        .iter()
        .filter_map(|key| arm.started.get(key))
        .filter(|&&at| at > MEDIUM_AT_MS && at <= MEDIUM_AT_MS + 60_000)
        .count();
    assert!(
        started_meanwhile > 0,
        "no small Gate action started in the minute after the head arrived: the open worker is shut too"
    );
}

/// A fleet of one worker: its one hold closes the whole fleet after one wait like any other, and the
/// lower-tier yield of a singleton is unchanged.
#[test]
fn on_one_worker_a_hold_closes_after_one_wait() {
    let (arm, _, interactive) = scenario("one-worker", 1, false, 0);
    assert_closed(&arm);
    // Allow one load-reporting interval past the drain for the worker's sample to catch up.
    let bound = 2 * WAIT_MS + LONGEST_SMALL_MS + LOAD_EVERY_MS;
    let wait = arm.wait_ms(interactive);
    assert!(
        wait.is_some_and(|ms| ms <= bound),
        "the 5-core Interactive action waited {wait:?} ms against {bound}"
    );
}

/// The production x86 fleet: twelve workers, a hold limit of five. Four Interactive heads and a fifth
/// queue behind a Gate stream that oversubscribes the fleet; with five holds, up to five Interactive
/// heads hold workers at once. Each hold closes after one wait, and the last head starts within two
/// waits and the drains of its position (one Interactive slot when Gate also has work).
#[test]
fn on_twelve_workers_a_gate_stream_does_not_refill_old_holds() {
    let (arm, _, interactive) = scenario("twelve-workers", 12, false, 4);
    assert_closed(&arm);
    let bound = 2 * WAIT_MS + 5 * LONGEST_SMALL_MS;
    let wait = arm.wait_ms(interactive);
    assert!(
        wait.is_some_and(|ms| ms <= bound),
        "the 5-core Interactive action waited {wait:?} ms against {bound}"
    );
}

/// A fleet of one worker keeps its yield: a Gate head's hold that has spent its tier credit lets
/// lower tiers with credit through, one credit round of them (Interactive 3, Background 1), however
/// old the hold is. A Background stream runs alongside, and the saturated worker rarely lets it
/// through (none does here), so this asserts the ceiling; the yield itself is covered by the
/// `singleton_hold_*` unit tests. The Gate head still starts within two waves and the drain of what
/// ran on the worker.
#[test]
fn on_one_worker_a_gate_hold_yields_only_one_round_of_lower_tier_work() {
    let mut arm = Arm::new(1, true);
    let mut gate = None;
    arm.run_until(MEDIUM_AT_MS + 600_000, |arm, now| {
        if now == MEDIUM_AT_MS {
            gate = Some(arm.submit(medium_request("gate-6core", 200, 6_000), 4_000, 60_000));
        }
    });
    let gate = gate.expect("gate");
    arm.report("one-worker-yield", &[("gate_6core_ms", gate)]);
    let yielded = arm.intrusions.len();
    assert!(
        yielded <= YIELD_ROUND,
        "{yielded} lower-tier actions started on the old hold, more than one credit round of {YIELD_ROUND}"
    );
    let bound = 2 * WAIT_MS + 2 * LONGEST_SMALL_MS;
    let wait = arm.wait_ms(gate);
    assert!(
        wait.is_some_and(|ms| ms <= bound),
        "the 6-core Gate action waited {wait:?} ms against {bound}"
    );
}
