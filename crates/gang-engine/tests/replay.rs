//! Replays recorded production attempts through the real scheduler and the real worker sampler on
//! a modelled 16-core host, with the queue kept full, and measures what the fleet then burns.
//!
//! The recorded fleet ran at 60 to 62% EC2 CPU (about 9.8 of 16 vCPUs per worker) with 875 to 1,940
//! actions queued, 98% of them under 4 cores (v0.4.16, 25 Dec 2026, 12:35 to 13:05Z). The first
//! test is the validity check: the same attempts, replayed through today's code, must land within
//! four points of that. The other tests state what a change to the estimate must achieve.
//!
//! Inputs, `tests/fixtures/replay_*.tsv`: three 10-minute windows, each preceded by 3 minutes that
//! only warm the queue. Each row is one attempt in admission order: a numeric history key, its tier,
//! the reservation production gave it, its lifetime mean CPU, its run time and its setup time
//! (dispatch to start). The windows hold every third attempt of the fleet, the share of four of its
//! twelve workers. No names, paths or targets are kept; keys are dense integers.
//!
//! Model, stated so it can be argued with:
//! - The host has 16 cores. Work outside the actions pool (the daemon, kernel, relay) takes a
//!   constant share, per window: the EC2 CPU minus the CPU of the attempts, 1.2 to 1.4 cores.
//! - An attempt demands its recorded mean for its recorded run time. Every attempt that runs 10 s or
//!   more at a mean of 2 to 8 cores has the shape ADR-73 describes (12 to 14 cores for 5 to 20% of
//!   the run, at a random point of it, over a baseline that preserves the recorded mean); the
//!   report states what share of the started attempts that is.
//! - Cores are shared by `cpu.weight` (water-filling); an attempt that gets less than it demands
//!   takes proportionally longer, because its CPU work is fixed. Pool pressure is full while demand
//!   exceeds the pool and ramps from 3% at 70% use to 25% at 100% below that, from the live
//!   pressure-against-use samples of 25 Dec.
//! - Reservations are learned: every key starts from the median lifetime mean of the whole hour
//!   (what its history would hold), and the scheduler learns from each finished attempt.
//! - Queue depth stays at `QUEUE_DEPTH`; when the trace ends it starts over. Controller to worker
//!   messages take no time.

#![cfg(test)]
#![allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use gang_clock::{Tick, Timestamp};
use gang_config::{ActionsConfig, CpuTuning};
use gang_engine::{
    AttemptCgroupSample, AttemptRegistration, CpuPoolSample, MemoryPoolSample, SampleProbe,
    SamplingConfig, SamplingRegistry, TrackedAttemptGuard, WorkerSampler, kill_channel,
    worker_load,
};
use gang_scheduler::{
    AdmissionRequest, AttemptUsage, AttemptUsageUpdate, CompletionStatus, DeclineReason,
    DiskSample, Effect, Effects, Entry, Learned, Now, OperationKey, PriorityTier, Scheduler,
    SchedulerPolicy, SketchKey, Termination, WorkerCompleted, WorkerEvent, WorkerExecuted,
    WorkerKey, WorkerRegistration, classify,
};
use gang_types::{
    ActionResources, AttemptId, Bytes, Digest, FleetActionPolicy, FleetCatalog, FleetName,
    FleetProperties, InstanceId, Isa, Mnemonic, NonZeroDuration, OperationName, Percent, Resources,
    TargetLabel, property,
};
use parking_lot::Mutex;

const HOST_MC: u64 = 16_000;
const LEDGER_MC: u64 = 15_000;
const WORKERS: usize = 4;
const QUEUE_DEPTH: usize = 450;
const WARM_MS: u64 = 180_000;
const MEASURED_MS: u64 = 600_000;
const STEP_MS: u64 = 20;
const SAMPLE_EVERY_MS: u64 = 1_000;
const KEEPALIVE_EVERY_MS: u64 = 2_000;
/// From completion of the process to the scheduler hearing `Completed`.
const TAIL_MS: u64 = 50;
/// What the sketch returns for a seeded history is 12% under the reservation production gave the
/// same history (its histogram bucket edge, and size classes the replay's catalog does not have);
/// seeding 12% higher makes the replayed reservations equal the recorded ones, which the report
/// prints as `reservation_vs_recorded`.
const SEED_PER_MILLE: u64 = 1_120;

const KEYS: &[u8] = include_bytes!("fixtures/replay_keys.tsv.zst");
/// A recorded window: its attempts, the EC2 CPU of the 12 x86 workers over the same 10 minutes,
/// and the host CPU outside the attempts (the daemon, the kernel, input fetching) in those minutes,
/// which is the EC2 CPU less the attempts' own, in millicores.
struct Window {
    name: &'static str,
    attempts: &'static [u8],
    recorded_percent: f64,
    outside_mc: u64,
}

const WINDOWS: [Window; 3] = [
    Window {
        name: "a",
        attempts: include_bytes!("fixtures/replay_a.tsv.zst"),
        recorded_percent: 61.6,
        outside_mc: 1_210,
    },
    Window {
        name: "b",
        attempts: include_bytes!("fixtures/replay_b.tsv.zst"),
        recorded_percent: 60.2,
        outside_mc: 1_430,
    },
    Window {
        name: "c",
        attempts: include_bytes!("fixtures/replay_c.tsv.zst"),
        recorded_percent: 60.4,
        outside_mc: 1_340,
    },
];

fn unpack(compressed: &[u8]) -> String {
    String::from_utf8(zstd::decode_all(compressed).expect("zstd")).expect("utf8")
}

#[derive(Clone, Copy)]
struct Row {
    key: u64,
    tier: u8,
    recorded_reserved_mc: u64,
    mean_mc: u64,
    run_ms: u64,
    setup_ms: u64,
}

fn parse_rows(text: &str) -> Vec<Row> {
    text.lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .map(|line| {
            let field: Vec<&str> = line.split('\t').collect();
            Row {
                key: field[1].parse().expect("key"),
                tier: field[2].as_bytes()[0],
                recorded_reserved_mc: field[3].parse().expect("reserved"),
                mean_mc: field[4].parse().expect("mean"),
                run_ms: field[5].parse().expect("run"),
                setup_ms: field[6].parse().expect("setup"),
            }
        })
        .collect()
}

/// `(work in millicore-milliseconds, demand in millicores)` per phase, in order.
fn phases(index: usize, row: &Row) -> Vec<(u64, u64)> {
    let whole = vec![(row.mean_mc * row.run_ms, row.mean_mc)];
    let hash = (index as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 20;
    let eligible = row.run_ms >= 10_000 && (2_000..8_000).contains(&row.mean_mc);
    if !eligible {
        return whole;
    }
    let burst_percent = 5 + hash % 16;
    let burst_mc = 12_000 + ((hash / 16) % 3) * 1_000;
    let before_percent = (hash / 48) % (100 - burst_percent);
    let baseline_mc =
        (row.mean_mc * 100).saturating_sub(burst_percent * burst_mc) / (100 - burst_percent);
    if baseline_mc < 300 {
        return whole;
    }
    let part = |percent: u64, mc: u64| (mc * row.run_ms * percent / 100, mc);
    vec![
        part(before_percent, baseline_mc),
        part(burst_percent, burst_mc),
        part(100 - burst_percent - before_percent, baseline_mc),
    ]
}

fn is_phased(row: &Row, phases: &[(u64, u64)]) -> bool {
    let _ = row;
    phases.len() > 1
}

#[derive(Default)]
struct Pool {
    usage_us: u64,
    psi_us: u64,
    attempts: HashMap<String, (u64, u64)>,
}

struct FluidProbe(Arc<Mutex<Pool>>);

impl SampleProbe for FluidProbe {
    fn read_attempt_cgroup_path(&self, side_channel_dir: &Path) -> Option<PathBuf> {
        Some(PathBuf::from("/fluid").join(side_channel_dir.file_name()?))
    }

    fn read_attempt_cgroup(&self, cgroup: &Path) -> AttemptCgroupSample {
        let name = cgroup
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");
        let Some(&(cpu_us, psi_us)) = self.0.lock().attempts.get(name) else {
            return AttemptCgroupSample::default();
        };
        AttemptCgroupSample {
            current_memory_bytes: Some(64 << 20),
            cpu_time: Some(Duration::from_micros(cpu_us)),
            cpu_psi_total_usec: Some(psi_us),
            ..AttemptCgroupSample::default()
        }
    }

    fn read_attempt_disk(&self, _attempt_dir: &Path) -> Option<u64> {
        None
    }

    fn read_memory_pool(&self, _pool_cgroup: &Path) -> MemoryPoolSample {
        MemoryPoolSample::default()
    }

    fn read_cpu_pool(&self, _pool_cgroup: Option<&Path>) -> CpuPoolSample {
        let pool = self.0.lock();
        CpuPoolSample {
            usage_usec: Some(pool.usage_us),
            psi_total_usec: Some(pool.psi_us),
        }
    }

    fn read_disk_space(&self, _work_dir: &Path) -> Option<DiskSample> {
        None
    }
}

struct Running {
    id: AttemptId,
    row: Row,
    phases: Vec<(u64, u64)>,
    weight: u64,
    assign_ms: u64,
    start_ms: u64,
    done_work: u64,
    reserved_mc: u64,
    guard: Option<TrackedAttemptGuard>,
    finished_ms: Option<u64>,
}

impl Running {
    fn demand_mc(&self) -> u64 {
        let mut before = 0;
        for &(work, rate) in &self.phases {
            before += work;
            if self.done_work < before {
                return rate;
            }
        }
        0
    }

    fn total_work(&self) -> u64 {
        self.phases.iter().map(|&(work, _)| work).sum()
    }
}

struct Host {
    key: WorkerKey,
    registry: SamplingRegistry,
    sampler: WorkerSampler<FluidProbe>,
    pool: Arc<Mutex<Pool>>,
    running: Vec<Running>,
    completing: Vec<(u64, AttemptId)>,
    reserved_mc: u64,
}

#[derive(Default)]
struct Totals {
    served_us: u64,
    reserved_mc_ms: u64,
    saturated_ms: u64,
    held_idle_mc_ms: u64,
    held_ms: u64,
    declines: u64,
    slowdowns_small: Vec<f64>,
    slowdowns_gate: Vec<f64>,
    slowdowns_phased: Vec<f64>,
    waits_gate_ms: Vec<u64>,
    reserved_ratio_sum: f64,
    reserved_ratio_n: u64,
    started: u64,
    running_ms: u64,
}

struct Replay {
    outside_mc: u64,
    scheduler: Scheduler,
    effects: Effects,
    hosts: Vec<Host>,
    rows: Vec<Row>,
    next_row: usize,
    ops: HashMap<OperationKey, (usize, u64)>,
    now_ms: u64,
    next_op: u64,
    queued: usize,
    totals: Totals,
    phased_started: u64,
}

fn cpu_tuning() -> CpuTuning {
    CpuTuning {
        headroom_percent: 5,
        saturate_utilization_percent: Percent::from_percent(92),
        clear_utilization_percent: Percent::from_percent(85),
        saturate_psi_percent: Percent::from_percent(15),
        clear_psi_percent: Percent::from_percent(8),
        decay_window: NonZeroDuration::from_secs(10),
        ..CpuTuning::default()
    }
}

fn percentile_f(values: &mut [f64], percent: usize) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    values.sort_by(f64::total_cmp);
    values[(values.len() * percent / 100).min(values.len() - 1)]
}

fn priority(tier: u8) -> i32 {
    match tier {
        b'g' => 200,
        b'i' => 150,
        _ => 50,
    }
}

impl Replay {
    #[allow(clippy::too_many_lines)]
    fn new(rows: Vec<Row>, outside_mc: u64) -> Self {
        let catalog = FleetCatalog::try_new(vec![FleetProperties::new(
            &FleetName::try_new("workers").expect("fleet"),
            Isa::X86_64,
            &"bwrap",
            &"host:sim".parse().expect("env"),
            Resources {
                vcpus: 15,
                memory: Bytes::gib(120),
                disk: Bytes::gib(1_000),
            },
            &FleetActionPolicy::default(),
            std::iter::empty(),
        )])
        .expect("catalog");
        let mut actions = ActionsConfig {
            cpu: cpu_tuning(),
            ..ActionsConfig::default()
        };
        actions.cold_start.memory = gang_config::WholeKib::from_units(64 * 1024);
        actions.cold_start.disk = gang_config::WholeKib::from_units(1024);
        let policy = SchedulerPolicy {
            actions,
            expected_gang_version: "0.3.9".to_owned(),
            attempt_budget: Duration::from_hours(2),
            completion_timeout: Duration::from_hours(2),
            worker_timeout: Duration::from_hours(2),
            ..SchedulerPolicy::default()
        };
        let mut learned =
            Learned::new(&policy.actions, &policy.scaling, catalog.len()).expect("learned");
        for line in unpack(KEYS)
            .lines()
            .filter(|line| !line.starts_with('#') && !line.is_empty())
        {
            let (key, cpu) = line.split_once('\t').expect("key row");
            let target = format!("//k:k{key}");
            learned.histories_mut().resource_mut().seed(
                SketchKey::for_attempt(Some(&target), Some("M"), ""),
                Entry::seeded(
                    cpu.parse::<u64>().expect("cpu") * SEED_PER_MILLE / 1_000,
                    64 * 1024,
                    1024,
                    8,
                    0,
                ),
            );
        }
        let mut scheduler = Scheduler::new(policy, &catalog, learned).expect("scheduler");
        let mut effects = Effects::new();
        let tuning = cpu_tuning();
        let mut hosts = Vec::new();
        for index in 0..WORKERS {
            let key = scheduler
                .register(
                    Self::now_at(0),
                    WorkerRegistration {
                        effective_max_inflight: None,
                        instance: Arc::new(
                            InstanceId::try_new(format!("i-replay-{index}")).expect("instance"),
                        ),
                        instance_type: None,
                        fleet: FleetName::try_new("workers").expect("fleet"),
                        gang_version: "0.3.9".to_owned(),
                        properties: BTreeMap::new(),
                        capacity: ActionResources {
                            cpu_millicores: LEDGER_MC,
                            memory: Bytes::gib(120),
                            disk: Bytes::gib(1_000),
                        },
                        ceilings: ActionResources {
                            cpu_millicores: LEDGER_MC,
                            memory: Bytes::gib(120),
                            disk: Bytes::gib(1_000),
                        },
                        max_inflight: None,
                        single_use: false,
                        environment: Some("host:sim".parse().expect("env")),
                        uuid_bytes: [u8::try_from(index + 1).expect("index"); 16],
                    },
                    &mut effects,
                )
                .expect("worker");
            let registry = SamplingRegistry::new(
                tuning,
                gang_config::MemoryTuning::default(),
                gang_config::DiskTuning::default(),
            );
            registry.start_session();
            let pool = Arc::new(Mutex::new(Pool::default()));
            let sampler = WorkerSampler::with_registry(
                SamplingConfig {
                    cpu: tuning,
                    physical_cpu_millicores: LEDGER_MC,
                    memory: gang_config::MemoryTuning::default(),
                    disk: gang_config::DiskTuning::default(),
                    memory_pool: None,
                    work_directory: PathBuf::from("/fluid/work"),
                    disk_per_instance_bytes: 0,
                },
                registry.clone(),
                FluidProbe(Arc::clone(&pool)),
            );
            hosts.push(Host {
                key,
                registry,
                sampler,
                pool,
                running: Vec::new(),
                completing: Vec::new(),
                reserved_mc: 0,
            });
        }
        Self {
            outside_mc,
            scheduler,
            effects,
            hosts,
            rows,
            next_row: 0,
            ops: HashMap::new(),
            now_ms: 0,
            next_op: 0,
            queued: 0,
            totals: Totals::default(),
            phased_started: 0,
        }
    }

    fn now_at(ms: u64) -> Now {
        Now {
            tick: Tick::from_elapsed(Duration::from_millis(ms)),
            wall: Timestamp::from_unix_millis(1_700_000_000_000 + ms),
        }
    }

    fn now(&self) -> Now {
        Self::now_at(self.now_ms)
    }

    fn measuring(&self) -> bool {
        self.now_ms >= WARM_MS
    }

    fn admit(&mut self) {
        let index = self.next_row % self.rows.len();
        self.next_row += 1;
        let row = self.rows[index];
        let name = format!("operations/r{}", self.next_op);
        self.next_op += 1;
        let request = AdmissionRequest {
            name: OperationName::try_new(&name).expect("name"),
            action_digest: Digest::from_bytes(name.as_bytes()),
            command_digest: format!("cmd-{name}"),
            platform_properties: [
                (property::ISA.to_owned(), "x86-64".to_owned()),
                (
                    property::ACTION_ENVIRONMENT.to_owned(),
                    "host:sim".to_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            skip_cache_lookup: true,
            do_not_cache: false,
            source: None,
            build: None,
            target: Some(TargetLabel::try_new(format!("//k:k{}", row.key)).expect("target")),
            mnemonic: Some(Mnemonic::try_new("M").expect("mnemonic")),
            priority: priority(row.tier),
            initial_watchers: 1,
        };
        self.effects.clear();
        let now = self.now();
        let key = self
            .scheduler
            .execute(now, request, &mut self.effects)
            .expect("admitted");
        self.ops.insert(key, (index, self.now_ms));
        self.queued += 1;
        self.settle();
    }

    fn event(&mut self, worker: WorkerKey, event: WorkerEvent) {
        self.effects.clear();
        let now = self.now();
        self.scheduler
            .on_worker(now, worker, event, &mut self.effects);
        self.settle();
    }

    /// Plays the worker's answer to every assignment the last call produced, until none is left.
    fn settle(&mut self) {
        loop {
            let assigned: Vec<(WorkerKey, AttemptId, OperationKey, u64, i32, u32, u64)> = self
                .effects
                .iter()
                .filter_map(|effect| match effect {
                    Effect::AssignWorker {
                        worker,
                        attempt_id,
                        operation,
                        assign_seq,
                        priority,
                        cpu_weight,
                        reservation,
                        ..
                    } => Some((
                        *worker,
                        attempt_id.clone(),
                        *operation,
                        *assign_seq,
                        *priority,
                        cpu_weight.get(),
                        reservation.cpu_millicores,
                    )),
                    _ => None,
                })
                .collect();
            if assigned.is_empty() {
                return;
            }
            self.effects.clear();
            for (worker, attempt_id, operation, assign_seq, priority, weight, reserved) in assigned
            {
                self.on_assign(
                    worker,
                    attempt_id,
                    operation,
                    assign_seq,
                    priority,
                    u64::from(weight),
                    reserved,
                );
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn on_assign(
        &mut self,
        worker: WorkerKey,
        attempt_id: AttemptId,
        operation: OperationKey,
        assign_seq: u64,
        priority: i32,
        weight: u64,
        reserved_mc: u64,
    ) {
        let index = self
            .hosts
            .iter()
            .position(|host| host.key == worker)
            .expect("host");
        let (row_index, admitted_ms) = self.ops[&operation];
        let row = self.rows[row_index];
        let host = &self.hosts[index];
        let saturated = host.registry.cpu_load().is_some_and(|load| {
            match classify(priority) {
                PriorityTier::Gate => load.gate_cpu,
                PriorityTier::Interactive => load.interactive_cpu,
                PriorityTier::Background => None,
            }
            .map_or(load.cpu_saturated, |tier| tier.saturated)
        });
        let executing = host
            .running
            .iter()
            .filter(|run| run.guard.is_some())
            .count();
        if saturated && executing > 0 {
            if self.measuring() {
                self.totals.declines += 1;
            }
            self.event(
                worker,
                WorkerEvent::Decline {
                    attempt_id,
                    reason: DeclineReason::CpuPressure,
                },
            );
            return;
        }
        host.registry.admit_assignment(assign_seq);
        self.queued -= 1;
        if self.measuring() {
            self.totals.started += 1;
            if row.tier == b'g' {
                self.totals.waits_gate_ms.push(self.now_ms - admitted_ms);
            }
            let ratio = reserved_mc as f64 / row.recorded_reserved_mc.max(1) as f64;
            self.totals.reserved_ratio_sum += ratio;
            self.totals.reserved_ratio_n += 1;
        }
        let phased = phases(row_index, &row);
        if self.measuring() && is_phased(&row, &phased) {
            self.phased_started += 1;
        }
        let host = &mut self.hosts[index];
        host.reserved_mc += reserved_mc;
        host.running.push(Running {
            id: attempt_id.clone(),
            row,
            phases: phased,
            weight,
            assign_ms: self.now_ms,
            start_ms: self.now_ms + row.setup_ms,
            done_work: 0,
            reserved_mc,
            guard: None,
            finished_ms: None,
        });
        self.event(worker, WorkerEvent::Accept { attempt_id });
        self.admit_to_depth();
    }

    fn admit_to_depth(&mut self) {
        while self.queued < QUEUE_DEPTH {
            self.admit();
        }
    }

    fn start_due(&mut self) {
        for host in &mut self.hosts {
            for run in &mut host.running {
                if run.guard.is_some() || run.finished_ms.is_some() || run.start_ms > self.now_ms {
                    continue;
                }
                let (kill, _waiter) = kill_channel();
                let name = run.id.as_str().to_owned();
                host.pool.lock().attempts.insert(name.clone(), (0, 0));
                run.guard = Some(host.registry.register(AttemptRegistration {
                    attempt: run.id.clone(),
                    attempt_dir: PathBuf::from("/fluid/work").join(&name),
                    side_channel_dir: PathBuf::from("/fluid/side").join(&name),
                    reserved_memory_bytes: 64 << 20,
                    reserved_cpu_millicores: run.reserved_mc,
                    guaranteed: false,
                    priority: Some(priority(run.row.tier)),
                    reserved_disk_bytes: 0,
                    kill,
                }));
            }
        }
    }

    /// Shares the host between the running attempts for `STEP_MS` and finishes those whose work is done.
    fn run_fluid(&mut self) {
        let available = HOST_MC - self.outside_mc;
        let measuring = self.measuring();
        let mut finished: Vec<(usize, AttemptId, Row, u64, u64)> = Vec::new();
        for (index, host) in self.hosts.iter_mut().enumerate() {
            let live: Vec<usize> = host
                .running
                .iter()
                .enumerate()
                .filter(|(_, run)| run.guard.is_some() && run.finished_ms.is_none())
                .map(|(at, _)| at)
                .collect();
            let demand: Vec<u64> = live
                .iter()
                .map(|&at| host.running[at].demand_mc())
                .collect();
            let total: u64 = demand.iter().sum();
            let served = water_fill(
                &live
                    .iter()
                    .map(|&at| host.running[at].weight)
                    .collect::<Vec<_>>(),
                &demand,
                available,
            );
            let use_fraction = total as f64 / available as f64;
            let psi = if total > available {
                1.0
            } else if use_fraction < 0.7 {
                0.03
            } else if use_fraction < 0.9 {
                0.03 + (use_fraction - 0.7) / 0.2 * 0.07
            } else {
                0.10 + (use_fraction - 0.9) / 0.1 * 0.15
            };
            let mut pool = host.pool.lock();
            let mut served_total = 0;
            for (position, &at) in live.iter().enumerate() {
                let run = &mut host.running[at];
                let got = served[position];
                run.done_work += got * STEP_MS;
                served_total += got;
                let starved = got + 20 < demand[position];
                let entry = pool.attempts.entry(run.id.as_str().to_owned()).or_default();
                entry.0 += got * STEP_MS;
                entry.1 +=
                    (STEP_MS as f64 * 1_000.0 * if starved { 1.0 } else { psi * 0.5 }) as u64;
                if run.done_work >= run.total_work() {
                    run.finished_ms = Some(self.now_ms + STEP_MS);
                    finished.push((index, run.id.clone(), run.row, run.start_ms, run.assign_ms));
                }
            }
            pool.usage_us += served_total * STEP_MS;
            pool.psi_us += (STEP_MS as f64 * 1_000.0 * psi) as u64;
            if measuring {
                self.totals.served_us += served_total * STEP_MS;
                self.totals.reserved_mc_ms += host.reserved_mc * STEP_MS;
                self.totals.running_ms += host.running.len() as u64 * STEP_MS;
            }
        }
        for (index, id, row, start_ms, _assign_ms) in finished {
            self.finish(index, &id, row, start_ms);
        }
    }

    fn finish(&mut self, index: usize, id: &AttemptId, row: Row, start_ms: u64) {
        let host = &mut self.hosts[index];
        let at = host
            .running
            .iter()
            .position(|run| run.id == *id)
            .expect("running");
        let run = &mut host.running[at];
        let guard = run.guard.take().expect("guard");
        let measured = guard.finish();
        let wall_ms = self.now_ms + STEP_MS - start_ms;
        let reserved = run.reserved_mc;
        host.reserved_mc -= reserved;
        host.completing
            .push((self.now_ms + STEP_MS + TAIL_MS, id.clone()));
        host.pool.lock().attempts.remove(id.as_str());
        let phased = run.phases.len() > 1;
        if start_ms >= WARM_MS && start_ms + wall_ms <= WARM_MS + MEASURED_MS + 60_000 {
            let slowdown = wall_ms as f64 / row.run_ms as f64;
            if row.recorded_reserved_mc < 4_000 && row.run_ms >= 500 {
                self.totals.slowdowns_small.push(slowdown);
            }
            if row.tier == b'g' && row.run_ms >= 500 {
                self.totals.slowdowns_gate.push(slowdown);
            }
            if phased {
                self.totals.slowdowns_phased.push(slowdown);
            }
        }
        let worker = host.key;
        let usage = AttemptUsage {
            peak_memory: Some(Bytes::new(64 << 20)),
            peak_disk: None,
            cpu_time: measured.cpu_time,
            cpu_pressure: measured.cpu_pressure,
            io_pressure: None,
            cpu_starved: measured.cpu_starved,
            wall_time: Duration::from_millis(wall_ms),
            oom_kills: 0,
        };
        self.event(
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: id.clone(),
                usage,
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
        );
        self.admit_to_depth();
    }

    fn complete_due(&mut self) {
        for index in 0..self.hosts.len() {
            let due: Vec<AttemptId> = {
                let host = &mut self.hosts[index];
                let now = self.now_ms;
                let (due, rest): (Vec<_>, Vec<_>) =
                    host.completing.drain(..).partition(|(at, _)| *at <= now);
                host.completing = rest;
                host.running
                    .retain(|run| !due.iter().any(|(_, id)| *id == run.id));
                due.into_iter().map(|(_, id)| id).collect()
            };
            let worker = self.hosts[index].key;
            for attempt_id in due {
                self.event(
                    worker,
                    WorkerEvent::Completed(WorkerCompleted {
                        attempt_id,
                        status: CompletionStatus::Ok,
                        execution_timestamps: None,
                    }),
                );
                self.admit_to_depth();
            }
        }
    }

    fn sample_and_report(&mut self) {
        let now_ms = self.now_ms;
        if now_ms.is_multiple_of(SAMPLE_EVERY_MS) {
            for host in &mut self.hosts {
                host.sampler
                    .sample_cpu(Tick::from_elapsed(Duration::from_millis(now_ms)));
            }
        }
        if now_ms.is_multiple_of(KEEPALIVE_EVERY_MS) {
            for index in 0..self.hosts.len() {
                let (worker, load, inflight) = {
                    let host = &self.hosts[index];
                    (
                        host.key,
                        host.registry.cpu_load(),
                        host.registry.inflight_updates(),
                    )
                };
                let inflight = inflight
                    .into_iter()
                    .filter_map(|update| {
                        Some(AttemptUsageUpdate {
                            attempt_id: AttemptId::try_new(&update.attempt).ok()?,
                            cpu_millicores: update.observed_cpu_millicores,
                            memory: Bytes::new(update.working_set_memory_bytes),
                        })
                    })
                    .collect();
                self.event(
                    worker,
                    WorkerEvent::KeepAlive {
                        cache: None,
                        memory_capacity: None,
                        load: load.map(worker_load),
                        inflight,
                    },
                );
                self.admit_to_depth();
            }
        }
        if now_ms.is_multiple_of(250) {
            self.effects.clear();
            let now = self.now();
            self.scheduler.on_timer(now, &mut self.effects);
            self.settle();
        }
    }

    fn account(&mut self) {
        if !self.measuring() {
            return;
        }
        let holds: Vec<WorkerKey> = self
            .scheduler
            .queue()
            .headrooms(0)
            .map(|(_, worker)| worker)
            .collect();
        for host in &self.hosts {
            if host
                .registry
                .cpu_load()
                .is_some_and(|load| load.interactive_cpu.is_some_and(|tier| tier.saturated))
            {
                self.totals.saturated_ms += STEP_MS;
            }
            if holds.contains(&host.key) {
                self.totals.held_ms += STEP_MS;
                self.totals.held_idle_mc_ms += LEDGER_MC.saturating_sub(host.reserved_mc) * STEP_MS;
            }
        }
    }

    fn run(&mut self) {
        self.admit_to_depth();
        while self.now_ms < WARM_MS + MEASURED_MS {
            self.now_ms += STEP_MS;
            self.start_due();
            self.run_fluid();
            self.complete_due();
            self.sample_and_report();
            self.account();
        }
    }
}

/// Weighted max-min sharing of `available` among demands.
fn water_fill(weights: &[u64], demand: &[u64], available: u64) -> Vec<u64> {
    let mut served = vec![0_u64; demand.len()];
    let mut open: Vec<usize> = (0..demand.len()).collect();
    let mut left = available;
    while !open.is_empty() && left > 0 {
        let weight_sum: u64 = open.iter().map(|&at| weights[at].max(1)).sum();
        let mut satisfied = Vec::new();
        for &at in &open {
            let share = left * weights[at].max(1) / weight_sum;
            if demand[at] - served[at] <= share {
                satisfied.push(at);
            }
        }
        if satisfied.is_empty() {
            for &at in &open {
                served[at] += left * weights[at].max(1) / weight_sum;
            }
            return served;
        }
        for at in satisfied {
            left -= demand[at] - served[at];
            served[at] = demand[at];
            open.retain(|&other| other != at);
        }
    }
    served
}

struct Outcome {
    window: &'static str,
    reference: f64,
    ec2_percent: f64,
    pool_cores: f64,
    reserved_cores: f64,
    saturated_percent: f64,
    held_idle_cores: f64,
    declines_per_hour: f64,
    small_p95: f64,
    gate_p95: f64,
    phased_p95: f64,
    gate_wait_p50_s: f64,
    reservation_ratio: f64,
    phased_share_percent: f64,
    started_per_second: f64,
    mean_attempts_per_worker: f64,
}

fn replay_window(window: &Window) -> Outcome {
    let (name, reference) = (window.name, window.recorded_percent);
    let mut replay = Replay::new(parse_rows(&unpack(window.attempts)), window.outside_mc);
    replay.run();
    let seconds = MEASURED_MS as f64 / 1_000.0;
    let per_host = |us: u64| us as f64 / 1_000_000.0 / seconds / WORKERS as f64;
    let pool_cores = per_host(replay.totals.served_us);
    let totals = &mut replay.totals;
    let mut waits: Vec<f64> = totals
        .waits_gate_ms
        .iter()
        .map(|&ms| ms as f64 / 1_000.0)
        .collect();
    Outcome {
        window: name,
        reference,
        ec2_percent: (pool_cores + window.outside_mc as f64 / 1_000.0) / (HOST_MC as f64 / 1_000.0)
            * 100.0,
        pool_cores,
        reserved_cores: totals.reserved_mc_ms as f64 / 1_000.0 / seconds / WORKERS as f64 / 1_000.0,
        saturated_percent: totals.saturated_ms as f64 / (MEASURED_MS as f64 * WORKERS as f64)
            * 100.0,
        held_idle_cores: totals.held_idle_mc_ms as f64 / 1_000.0 / MEASURED_MS as f64,
        declines_per_hour: totals.declines as f64 * 3_600.0 / seconds,
        small_p95: percentile_f(&mut totals.slowdowns_small, 95),
        gate_p95: percentile_f(&mut totals.slowdowns_gate, 95),
        phased_p95: percentile_f(&mut totals.slowdowns_phased, 95),
        gate_wait_p50_s: percentile_f(&mut waits, 50),
        reservation_ratio: totals.reserved_ratio_sum / totals.reserved_ratio_n.max(1) as f64,
        phased_share_percent: replay.phased_started as f64 * 100.0
            / replay.totals.started.max(1) as f64,
        started_per_second: replay.totals.started as f64 / seconds,
        mean_attempts_per_worker: replay.totals.running_ms as f64
            / (MEASURED_MS as f64 * WORKERS as f64),
    }
}

fn report(label: &str, outcome: &Outcome) {
    eprintln!(
        "REPLAY {label} window={} ec2_cpu={:.1}% (recorded {:.1}%) pool={:.2} reserved={:.2} saturated={:.1}% held_idle_cores={:.2} declines_per_hour={:.0} small_p95={:.3} gate_p95={:.3} phased_p95={:.3} gate_wait_p50_s={:.1} reservation_vs_recorded={:.2} phased_share={:.1}% started_per_s={:.2} running_per_worker={:.2}",
        outcome.window,
        outcome.ec2_percent,
        outcome.reference,
        outcome.pool_cores,
        outcome.reserved_cores,
        outcome.saturated_percent,
        outcome.held_idle_cores,
        outcome.declines_per_hour,
        outcome.small_p95,
        outcome.gate_p95,
        outcome.phased_p95,
        outcome.gate_wait_p50_s,
        outcome.reservation_ratio,
        outcome.phased_share_percent,
        outcome.started_per_second,
        outcome.mean_attempts_per_worker,
    );
}

fn replay_one(index: usize) -> Outcome {
    replay_window(&WINDOWS[index])
}

/// Validity: today's code, replayed on the recorded attempts, burns what production burned.
fn assert_reproduces(index: usize) {
    let outcome = replay_one(index);
    report("baseline", &outcome);
    assert!(
        (outcome.ec2_percent - outcome.reference).abs() <= 4.0,
        "window {}: the replay burns {:.1}% of the host where production burned {:.1}%",
        outcome.window,
        outcome.ec2_percent,
        outcome.reference
    );
}

/// The ship criteria for a better estimate, on the same windows.
fn assert_ships(index: usize) {
    let outcome = replay_one(index);
    report("ship", &outcome);
    assert!(
        outcome.ec2_percent >= outcome.reference + 5.0,
        "window {}: {:.1}% of the host against {:.1}% recorded",
        outcome.window,
        outcome.ec2_percent,
        outcome.reference
    );
    assert!(
        outcome.small_p95 <= 1.10,
        "window {}: small actions run {:.3}x slower at p95",
        outcome.window,
        outcome.small_p95
    );
}

#[test]
fn replay_a_reproduces_the_recorded_cpu() {
    assert_reproduces(0);
}

#[test]
fn replay_b_reproduces_the_recorded_cpu() {
    assert_reproduces(1);
}

#[test]
fn replay_c_reproduces_the_recorded_cpu() {
    assert_reproduces(2);
}

#[test]
fn a_better_estimate_ships_on_window_a() {
    assert_ships(0);
}

#[test]
fn a_better_estimate_ships_on_window_b() {
    assert_ships(1);
}

#[test]
fn a_better_estimate_ships_on_window_c() {
    assert_ships(2);
}

#[test]
fn phase_shape_preserves_the_recorded_mean() {
    for (index, mean_mc) in [(1_usize, 3_300_u64), (7, 2_000), (12, 7_900)] {
        let row = Row {
            key: 0,
            tier: b'i',
            recorded_reserved_mc: 4_000,
            mean_mc,
            run_ms: 60_000,
            setup_ms: 0,
        };
        let shaped = phases(index, &row);
        let work: u64 = shaped.iter().map(|&(work, _)| work).sum();
        let time_ms: u64 = shaped.iter().map(|&(work, rate)| work / rate).sum();
        assert!(
            work.abs_diff(mean_mc * row.run_ms) * 1_000 <= work,
            "work {work} against {}",
            mean_mc * row.run_ms
        );
        assert!(
            time_ms.abs_diff(row.run_ms) <= 3,
            "time {time_ms} against {}",
            row.run_ms
        );
    }
}

#[test]
fn water_fill_gives_weights_their_share_and_idle_cores_to_the_rest() {
    assert_eq!(
        water_fill(&[1, 1], &[1_000, 1_000], 4_000),
        vec![1_000, 1_000]
    );
    assert_eq!(
        water_fill(&[1_000, 100], &[10_000, 10_000], 11_000),
        vec![10_000, 1_000]
    );
    let served = water_fill(&[1, 1, 1], &[500, 9_000, 9_000], 6_000);
    assert_eq!(served[0], 500);
    assert!(served[1].abs_diff(served[2]) <= 1 && served.iter().sum::<u64>() <= 6_000);
}
