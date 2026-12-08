//! Previous-release upgrades and candidate refreshes with held original-controller work.
//! The held build keeps its rendered rc byte-for-byte; fresh work uses both that rc
//! and a separately rendered candidate rc.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, mpsc};
use std::thread::{Scope, ScopedJoinHandle};
use std::time::{Duration, Instant};

use gang_types::Url;

use crate::bazel::Bazel;
use crate::build_output::BuildOutcome;
use crate::check::Check;
use crate::cluster::{Cluster, Retiring};
use crate::errors::{E2eError, Result};
use crate::execution::{JOURNAL_END, Run};
use crate::flags::Remote;
use crate::held_build::{Hold, joined};
use crate::identity::Credentials;
use crate::issuer::TestIssuer;
use crate::journal::{Attempts, Journal, overlapping_attempts, record_attempt};
use crate::process;
use crate::settings::{DeploymentInputs, ReleaseInput, Settings};
use crate::system::{Probe, Variant};
use crate::upgrade_credentials::ColdHelpers;
use crate::upgrade_evidence::BuildEvidence;
use crate::upgrade_fixture::ReleaseFixture;
use gang_wire::routes::GET_SERVER;

use crate::upgrade_probe::{
    Availability, DirectTarget, probe_authentication, probe_authentication_at_endpoint,
    probe_capabilities, probe_refusal,
};

const PROBES: [Probe; 8] = [
    Probe::ControllerLoss0,
    Probe::ControllerLoss1,
    Probe::ControllerLoss2,
    Probe::ControllerLoss3,
    Probe::ControllerLoss4,
    Probe::ControllerLoss5,
    Probe::ControllerLoss6,
    Probe::ControllerLoss7,
];

/// Fast unheld probe executed once on the published N-1 controller before the held upgrade build
/// starts, and again on a fresh candidate controller afterward, to verify real v5 -> v6 migration.
const HISTORY_SEED_PROBE: Probe = Probe::Pinned;

/// The last published release whose public gate refuses token issuance while it does not hold
/// leadership, as every route is (before ADR-72). A predecessor newer than this issues tokens
/// while it yields. Delete this constant, the refusal branch of [`HeldDrainWitness`] and its
/// tests once no supported predecessor is this old or older.
const LAST_RELEASE_REFUSING_ISSUANCE: (u64, u64, u64) = (0, 4, 10);

/// The published release range whose learned resource history persists snapshot format `NLHS\x05`
/// (the format that v6 migrates in place under the same record key). Releases from `0.4.12`
/// onward persist `NLHS\x06` directly.
const FIRST_RELEASE_WRITING_V5_HISTORY: (u64, u64, u64) = (0, 4, 11);
const FIRST_RELEASE_WRITING_V6_HISTORY: (u64, u64, u64) = (0, 4, 12);

fn parse_release_version(version: &str) -> Result<(u64, u64, u64)> {
    let number = version
        .split_whitespace()
        .last()
        .and_then(|text| text.split(['-', '+']).next())
        .ok_or_else(|| E2eError::system("the build reports no version"))?;
    let mut parts = number.split('.').map(str::parse::<u64>);
    let (Some(Ok(major)), Some(Ok(minor)), Some(Ok(patch)), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(E2eError::system(format!(
            "the build reports a version that is not major.minor.patch: {version}"
        )));
    };
    Ok((major, minor, patch))
}

/// Whether the build that `gang --version` describes (`gang 0.4.10`) serves token issuance on a
/// controller that does not hold leadership. A version that cannot be read is an error, never a
/// guess.
fn serves_issuance_without_leadership(version: &str) -> Result<bool> {
    Ok(parse_release_version(version)? > LAST_RELEASE_REFUSING_ISSUANCE)
}

/// Whether the build that `gang --version` describes writes `NLHS\x05` resource history records.
fn writes_v5_resource_history(version: &str) -> Result<bool> {
    let parsed = parse_release_version(version)?;
    Ok(parsed >= FIRST_RELEASE_WRITING_V5_HISTORY && parsed < FIRST_RELEASE_WRITING_V6_HISTORY)
}

pub(crate) fn version(binary: &Path, timeout: Duration) -> Result<String> {
    let mut command = Command::new(binary);
    command.arg("--version");
    let output = process::run(command, None, timeout)?;
    if !output.succeeded() {
        return Err(E2eError::system(format!(
            "{} --version failed: {}",
            binary.display(),
            output.combined()
        )));
    }
    Ok(output.stdout.trim().to_owned())
}

fn executor(rc: &Path) -> Result<Url> {
    let text = fs::read_to_string(rc).map_err(E2eError::io("reading old client bazelrc"))?;
    let address = crate::cli::executor(&text)
        .ok_or_else(|| E2eError::system("old client bazelrc lacks remote executor"))?;
    let address = address.trim_matches(['\'', '"']);
    let address = address
        .strip_prefix("grpcs://")
        .ok_or_else(|| E2eError::system("old executor is not TLS"))?;
    Url::parse(&format!("https://{address}"))
        .map_err(E2eError::system_from("parsing old remote executor"))
}

fn logged_bazel(bazel: &Bazel, bep: &Path, rpc: &Path) -> Bazel {
    bazel.with_build_logs(bep, rpc)
}

fn read_held(journal: &Journal, run: &Run, attempts: &mut Attempts) -> Result<()> {
    while attempts.len() < 2 {
        let line = journal.read_line()?;
        if line == JOURNAL_END {
            return Err(E2eError::system(
                "initial build ended before two actions started",
            ));
        }
        record_attempt(&line, run.as_ref(), attempts)?;
    }
    if attempts
        .values()
        .filter(|attempt| attempt.end.is_none())
        .count()
        != 2
    {
        return Err(E2eError::system("initial actions were not held"));
    }
    Ok(())
}

fn drain(journal: &Journal, run: &Run, attempts: &mut Attempts) -> Result<()> {
    loop {
        let line = journal.read_line()?;
        if line == JOURNAL_END {
            return Ok(());
        }
        record_attempt(&line, run.as_ref(), attempts)?;
    }
}

// Keys are action and attempt PID; values are original worker PID and start timestamp.
type InFlight = BTreeMap<(String, u32), (u32, u64)>;

fn capture_in_flight(attempts: &Attempts) -> InFlight {
    attempts
        .iter()
        .map(|(key, attempt)| (key.clone(), (attempt.worker, attempt.start)))
        .collect()
}

fn uninterrupted(frozen: &InFlight, final_attempts: &Attempts) -> bool {
    !frozen.is_empty()
        && frozen.iter().all(|(key, &(worker, start))| {
            final_attempts.get(key).is_some_and(|attempt| {
                attempt.worker == worker && attempt.start == start && attempt.end.is_some()
            })
        })
}

fn exact_attempts(attempts: &Attempts, expected: usize) -> bool {
    let mut counts = BTreeMap::new();
    for ((action, _), attempt) in attempts {
        if attempt.end.is_none() {
            return false;
        }
        *counts.entry(action).or_insert(0usize) += 1;
    }
    counts.len() == expected
        && counts.values().all(|count| *count == 1)
        && !overlapping_attempts(attempts)
}

fn build_ok(outcome: &BuildOutcome, evidence: &BuildEvidence, expected: usize) -> bool {
    outcome.succeeded()
        && outcome.processes.remote() as usize == expected
        && evidence.finished_success
        && evidence.failed_actions == 0
        && evidence.rpc_calls > 0
        && evidence.successful_actions >= expected
}

fn availability_ok(gap: Duration, limit: Duration) -> bool {
    gap <= limit
}

fn detail(name: &str, ok: bool, metrics: String) -> Check {
    let label = format!("{name}: {metrics}");
    if ok {
        Check::passed(label)
    } else {
        Check::failed(label, metrics)
    }
}
fn preflight(
    cluster: &Cluster<'_>,
    journal: &Journal,
    run: &Run,
    old_binary: &Path,
    attempts: &mut Attempts,
) -> Result<()> {
    read_held(journal, run, attempts)?;
    let workers: BTreeSet<_> = attempts.values().map(|attempt| attempt.worker).collect();
    if workers.len() != 1 {
        return Err(E2eError::system(
            "initial actions did not run on one worker",
        ));
    }
    for worker in workers {
        let executable = fs::canonicalize(format!("/proc/{worker}/exe"))
            .map_err(E2eError::io("resolving initial worker executable"))?;
        let expected = fs::canonicalize(old_binary)
            .map_err(E2eError::io("resolving old release executable"))?;
        if executable != expected {
            return Err(E2eError::system(
                "initial worker is not running the old release executable",
            ));
        }
    }
    let stack = cluster.stack();
    stack.wait_live_state(stack.settings().history_timeout, |state| {
        state.queue.total > 0 && state.workers.len() == 1
    })?;
    Ok(())
}

#[derive(Debug, Default)]
struct DrainWitness {
    elapsed: Duration,
    old_leader_before: bool,
    old_leader_after: bool,
    evidence: Option<HeldDrainWitness>,
    release_started: Option<Duration>,
    retired: bool,
}

#[derive(Clone, Copy, Debug)]
struct HeldState {
    build_unfinished: bool,
    hold_unreleased: bool,
    old_live: bool,
}

impl HeldState {
    fn valid(self) -> bool {
        self.build_unfinished && self.hold_unreleased && self.old_live
    }
}

fn worker_executable(pid: u32) -> Result<PathBuf> {
    fs::canonicalize(format!("/proc/{pid}/exe"))
        .map_err(E2eError::io("observing original held worker executable"))
}

#[derive(Debug)]
struct HeldDrainWitness {
    started: Duration,
    finished: Duration,
    deadline: Duration,
    /// What a route that needs leadership answered: a complete not-started `503`.
    refusal: Option<(u16, bool)>,
    refusal_required: bool,
    /// What token issuance answered: status, not-started marker, and whether a token came back.
    authentication: (u16, bool, bool),
    /// Whether the original controller runs a build that serves token issuance without
    /// leadership. A published N-1 build refuses it like every other route.
    authentication_served: bool,
    controller_pid: u32,
    before: HeldState,
    after: HeldState,
    owner_rechecked: bool,
}

impl HeldDrainWitness {
    fn valid(&self, released: Duration, _gap_limit: Duration) -> bool {
        self.before.valid()
            && self.after.valid()
            && self.owner_rechecked
            && (!self.refusal_required || self.refusal == Some((503, true)))
            && self.authentication == self.expected_authentication()
            && self.controller_pid != 0
            && self.started < self.finished
            && self.finished <= self.deadline
            && self.finished < released
    }

    fn expected_authentication(&self) -> (u16, bool, bool) {
        if self.authentication_served {
            (200, false, true)
        } else {
            (503, true, false)
        }
    }

    fn receipt(&self) -> String {
        format!(
            "held witness start/end/deadline={:?}/{:?}/{:?}, direct refusal={:?}, refusal required={}, direct authentication (status, not-started, token)={:?} served by original={}, original controllerPID={}, held before-launch/after-health={:?}/{:?}, successor healthy owner rechecked={}",
            self.started,
            self.finished,
            self.deadline,
            self.refusal,
            self.refusal_required,
            self.authentication,
            self.authentication_served,
            self.controller_pid,
            self.before,
            self.after,
            self.owner_rechecked,
        )
    }
}

fn drain_credentials_ok(drain: &DrainWitness, gap_limit: Duration) -> bool {
    match (&drain.evidence, drain.release_started) {
        (Some(witness), Some(release)) => witness.valid(release, gap_limit),
        _ => false,
    }
}

struct Handoff<'a> {
    client: &'a OldClient,
    original_held: &'a dyn Fn() -> Result<(bool, bool)>,
    old_identity: Option<(DirectTarget, u32, u32, PathBuf)>,
    before_transition: Option<HeldState>,
    applied: Instant,
    continuity_observed: bool,
    /// Whether the original controller's build serves token issuance without leadership, read
    /// from its own reported version (ADR-72), not from the kind of upgrade.
    authentication_served: bool,
}

impl Handoff<'_> {
    fn observe_held(&self, cluster: &Cluster<'_>) -> Result<(DirectTarget, HeldState)> {
        let target = cluster.controller_public_target(0)?;
        if !cluster.controller_targets_registered(0)? {
            return Err(E2eError::system(
                "original controller targets were deregistered during held handoff",
            ));
        }
        let (original_target, controller_pid, worker_pid, executable) = self
            .old_identity
            .as_ref()
            .ok_or_else(|| E2eError::system("original held identity missing"))?;
        if original_target.address != target.address
            || original_target.proxy_protocol_v2 != target.proxy_protocol_v2
        {
            return Err(E2eError::system(
                "original controller public target changed",
            ));
        }
        if cluster.controller_pid(0)? != *controller_pid {
            return Err(E2eError::system("original held controller process changed"));
        }
        if worker_executable(*worker_pid)? != *executable {
            return Err(E2eError::system("original held worker process changed"));
        }
        let (build_unfinished, hold_unreleased) = (self.original_held)()?;
        let state = HeldState {
            build_unfinished,
            hold_unreleased,
            old_live: worker_executable(*worker_pid).is_ok_and(|actual| actual == *executable),
        };
        if !state.valid() {
            return Err(E2eError::system(
                "drain witness requires original unfinished held build and worker",
            ));
        }
        Ok((target, state))
    }
}

fn remaining_budget(start: Instant, budget: Duration) -> Result<Duration> {
    let remaining = budget.saturating_sub(start.elapsed());
    if remaining.is_zero() {
        return Err(E2eError::timeout("held drain admission witness", budget));
    }
    Ok(remaining)
}

fn held_drain(
    cluster: &Cluster<'_>,
    monitor: &RunningMonitor<'_>,
    next: usize,
    handoff: &mut Handoff<'_>,
) -> Result<(DrainWitness, PromotionTiming)> {
    let settings = cluster.stack().settings();
    let start = Instant::now();
    let budget = settings.upgrade_gap_limit;
    let promotion = confirm_promotion(cluster, next, handoff.client, start, Some(budget))?;
    cluster.wait_for_controller_health_within(next, remaining_budget(start, budget)?)?;
    let (target, _) = handoff.observe_held(cluster)?;
    let before = handoff.before_transition.ok_or_else(|| {
        E2eError::system("original held witness before replacement launch missing")
    })?;
    let started = handoff.applied.elapsed();
    let body = ColdHelpers::proof_request(cluster.stack().gang_cli(), &handoff.client.endpoint)?;
    let response = probe_refusal(
        &handoff.client.endpoint,
        &handoff.client.credentials,
        target,
        GET_SERVER.template,
        remaining_budget(start, budget)?.min(settings.upgrade_probe_timeout),
    )?;
    let refusal = Some((response.status, response.marker));
    let issuance = probe_authentication(
        &handoff.client.endpoint,
        &handoff.client.credentials,
        target,
        body,
        remaining_budget(start, budget)?.min(settings.upgrade_probe_timeout),
    )?;
    monitor.mint_pair()?;
    handoff
        .client
        .assert_warm_credentials(cluster, next, remaining_budget(start, budget)?)?;
    let (_, after) = handoff.observe_held(cluster)?;
    let credentials = HeldDrainWitness {
        started,
        finished: handoff.applied.elapsed(),
        deadline: start.duration_since(handoff.applied) + budget,
        refusal,
        refusal_required: true,
        authentication: (issuance.status, issuance.marker, issuance.issued),
        authentication_served: handoff.authentication_served,
        controller_pid: cluster.controller_pid(0)?,
        before,
        after,
        owner_rechecked: cluster.controller_is_leader(next)?
            && cluster.controller_is_healthy(next)?,
    };
    if !credentials.valid(handoff.applied.elapsed(), budget) {
        return Err(E2eError::system(
            "invalid original-process held drain witness",
        ));
    }
    Ok((
        DrainWitness {
            elapsed: start.elapsed(),
            old_leader_before: false,
            old_leader_after: cluster.controller_is_leader(0)?,
            evidence: Some(credentials),
            release_started: None,
            ..DrainWitness::default()
        },
        promotion,
    ))
}

#[derive(Clone, Copy)]
struct PromotionTiming {
    lease: Duration,
    client: Duration,
}

fn confirm_promotion(
    cluster: &Cluster<'_>,
    index: usize,
    client: &OldClient,
    start: Instant,
    budget: Option<Duration>,
) -> Result<PromotionTiming> {
    let settings = cluster.stack().settings();
    let mut remaining_lease = settings.upgrade_gap_limit.saturating_sub(start.elapsed());
    if let Some(budget) = budget {
        remaining_lease = remaining_lease.min(remaining_budget(start, budget)?);
    }
    cluster.wait_for_controller_leader_within(index, remaining_lease)?;
    let lease = start.elapsed();
    let activation = Instant::now();
    let remaining = || match budget {
        Some(budget) => budget.saturating_sub(start.elapsed()),
        None => settings
            .startup_timeout
            .saturating_sub(activation.elapsed()),
    };
    loop {
        let timeout = remaining();
        if timeout.is_zero() {
            return Err(E2eError::timeout(
                "candidate authenticated client promotion",
                settings.startup_timeout,
            ));
        }
        if probe_capabilities(
            &client.endpoint,
            &client.credentials,
            timeout.min(settings.upgrade_probe_timeout),
        )
        .is_ok()
            && cluster.controller_is_leader(index)?
        {
            return Ok(PromotionTiming {
                lease,
                client: start.elapsed(),
            });
        }
        std::thread::sleep(remaining().min(settings.upgrade_probe_interval));
    }
}

fn handoff<K: Fn(Option<&str>) -> Result<()>>(
    cluster: &Cluster<'_>,
    releases: &Releases<'_>,
    context: &mut Handoff<'_>,
    monitor: &RunningMonitor<'_>,
    hold: &Hold<'_, K>,
) -> Result<(usize, Retiring, PromotionTiming, DrainWitness)> {
    if !cluster.controller_is_leader(0)? {
        return Err(E2eError::system(
            "original controller lost leadership before deployment",
        ));
    }
    let startup = cluster.stack().settings().startup_timeout;
    let startup_started = Instant::now();
    let next = cluster.apply_release(releases.candidate_binary, &releases.candidate, startup)?;
    if releases.mode == Refresh::ConfigOnly {
        assert_installed_transition(cluster, next, releases)?;
    }
    cluster.wait_for_controller_serve_within(
        next,
        startup.saturating_sub(startup_started.elapsed()),
    )?;
    let mut retiring = if releases.mode == Refresh::ReleaseUpgrade {
        cluster.wait_for_controller_prepared_within(
            next,
            startup.saturating_sub(startup_started.elapsed()),
        )?;
        context.observe_held(cluster)?;
        if !cluster.controller_is_leader(0)?
            || !cluster.controller_is_healthy(0)?
            || cluster.controller_is_leader(next)?
        {
            return Err(E2eError::system(
                "prepared candidate did not remain standby behind the original ready leader",
            ));
        }
        Some(cluster.begin_retire(0)?)
    } else {
        None
    };
    let (mut witness, timing) = held_drain(cluster, monitor, next, context)?;
    witness.old_leader_before = true;
    witness.release_started = Some(context.applied.elapsed());
    context.observe_held(cluster)?;
    context.client.assert_original_rc()?;
    cluster.deregister_controller(0)?;
    if retiring.is_none() {
        retiring = Some(cluster.begin_retire(0)?);
    }
    context.continuity_observed = true;
    hold.release()?;
    Ok((
        next,
        retiring.ok_or_else(|| E2eError::system("missing retiring controller"))?,
        timing,
        witness,
    ))
}

enum MonitorCommand {
    Stop,
    Mint(mpsc::SyncSender<Result<()>>),
}

fn verify_cold_pair(
    helpers: ColdHelpers,
    endpoint: &Url,
    original: &Credentials,
    timeout: Duration,
) -> Result<()> {
    let tokens = helpers
        .mint_pair()
        .map_err(E2eError::system_from("held-drain cold credential pair"))?;
    let mut credentials = original.clone();
    for token in tokens {
        credentials.token = token;
        probe_capabilities(endpoint, &credentials, timeout)?;
    }
    Ok(())
}

struct MonitorArgs<'a> {
    endpoint: Url,
    credentials: Credentials,
    settings: &'a crate::settings::Settings,
    ready: mpsc::SyncSender<bool>,
    commands: mpsc::Receiver<MonitorCommand>,
    cold: ColdHelpers,
}

fn monitor_availability(args: MonitorArgs<'_>) -> (Availability, Duration, usize, usize) {
    let start = Instant::now();
    // This clock starts before apply/launch and never resets at promotion or health detection.
    // Command execution below also remains inside it, so cold mints cannot hide a success gap.
    let mut availability = Availability::default();
    let mut first = Some(args.ready);
    let mut previous_failed = false;
    let mut retries = 0;
    let mut cold = Some(args.cold);
    let mut cold_mints = 0;
    loop {
        let success = probe_capabilities(
            &args.endpoint,
            &args.credentials,
            args.settings.upgrade_probe_timeout,
        )
        .is_ok();
        if previous_failed {
            retries += 1;
        }
        previous_failed = !success;
        availability.sample(start.elapsed(), success);
        if let Some(ready) = first.take() {
            let _ = ready.send(success);
        }
        match args
            .commands
            .recv_timeout(args.settings.upgrade_probe_interval)
        {
            Ok(MonitorCommand::Stop) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Ok(MonitorCommand::Mint(reply)) => {
                let result = cold
                    .take()
                    .ok_or_else(|| E2eError::system("cold helpers already consumed"))
                    .and_then(|helpers| {
                        verify_cold_pair(
                            helpers,
                            &args.endpoint,
                            &args.credentials,
                            args.settings.upgrade_probe_timeout,
                        )
                    });
                if result.is_ok() {
                    cold_mints = 2;
                }
                let _ = reply.send(result);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
    }
    let gap = availability.finish(start.elapsed());
    (availability, gap, retries, cold_mints)
}

struct VerdictInputs<'a> {
    initial_outcome: &'a BuildOutcome,
    initial_evidence: &'a BuildEvidence,
    initial_attempts: &'a Attempts,
    in_flight: &'a InFlight,
    post_outcome: &'a BuildOutcome,
    post_evidence: &'a BuildEvidence,
    post_attempts: &'a Attempts,
    availability: &'a Availability,
    gap: Duration,
    retries: usize,
    cold_mints: usize,
    timing: PromotionTiming,
    drain: &'a DrainWitness,
    status: std::process::ExitStatus,
    leader: bool,
    gap_limit: Duration,
    old_version: &'a str,
    candidate_version: &'a str,
    elapsed: Duration,
    rollout: &'a RolloutWitness,
    mode: Refresh,
}

fn final_verdict(input: &VerdictInputs<'_>) -> Vec<Check> {
    let workers: BTreeSet<_> = input
        .initial_attempts
        .values()
        .chain(input.post_attempts.values())
        .map(|attempt| attempt.worker)
        .collect();
    let attempts = input.initial_attempts.len() + input.post_attempts.len();
    let ok = build_ok(input.initial_outcome, input.initial_evidence, PROBES.len())
        && exact_attempts(input.initial_attempts, PROBES.len())
        && uninterrupted(input.in_flight, input.initial_attempts)
        && build_ok(input.post_outcome, input.post_evidence, 1)
        && exact_attempts(input.post_attempts, 1)
        && input.in_flight.len() == 2
        && input.status.success()
        && input.leader
        && input.cold_mints == 2
        && input.drain.retired
        && input.drain.old_leader_before
        && !input.drain.old_leader_after
        && drain_credentials_ok(input.drain, input.gap_limit)
        && input.timing.lease <= input.gap_limit
        && availability_ok(input.gap, input.gap_limit)
        && input.rollout.valid();

    let drain_receipt = match &input.drain.evidence {
        Some(witness) => witness.receipt(),
        None => "handoff witness absent".to_owned(),
    };
    let metrics = format!(
        "ECS handover; drain elapsed={:?}, old leader before/after={}/{}, versions={:?}->{:?}, initial exit={:?} post exit={:?}, failed actions={}/{}, successful actions={}/{}, attempts={attempts}, reexecutions={}, workers={workers:?}, frozen in-flight={:?}, rpc calls={}/{}, rpc failures={}/{}, rpc retries={}/{}, execute/wait correlations={}/{}, warmcold_mints={}, raw probe failures={}, repeated raw probes after failures={}, bounded raw max gap={:?} (sampled, not zero-error client evidence), lease takeover={:?}, client promotion={:?}, old exit={}, final leader={}, total={:?}, {drain_receipt}, release apply offset={:?}, refresh={:?}, old_task_retired={}, rollout={:?}",
        input.drain.elapsed,
        input.drain.old_leader_before,
        input.drain.old_leader_after,
        input.old_version,
        input.candidate_version,
        input.initial_outcome.exit_code,
        input.post_outcome.exit_code,
        input.initial_evidence.failed_actions,
        input.post_evidence.failed_actions,
        input.initial_evidence.successful_actions,
        input.post_evidence.successful_actions,
        attempts.saturating_sub(9),
        input.in_flight,
        input.initial_evidence.rpc_calls,
        input.post_evidence.rpc_calls,
        input.initial_evidence.rpc_failures,
        input.post_evidence.rpc_failures,
        input.initial_evidence.rpc_retry_attempts,
        input.post_evidence.rpc_retry_attempts,
        input.initial_evidence.execute_wait_correlations,
        input.post_evidence.execute_wait_correlations,
        input.cold_mints,
        input.availability.failures,
        input.retries,
        input.gap,
        input.timing.lease,
        input.timing.client,
        input.status,
        input.leader,
        input.elapsed,
        input.drain.release_started,
        input.mode,
        input.drain.retired,
        input.rollout,
    );
    vec![detail("rolling upgrade", ok, metrics)]
}

struct Releases<'a> {
    old: ReleaseInput,
    candidate_binary: &'a Path,
    old_version: String,
    candidate_version: String,
    old_fixture: ReleaseFixture,
    candidate: ReleaseFixture,
    mode: Refresh,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Refresh {
    ReleaseUpgrade,
    Candidate,
    ConfigOnly,
}

fn require_max_only(old: &str, candidate: &str) -> Result<()> {
    let mut old: toml::Value = toml::from_str(old).map_err(crate::template::template_error)?;
    let candidate: toml::Value =
        toml::from_str(candidate).map_err(crate::template::template_error)?;
    let maximum = old
        .get_mut("fleets")
        .and_then(toml::Value::as_array_mut)
        .and_then(|fleets| fleets.first_mut())
        .and_then(|fleet| fleet.get_mut("max_instances"))
        .ok_or_else(|| E2eError::system("seed fleet maximum missing"))?;
    if maximum.as_integer() != Some(1) {
        return Err(E2eError::system("seed fleet maximum is not one"));
    }
    *maximum = toml::Value::Integer(2);
    if old != candidate {
        return Err(E2eError::system(
            "configuration transition is not solely fleet maximum 1->2",
        ));
    }
    Ok(())
}

fn assert_installed_transition(
    cluster: &Cluster<'_>,
    next: usize,
    releases: &Releases<'_>,
) -> Result<()> {
    let read = |index| {
        fs::read_to_string(cluster.release_config_path(index)?)
            .map_err(E2eError::io("reading installed refresh configuration"))
    };
    let old = read(0)?;
    let new = read(next)?;
    if old != cluster.render_release_config_for(0, &releases.old_fixture)?
        || new != cluster.render_release_config_for(next, &releases.candidate)?
    {
        return Err(E2eError::system(
            "installed configuration differs from selected fixture",
        ));
    }
    // Compare in one topology: per-host listener/database-link addresses intentionally differ.
    require_max_only(
        &old,
        &cluster.render_release_config_for(0, &releases.candidate)?,
    )?;
    let expected = fs::canonicalize(releases.candidate_binary)
        .map_err(E2eError::io("resolving candidate executable"))?;
    for index in [0, next] {
        if worker_executable(cluster.controller_pid(index)?)? != expected {
            return Err(E2eError::system(
                "config-only controllers do not share the pinned executable",
            ));
        }
    }
    Ok(())
}

struct OldClient {
    remote: Remote,
    credentials: Credentials,
    endpoint: Url,
    original_rc: Vec<u8>,
    original_session: Vec<u8>,
}

impl OldClient {
    fn assert_original_rc(&self) -> Result<()> {
        let current = fs::read(self.remote.bazelrc())
            .map_err(E2eError::io("reading original old client bazelrc"))?;
        if current != self.original_rc {
            return Err(E2eError::system(
                "original old client bazelrc bytes changed",
            ));
        }
        Ok(())
    }

    fn assert_warm_credentials(
        &self,
        cluster: &Cluster<'_>,
        leader: usize,
        timeout: Duration,
    ) -> Result<()> {
        self.assert_original_rc()?;
        let cli = cluster.stack().gang_cli();
        if ColdHelpers::session_bytes(cli, &self.endpoint)? != self.original_session {
            return Err(E2eError::system(
                "original workload session changed during upgrade",
            ));
        }
        let probe_timeout = timeout.min(cluster.stack().settings().upgrade_probe_timeout);
        let proof = ColdHelpers::proof_request(cli, &self.endpoint)?;
        let response = probe_authentication(
            &self.endpoint,
            &self.credentials,
            cluster.controller_public_target(leader)?,
            proof,
            probe_timeout,
        )?;
        if response.status != 200 || response.marker {
            return Err(E2eError::system(
                "successor refused the original session's bound workload proof",
            ));
        }
        let token = ColdHelpers::warm_token(cli, &self.endpoint, &self.original_session, timeout)?;
        let mut credentials = self.credentials.clone();
        credentials.token = token;
        probe_capabilities(&self.endpoint, &credentials, probe_timeout)?;
        probe_capabilities(&self.endpoint, &self.credentials, probe_timeout)?;
        if !cluster.controller_is_leader(leader)? || !cluster.controller_is_healthy(leader)? {
            return Err(E2eError::system(
                "warm credentials were not witnessed at the healthy successor",
            ));
        }
        self.assert_original_rc()
    }
}

struct LoggedBuild {
    driver: Bazel,
    run: Run,
    bep: PathBuf,
    rpc: PathBuf,
}

struct Builds {
    journal: Journal,
    go: PathBuf,
    initial: LoggedBuild,
    post: LoggedBuild,
    old_post: LoggedBuild,
}

struct Upgrade<'a> {
    cluster: Cluster<'a>,
    releases: Releases<'a>,
    client: OldClient,
    builds: Builds,
    started: Instant,
}

struct ObservedBuild {
    outcome: BuildOutcome,
    evidence: BuildEvidence,
    attempts: Attempts,
    executables: BTreeMap<u32, PathBuf>,
}

struct Promotion {
    index: usize,
    status: std::process::ExitStatus,
    timing: PromotionTiming,
    drain: DrainWitness,
}

#[derive(Debug)]
struct WorkerRollout {
    replacement_required: bool,
    old_exited: bool,
    old_workers_remaining: usize,
}

impl WorkerRollout {
    fn valid(&self) -> bool {
        !self.replacement_required || (self.old_exited && self.old_workers_remaining == 0)
    }
}

#[derive(Debug)]
struct RolloutWitness {
    workers: WorkerRollout,
    old_client_current: bool,
    candidate_client_current: bool,
}

impl RolloutWitness {
    fn valid(&self) -> bool {
        self.workers.valid() && self.old_client_current && self.candidate_client_current
    }
}

fn current_executables(
    attempts: &Attempts,
    executables: &BTreeMap<u32, PathBuf>,
    candidate: &Path,
) -> bool {
    !attempts.is_empty()
        && attempts.values().all(|attempt| {
            executables
                .get(&attempt.worker)
                .is_some_and(|path| path == candidate)
        })
}

type MonitorOutcome = (Availability, Duration, usize, usize);

struct RunningMonitor<'scope> {
    commands: mpsc::Sender<MonitorCommand>,
    first: mpsc::Receiver<bool>,
    join: Option<ScopedJoinHandle<'scope, MonitorOutcome>>,
}

struct MonitorStart<'a> {
    endpoint: Url,
    credentials: Credentials,
    settings: &'a Settings,
    cold: ColdHelpers,
}

impl<'scope> RunningMonitor<'scope> {
    fn start<'env>(scope: &'scope Scope<'scope, 'env>, start: MonitorStart<'env>) -> Self
    where
        'env: 'scope,
    {
        let (commands, monitor_commands) = mpsc::channel();
        let (ready, first) = mpsc::sync_channel(1);
        let args = MonitorArgs {
            endpoint: start.endpoint,
            credentials: start.credentials,
            settings: start.settings,
            ready,
            commands: monitor_commands,
            cold: start.cold,
        };
        let join = scope.spawn(move || monitor_availability(args));
        Self {
            commands,
            first,
            join: Some(join),
        }
    }

    fn finish(&mut self) -> Result<MonitorOutcome> {
        let _ = self.commands.send(MonitorCommand::Stop);
        self.join
            .take()
            .ok_or_else(|| E2eError::system("upgrade monitor already finished"))?
            .join()
            .map_err(|_| E2eError::system("upgrade monitor panicked"))
    }

    fn mint_pair(&self) -> Result<()> {
        let (reply, result) = mpsc::sync_channel(1);
        self.commands
            .send(MonitorCommand::Mint(reply))
            .map_err(|_| E2eError::system("availability monitor stopped before cold mints"))?;
        result
            .recv()
            .map_err(|_| E2eError::system("availability monitor stopped during cold mints"))?
    }
}

impl Drop for RunningMonitor<'_> {
    fn drop(&mut self) {
        let _ = self.commands.send(MonitorCommand::Stop);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

fn select_releases(invocation: &DeploymentInputs, mode: Refresh) -> Result<Releases<'_>> {
    let inputs = invocation
        .upgrade
        .as_ref()
        .ok_or_else(|| E2eError::system("upgrade inputs missing"))?;
    let old = if mode == Refresh::ReleaseUpgrade {
        inputs.previous.clone()
    } else {
        ReleaseInput {
            binary: invocation.gang.clone(),
            fixture: inputs.candidate_fixture.clone(),
        }
    };
    let binary = &invocation.gang;
    let fixture = &inputs.candidate_fixture;
    // Artifact selection, not semver inequality, distinguishes published -> candidate.
    let old_version = version(&old.binary, invocation.settings.command_timeout)?;
    let candidate_version = version(binary, invocation.settings.command_timeout)?;
    let old_fixture = ReleaseFixture::read(&old.fixture)?.seeded()?;
    let candidate = ReleaseFixture::read(fixture)?;
    candidate.controller.ecs_stop_timeout()?;
    let candidate = if mode == Refresh::ConfigOnly {
        require_max_only(&old_fixture.gang_toml, &candidate.gang_toml)?;
        crate::upgrade_config_restart::verify_publication(&old_fixture, &candidate)?;
        if old_fixture.controller.instances != 1
            || candidate.controller.instances != 1
            || fs::canonicalize(&old.binary).map_err(E2eError::io("resolving seed binary"))?
                != fs::canonicalize(binary).map_err(E2eError::io("resolving promoted binary"))?
        {
            return Err(E2eError::system(
                "config-only refresh requires count one and the same executable",
            ));
        }
        candidate
    } else {
        candidate.seeded()?
    };
    Ok(Releases {
        old,
        candidate_binary: binary,
        old_version,
        candidate_version,
        old_fixture,
        candidate,
        mode,
    })
}

fn prepare_client(cluster: &Cluster<'_>) -> Result<OldClient> {
    let stack = cluster.stack();
    let credentials = stack.administrator()?.credentials(&stack.ca_pin()?)?;
    let remote = stack.administrator_remote(&credentials)?;
    let original_rc = fs::read(remote.bazelrc())
        .map_err(E2eError::io("capturing original old client bazelrc"))?;
    let endpoint = executor(remote.bazelrc())?;
    let original_session = ColdHelpers::session_bytes(stack.gang_cli(), &endpoint)?;
    probe_capabilities(
        &endpoint,
        &credentials,
        stack.settings().upgrade_probe_timeout,
    )?;
    cluster.wait_for_controller_leader_within(0, stack.settings().startup_timeout)?;
    stack.wait_live_state(stack.settings().startup_timeout, |state| {
        state.workers.len() == 1
    })?;
    Ok(OldClient {
        remote,
        credentials,
        endpoint,
        original_rc,
        original_session,
    })
}

fn prepare_builds(cluster: &Cluster<'_>) -> Result<Builds> {
    let stack = cluster.stack();
    let signal = stack.signal_path();
    let journal = Journal::create(
        &signal.with_file_name("journal"),
        stack.settings().hold_timeout,
    )?;
    let initial_run = Run::fresh()?;
    let post_run = Run::fresh()?;
    let old_post_run = Run::fresh()?;
    journal.prepare_attempts(
        initial_run.as_ref(),
        PROBES.iter().map(|probe| probe.as_str()),
    )?;
    journal.prepare_attempts(post_run.as_ref(), [Probe::ControllerLoss0.as_str()])?;
    journal.prepare_attempts(old_post_run.as_ref(), [Probe::ControllerLoss0.as_str()])?;
    let make = |name: &str, run| {
        let bep = signal.with_file_name(format!("upgrade-{name}.bep"));
        let rpc = signal.with_file_name(format!("upgrade-{name}.rpc"));
        let driver = logged_bazel(stack.bazel(), &bep, &rpc);
        LoggedBuild {
            driver,
            run,
            bep,
            rpc,
        }
    };
    Ok(Builds {
        journal,
        go: signal.with_file_name("go"),
        initial: make("initial", initial_run),
        post: make("post", post_run),
        old_post: make("old-post", old_post_run),
    })
}

pub(crate) fn rolling_upgrade<'a>(
    invocation: &'a DeploymentInputs,
    variant: &Variant,
    issuer: &'a TestIssuer,
) -> Result<Vec<Check>> {
    let mut checks = run_upgrade(invocation, variant, issuer, Refresh::ReleaseUpgrade)?;
    checks.extend(run_upgrade(
        invocation,
        variant,
        issuer,
        Refresh::Candidate,
    )?);
    checks.extend(run_upgrade(
        invocation,
        variant,
        issuer,
        Refresh::ConfigOnly,
    )?);
    Ok(checks)
}

fn run_upgrade<'a>(
    invocation: &'a DeploymentInputs,
    variant: &Variant,
    issuer: &'a TestIssuer,
    mode: Refresh,
) -> Result<Vec<Check>> {
    let releases = select_releases(invocation, mode)?;
    let cluster = Cluster::start_release(
        invocation,
        variant,
        issuer,
        &releases.old.binary,
        &releases.old_fixture,
    )?;
    upgrade_with_releases(cluster, releases)
}

pub(crate) fn upgrade_cluster<'a>(
    cluster: Cluster<'a>,
    invocation: &'a DeploymentInputs,
) -> Result<Vec<Check>> {
    let releases = select_releases(invocation, Refresh::ReleaseUpgrade)?;
    upgrade_with_releases(cluster, releases)
}

fn upgrade_with_releases<'a>(cluster: Cluster<'a>, releases: Releases<'a>) -> Result<Vec<Check>> {
    let client = prepare_client(&cluster)?;
    let builds = prepare_builds(&cluster)?;
    Upgrade {
        cluster,
        releases,
        client,
        builds,
        started: Instant::now(),
    }
    .run()
}

struct InitialObservation {
    handoff: Result<(
        usize,
        std::process::ExitStatus,
        PromotionTiming,
        DrainWitness,
    )>,
    build: Result<BuildOutcome>,
    attempts: Attempts,
    in_flight: InFlight,
    continuity_observed: bool,
    seeded_history: Vec<(String, Vec<u8>)>,
}

impl Upgrade<'_> {
    fn run(&self) -> Result<Vec<Check>> {
        let result = std::thread::scope(|scope| {
            let hold = Arc::new(Hold::new(&self.builds.go, |root| {
                self.cluster.stack().kill_bazel_in(root)
            }));
            let (stop, stopped) = mpsc::channel();
            let (ready, first) = mpsc::sync_channel(1);
            let continuity = (self.releases.mode == Refresh::ConfigOnly)
                .then(|| scope.spawn(move || self.client_continuity(&stopped, ready)));
            let result = if continuity.is_some() && first.recv().is_err() {
                Err(E2eError::system(
                    "protected client continuity failed before apply",
                ))
            } else {
                self.run_scoped(scope, &hold)
            };
            if result.is_err() {
                hold.cancel("upgrade scenario failed");
            }
            drop(stop);
            let result = match continuity {
                Some(join) => join.join()
                    .map_err(|_| E2eError::system("protected client continuity panicked"))?
                    .map_err(|client| match &result {
                        Err(scenario) => E2eError::system(format!(
                            "protected client continuity failed: {client}; upgrade scenario also failed: {scenario}"
                        )),
                        Ok(_) => client,
                    })
                    .and_then(|(commands, unreached)| result.map(|mut checks| {
                        checks.push(Check::passed(format!(
                            "config-only: {commands} uncached protected GangCli get commands sampled before, across and after refresh at installed authentication-budget cadence, each round with one raw session:authenticate request that no controller refused (no 503, no not-started marker); zero command failures and {unreached} raw requests without any HTTP answer; existing client retries only; original rc/session/bound proof reused; original raw availability sampling remains separate"
                        )));
                        checks.push(Check::passed(format!(
                            "config-only count-one refresh: actual pinned selectors {:?}->{:?}; exact installed seed maximum 1 -> promoted maximum 2, only deployed input delta; same canonical controller executable; offline SSM/IAM retention model, real local processes",
                            self.releases.old_fixture.configuration.controller.reference,
                            self.releases.candidate.configuration.controller.reference,
                        )));
                        checks
                    })),
                None => result,
            };
            Arc::try_unwrap(hold)
                .map_err(|_| E2eError::system("hold still shared"))?
                .disarm();
            result
        });
        self.cluster.diagnose(result)
    }

    fn client_continuity(
        &self,
        stopped: &mpsc::Receiver<()>,
        ready: mpsc::SyncSender<()>,
    ) -> Result<(usize, usize)> {
        let stack = self.cluster.stack();
        let root = stack.placement().root().join("continuity-credentials");
        let configuration = fs::read_to_string(self.cluster.release_config_path(0)?)
            .map_err(E2eError::io("reading installed authentication limits"))?;
        let interval = ColdHelpers::continuity_interval(
            &configuration,
            stack.settings().upgrade_probe_interval,
        )?;
        // Raw token requests that got no HTTP answer at all; reported, never a verdict, because
        // the endpoint's connection handling is not what this witness is about.
        let mut unreached = 0;
        let mut mint = || -> Result<bool> {
            self.client.assert_original_rc()?;
            if ColdHelpers::session_bytes(stack.gang_cli(), &self.client.endpoint)?
                != self.client.original_session
            {
                return Err(E2eError::system(
                    "continuity witness original session changed",
                ));
            }
            // Fresh homes have no bearer cache: each command must authenticate the original proof.
            ColdHelpers::prepare(
                stack.gang_cli(),
                &self.client.endpoint,
                &root,
                stack.settings().command_timeout,
            )?
            .mint_pair()
            .map_err(E2eError::system_from(
                "continuous protected cold credential pair",
            ))?;
            // The same proof, once, straight at the issuance route through the endpoint: no client
            // retry stands between this request and a refusal, so any controller that refuses
            // issuance while it yields or waits is seen here. The handover must not show one.
            match probe_authentication_at_endpoint(
                &self.client.endpoint,
                &self.client.credentials,
                ColdHelpers::proof_request(stack.gang_cli(), &self.client.endpoint)?,
                stack.settings().upgrade_probe_timeout,
            ) {
                Ok(issuance)
                    if (issuance.status, issuance.marker, issuance.issued)
                        == (200, false, true) =>
                {
                    Ok(true)
                }
                Ok(issuance) => Err(E2eError::system(format!(
                    "a raw token request was not served during the handover: status={} not-started={} token={}",
                    issuance.status, issuance.marker, issuance.issued
                ))),
                Err(_) => {
                    unreached += 1;
                    Ok(false)
                }
            }
        };
        let mut commands = 0;
        let mut ready = Some(ready);
        // A raw token request that was served, in each phase: before the refresh, across it, and
        // after it. A phase in which none was served would pass without witnessing anything.
        let (mut before, mut across) = (false, false);
        loop {
            let served = mint()?;
            commands += 2;
            if let Some(ready) = ready.take() {
                before = served;
                let _ = ready.send(());
            } else {
                across |= served;
            }
            match stopped.recv_timeout(interval) {
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                    // A final fresh pair is launched after all old-exit and post-build observations.
                    let after = mint()?;
                    if !(before && across && after) {
                        return Err(E2eError::system(format!(
                            "the continuity witness served no raw token request in every phase: before={before} across={across} after={after}"
                        )));
                    }
                    return Ok((commands + 2, unreached));
                }
            }
        }
    }

    fn original_identity(
        &self,
        attempts: &Attempts,
    ) -> Result<Option<(DirectTarget, u32, u32, PathBuf)>> {
        let worker = attempts
            .values()
            .next()
            .ok_or_else(|| E2eError::system("original held worker missing"))?
            .worker;
        let executable = worker_executable(worker)?;
        let expected = fs::canonicalize(&self.releases.old.binary)
            .map_err(E2eError::io("resolving old release executable"))?;
        if executable != expected {
            return Err(E2eError::system("original held worker executable changed"));
        }
        Ok(Some((
            self.cluster.controller_public_target(0)?,
            self.cluster.controller_pid(0)?,
            worker,
            executable,
        )))
    }

    /// Runs one unheld probe on the published N-1 controller before the held upgrade build starts
    /// so N-1 completes an action and flushes real learned resource history at handoff.
    fn seed_previous_history(&self) -> Result<()> {
        let seed_run = Run::fresh()?;
        let (_abort_tx, abort_rx) = tokio::sync::oneshot::channel();
        let outcome = self.cluster.stack().bazel().build_until(
            &self.client.remote,
            &[HISTORY_SEED_PROBE],
            Some(&seed_run),
            abort_rx,
        )?;
        if !outcome.succeeded() {
            return Err(E2eError::system(format!(
                "published N-1 history seed build failed: {}",
                outcome.exit_summary()
            )));
        }
        Ok(())
    }

    fn run_scoped<'scope, 'env, K>(
        &'env self,
        scope: &'scope Scope<'scope, 'env>,
        hold: &Arc<Hold<'env, K>>,
    ) -> Result<Vec<Check>>
    where
        'env: 'scope,
        K: Fn(Option<&str>) -> Result<()> + Send + Sync + 'env,
    {
        self.client.assert_original_rc()?;
        if self.releases.mode == Refresh::ReleaseUpgrade {
            self.seed_previous_history()?;
        }
        let initial = hold.build(scope, None, |_, stop| {
            let result = self.builds.initial.driver.build_until(
                &self.client.remote,
                &PROBES,
                Some(&self.builds.initial.run),
                stop,
            );
            self.builds.journal.write_line(JOURNAL_END)?;
            result
        });
        let mut attempts = Attempts::new();
        preflight(
            &self.cluster,
            &self.builds.journal,
            &self.builds.initial.run,
            &self.releases.old.binary,
            &mut attempts,
        )?;
        let in_flight = capture_in_flight(&attempts);
        let mut monitor = self.start_monitor(scope)?;
        if !monitor.first.recv().unwrap_or(false) {
            return Err(E2eError::system("pre-apply capability monitor failed"));
        }
        let original_held = || Ok((!initial.is_finished(), hold.is_held()?));
        let old_identity = self.original_identity(&attempts)?;
        let mut context = Handoff {
            client: &self.client,
            original_held: &original_held,
            old_identity,
            before_transition: None,
            applied: Instant::now(),
            continuity_observed: false,
            authentication_served: serves_issuance_without_leadership(&self.releases.old_version)?,
        };
        if context.old_identity.is_some() {
            let (_, before) = context.observe_held(&self.cluster)?;
            context.before_transition = Some(before);
        }
        let applied = Instant::now();
        context.applied = applied;
        let promotion = handoff(&self.cluster, &self.releases, &mut context, &monitor, hold);
        let mut continuity_observed = context.continuity_observed;
        let mut seeded_history = Vec::new();
        let promotion = match promotion {
            Ok((next, retiring, timing, mut witness)) => {
                continuity_observed = false;
                let status = self.cluster.finish_retire_within(
                    &retiring,
                    self.releases.candidate.controller.ecs_stop_timeout()?,
                );
                match status {
                    Ok(status) => {
                        witness.retired = true;
                        if self.releases.mode == Refresh::ReleaseUpgrade {
                            seeded_history = self.cluster.observe_resource_history()?;
                        }
                        Ok((next, status, timing, witness))
                    }
                    Err(error) => Err(error),
                }
            }
            Err(error) => Err(error),
        };
        let settled = hold.settle(promotion, || {
            drain(
                &self.builds.journal,
                &self.builds.initial.run,
                &mut attempts,
            )
        });
        let observation = InitialObservation {
            handoff: settled,
            build: joined(initial),
            attempts,
            in_flight,
            continuity_observed,
            seeded_history,
        };
        self.finish_upgrade(scope, hold, observation, &mut monitor)
    }

    fn finish_upgrade<'scope, 'env, K>(
        &'env self,
        scope: &'scope Scope<'scope, 'env>,
        hold: &Hold<'env, K>,
        observation: InitialObservation,
        monitor: &mut RunningMonitor<'_>,
    ) -> Result<Vec<Check>>
    where
        'env: 'scope,
        K: Fn(Option<&str>) -> Result<()> + Send + Sync + 'env,
    {
        let promotion = match observation.handoff {
            Ok((index, status, timing, drain)) => Promotion {
                index,
                status,
                timing,
                drain,
            },
            Err(error) => {
                return Self::handoff_failure(error, monitor, observation.continuity_observed);
            }
        };
        let (initial, promotion) =
            self.finish_initial(observation.build, observation.attempts, promotion)?;
        let candidate = fs::canonicalize(self.releases.candidate_binary)
            .map_err(E2eError::io("resolving candidate release executable"))?;
        let old_binary = fs::canonicalize(&self.releases.old.binary)
            .map_err(E2eError::io("resolving old release executable"))?;
        let replacement_required = old_binary != candidate;
        let old_pid = observation
            .in_flight
            .values()
            .next()
            .ok_or_else(|| E2eError::system("original held worker missing"))?
            .0;
        let old_exited = if replacement_required {
            process::await_gone(old_pid, self.cluster.stack().settings().startup_timeout)?
                && !Path::new(&format!("/proc/{old_pid}/exe")).exists()
        } else {
            !Path::new(&format!("/proc/{old_pid}/exe")).exists()
        };
        self.client.assert_warm_credentials(
            &self.cluster,
            promotion.index,
            self.cluster.stack().settings().command_timeout,
        )?;
        self.client.assert_original_rc()?;
        let old_post = self.post_build(
            scope,
            hold,
            &self.builds.old_post,
            self.client.remote.clone(),
        )?;
        let candidate_remote = self.candidate_remote()?;
        let post = self.post_build(scope, hold, &self.builds.post, candidate_remote.clone())?;
        let old_workers_remaining = self.old_workers_remaining(&old_binary)?;
        let rollout = RolloutWitness {
            workers: WorkerRollout {
                replacement_required,
                old_exited,
                old_workers_remaining,
            },
            old_client_current: current_executables(
                &old_post.attempts,
                &old_post.executables,
                &candidate,
            ),
            candidate_client_current: current_executables(
                &post.attempts,
                &post.executables,
                &candidate,
            ),
        };
        let outcome = monitor.finish()?;
        let mut checks = self.report(
            &initial,
            &observation.in_flight,
            &promotion,
            &post,
            &outcome,
            &rollout,
        )?;
        self.client.assert_original_rc()?;
        checks.push(detail(
            "fresh old client build",
            build_ok(&old_post.outcome, &old_post.evidence, 1)
                && exact_attempts(&old_post.attempts, 1)
                && rollout.old_client_current,
            format!(
                "{}, failed actions={}, successful actions={}, attempts={}",
                old_post.outcome.exit_summary(),
                old_post.evidence.failed_actions,
                old_post.evidence.successful_actions,
                old_post.attempts.len(),
            ),
        ));
        checks.push(Check::passed(
            "original warm session and bound proof accepted by the successor while held and after old exit; original rc unchanged",
        ));
        if self.releases.mode == Refresh::ReleaseUpgrade {
            checks.push(self.verify_history_upgrade(
                promotion.index,
                &candidate_remote,
                &observation.seeded_history,
            )?);
        }
        Ok(checks)
    }

    fn retire_cleanly(&self, index: usize, stop_timeout: Duration) -> Result<()> {
        let retiring = self.cluster.begin_retire(index)?;
        let _ = self.cluster.finish_retire_within(&retiring, stop_timeout)?;
        Ok(())
    }

    fn verify_history_upgrade(
        &self,
        promoted_index: usize,
        candidate_remote: &Remote,
        seeded_history: &[(String, Vec<u8>)],
    ) -> Result<Check> {
        let expects_v5 = writes_v5_resource_history(&self.releases.old_version)?;
        let timeout = self.cluster.stack().settings().startup_timeout;
        let stop_timeout = self.releases.candidate.controller.ecs_stop_timeout()?;
        let before_v5 = collect_v5_samples(seeded_history);
        if expects_v5 && before_v5.is_empty() {
            return Err(E2eError::system(format!(
                "published N-1 controller ({}) persisted no NLHS v5 resource history records ({})",
                self.releases.old_version,
                format_history_versions(seeded_history.iter().map(|(_, raw)| raw.as_slice()))
            )));
        }

        // Retire the promoted candidate first so it finishes flushing its own post-handoff keys
        // before snapshotting the key set, then launch a fresh candidate that restores stored
        // history and re-executes HISTORY_SEED_PROBE so its samples advance under the same key.
        self.retire_cleanly(promoted_index, stop_timeout)?;
        let before_upgrade = self.cluster.observe_resource_history()?;
        let before_keys: BTreeSet<String> = seeded_history
            .iter()
            .chain(&before_upgrade)
            .map(|(id, _)| id.clone())
            .collect();

        let migrated = self
            .cluster
            .start_controller_release(self.releases.candidate_binary, &self.releases.candidate)?;
        self.cluster
            .wait_for_controller_leader_within(migrated, timeout)?;
        self.cluster
            .wait_for_controller_serve_within(migrated, timeout)?;
        let migrate_run = Run::fresh()?;
        let (_abort_tx, abort_rx) = tokio::sync::oneshot::channel();
        let outcome = self.cluster.stack().bazel().build_until(
            candidate_remote,
            &[HISTORY_SEED_PROBE],
            Some(&migrate_run),
            abort_rx,
        )?;
        if !outcome.succeeded() {
            return Err(E2eError::system(format!(
                "candidate history migration build failed: {}",
                outcome.exit_summary()
            )));
        }
        self.retire_cleanly(migrated, stop_timeout)?;

        let after_upgrade: BTreeMap<String, Vec<u8>> = self
            .cluster
            .observe_resource_history()?
            .into_iter()
            .collect();
        let preserved_v6 =
            collect_upgraded_v6(expects_v5, &before_keys, &before_v5, &after_upgrade)?;
        self.verify_rollback_preserves_v6(&preserved_v6, timeout, stop_timeout)?;
        Ok(Check::passed(if expects_v5 {
            "published N-1 resource history migrates v5 -> v6 under the same key and rollback preserves v6"
        } else {
            "candidate persists v6 resource history and rollback to published N-1 preserves v6"
        }))
    }

    fn verify_rollback_preserves_v6(
        &self,
        migrated_v6: &BTreeMap<String, Vec<u8>>,
        timeout: Duration,
        stop_timeout: Duration,
    ) -> Result<()> {
        let rollback = self
            .cluster
            .start_controller_release(&self.releases.old.binary, &self.releases.old_fixture)?;
        self.cluster
            .wait_for_controller_leader_within(rollback, timeout)?;
        self.cluster
            .wait_for_controller_serve_within(rollback, timeout)?;
        self.retire_cleanly(rollback, stop_timeout)?;

        let after_rollback: BTreeMap<String, Vec<u8>> = self
            .cluster
            .observe_resource_history()?
            .into_iter()
            .collect();
        for (id, expected_body) in migrated_v6 {
            if after_rollback.get(id) != Some(expected_body) {
                return Err(E2eError::system(format!(
                    "rollback to published N-1 altered or deleted v6 resource history key {id}"
                )));
            }
        }
        Ok(())
    }
}

fn collect_v5_samples(records: &[(String, Vec<u8>)]) -> BTreeMap<String, u32> {
    records
        .iter()
        .filter_map(|(id, raw)| {
            let (5, snap) = decode_inline_resource_snapshot(raw)? else {
                return None;
            };
            let samples = snap.entries.first()?.1.samples;
            Some((id.clone(), samples))
        })
        .collect()
}

fn format_history_versions<'a>(records: impl IntoIterator<Item = &'a [u8]>) -> String {
    let (mut v5, mut v6, mut other, mut total) = (0_usize, 0_usize, 0_usize, 0_usize);
    for raw in records {
        total += 1;
        match decode_inline_resource_snapshot(raw).map(|(version, _)| version) {
            Some(5) => v5 += 1,
            Some(6) => v6 += 1,
            _ => other += 1,
        }
    }
    format!("v5={v5} v6={v6} other={other} total={total}")
}

/// Validates upgraded `NLHS\x06` resource-history records after the candidate migration build.
fn collect_upgraded_v6(
    expects_v5: bool,
    before_keys: &BTreeSet<String>,
    before_v5: &BTreeMap<String, u32>,
    after_upgrade: &BTreeMap<String, Vec<u8>>,
) -> Result<BTreeMap<String, Vec<u8>>> {
    let expected_gens = gang_scheduler::ResourceGenerations::CURRENT;
    if expects_v5 {
        let extra: Vec<&String> = after_upgrade
            .keys()
            .filter(|id| !before_keys.contains(*id))
            .collect();
        if !extra.is_empty() {
            return Err(E2eError::system(format!(
                "candidate added duplicate/extra resource history keys on upgrade: {extra:?}"
            )));
        }
        let migrated: BTreeMap<String, Vec<u8>> = after_upgrade
            .iter()
            .filter(|(id, raw)| {
                let Some(&before_samples) = before_v5.get(*id) else {
                    return false;
                };
                let Some((6, snap)) = decode_inline_resource_snapshot(raw) else {
                    return false;
                };
                snap.generations == expected_gens
                    && snap
                        .entries
                        .first()
                        .is_some_and(|(_, entry)| entry.samples > before_samples)
            })
            .map(|(id, raw)| (id.clone(), raw.clone()))
            .collect();
        if migrated.is_empty() {
            return Err(E2eError::system(format!(
                "no published N-1 v5 key merged in place to v6 with increased samples (before_v5={}, after: {})",
                before_v5.len(),
                format_history_versions(after_upgrade.values().map(Vec::as_slice))
            )));
        }
        return Ok(migrated);
    }

    let written_v6: BTreeMap<String, Vec<u8>> = after_upgrade
        .iter()
        .filter(|(_, raw)| {
            decode_inline_resource_snapshot(raw).is_some_and(|(ver, snap)| {
                ver == 6
                    && snap.generations == expected_gens
                    && snap
                        .entries
                        .first()
                        .is_some_and(|(_, entry)| entry.samples >= 1)
            })
        })
        .map(|(id, raw)| (id.clone(), raw.clone()))
        .collect();
    if written_v6.is_empty() {
        return Err(E2eError::system(format!(
            "candidate persisted no NLHS v6 resource history records ({})",
            format_history_versions(after_upgrade.values().map(Vec::as_slice))
        )));
    }
    Ok(written_v6)
}

/// Strips the 56-byte `GH01` inline `LearnedHistoryStore` head envelope and decodes the inner
/// `NLHS` resource snapshot, returning `(snapshot_version, Snapshot)`.
fn decode_inline_resource_snapshot(raw: &[u8]) -> Option<(u8, gang_scheduler::Snapshot)> {
    const HEAD_HEADER_BYTES: usize = 56;
    if raw.len() < HEAD_HEADER_BYTES + 14 || &raw[..4] != b"GH01" || raw[52..56] != [0, 0, 0, 0] {
        return None;
    }
    let body = &raw[HEAD_HEADER_BYTES..];
    if body[0] != 1 || &body[9..13] != b"NLHS" {
        return None;
    }
    let version = body[13];
    let snap = gang_scheduler::Snapshot::decode(
        &body[9..],
        1,
        Duration::from_hours(gang_scheduler::DEFAULT_HALF_LIFE_HOURS),
    )
    .ok()?;
    Some((version, snap))
}

impl Upgrade<'_> {
    fn old_workers_remaining(&self, old_binary: &Path) -> Result<usize> {
        let entries = process::snapshot();
        let workers =
            process::workers_of(&entries, &self.cluster.stack().placement().config_file());
        let mut old_workers_remaining = 0;
        for worker in workers {
            match fs::canonicalize(format!("/proc/{}/exe", worker.pid)) {
                Ok(executable) => {
                    if executable == old_binary {
                        old_workers_remaining += 1;
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(E2eError::io("observing fleet worker executable")(error)),
            }
        }
        Ok(old_workers_remaining)
    }

    fn start_monitor<'scope, 'env>(
        &'env self,
        scope: &'scope Scope<'scope, 'env>,
    ) -> Result<RunningMonitor<'scope>>
    where
        'env: 'scope,
    {
        let stack = self.cluster.stack();
        let cold = ColdHelpers::prepare(
            stack.gang_cli(),
            &stack.endpoint()?,
            &stack.placement().root().join("cold-credentials"),
            stack.settings().command_timeout,
        )?;
        Ok(RunningMonitor::start(
            scope,
            MonitorStart {
                endpoint: self.client.endpoint.clone(),
                credentials: self.client.credentials.clone(),
                settings: self.cluster.stack().settings(),
                cold,
            },
        ))
    }

    fn finish_initial(
        &self,
        build: Result<BuildOutcome>,
        attempts: Attempts,
        promotion: Promotion,
    ) -> Result<(ObservedBuild, Promotion)> {
        let outcome = build?;
        let evidence = BuildEvidence::read(&self.builds.initial.bep, &self.builds.initial.rpc)?;
        Ok((
            ObservedBuild {
                outcome,
                evidence,
                attempts,
                executables: BTreeMap::new(),
            },
            promotion,
        ))
    }

    fn handoff_failure(
        error: E2eError,
        monitor: &mut RunningMonitor<'_>,
        continuity_observed: bool,
    ) -> Result<Vec<Check>> {
        let outcome = monitor.finish()?;
        if continuity_observed && matches!(error, E2eError::Timeout { .. }) {
            return Ok(vec![detail(
                "rolling upgrade",
                false,
                format!(
                    "ordinary-refresh; promotion: {error}; cold mints={}, probe failures={}, retries={}, max gap={:?}; build evidence unavailable after cancellation",
                    outcome.3, outcome.0.failures, outcome.2, outcome.1
                ),
            )]);
        }
        Err(error)
    }

    fn candidate_remote(&self) -> Result<Remote> {
        let stack = self.cluster.stack();
        let home = stack.placement().root().join("upgrade-candidate-client");
        fs::create_dir_all(&home).map_err(E2eError::io("creating candidate rc home"))?;
        let endpoint = stack.endpoint()?;
        let bazelrc = crate::secured::render_deployment_bazelrc(
            self.releases.candidate_binary,
            &stack.placement().config_file(),
            &endpoint,
            Some(stack.ca_pin()?),
            &stack.placement().workspace(),
            &home,
            stack.settings().command_timeout,
        )?;
        self.client.assert_original_rc()?;
        Ok(Remote::Gang {
            host: endpoint
                .host_str()
                .ok_or_else(|| E2eError::system("candidate endpoint has no host"))?
                .to_owned(),
            bazelrc,
            home: self.client.credentials.home.clone(),
            helper: self.releases.candidate_binary.to_path_buf(),
        })
    }

    fn post_build<'scope, 'env, K>(
        &'env self,
        scope: &'scope Scope<'scope, 'env>,
        hold: &Hold<'env, K>,
        build: &'env LoggedBuild,
        remote: Remote,
    ) -> Result<ObservedBuild>
    where
        'env: 'scope,
        K: Fn(Option<&str>) -> Result<()>,
    {
        let mut attempts = Attempts::new();
        let mut executables = BTreeMap::new();
        let post = hold.build(scope, None, move |_, stop| {
            let result = build.driver.build_until(
                &remote,
                &[Probe::ControllerLoss0],
                Some(&build.run),
                stop,
            );
            self.builds.journal.write_line(JOURNAL_END)?;
            result
        });
        let settled = hold.settle(Ok(()), || {
            loop {
                let line = self.builds.journal.read_line()?;
                if line == JOURNAL_END {
                    return Ok(());
                }
                record_attempt(&line, build.run.as_ref(), &mut attempts)?;
                for attempt in attempts.values() {
                    if let std::collections::btree_map::Entry::Vacant(entry) =
                        executables.entry(attempt.worker)
                    {
                        entry.insert(worker_executable(attempt.worker)?);
                    }
                }
            }
        });
        let result = joined(post);
        settled?;
        Ok(ObservedBuild {
            outcome: result?,
            evidence: BuildEvidence::read(&build.bep, &build.rpc)?,
            attempts,
            executables,
        })
    }

    fn report(
        &self,
        initial: &ObservedBuild,
        in_flight: &InFlight,
        promotion: &Promotion,
        post: &ObservedBuild,
        monitor: &MonitorOutcome,
        rollout: &RolloutWitness,
    ) -> Result<Vec<Check>> {
        let stack = self.cluster.stack();
        let leader = self.cluster.controller_is_leader(promotion.index)?;
        Ok(final_verdict(&VerdictInputs {
            mode: self.releases.mode,
            initial_outcome: &initial.outcome,
            initial_evidence: &initial.evidence,
            initial_attempts: &initial.attempts,
            in_flight,
            post_outcome: &post.outcome,
            post_evidence: &post.evidence,
            post_attempts: &post.attempts,
            availability: &monitor.0,
            gap: monitor.1,
            retries: monitor.2,
            cold_mints: monitor.3,
            timing: promotion.timing,
            drain: &promotion.drain,
            status: promotion.status,
            leader,
            gap_limit: stack.settings().upgrade_gap_limit,
            old_version: &self.releases.old_version,
            candidate_version: &self.releases.candidate_version,
            elapsed: self.started.elapsed(),
            rollout,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_only_requires_exact_maximum_transition_and_no_other_delta() {
        let old = "poll_interval = '50ms'\n[[fleets]]\nmax_instances = 1";
        let new = "poll_interval = '50ms'\n[[fleets]]\nmax_instances = 2";
        assert!(require_max_only(old, new).is_ok());
        for invalid in [
            new.replace("50ms", "51ms"),
            new.replace("= 2", "= 3"),
            old.to_owned(),
            "poll_interval = '50ms'".to_owned(),
        ] {
            assert!(require_max_only(old, &invalid).is_err());
        }
        assert!(require_max_only(new, new).is_err());
    }

    #[test]
    fn old_rc_witness_preserves_exact_rendered_bytes() -> gang_testkit::TestResult {
        let root = tempfile::tempdir()?;
        let rc = root.path().join("old-client.bazelrc");
        let original =
            b"build --remote_executor=grpcs://127.0.0.1:1234\r\ncommon --remote_timeout=60";
        fs::write(&rc, original)?;
        let client = OldClient {
            remote: Remote::Plain {
                bazelrc: rc.clone(),
                home: root.path().to_path_buf(),
            },
            credentials: Credentials {
                principal: "old".to_owned(),
                home: root.path().to_path_buf(),
                token: "old".to_owned(),
                authority: None,
            },
            endpoint: Url::parse("https://127.0.0.1:1234")?,
            original_rc: original.to_vec(),
            original_session: Vec::new(),
        };
        client.assert_original_rc()?;
        fs::write(&rc, String::from_utf8_lossy(original).replace("\r\n", "\n"))?;
        assert!(client.assert_original_rc().is_err());
        fs::write(&rc, original)?;
        client.assert_original_rc()?;
        Ok(())
    }

    #[test]
    fn failed_action_and_long_gap_fail_normal_verdict() {
        let outcome = BuildOutcome::new(Some(0), "INFO: 8 processes: 8 remote.".to_owned());
        let mut evidence = BuildEvidence {
            successful_actions: 8,
            finished_success: true,
            rpc_calls: 1,
            ..BuildEvidence::default()
        };
        assert!(build_ok(&outcome, &evidence, 8));
        evidence.successful_actions = 9;
        assert!(build_ok(&outcome, &evidence, 8));
        evidence.failed_actions = 1;
        assert!(!build_ok(&outcome, &evidence, 8));
        let mut availability = Availability::default();
        availability.sample(Duration::from_secs(5), false);
        assert!(!availability_ok(
            availability.finish(Duration::from_secs(5)),
            Duration::from_secs(4)
        ));
    }

    fn verdict_attempts() -> (InFlight, Attempts, Attempts) {
        let mut initial_attempts = Attempts::new();
        for (index, probe) in PROBES.iter().take(2).enumerate() {
            let pid = index + 100;
            let action = probe.as_str();
            record_attempt(
                &format!("run loss start {action} 42 {pid} 10 exclusive"),
                "run",
                &mut initial_attempts,
            )
            .expect("start");
        }
        let in_flight = capture_in_flight(&initial_attempts);
        for (index, probe) in PROBES.iter().enumerate() {
            let pid = index + 100;
            let action = probe.as_str();
            let worker = if index < 2 { 42 } else { 43 };
            if index >= 2 {
                record_attempt(
                    &format!("run loss start {action} {worker} {pid} 10 exclusive"),
                    "run",
                    &mut initial_attempts,
                )
                .expect("start");
            }
            record_attempt(
                &format!("run loss end {action} {worker} {pid} 20"),
                "run",
                &mut initial_attempts,
            )
            .expect("end");
        }
        let mut post_attempts = Attempts::new();
        let action = Probe::ControllerLoss0.as_str();
        record_attempt(
            &format!("post loss start {action} 43 200 30 exclusive"),
            "post",
            &mut post_attempts,
        )
        .expect("start");
        record_attempt(
            &format!("post loss end {action} 43 200 40"),
            "post",
            &mut post_attempts,
        )
        .expect("end");
        (in_flight, initial_attempts, post_attempts)
    }

    #[test]
    fn frozen_attempts_must_finish_unchanged_without_reexecution() {
        let (frozen, mut initial, _) = verdict_attempts();
        assert_eq!(frozen.len(), 2);
        assert!(uninterrupted(&frozen, &initial));
        assert!(exact_attempts(&initial, PROBES.len()));
        assert!(!uninterrupted(&InFlight::new(), &initial));
        let key = frozen.keys().next().expect("frozen attempt").clone();
        let attempt = initial.get_mut(&key).expect("attempt");
        attempt.worker += 1;
        assert!(!uninterrupted(&frozen, &initial));
        let attempt = initial.get_mut(&key).expect("attempt");
        attempt.worker -= 1;
        attempt.start += 1;
        assert!(!uninterrupted(&frozen, &initial));
        let attempt = initial.get_mut(&key).expect("attempt");
        attempt.start -= 1;
        let end = attempt.end.take();
        assert!(!uninterrupted(&frozen, &initial));
        initial.get_mut(&key).expect("attempt").end = end;
        let removed = initial.remove(&key).expect("attempt");
        assert!(!uninterrupted(&frozen, &initial));
        initial.insert(key.clone(), removed);
        record_attempt(
            &format!("run loss start {} 43 999 30 exclusive", key.0),
            "run",
            &mut initial,
        )
        .expect("reexecution start");
        record_attempt(
            &format!("run loss end {} 43 999 40", key.0),
            "run",
            &mut initial,
        )
        .expect("reexecution end");
        assert!(uninterrupted(&frozen, &initial));
        assert!(!exact_attempts(&initial, PROBES.len()));
    }

    #[test]
    fn post_upgrade_attempts_must_finish_once() {
        let (_, _, mut post) = verdict_attempts();
        assert!(exact_attempts(&post, 1));
        post.values_mut().next().expect("post attempt").end = None;
        assert!(!exact_attempts(&post, 1));
    }

    #[test]
    fn replacement_requires_the_candidate_executable_for_each_journal_worker() {
        let (_, _, post) = verdict_attempts();
        let candidate = Path::new("/candidate/gang");
        let mut executables = BTreeMap::new();
        assert!(!current_executables(&post, &executables, candidate));
        executables.insert(43, PathBuf::from("/old/gang"));
        assert!(!current_executables(&post, &executables, candidate));
        executables.insert(43, candidate.to_path_buf());
        assert!(current_executables(&post, &executables, candidate));
        assert!(!current_executables(
            &Attempts::new(),
            &executables,
            candidate
        ));
    }

    fn reexecuted_attempts() -> Attempts {
        let (_, mut attempts, _) = verdict_attempts();
        let action = PROBES[0].as_str();
        for line in [
            format!("run loss start {action} 43 999 30 exclusive"),
            format!("run loss end {action} 43 999 40"),
        ] {
            record_attempt(&line, "run", &mut attempts).expect("reexecution");
        }
        attempts
    }

    struct VerdictFixture {
        initial_outcome: BuildOutcome,
        post_outcome: BuildOutcome,
        initial_evidence: BuildEvidence,
        post_evidence: BuildEvidence,
        in_flight: InFlight,
        initial_attempts: Attempts,
        post_attempts: Attempts,
        availability: Availability,
        drain: DrainWitness,
        rollout: RolloutWitness,
    }

    impl VerdictFixture {
        fn new() -> Self {
            let (in_flight, initial_attempts, post_attempts) = verdict_attempts();
            Self {
                initial_outcome: BuildOutcome::new(
                    Some(0),
                    "INFO: 8 processes: 8 remote.".to_owned(),
                ),
                post_outcome: BuildOutcome::new(Some(0), "INFO: 1 process: 1 remote.".to_owned()),
                initial_evidence: BuildEvidence {
                    successful_actions: 8,
                    finished_success: true,
                    rpc_calls: 1,
                    ..BuildEvidence::default()
                },
                post_evidence: BuildEvidence {
                    successful_actions: 1,
                    finished_success: true,
                    rpc_calls: 1,
                    ..BuildEvidence::default()
                },
                in_flight,
                initial_attempts,
                post_attempts,
                availability: Availability::default(),
                drain: DrainWitness::default(),
                rollout: RolloutWitness {
                    workers: WorkerRollout {
                        replacement_required: true,
                        old_exited: true,
                        old_workers_remaining: 0,
                    },
                    old_client_current: true,
                    candidate_client_current: true,
                },
            }
        }

        fn inputs(&self) -> VerdictInputs<'_> {
            use std::os::unix::process::ExitStatusExt;

            VerdictInputs {
                initial_outcome: &self.initial_outcome,
                initial_evidence: &self.initial_evidence,
                initial_attempts: &self.initial_attempts,
                in_flight: &self.in_flight,
                post_outcome: &self.post_outcome,
                post_evidence: &self.post_evidence,
                post_attempts: &self.post_attempts,
                availability: &self.availability,
                gap: Duration::ZERO,
                retries: 0,
                cold_mints: 2,
                timing: PromotionTiming {
                    lease: Duration::ZERO,
                    client: Duration::ZERO,
                },
                mode: Refresh::Candidate,
                drain: &self.drain,
                status: std::process::ExitStatus::from_raw(0),
                leader: true,
                gap_limit: Duration::from_secs(4),
                old_version: "0.4.10",
                candidate_version: "candidate",
                elapsed: Duration::ZERO,
                rollout: &self.rollout,
            }
        }
    }

    fn assert_invalid_cold_mint_counts(input: &mut VerdictInputs<'_>) {
        for count in [0, 1, 3] {
            input.cold_mints = count;
            assert!(final_verdict(input).iter().any(Check::is_failure));
        }
    }
    #[test]
    fn final_verdict_requires_exactly_two_cold_mints() {
        let fixture = VerdictFixture::new();
        let mut input = fixture.inputs();

        assert!(final_verdict(&input).iter().any(Check::is_failure));
        let held_drain = credential_drain();
        input.drain = &held_drain;
        assert!(final_verdict(&input).iter().all(Check::is_passed));
        let mut no_initial_leader = credential_drain();
        no_initial_leader.old_leader_before = false;
        input.drain = &no_initial_leader;
        assert!(final_verdict(&input).iter().any(Check::is_failure));
        let mut old_still_leader = credential_drain();
        old_still_leader.old_leader_after = true;
        input.drain = &old_still_leader;
        assert!(final_verdict(&input).iter().any(Check::is_failure));
        let mut unretired = credential_drain();
        unretired.retired = false;
        input.drain = &unretired;
        assert!(final_verdict(&input).iter().any(Check::is_failure));
        input.drain = &held_drain;
        let mut invalid_refusal = credential_drain();
        held_evidence(&mut invalid_refusal).refusal = Some((200, false));
        input.drain = &invalid_refusal;
        assert!(final_verdict(&input).iter().any(Check::is_failure));
        input.drain = &held_drain;
        input.timing.lease = Duration::from_secs(5);
        assert!(final_verdict(&input).iter().any(Check::is_failure));
        input.timing.lease = Duration::ZERO;
        input.drain = &held_drain;
        assert!(final_verdict(&input).iter().all(Check::is_passed));
        let missing_exit = RolloutWitness {
            workers: WorkerRollout {
                old_exited: false,
                ..fixture.rollout.workers
            },
            ..fixture.rollout
        };
        input.rollout = &missing_exit;
        assert!(final_verdict(&input).iter().any(Check::is_failure));
        let current_worker = RolloutWitness {
            workers: WorkerRollout {
                replacement_required: false,
                old_exited: false,
                old_workers_remaining: 1,
            },
            ..fixture.rollout
        };
        input.rollout = &current_worker;
        assert!(final_verdict(&input).iter().all(Check::is_passed));
        let stale_remains = RolloutWitness {
            workers: WorkerRollout {
                old_workers_remaining: 1,
                ..fixture.rollout.workers
            },
            ..fixture.rollout
        };
        input.rollout = &stale_remains;
        assert!(final_verdict(&input).iter().any(Check::is_failure));
        let wrong_executable = RolloutWitness {
            workers: WorkerRollout {
                ..fixture.rollout.workers
            },
            candidate_client_current: false,
            ..fixture.rollout
        };
        input.rollout = &wrong_executable;
        assert!(final_verdict(&input).iter().any(Check::is_failure));
        input.rollout = &fixture.rollout;
        let empty = InFlight::new();
        input.in_flight = &empty;
        assert!(final_verdict(&input).iter().any(Check::is_failure));
        input.in_flight = &fixture.in_flight;
        let reexecuted = reexecuted_attempts();
        input.initial_attempts = &reexecuted;
        assert!(final_verdict(&input).iter().any(Check::is_failure));
        input.initial_attempts = &fixture.initial_attempts;
        let interrupted = BuildOutcome::new(Some(1), "build failed".to_owned());
        input.initial_outcome = &interrupted;
        assert!(final_verdict(&input).iter().any(Check::is_failure));
        input.initial_outcome = &fixture.initial_outcome;
        let failures = BuildEvidence {
            failed_actions: 1,
            ..fixture.initial_evidence
        };
        input.initial_evidence = &failures;
        assert!(final_verdict(&input).iter().any(Check::is_failure));
        input.initial_evidence = &fixture.initial_evidence;
        let (_, mut changed, _) = verdict_attempts();
        changed
            .get_mut(fixture.in_flight.keys().next().expect("frozen attempt"))
            .expect("attempt")
            .worker += 1;
        input.initial_attempts = &changed;
        assert!(final_verdict(&input).iter().any(Check::is_failure));
        input.initial_attempts = &fixture.initial_attempts;
        assert_invalid_cold_mint_counts(&mut input);
    }

    fn credential_drain() -> DrainWitness {
        let state = HeldState {
            build_unfinished: true,
            hold_unreleased: true,
            old_live: true,
        };
        DrainWitness {
            elapsed: Duration::from_secs(8),
            old_leader_before: true,
            retired: true,
            evidence: Some(HeldDrainWitness {
                started: Duration::from_millis(100),
                finished: Duration::from_millis(111),
                deadline: Duration::from_millis(8090),
                refusal: Some((503, true)),
                refusal_required: true,
                authentication: (200, false, true),
                authentication_served: true,
                controller_pid: 42,
                before: state,
                after: state,
                owner_rechecked: true,
            }),
            release_started: Some(Duration::from_secs(9)),
            ..DrainWitness::default()
        }
    }

    fn held_evidence(drain: &mut DrainWitness) -> &mut HeldDrainWitness {
        drain.evidence.as_mut().expect("held witness")
    }

    #[test]
    fn every_ordinary_plain_refresh_requires_a_prepared_drain_witness() {
        let mut drain = credential_drain();
        let gap = Duration::from_secs(4);
        assert!(drain_credentials_ok(&drain, gap));
        drain.evidence = None;
        assert!(!drain_credentials_ok(&drain, gap));
    }

    #[test]
    fn drain_rejects_completed_released_or_dead_observations() {
        let mutations: [fn(&mut HeldDrainWitness); 7] = [
            |w| w.before.build_unfinished = false,
            |w| w.after.build_unfinished = false,
            |w| w.before.hold_unreleased = false,
            |w| w.after.hold_unreleased = false,
            |w| w.before.old_live = false,
            |w| w.after.old_live = false,
            |w| w.owner_rechecked = false,
        ];
        for mutate in mutations {
            let mut drain = credential_drain();
            mutate(held_evidence(&mut drain));
            assert!(!drain_credentials_ok(&drain, Duration::from_secs(4)));
        }
    }

    #[test]
    fn held_drain_requires_complete_not_started_refusal_from_original_process() {
        let mutations: [fn(&mut HeldDrainWitness); 7] = [
            |w| w.refusal = Some((200, false)),
            |w| w.refusal = Some((503, false)),
            |w| w.refusal = None,
            |w| w.controller_pid = 0,
            |w| w.started = w.finished,
            |w| w.deadline = Duration::ZERO,
            |w| w.deadline = w.finished.saturating_sub(Duration::from_nanos(1)),
        ];
        for mutate in mutations {
            let mut drain = credential_drain();
            mutate(held_evidence(&mut drain));
            assert!(!drain_credentials_ok(&drain, Duration::from_secs(4)));
        }
    }

    /// An original that serves token issuance without leadership must be seen to issue a token
    /// while it refuses leader-only routes; a published N-1 original must be seen to refuse it.
    #[test]
    fn held_drain_requires_the_original_to_serve_or_refuse_issuance_as_its_build_does() {
        let cases: [(bool, (u16, bool, bool), bool); 8] = [
            (true, (200, false, true), true),
            (true, (503, true, false), false),
            (true, (200, false, false), false),
            (true, (200, true, true), false),
            (false, (503, true, false), true),
            (false, (200, false, true), false),
            (false, (503, false, false), false),
            (false, (401, false, false), false),
        ];
        for (served, authentication, accepted) in cases {
            let mut drain = credential_drain();
            let witness = held_evidence(&mut drain);
            witness.authentication_served = served;
            witness.authentication = authentication;
            assert_eq!(
                drain_credentials_ok(&drain, Duration::from_secs(4)),
                accepted,
                "served={served} authentication={authentication:?}"
            );
        }
    }

    #[test]
    fn issuance_without_leadership_is_expected_from_builds_after_the_last_refusing_release() {
        for (version, served) in [
            ("gang 0.4.10", false),
            ("gang 0.4.9", false),
            ("gang 0.3.2", false),
            ("gang 0.4.11", true),
            ("gang 0.4.11-rc.1", true),
            ("gang 0.5.0", true),
            ("gang 1.0.0", true),
        ] {
            assert_eq!(
                serves_issuance_without_leadership(version).expect("a readable version"),
                served,
                "{version}"
            );
        }
        for unreadable in ["", "gang", "gang 0.4", "gang 0.4.x", "gang 0.4.10.1"] {
            assert!(
                serves_issuance_without_leadership(unreadable).is_err(),
                "{unreadable:?}"
            );
        }
    }

    #[test]
    fn held_witness_precedes_release_and_needs_no_routing_timer() {
        let mut drain = credential_drain();
        let gap = Duration::from_secs(4);
        drain.elapsed = Duration::ZERO;
        assert!(drain_credentials_ok(&drain, gap));
        drain.release_started = None;
        assert!(!drain_credentials_ok(&drain, gap));
        drain.release_started = Some(Duration::from_millis(111));
        assert!(!drain_credentials_ok(&drain, gap));
        assert!(remaining_budget(Instant::now(), Duration::ZERO).is_err());
    }

    #[test]
    fn inline_history_envelope_distinguishes_v5_and_v6_records() {
        assert!(!writes_v5_resource_history("gang 0.4.10").expect("0.4.10"));
        assert!(writes_v5_resource_history("gang 0.4.11").expect("0.4.11"));
        assert!(!writes_v5_resource_history("gang 0.4.12").expect("0.4.12"));
        assert!(!writes_v5_resource_history("gang 0.5.0").expect("0.5.0"));

        let mut head = vec![0_u8; 56];
        head[..4].copy_from_slice(b"GH01");

        // Build a real v6 record via ResourceSketch and verify decode + collect_upgraded_v6.
        let mut sketch = gang_scheduler::ResourceSketch::with_shards(
            gang_scheduler::Policy {
                headroom_percent: 20,
                cpu_reservation_percentile: gang_types::Percent::from_percent(95),
                classes: Vec::new(),
                reserve_cpu: true,
                reserve_memory: true,
                reserve_disk: true,
                min_cpu_millicores: std::num::NonZeroU64::MIN.saturating_add(24),
            },
            gang_scheduler::Budget {
                target: 4,
                mnemonic: 4,
                command: 4,
                probation: 4,
            },
            Duration::from_hours(48),
            Duration::from_hours(gang_scheduler::DEFAULT_HALF_LIFE_HOURS),
            1,
        );
        let key = gang_scheduler::SketchKey::for_attempt(Some("//probe:p1"), Some("Run"), "");
        let obs = gang_scheduler::Observation {
            peak_memory_kb: 20_000,
            cpu_millicores: Some(1_000),
            peak_disk_kb: 1_000,
            now_s: 1_000,
            ..gang_scheduler::Observation::default()
        };
        sketch.observe(
            key.clone(),
            &obs,
            &mut gang_scheduler::OperationPeaks::default(),
        );
        sketch.observe(key, &obs, &mut gang_scheduler::OperationPeaks::default());
        let mut v6 = head;
        v6.push(1);
        v6.extend_from_slice(&172_800_u64.to_be_bytes());
        v6.extend_from_slice(&sketch.encode_snapshot(1_000));

        let (version, snap) = decode_inline_resource_snapshot(&v6).expect("v6 decode");
        assert_eq!(version, 6);
        assert_eq!(
            snap.generations,
            gang_scheduler::ResourceGenerations::CURRENT
        );
        assert_eq!(snap.entries[0].1.samples, 2);
        assert_eq!(
            format_history_versions([v6.as_slice(), b"not-a-snapshot".as_slice()]),
            "v5=0 v6=1 other=1 total=2"
        );
        assert!(collect_v5_samples(&[("k1".to_owned(), v6.clone())]).is_empty());

        let before_keys = BTreeSet::from(["k1".to_owned()]);
        let before_v5 = BTreeMap::from([("k1".to_owned(), 1_u32)]);
        let after = BTreeMap::from([("k1".to_owned(), v6.clone())]);
        let migrated =
            collect_upgraded_v6(true, &before_keys, &before_v5, &after).expect("merged v6 passes");
        assert_eq!(migrated.len(), 1);
        assert_eq!(
            collect_upgraded_v6(false, &before_keys, &BTreeMap::new(), &after)
                .expect("non-v5 predecessor accepts v6")
                .len(),
            1
        );

        // Cold-overwritten v6 with samples == before_v5 must be rejected.
        let same_count = BTreeMap::from([("k1".to_owned(), 2_u32)]);
        assert!(collect_upgraded_v6(true, &before_keys, &same_count, &after).is_err());
        // Extra duplicate key must be rejected.
        let dup = BTreeMap::from([("k1".to_owned(), v6.clone()), ("k2".to_owned(), v6)]);
        assert!(collect_upgraded_v6(true, &before_keys, &before_v5, &dup).is_err());
    }
}
