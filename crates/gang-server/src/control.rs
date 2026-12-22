//! The autoscaler's control loop: each pass snapshots the scheduler and the fleets, reconciles,
//! and applies the resulting plan through the ports.

use std::collections::HashSet;
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use gang_clock::{Clock, Interval, Timestamp};
use gang_config::{DashboardConfig, FleetConfig, Fleets, PluginSet, ScalingConfig};
use gang_reconciler::{
    Action, FailedStart, FleetPass, HostedSnapshot, PassTime, Plan, PlanStep, Reconciler,
    SourceProfiles, StartupCause,
};
use gang_spi::{
    CapacityChange, ExpiringRecordPort, Fence, FleetInfrastructureEvent, FleetMutationUnsettled,
    FleetSupply, InfrastructureEventKind, Insert, LeaseLapsed, PortError, ProvisionerPort, Record,
    RecordId, RecordKey, RecordKind, RecordVersion, RecordedScalingEvent, Rejection, RemovalCause,
    RemovalIntent, ReplacementReason, ScalingAuditEvent, ScalingEventKind, SchedulerPort,
    SchedulerSnapshot, StateRepositoryPort, Subject, WorkerState,
};
use gang_state::PassStatus;
use gang_types::{
    FleetName, InstanceId, InstanceLifecycle, InstanceType, NonZeroDuration, WorkerId,
};
use gang_wire::SkipReason;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Gauge};

use crate::alarms;
use crate::publish::StatePublisher;
use crate::replacements::ReplacementAudit;
use crate::rollout::Rollouts;
use crate::worker_lifecycle::{NeverRegistered, Presence, WorkerLifecycle};

/// What one control pass did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PassOutcome {
    /// The pass was abandoned for the given reason; earlier applied steps remain recorded.
    Skipped(SkipReason),
    /// The plan was applied. `applied` steps succeeded and `failed` steps did not. Steps that
    /// found their worker already gone count as neither.
    Completed {
        /// Steps that were applied successfully.
        applied: u32,
        /// Steps that failed and will be planned again by a later pass.
        failed: u32,
    },
}

/// Control-loop timing and infrastructure observation retention.
#[derive(Clone, Copy)]
pub(crate) struct ControlSettings {
    pub(crate) poll_interval: NonZeroDuration,
    infrastructure_window: Duration,
    infrastructure_limit: NonZeroUsize,
}

impl ControlSettings {
    pub(crate) fn new(poll_interval: NonZeroDuration, dashboard: &DashboardConfig) -> Self {
        Self {
            poll_interval,
            infrastructure_window: dashboard.history_window.get(),
            infrastructure_limit: dashboard.recent_events,
        }
    }
}

/// Ports borrowed by the control loop for one leadership term.
pub(crate) struct ControlPorts<'a, F, S, R, C> {
    pub(crate) provisioner: &'a F,
    pub(crate) scheduler: &'a S,
    pub(crate) repository: &'a R,
    pub(crate) clock: &'a C,
}

/// Runs reconcile passes against borrowed ports.
pub(crate) struct ControlLoop<'a, P: PluginSet, F, S, R, C> {
    /// Configured fleet names used to filter workers.
    fleets: &'a Fleets<P>,
    /// Fleet configurations in the same order as `passes` and plan fleet indices.
    configs: Vec<FleetConfig<'a, P>>,
    /// Each fleet in the reconciler's terms, in declaration order.
    passes: Vec<FleetPass>,
    /// The indexed scheduler snapshot of the latest completed pass.
    hosted: HostedSnapshot,
    /// Reusable buffer for supply reads that may fail after partially writing.
    incoming_supply: FleetSupply,
    /// First authoritative failure during the current control pass.
    pass_error: Option<String>,
    /// First best-effort observation diagnostic, used only when the pass has no failure.
    observation_error: Option<String>,
    /// Buffer for the next scheduler snapshot.
    incoming: SchedulerSnapshot,
    /// Workers seen in the previous completed pass.
    roster: WorkerRoster,
    /// Scratch roster, committed only after its audit events are recorded.
    roster_pending: WorkerRoster,
    /// The worker registration and deregistration events of the current pass, before recording.
    worker_changes: Vec<ScalingAuditEvent>,
    /// The replacement drain starts the audit log holds, as this term knows them.
    replacements: ReplacementAudit,
    /// Last recorded launch failure reason for each fleet.
    launch_failures: Vec<Option<String>>,
    configured_fleets: bool,
    infrastructure_window: Duration,
    infrastructure_limit: NonZeroUsize,
    infrastructure: Vec<FleetInfrastructureEvent>,
    infrastructure_pending: Vec<FleetInfrastructureEvent>,
    infrastructure_page: Vec<(RecordId, Record)>,
    plan: Plan,
    /// Failed termination calls awaiting reconciliation with a fresh supply.
    pending_terminations: Vec<PlanStep>,
    reconciler: Reconciler,
    protection: crate::protection::Incoming,
    poll_interval: NonZeroDuration,
    max_boot_grace: Duration,
    provisioner: &'a F,
    scheduler: &'a S,
    repository: &'a R,
    clock: &'a C,
    fence: Fence,
    lifecycle: Option<(
        &'a WorkerLifecycle,
        tokio::sync::watch::Sender<Option<Presence>>,
    )>,
    /// Receives the state of each pass and of each recorded event, when set.
    publisher: Option<StatePublisher>,
    step_outcomes: Counter<u64>,
    /// Consecutive failed attempts to start a worker, by fleet; at least two while held.
    startup_strikes: Gauge<u64>,
    /// Instances whose removal for never registering committed, not yet counted.
    never_registered: Vec<NeverRegistered>,
    /// Instances removed for never registering, by fleet and instance type.
    start_failures: Counter<u64>,
    rollouts: Rollouts,
}

impl<'a, P, F, S, R, C> ControlLoop<'a, P, F, S, R, C>
where
    P: PluginSet<FleetOptions = F::FleetOptions>,
    F: ProvisionerPort,
    S: SchedulerPort,
    R: StateRepositoryPort + ExpiringRecordPort,
    C: Clock,
{
    /// Creates a control loop for the worker fleets, reading and writing through the given ports.
    ///
    /// Every fleet starts with an empty supply, which the first pass replaces.
    #[must_use]
    pub(crate) fn new(
        fleets: &'a Fleets<P>,
        settings: ControlSettings,
        scaling: Arc<ScalingConfig>,
        profiles: SourceProfiles,
        ports: &ControlPorts<'a, F, S, R, C>,
        fence: Fence,
    ) -> Self {
        let &ControlPorts {
            provisioner,
            scheduler,
            repository,
            clock,
        } = ports;
        let configs: Vec<FleetConfig<'a, P>> = fleets.iter().collect();
        let passes = configs
            .iter()
            .map(|config| FleetPass::new(config.policy.clone()))
            .collect();
        let launch_failures = vec![None; configs.len()];
        let max_boot_grace = fleets
            .policies()
            .iter()
            .map(|policy| policy.boot_grace)
            .max()
            .unwrap_or_default();
        let reconciler = Reconciler::new(fleets.policies(), scaling, profiles);
        let rollouts = Rollouts::new(configs.len(), reconciler.surge());
        Self {
            fleets,
            configs,
            passes,
            hosted: HostedSnapshot::default(),
            incoming: SchedulerSnapshot::default(),
            incoming_supply: FleetSupply::default(),
            pass_error: None,
            observation_error: None,
            roster: WorkerRoster::default(),
            roster_pending: WorkerRoster::default(),
            worker_changes: Vec::new(),
            replacements: ReplacementAudit::default(),
            launch_failures,
            configured_fleets: false,
            infrastructure_window: settings.infrastructure_window,
            infrastructure_limit: settings.infrastructure_limit,
            infrastructure: Vec::new(),
            infrastructure_pending: Vec::new(),
            infrastructure_page: Vec::new(),
            plan: Plan::new(),
            pending_terminations: Vec::new(),
            reconciler,
            protection: crate::protection::Incoming::default(),
            poll_interval: settings.poll_interval,
            max_boot_grace,
            provisioner,
            scheduler,
            repository,
            clock,
            fence,
            lifecycle: None,
            publisher: None,
            rollouts,
            step_outcomes: opentelemetry::global::meter("gang.control")
                .u64_counter("gang.control.step.outcomes")
                .build(),
            startup_strikes: opentelemetry::global::meter("gang.control")
                .u64_gauge(alarms::STARTUP_STRIKES)
                .build(),
            never_registered: Vec::new(),
            start_failures: opentelemetry::global::meter("gang.control")
                .u64_counter(alarms::START_FAILURES)
                .build(),
        }
    }

    /// Sets the publisher that receives the state of every pass and of every recorded event.
    #[must_use]
    pub(crate) fn with_publisher(mut self, publisher: StatePublisher) -> Self {
        self.publisher = Some(publisher);
        self
    }

    pub(crate) fn with_worker_lifecycle(
        mut self,
        lifecycle: &'a WorkerLifecycle,
        presence: tokio::sync::watch::Sender<Option<Presence>>,
    ) -> Self {
        self.configured_fleets = true;
        self.lifecycle = Some((lifecycle, presence));
        self
    }

    /// Runs one pass: read the snapshot, converge each fleet and read its supply, sample the clocks,
    /// replace the indexed snapshot, record worker changes and early exits, reconcile, then apply
    /// every planned step. Exit events use the current pass time. The pass's state is published
    /// last with the same wall time as its events.
    ///
    /// A failed snapshot, converge or supply read, lapsed leadership, or unavailable scheduler
    /// during a drain skips the pass. Other failed steps do not stop the others.
    pub(crate) async fn pass(&mut self) -> PassOutcome {
        self.pass_error = None;
        self.observation_error = None;
        self.rollouts.begin_pass();
        let (wall, outcome) = match self.plan_pass().await {
            Ok(time) => (time.wall, self.apply_plan().await),
            Err(reason) => {
                if self.lifecycle.is_some() {
                    self.rollouts.record_unobserved(&self.passes);
                }
                (
                    PassTime::read(self.clock).wall,
                    PassOutcome::Skipped(reason),
                )
            }
        };
        self.finish_pass(wall, outcome)
    }

    fn finish_pass(&mut self, mut wall: Timestamp, outcome: PassOutcome) -> PassOutcome {
        if !matches!(outcome, PassOutcome::Skipped(_)) && self.pass_error.is_none() {
            self.pass_error = self.observation_error.take();
        }
        if matches!(outcome, PassOutcome::Skipped(_)) {
            wall = PassTime::read(self.clock).wall;
            self.reconciler.interrupt();
        }
        self.publish(wall, &outcome);
        outcome
    }

    /// Reads the snapshot, converges and reads each fleet, samples the clocks, records worker
    /// changes and early exits, and plans the steps. Returns the pass time or why it is skipped.
    async fn plan_pass(&mut self) -> Result<PassTime, SkipReason> {
        if !self.read_snapshot().await {
            return Err(SkipReason::SchedulerUnavailable);
        }
        let converged = self.refresh_supplies().await?;
        if !self.fence.holds() {
            return Err(SkipReason::LeadershipLapsed);
        }
        let time = PassTime::read(self.clock);
        if !converged {
            self.hosted.replace(&mut self.incoming);
            self.observe_rollouts(time.wall).await?;
            return Err(SkipReason::ProvisionerUnavailable);
        }
        self.protection
            .refresh(self.repository, time.wall, &self.incoming, &mut self.passes)
            .await
            .map_err(|error| {
                tracing::warn!(%error, "cannot read old-controller worker protection; skipping pass");
                SkipReason::ProvisionerUnavailable
            })?;
        let live: Vec<_> = self
            .passes
            .iter()
            .map(|pass| (&pass.policy.name, &pass.supply))
            .collect();
        self.scheduler
            .retain_drains(time.now, self.max_boot_grace, &live)
            .await
            .map_err(|error| {
                tracing::warn!(%error, "cannot retain physical drains; skipping pass");
                SkipReason::SchedulerUnavailable
            })?;
        self.hosted.replace(&mut self.incoming);
        self.publish_presence(time);
        if self.record_infrastructure(time.wall).await {
            self.record_worker_changes(time.wall).await;
        }
        self.record_replacements(time.wall).await;
        self.record_exits(time.wall).await;
        self.record_launch_failures(time.wall).await;
        self.record_never_registered(time.wall).await;
        self.reconciler
            .reconcile(&mut self.passes, &self.hosted, time, &mut self.plan);
        self.record_startup_strikes();
        if let Err(reason) = self.observe_rollouts(time.wall).await {
            self.forget_unapplied_terminations(0);
            return Err(reason);
        }
        self.retain_pending_terminations();
        Ok(time)
    }

    async fn observe_rollouts(&mut self, wall: Timestamp) -> Result<(), SkipReason> {
        if let Some((lifecycle, _)) = &self.lifecycle {
            self.rollouts
                .observe(
                    self.repository,
                    lifecycle,
                    &mut self.passes,
                    &self.hosted,
                    wall,
                )
                .await
                .map_err(|error| {
                    tracing::warn!(%error, "cannot checkpoint worker rollout; skipping pass");
                    SkipReason::ProvisionerUnavailable
                })?;
        }
        Ok(())
    }

    fn publish_presence(&self, time: PassTime) {
        if let Some((_, presence)) = &self.lifecycle {
            let mut live = HashSet::new();
            for pass in &self.passes {
                for member in &pass.supply.instances {
                    if self
                        .hosted
                        .workers_on(&pass.policy.name, &member.id)
                        .next()
                        .is_some()
                    {
                        live.insert((pass.policy.name.clone(), member.id.clone()));
                    }
                }
                live.extend(
                    pass.handover_protected
                        .iter()
                        .cloned()
                        .map(|id| (pass.policy.name.clone(), id)),
                );
            }
            presence.send_replace(Some(Presence {
                at: time.now,
                wall: time.wall,
                live,
            }));
        }
    }

    fn retain_pending_terminations(&mut self) {
        self.pending_terminations.retain(|pending| {
            let Action::Terminate { instance, .. } = &pending.action else {
                return false;
            };
            if self.passes[pending.fleet]
                .handover_protected
                .binary_search(instance)
                .is_ok()
            {
                return false;
            }
            if let Some(planned) = self
                .plan
                .steps
                .iter_mut()
                .find(|step| termination_matches(step, pending.fleet, instance))
            {
                planned.clone_from(pending);
                return true;
            }
            let live = self.passes[pending.fleet]
                .supply
                .instances
                .iter()
                .any(|member| {
                    member.id == *instance && member.lifecycle != InstanceLifecycle::Terminating
                });
            if !live {
                self.plan.steps.insert(0, pending.clone());
            }
            !live
        });
    }

    /// Publishes finished pass metadata and outlook, or the skip reason.
    fn publish(&mut self, wall: Timestamp, outcome: &PassOutcome) {
        let Some(publisher) = self.publisher.as_mut() else {
            return;
        };
        match outcome {
            PassOutcome::Completed { applied, failed } => {
                publisher.publish(
                    wall,
                    PassStatus::Ok {
                        applied: *applied,
                        failed: *failed,
                        error: self.pass_error.as_deref(),
                    },
                    &self.passes,
                    self.fleets.catalog(),
                    &self.infrastructure,
                );
            }
            PassOutcome::Skipped(reason) => {
                publisher.publish(
                    wall,
                    PassStatus::Skipped {
                        reason: reason.clone(),
                        error: self.pass_error.as_deref(),
                    },
                    &self.passes,
                    self.fleets.catalog(),
                    &self.infrastructure,
                );
            }
        }
    }

    /// Runs passes and, when enabled, independent dashboard observations for this term.
    pub(crate) async fn run(mut self) -> Infallible {
        // Register the complete set before the observer's first (biased) supply read.
        // Failed configuration is published as a skipped pass and retried at poll cadence.
        let mut retries = Interval::new(
            self.clock,
            self.clock.monotonic() + self.poll_interval.get(),
            self.poll_interval,
        );
        loop {
            self.pass_error = None;
            match self.configure_fleets() {
                Ok(()) => break,
                Err(reason) => {
                    let wall = PassTime::read(self.clock).wall;
                    self.finish_pass(wall, PassOutcome::Skipped(reason));
                    retries.tick().await;
                }
            }
        }
        let publisher = self.publisher.clone();
        let fleets = self.fleets;
        let provisioner = self.provisioner;
        let scheduler = self.scheduler;
        let clock = self.clock;
        let poll_interval = self.poll_interval;
        if let Some(mut publisher) = publisher {
            let observations = async move {
                let configs: Vec<_> = fleets.iter().collect();
                let mut passes: Vec<_> = configs
                    .iter()
                    .map(|config| FleetPass::new(config.policy.clone()))
                    .collect();
                let mut incoming_supplies: Vec<_> =
                    configs.iter().map(|_| FleetSupply::default()).collect();
                let mut supplies = vec![false; configs.len()];
                let mut fresh_supplies = vec![false; configs.len()];
                let mut hosted = HostedSnapshot::default();
                let mut incoming = SchedulerSnapshot::default();
                let mut ticks = Interval::new(clock, clock.monotonic(), poll_interval);
                loop {
                    ticks.tick().await;
                    let deadline = clock.monotonic() + poll_interval.get();
                    let read_scheduler =
                        clock.timeout_at(deadline, scheduler.snapshot(&mut incoming));
                    let read_supplies = async {
                        for ((((config, pass), scratch), known), fresh) in configs
                            .iter()
                            .zip(&mut passes)
                            .zip(&mut incoming_supplies)
                            .zip(&mut supplies)
                            .zip(&mut fresh_supplies)
                        {
                            *fresh = matches!(
                                clock
                                    .timeout_at(
                                        deadline,
                                        provisioner.supply(config.fleet(), &mut *scratch),
                                    )
                                    .await,
                                Ok(Ok(()))
                            );
                            if *fresh {
                                *known = true;
                                std::mem::swap(&mut pass.supply, scratch);
                            }
                        }
                    };
                    let (snapshot, ()) = tokio::join!(read_scheduler, read_supplies);
                    let known = matches!(snapshot, Ok(Ok(())));
                    if known {
                        hosted.replace(&mut incoming);
                    }
                    publisher.publish(
                        clock.wall(),
                        PassStatus::Observed {
                            hosted: known.then_some(&hosted),
                            supplies: &supplies,
                            fresh_supplies: &fresh_supplies,
                        },
                        &passes,
                        fleets.catalog(),
                        &[],
                    );
                }
            };
            tokio::select! {
                biased;
                never = observations => never,
                never = self.run_passes() => never,
            }
        } else {
            self.run_passes().await
        }
    }

    /// A pass that overruns the interval delays the next one rather than running back to back.
    async fn run_passes(&mut self) -> Infallible {
        let mut ticks = Interval::new(self.clock, self.clock.monotonic(), self.poll_interval);
        loop {
            ticks.tick().await;
            self.pass().await;
        }
    }

    /// Refreshes the scheduler snapshot. Returns whether the pass may continue.
    async fn read_snapshot(&mut self) -> bool {
        match self.scheduler.snapshot(&mut self.incoming).await {
            Ok(()) => true,
            Err(error @ PortError::Unavailable(_)) => {
                tracing::debug!(%error, "scheduler unavailable; skipping pass");
                false
            }
            Err(error) => {
                tracing::warn!(%error, "scheduler snapshot failed; skipping pass");
                false
            }
        }
    }

    /// Persists provider observations before acknowledging delivery, then reloads canonical live status.
    async fn record_infrastructure(&mut self, now: Timestamp) -> bool {
        let mut complete = true;
        for (config, pass) in self.configs.iter().zip(&mut self.passes) {
            for observed in pass.supply.events.drain(..) {
                if !self.fence.holds() {
                    return false;
                }
                let record = FleetInfrastructureEvent {
                    fleet: config.policy.name.clone(),
                    event: observed,
                };
                let expires = record.event.at + self.infrastructure_window;
                if expires > now {
                    let key = infrastructure_key(&record.event.id);
                    let body = match serde_json::to_vec(&record) {
                        Ok(body) => body,
                        Err(error) => {
                            tracing::error!(%error, "cannot encode infrastructure observation");
                            complete = false;
                            continue;
                        }
                    };
                    let version = match RecordVersion::fresh() {
                        Ok(version) => version,
                        Err(error) => {
                            tracing::error!(%error, "cannot create infrastructure record version");
                            complete = false;
                            continue;
                        }
                    };
                    match self
                        .repository
                        .insert(&[(key, &body)], version, now, expires)
                        .await
                    {
                        Ok(Insert::Inserted) => {}
                        Ok(Insert::Exists) => match self.repository.get(&key, now).await {
                            Ok(Some(stored)) => match serde_json::from_slice::<
                                FleetInfrastructureEvent,
                            >(&stored.body)
                            {
                                Ok(_) => {}
                                Err(error) => {
                                    tracing::error!(%error, "invalid canonical infrastructure observation");
                                    complete = false;
                                    continue;
                                }
                            },
                            Ok(None) => {
                                complete = false;
                                continue;
                            }
                            Err(error) => {
                                tracing::error!(%error, "cannot read canonical infrastructure observation");
                                complete = false;
                                continue;
                            }
                        },
                        Err(error) => {
                            tracing::error!(%error, "cannot store infrastructure observation");
                            complete = false;
                            continue;
                        }
                    }
                }
                if let Err(error) = self
                    .fence
                    .run(async |held| {
                        self.provisioner
                            .acknowledge_event(held, config.fleet(), &record.event.id)
                            .await
                    })
                    .await
                {
                    tracing::warn!(%error, "cannot acknowledge infrastructure observation");
                    complete = false;
                }
            }
        }
        let loaded = self.load_infrastructure(now).await;
        complete && loaded
    }

    async fn load_infrastructure(&mut self, now: Timestamp) -> bool {
        self.infrastructure.clear();
        let mut complete = true;
        self.infrastructure_pending.clear();
        let mut after = None;
        loop {
            let more = match self
                .repository
                .records(
                    RecordKind::InfrastructureEvent,
                    after,
                    self.infrastructure_limit,
                    now,
                    &mut self.infrastructure_page,
                )
                .await
            {
                Ok(more) => more,
                Err(error) => {
                    tracing::error!(%error, "cannot read infrastructure observations");
                    return false;
                }
            };
            for (_, record) in &self.infrastructure_page {
                match serde_json::from_slice(&record.body) {
                    Ok(record) => self.infrastructure_pending.push(record),
                    Err(error) => {
                        tracing::warn!(%error, "invalid stored infrastructure observation");
                        complete = false;
                    }
                }
            }
            if !more {
                break;
            }
            let Some((id, _)) = self.infrastructure_page.last() else {
                tracing::error!("infrastructure record pagination returned an empty page");
                return false;
            };
            after = Some(*id);
        }
        std::mem::swap(&mut self.infrastructure, &mut self.infrastructure_pending);
        complete
    }

    /// Records workers registered or deregistered since the previous pass, then remembers the
    /// workers of this snapshot. Every event is stamped with the wall clock of this pass.
    async fn record_worker_changes(&mut self, at: Timestamp) {
        self.roster_pending.clone_from(&self.roster);
        self.roster_pending.diff(
            &self.hosted.snapshot().workers,
            self.fleets,
            at,
            &mut self.worker_changes,
        );
        self.worker_changes.retain(|event| {
            let ScalingEventKind::WorkerRegistered { worker } = &event.kind else {
                return true;
            };
            !self.infrastructure.iter().any(|record| {
                record.fleet == event.fleet
                    && matches!(&record.event.kind,
                    InfrastructureEventKind::ReplacementLaunched { instance, .. }
                    if worker.instance_name() == Some(instance.as_str()))
            })
        });
        let mut recorded = true;
        for event in self.worker_changes.drain(..) {
            recorded &=
                Self::record_event(self.repository, self.publisher.as_ref(), &self.fence, event)
                    .await
                    .is_ok();
        }
        if recorded && self.fence.holds() {
            std::mem::swap(&mut self.roster, &mut self.roster_pending);
        }
    }

    /// Records the drain start of each replacing cordon the audit log lacks, whoever decided the
    /// cordon: the reconciler for a rollout, the engine for a worker's own report. The cordon
    /// carries its reason, so the audit row and its cause derive from the one fact. The audit
    /// records decisions and never blocks them: a log that cannot be read or written leaves the
    /// drain start for a later pass, and the pass plans on.
    async fn record_replacements(&mut self, at: Timestamp) {
        self.replacements.retain_live(&self.hosted, &self.passes);
        let unaudited = self.replacements.find_unaudited(&self.hosted, &self.passes);
        if unaudited.is_empty() {
            return;
        }
        if let Err(error) = self
            .replacements
            .read_back(self.repository, &self.passes, &unaudited)
            .await
        {
            tracing::warn!(%error, "cannot read the scaling audit log; replacement drains it does not cover wait");
        }
        for replacement in unaudited {
            if self.replacements.is_audited(&replacement)
                || !self.replacements.is_covered(&replacement)
            {
                continue;
            }
            let event = ScalingAuditEvent {
                at,
                fleet: self.passes[replacement.fleet].policy.name.clone(),
                kind: ScalingEventKind::DrainStarted {
                    worker: replacement.worker,
                    detail: None,
                },
                cause: Some(replacement.reason.into()),
            };
            if Self::record_event(self.repository, self.publisher.as_ref(), &self.fence, event)
                .await
                .is_ok()
            {
                self.replacements.wrote(
                    replacement.fleet,
                    replacement.instance,
                    at.max(replacement.launched_at),
                );
            }
        }
    }

    /// Records and acknowledges early exits, stopping at the first failure.
    async fn record_exits(&mut self, at: Timestamp) {
        for (fleet, pass) in self.passes.iter().enumerate() {
            for exit in &pass.supply.exits {
                self.pending_terminations
                    .retain(|step| !termination_matches(step, fleet, &exit.instance));
            }
        }
        for (config, pass) in self.configs.iter().zip(self.passes.iter_mut()) {
            for exit in pass.supply.exits.drain(..) {
                let instance = exit.instance;
                let event = ScalingAuditEvent {
                    at,
                    fleet: config.policy.name.clone(),
                    kind: ScalingEventKind::ExitedEarly {
                        instance: instance.clone(),
                        failure: exit.failure,
                    },
                    cause: None,
                };
                if Self::record_event(self.repository, self.publisher.as_ref(), &self.fence, event)
                    .await
                    .is_err()
                {
                    return;
                }
                if let Err(error) = self
                    .fence
                    .run(async |held| {
                        self.provisioner
                            .acknowledge_exit(held, config.fleet(), &instance)
                            .await
                    })
                    .await
                {
                    tracing::warn!(
                        fleet = %config.policy.name,
                        %instance,
                        %error,
                        "failed to acknowledge early exit"
                    );
                    return;
                }
            }
        }
    }

    /// Tells the reconciler of each instance whose removal for never registering committed, once,
    /// when it arrives from the lifecycle task: a strike is evidence about the fleet, not an audit
    /// row, so an audit outage must not switch the hold off. Then records each one's event and
    /// counts it; the lifecycle task holds them in memory, so a leader that dies between the commit
    /// and this call loses one record, and a failed record stays pending for the next pass.
    async fn record_never_registered(&mut self, at: Timestamp) {
        let Some((lifecycle, _)) = &self.lifecycle else {
            return;
        };
        let arrived = self.never_registered.len();
        lifecycle.take_never_registered(&mut self.never_registered);
        for failed in &self.never_registered[arrived..] {
            let Some(fleet) = self
                .configs
                .iter()
                .position(|config| config.policy.name == failed.incarnation.fleet)
            else {
                continue;
            };
            self.reconciler.failed_start(
                fleet,
                FailedStart {
                    instance: failed.incarnation.instance.clone(),
                    instance_type: failed.instance_type.clone(),
                    launched_at: failed.incarnation.launched_at,
                    generation: failed.generation,
                    cause: StartupCause::NeverRegistered,
                },
            );
        }
        let mut recorded = 0;
        for failed in &self.never_registered {
            let Some(config) = self
                .configs
                .iter()
                .find(|config| config.policy.name == failed.incarnation.fleet)
            else {
                recorded += 1;
                continue;
            };
            let name = &config.policy.name;
            let instance_type = failed
                .instance_type
                .as_ref()
                .map_or("unknown", InstanceType::as_str);
            let event = ScalingAuditEvent {
                at,
                fleet: name.clone(),
                kind: ScalingEventKind::ExitedEarly {
                    instance: failed.incarnation.instance.clone(),
                    failure: format!(
                        "no worker registered within registration_grace (instance type {instance_type})"
                    ),
                },
                cause: None,
            };
            if Self::record_event(self.repository, self.publisher.as_ref(), &self.fence, event)
                .await
                .is_err()
            {
                break;
            }
            tracing::warn!(
                fleet = %name,
                instance = %failed.incarnation.instance,
                instance_type,
                "an instance was removed without a worker ever registering on it"
            );
            self.start_failures.add(
                1,
                &[
                    KeyValue::new("fleet", name.to_string()),
                    KeyValue::new("instance_type", instance_type.to_owned()),
                ],
            );
            recorded += 1;
        }
        self.never_registered.drain(..recorded);
    }

    /// Samples each fleet's startup strikes.
    fn record_startup_strikes(&self) {
        for (config, pass) in self.configs.iter().zip(&self.passes) {
            self.startup_strikes.record(
                u64::from(pass.startup.as_ref().map_or(0, |hold| hold.strikes)),
                &[KeyValue::new("fleet", config.policy.name.to_string())],
            );
        }
    }

    /// Records new launch failure causes until the fleet's request is met.
    /// Expiring provider capacity observations do not replace this durable audit.
    async fn record_launch_failures(&mut self, at: Timestamp) {
        for ((config, pass), last_reason) in self
            .configs
            .iter()
            .zip(&self.passes)
            .zip(&mut self.launch_failures)
        {
            let supply = &pass.supply;
            let live = supply
                .instances
                .iter()
                .filter(|instance| instance.lifecycle != InstanceLifecycle::Terminating)
                .fold(0_u32, |count, _| count.saturating_add(1));
            if supply.desired <= live {
                *last_reason = None;
            } else if let Some(failure) = &supply.launch_failure
                && last_reason.as_deref() != Some(failure.reason.as_str())
            {
                let event = ScalingAuditEvent {
                    at,
                    fleet: config.policy.name.clone(),
                    kind: ScalingEventKind::LaunchFailed {
                        from: live,
                        to: supply.desired,
                        reason: failure.reason.clone(),
                    },
                    cause: None,
                };
                if Self::record_event(self.repository, self.publisher.as_ref(), &self.fence, event)
                    .await
                    .is_ok()
                {
                    *last_reason = Some(failure.reason.clone());
                }
            }
        }
    }

    /// Registers the whole fleet set before either control or observation reads supply.
    fn configure_fleets(&mut self) -> Result<(), SkipReason> {
        if !self.configured_fleets {
            self.provisioner.reset_configured_fleets();
            for config in &self.configs {
                if let Err(error) = self.provisioner.configure_fleet(config.fleet()) {
                    tracing::warn!(fleet = %config.policy.name, %error, "provisioner fleet configuration failed");
                    self.pass_error.get_or_insert_with(|| {
                        format!("fleet {} configure: {error}", config.policy.name)
                    });
                    return Err(SkipReason::ProvisionerUnavailable);
                }
            }
            self.configured_fleets = true;
        }
        Ok(())
    }

    /// Converges then reads each fleet's supply, or returns why the pass must be skipped.
    async fn refresh_supplies(&mut self) -> Result<bool, SkipReason> {
        self.configure_fleets()?;
        let mut converge_failed = false;
        for (config, pass) in self.configs.iter().zip(self.passes.iter_mut()) {
            let provisioner = self.provisioner;
            let fleet = config.fleet();
            match provisioner.reconcile_fleet(&self.fence, fleet).await {
                Ok(()) => {}
                Err(PortError::Unavailable(error)) if error.is::<LeaseLapsed>() => {
                    tracing::debug!(fleet = %config.policy.name, %error, "leadership lapsed; skipping pass");
                    self.pass_error.get_or_insert_with(|| {
                        format!("fleet {} converge: {error}", config.policy.name)
                    });
                    return Err(SkipReason::LeadershipLapsed);
                }
                Err(error) => {
                    tracing::warn!(fleet = %config.policy.name, %error, "provisioner converge failed; skipping pass");
                    self.pass_error.get_or_insert_with(|| {
                        format!("fleet {} converge: {error}", config.policy.name)
                    });
                    converge_failed = true;
                }
            }
            if let Err(error) = self
                .provisioner
                .supply(config.fleet(), &mut self.incoming_supply)
                .await
            {
                tracing::warn!(
                    fleet = %config.policy.name,
                    %error,
                    "provisioner supply failed; skipping pass"
                );
                self.pass_error
                    .get_or_insert_with(|| format!("fleet {} supply: {error}", config.policy.name));
                return Err(SkipReason::ProvisionerUnavailable);
            }
            std::mem::swap(&mut pass.supply, &mut self.incoming_supply);
            let diagnostic = match self.provisioner.observation_error(config.fleet()) {
                Ok(error) => error,
                Err(error) => Some(error.to_string()),
            };
            if let Some(error) = diagnostic {
                self.observation_error.get_or_insert_with(|| {
                    format!("fleet {} observation: {error}", config.policy.name)
                });
            }
        }
        Ok(!converge_failed)
    }

    /// Applies the planned steps in order and reports how many succeeded.
    async fn apply_plan(&mut self) -> PassOutcome {
        let mut applied = 0;
        let mut failed = 0;
        let managed = self.provisioner.requires_retirement_approval();
        for index in 0..self.plan.steps.len() {
            if managed && !self.permits_managed_step(index).await {
                continue;
            }
            let step = &self.plan.steps[index];
            let result = if let Action::Terminate { instance, mode, .. } = &step.action
                && managed
            {
                let Some(result) = self
                    .apply_managed_removal(index, instance.clone(), *mode)
                    .await
                else {
                    continue;
                };
                result
            } else {
                self.apply_regular_step(index).await
            };
            let step = &self.plan.steps[index];
            match result {
                Ok(Some(change)) if change.from == change.to => {}
                Ok(change) => {
                    self.step_outcomes
                        .add(1, &step_outcome(&step.action, "ok", "completed"));
                    if let Action::Terminate { instance, .. } = &step.action {
                        self.pending_terminations
                            .retain(|pending| !termination_matches(pending, step.fleet, instance));
                    }
                    applied += 1;
                    self.record_applied_step(step, change).await;
                }
                Err(PortError::NotFound(Subject::Worker(worker))) => {
                    tracing::debug!(worker = ?worker, "worker not found; skipping drain step");
                }
                Err(PortError::Rejected {
                    reason: Rejection::WorkerRetiring,
                    ..
                }) => {
                    if let Action::CancelDrain(worker, _) = &step.action {
                        self.reconciler.refuse_cancel(worker);
                    }
                    self.step_outcomes
                        .add(1, &step_outcome(&step.action, "refused", "worker_retiring"));
                }
                Err(PortError::Unavailable(error)) if error.is::<FleetMutationUnsettled>() => {}
                Err(PortError::Unavailable(error))
                    if matches!(
                        &step.action,
                        Action::StartDrain { .. }
                            | Action::ReinforceDrain(_)
                            | Action::ReplaceInstance(_)
                            | Action::SwapInstance { .. }
                            | Action::CancelDrain(_, _)
                    ) =>
                {
                    tracing::warn!(?step, %error, "scheduler unavailable; skipping remaining steps");
                    Self::remember_step_error(&mut self.pass_error, &self.configs, step, &error);
                    self.forget_unapplied_terminations(index + 1);
                    return PassOutcome::Skipped(SkipReason::SchedulerUnavailable);
                }
                Err(error) => {
                    Self::record_step_failure(
                        &mut self.pending_terminations,
                        &mut self.reconciler,
                        &self.step_outcomes,
                        &mut self.pass_error,
                        &self.configs,
                        step,
                        &error,
                    );
                    failed += 1;
                }
            }
        }
        PassOutcome::Completed { applied, failed }
    }

    async fn apply_managed_removal(
        &mut self,
        index: usize,
        instance: InstanceId,
        mode: gang_spi::TerminationMode,
    ) -> Option<Result<Option<CapacityChange>, PortError>> {
        let step = &self.plan.steps[index];
        match self.authorize_retirement(step.fleet, &instance, mode).await {
            Ok(ManagedRemoval::Observed) => Some(Ok(None)),
            Ok(progress) => {
                if progress == ManagedRemoval::Authorized {
                    retain_termination(&mut self.pending_terminations, step, &instance);
                }
                self.reconciler.forget_order(step.fleet, &instance);
                None
            }
            Err(error) => Some(Err(error)),
        }
    }

    async fn apply_regular_step(
        &mut self,
        index: usize,
    ) -> Result<Option<CapacityChange>, PortError> {
        let step = &self.plan.steps[index];
        Self::checkpoint_replacement(
            &mut self.rollouts,
            self.repository,
            self.lifecycle.as_ref().map(|(owner, _)| *owner),
            &self.passes[step.fleet],
            step,
            self.clock.wall(),
        )
        .await?;
        Self::apply(
            self.provisioner,
            self.scheduler,
            &self.configs,
            step,
            &self.fence,
        )
        .await
    }

    fn record_step_failure(
        pending_terminations: &mut Vec<PlanStep>,
        reconciler: &mut Reconciler,
        outcomes: &Counter<u64>,
        pass_error: &mut Option<String>,
        configs: &[FleetConfig<'_, P>],
        step: &PlanStep,
        error: &PortError,
    ) {
        if let Action::Terminate { instance, .. } = &step.action {
            retain_termination(pending_terminations, step, instance);
            reconciler.forget_order(step.fleet, instance);
        }
        outcomes.add(1, &step_outcome(&step.action, "failed", "backend"));
        tracing::warn!(?step, %error, "control step failed");
        Self::remember_step_error(pass_error, configs, step, error);
    }

    async fn checkpoint_replacement(
        rollouts: &mut Rollouts,
        repository: &R,
        lifecycle: Option<&WorkerLifecycle>,
        fleet: &FleetPass,
        step: &PlanStep,
        now: Timestamp,
    ) -> Result<(), PortError> {
        if let Some(lifecycle) = lifecycle
            && let Action::SwapInstance { instance, .. } | Action::ReplaceInstance(instance) =
                &step.action
        {
            rollouts
                .start_drain(repository, lifecycle, fleet, step.fleet, instance, now)
                .await?;
        }
        Ok(())
    }

    fn forget_unapplied_terminations(&mut self, first: usize) {
        for remaining in &self.plan.steps[first..] {
            if let Action::Terminate { instance, .. } = &remaining.action {
                self.reconciler.forget_order(remaining.fleet, instance);
            }
        }
    }

    async fn permits_managed_step(&mut self, index: usize) -> bool {
        let step = &self.plan.steps[index];
        let Action::CancelDrain(worker, _) = &step.action else {
            return true;
        };
        match self.can_cancel_drain(step.fleet, worker).await {
            Ok(None) => true,
            Ok(Some(refusal)) => {
                self.reconciler.refuse_cancel(worker);
                self.step_outcomes
                    .add(1, &step_outcome(&step.action, "refused", refusal.label()));
                false
            }
            Err(error) => {
                tracing::warn!(%error, %worker, "cannot verify worker can resume admission");
                false
            }
        }
    }

    async fn record_applied_step(&self, step: &PlanStep, change: Option<CapacityChange>) {
        if let Some(mut event) =
            step.audit_event(self.plan.at, &self.passes[step.fleet].policy.name)
        {
            if let Some(CapacityChange { from, to }) = change {
                event.kind = if from < to {
                    let detail = match event.kind {
                        ScalingEventKind::ScaledOut { detail, .. } => detail,
                        _ => None,
                    };
                    ScalingEventKind::ScaledOut { from, to, detail }
                } else {
                    ScalingEventKind::Withdrawn { from, to }
                };
            }
            let _ =
                Self::record_event(self.repository, self.publisher.as_ref(), &self.fence, event)
                    .await;
        }
    }

    fn remember_step_error(
        pass_error: &mut Option<String>,
        configs: &[FleetConfig<'_, P>],
        step: &PlanStep,
        error: &dyn std::fmt::Display,
    ) {
        pass_error.get_or_insert_with(|| {
            format!(
                "fleet {} {:?}: {error}",
                configs[step.fleet].policy.name, step.action
            )
        });
    }

    async fn can_cancel_drain(
        &self,
        fleet: usize,
        worker: &WorkerId,
    ) -> Result<Option<CancelRefusal>, PortError> {
        let Some((lifecycle, _)) = self.lifecycle.as_ref() else {
            return Ok(Some(CancelRefusal::LifecycleUnavailable));
        };
        let pass = &self.passes[fleet];
        let Some(member) = pass
            .supply
            .instances
            .iter()
            .find(|member| worker.instance_name() == Some(member.id.as_str()))
        else {
            return Ok(Some(CancelRefusal::ProviderMemberAbsent));
        };
        if self
            .pending_terminations
            .iter()
            .any(|step| termination_matches(step, fleet, &member.id))
        {
            return Ok(Some(CancelRefusal::RetirementPending));
        }
        let incarnation = Self::incarnation_of(pass, member);
        Ok(
            (!lifecycle.can_resume(self.repository, &incarnation).await?)
                .then_some(CancelRefusal::LifecycleNotServing),
        )
    }

    /// The provider incarnation of `member`, the key of its durable worker lifecycle record.
    fn incarnation_of(
        pass: &FleetPass,
        member: &gang_spi::FleetInstance,
    ) -> gang_spi::FleetIncarnation {
        gang_spi::FleetIncarnation {
            fleet: pass.policy.name.clone(),
            instance: member.id.clone(),
            launched_at: member.launched_at,
        }
    }

    /// Authorizes the retirement of one drained instance, once.
    ///
    /// The provider verifies the approval against its live membership only before the
    /// irreversible commit. After it the durable lifecycle record owns the identity and the
    /// removal is the provider's to finish: its own first steps (leaving the group) change the
    /// membership the approval was verified against, so verifying again would reject every
    /// retirement the provider is in the middle of carrying out.
    async fn authorize_retirement(
        &self,
        fleet_index: usize,
        instance: &InstanceId,
        mode: gang_spi::TerminationMode,
    ) -> Result<ManagedRemoval, PortError> {
        let pass = &self.passes[fleet_index];
        let Some(member) = pass
            .supply
            .instances
            .iter()
            .find(|member| &member.id == instance)
        else {
            return Ok(ManagedRemoval::Observed);
        };
        if let Some((lifecycle, _)) = &self.lifecycle
            && lifecycle
                .retirement_committed(self.repository, &Self::incarnation_of(pass, member))
                .await?
        {
            return Ok(ManagedRemoval::Pending);
        }
        let Some(worker_index) = self.hosted.workers_on(&pass.policy.name, instance).next() else {
            return Ok(ManagedRemoval::Pending);
        };
        let worker = &self.hosted.snapshot().workers[worker_index];
        let Some(approval) = self
            .scheduler
            .retire_worker(&worker.id, member.launched_at)
            .await?
        else {
            return Ok(ManagedRemoval::Pending);
        };
        let fleet = self.configs[fleet_index].fleet();
        let Some((lifecycle, _)) = &self.lifecycle else {
            return Err(PortError::Unsupported {
                operation: "durable worker retirement",
            });
        };
        let member = self
            .provisioner
            .verify_retirement(&self.fence, fleet, &approval)
            .await?;
        let mut cause = RemovalCause::Acknowledged;
        let mode = if let Some(evacuation) = approval.evacuation {
            if evacuation == gang_spi::WorkerEvacuation::SpotInterruption {
                cause = RemovalCause::SpotInterruption;
            }
            gang_spi::TerminationMode::Replace
        } else {
            mode
        };
        let intent = RemovalIntent {
            epoch: approval.epoch,
            mode,
            cause,
        };
        if !lifecycle
            .retire(
                self.repository,
                member,
                Some(approval.session_version),
                intent,
            )
            .await?
        {
            return Ok(ManagedRemoval::Pending);
        }
        Ok(ManagedRemoval::Authorized)
    }

    /// Applies one step through the port that owns it.
    async fn apply(
        provisioner: &F,
        scheduler: &S,
        configs: &[FleetConfig<'_, P>],
        step: &PlanStep,
        fence: &Fence,
    ) -> Result<Option<CapacityChange>, PortError> {
        if matches!(
            &step.action,
            Action::StartDrain { .. }
                | Action::ReinforceDrain(_)
                | Action::ReplaceInstance(_)
                | Action::SwapInstance { .. }
                | Action::CancelDrain(_, _)
        ) && !fence.holds()
        {
            return Err(PortError::from(LeaseLapsed));
        }
        match &step.action {
            Action::ScaleOut { to, .. } | Action::Withdraw { to, .. } => {
                let fleet = configs[step.fleet].fleet();
                return provisioner
                    .reconcile_capacity(fence, fleet, *to)
                    .await
                    .map(Some);
            }
            Action::StartDrain { worker, .. } | Action::ReinforceDrain(worker) => {
                Self::set_draining(scheduler, configs, step.fleet, worker, true).await
            }
            Action::ReplaceInstance(instance) => {
                scheduler
                    .replace_instance(
                        &configs[step.fleet].policy.name,
                        instance,
                        ReplacementReason::Rollout,
                    )
                    .await
            }
            Action::SwapInstance {
                instance, standby, ..
            } => {
                scheduler
                    .swap_instance(&configs[step.fleet].policy.name, instance, standby)
                    .await
            }
            Action::CancelDrain(worker, _) => {
                Self::set_draining(scheduler, configs, step.fleet, worker, false).await
            }
            Action::Terminate { instance, mode, .. } => {
                let fleet = configs[step.fleet].fleet();
                fence
                    .run(async |held| provisioner.terminate(held, fleet, instance, *mode).await)
                    .await
                    .map_err(PortError::from)
            }
        }?;
        Ok(None)
    }

    async fn set_draining(
        scheduler: &S,
        configs: &[FleetConfig<'_, P>],
        fleet: usize,
        worker: &WorkerId,
        draining: bool,
    ) -> Result<(), PortError> {
        let name = worker
            .instance_name()
            .ok_or_else(|| PortError::NotFound(Subject::Worker(worker.clone())))?;
        let instance = InstanceId::try_new(name).map_err(PortError::backend)?;
        scheduler
            .set_draining(&configs[fleet].policy.name, &instance, draining)
            .await
    }

    /// Records one audit event and adds it to the published history. A recording failure is
    /// logged, publishes nothing, and returns the event to its caller.
    async fn record_event(
        repository: &R,
        publisher: Option<&StatePublisher>,
        fence: &Fence,
        mut event: ScalingAuditEvent,
    ) -> Result<(), ScalingAuditEvent> {
        if !fence.holds() {
            return Err(event);
        }
        crate::events::encode_detail_cause(&mut event);
        match repository.record_scaling_event(&event).await {
            Ok(seq) => {
                if let Some(publisher) = publisher {
                    publisher.record_event(RecordedScalingEvent { seq, event });
                }
                Ok(())
            }
            Err(error) => {
                tracing::error!(%error, "failed to record scaling event");
                Err(event)
            }
        }
    }
}

#[derive(PartialEq, Eq)]
enum ManagedRemoval {
    Pending,
    Authorized,
    Observed,
}

enum CancelRefusal {
    LifecycleUnavailable,
    ProviderMemberAbsent,
    RetirementPending,
    LifecycleNotServing,
}

impl CancelRefusal {
    fn label(self) -> &'static str {
        match self {
            Self::LifecycleUnavailable => "lifecycle_unavailable",
            Self::ProviderMemberAbsent => "provider_member_absent",
            Self::RetirementPending => "retirement_pending",
            Self::LifecycleNotServing => "lifecycle_not_serving",
        }
    }
}

fn step_outcome(action: &Action, outcome: &'static str, reason: &'static str) -> [KeyValue; 3] {
    [
        KeyValue::new("action", action_label(action)),
        KeyValue::new("outcome", outcome),
        KeyValue::new("reason", reason),
    ]
}

fn action_label(action: &Action) -> &'static str {
    match action {
        Action::ScaleOut { .. } => "scale_out",
        Action::Withdraw { .. } => "withdraw",
        Action::StartDrain { .. } => "start_drain",
        Action::ReinforceDrain(_) => "reinforce_drain",
        Action::ReplaceInstance(_) => "replace_instance",
        Action::SwapInstance { .. } => "swap_instance",
        Action::CancelDrain(..) => "cancel_drain",
        Action::Terminate { .. } => "terminate",
    }
}

fn retain_termination(pending: &mut Vec<PlanStep>, step: &PlanStep, instance: &InstanceId) {
    if !pending
        .iter()
        .any(|entry| termination_matches(entry, step.fleet, instance))
    {
        pending.push(step.clone());
    }
}

fn termination_matches(step: &PlanStep, fleet: usize, instance: &InstanceId) -> bool {
    step.fleet == fleet
        && matches!(&step.action, Action::Terminate { instance: id, .. } if id == instance)
}

fn infrastructure_key(id: &str) -> RecordKey {
    let digest = ring::digest::digest(&ring::digest::SHA256, id.as_bytes());
    let mut bytes = [0_u8; 32];
    bytes.copy_from_slice(digest.as_ref());
    RecordKey {
        kind: RecordKind::InfrastructureEvent,
        id: RecordId::new(bytes),
    }
}

/// Workers seen in the previous completed pass, sorted by worker id.
#[derive(Debug, Default, PartialEq, Eq)]
struct WorkerRoster {
    connected: Vec<(WorkerId, FleetName)>,
}

impl Clone for WorkerRoster {
    fn clone(&self) -> Self {
        Self {
            connected: self.connected.clone(),
        }
    }

    fn clone_from(&mut self, source: &Self) {
        if self != source {
            self.connected.clone_from(&source.connected);
        }
    }
}

impl WorkerRoster {
    /// Appends registrations and then deregistrations in worker id order, tracking configured fleets.
    /// A worker changing between configured fleets keeps its id without an event.
    /// Workers are sorted by id. An unchanged pass allocates nothing once the roster has grown.
    fn diff<P: PluginSet>(
        &mut self,
        workers: &[WorkerState],
        fleets: &Fleets<P>,
        at: Timestamp,
        into: &mut Vec<ScalingAuditEvent>,
    ) {
        let connected = &mut self.connected;
        let known = connected.len();
        let mut cursor = 0;
        for worker in workers
            .iter()
            .filter(|worker| fleets.position(&worker.fleet).is_some())
        {
            while cursor < known && connected[cursor].0 < worker.id {
                cursor += 1;
            }
            if cursor < known && connected[cursor].0 == worker.id {
                continue;
            }
            into.push(ScalingAuditEvent {
                at,
                fleet: worker.fleet.clone(),
                kind: ScalingEventKind::WorkerRegistered {
                    worker: worker.id.clone(),
                },
                cause: None,
            });
            connected.push((worker.id.clone(), worker.fleet.clone()));
        }
        let registered = connected.len() > known;
        let mut current = workers
            .iter()
            .filter(|worker| fleets.position(&worker.fleet).is_some())
            .peekable();
        for (id, fleet) in connected.extract_if(..known, |(id, fleet)| {
            while current.peek().is_some_and(|worker| worker.id < *id) {
                current.next();
            }
            let Some(worker) = current.peek().filter(|worker| worker.id == *id) else {
                return true;
            };
            if worker.fleet != *fleet {
                fleet.clone_from(&worker.fleet);
            }
            false
        }) {
            into.push(ScalingAuditEvent {
                at,
                fleet,
                kind: ScalingEventKind::WorkerDeregistered { worker: id },
                cause: None,
            });
        }
        if registered {
            connected.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::poll;
    use gang_reconciler::{NeedCause, ScaleDecision};
    use gang_spi::{FleetInstance, FleetSupply, InstanceCordon, SchedulerSnapshot, WorkerState};

    type TestControl<'a> = ControlLoop<
        'a,
        gang_testkit::TestPlugins,
        gang_testkit::FakeProvisioner,
        gang_testkit::FakeScheduler,
        gang_testkit::FakeRepository,
        Arc<gang_clock::TestClock>,
    >;

    fn control<'a>(
        fleets: &'a Fleets<gang_testkit::TestPlugins>,
        provisioner: &'a gang_testkit::FakeProvisioner,
        scheduler: &'a gang_testkit::FakeScheduler,
        repository: &'a gang_testkit::FakeRepository,
        clock: &'a Arc<gang_clock::TestClock>,
    ) -> TestControl<'a> {
        fenced_control(
            fleets,
            &crate::control::ControlPorts {
                provisioner,
                scheduler,
                repository,
                clock,
            },
            gang_testkit::fence::valid_fence(),
        )
    }

    fn fenced_control<'a>(
        fleets: &'a Fleets<gang_testkit::TestPlugins>,
        ports: &crate::control::ControlPorts<
            'a,
            gang_testkit::FakeProvisioner,
            gang_testkit::FakeScheduler,
            gang_testkit::FakeRepository,
            Arc<gang_clock::TestClock>,
        >,
        fence: gang_spi::Fence,
    ) -> TestControl<'a> {
        let scaling = Arc::new(ScalingConfig::default());
        let profiles = SourceProfiles::new(
            &scaling,
            gang_config::ActionsConfig::default().history_window,
        );
        ControlLoop::new(
            fleets,
            ControlSettings::new(NonZeroDuration::from_secs(1), &DashboardConfig::default()),
            scaling,
            profiles,
            ports,
            fence,
        )
    }

    #[derive(Default)]
    struct KnownSamples(parking_lot::Mutex<Vec<(u64, Vec<KeyValue>)>>);

    impl opentelemetry::metrics::SyncInstrument<u64> for KnownSamples {
        fn measure(&self, value: u64, attributes: &[KeyValue]) {
            self.0.lock().push((value, attributes.to_vec()));
        }
    }

    /// What goes wrong before the rollouts are observed.
    #[derive(Clone, Copy, Debug)]
    enum EarlyExit {
        Snapshot,
        Supply,
        LapsedLease,
        Protection,
        RetainDrains,
    }

    /// Runs one managed pass over a fleet with a stale member, with `fault` injected, and returns
    /// the `rollout_generation_known` samples it recorded with the fleet names it should cover.
    async fn generation_known_after(
        fault: Option<EarlyExit>,
    ) -> gang_testkit::TestResult<(Vec<(u64, Vec<KeyValue>)>, Vec<String>)> {
        let fleets = crate::test_support::fleets();
        let clock = crate::test_support::clock_at(1_000_000);
        let provisioner = gang_testkit::FakeProvisioner::default();
        let scheduler = gang_testkit::FakeScheduler::with_control_acquire_timeout(
            clock.clone(),
            NonZeroDuration::from_secs(1),
        )?;
        let repository = gang_testkit::FakeRepository::default();
        for config in fleets.iter() {
            provisioner.set_supply(
                &config.policy.name,
                FleetSupply {
                    desired: 1,
                    target_generation: Some(std::collections::BTreeMap::new()),
                    instances: vec![FleetInstance {
                        generation: gang_spi::InstanceGeneration::Stale,
                        id: InstanceId::try_new("local-1")?,
                        lifecycle: InstanceLifecycle::InService,
                        launched_at: clock.wall(),
                        release_first: false,
                    }],
                    ..FleetSupply::default()
                },
            );
        }
        let (lifecycle, _lease, _keeper) =
            crate::worker_lifecycle::tests::term(&repository, &clock, "leader").await?;
        let fence = if matches!(fault, Some(EarlyExit::LapsedLease)) {
            gang_spi::Fence::lease(clock.clone(), NonZeroDuration::from_secs(1)).0
        } else {
            gang_testkit::fence::valid_fence()
        };
        match fault {
            Some(EarlyExit::Snapshot) => scheduler.fail_snapshot(true),
            Some(EarlyExit::Supply) => provisioner.fail_supply(true),
            Some(EarlyExit::Protection) => repository.fail_records(true),
            Some(EarlyExit::RetainDrains) => scheduler.fail_retain_drains(true),
            Some(EarlyExit::LapsedLease) | None => {}
        }
        let (presence, _) = tokio::sync::watch::channel(None);
        let ports = crate::control::ControlPorts {
            provisioner: &provisioner,
            scheduler: &scheduler,
            repository: &repository,
            clock: &clock,
        };
        let mut control =
            fenced_control(&fleets, &ports, fence).with_worker_lifecycle(&lifecycle, presence);
        let samples = Arc::new(KnownSamples::default());
        control.rollouts.generation_known = opentelemetry::metrics::Gauge::new(samples.clone());
        let outcome = control.pass().await;
        assert_eq!(
            matches!(outcome, PassOutcome::Skipped(_)),
            fault.is_some(),
            "{fault:?} produced {outcome:?}: {:?}",
            control.pass_error
        );
        let names = control
            .passes
            .iter()
            .map(|pass| pass.policy.name.to_string())
            .collect();
        let samples = samples.0.lock().clone();
        Ok((samples, names))
    }

    fn known_series(names: &[String], known: u64) -> Vec<(u64, Vec<KeyValue>)> {
        names
            .iter()
            .map(|name| (known, vec![KeyValue::new("fleet", name.clone())]))
            .collect()
    }

    #[derive(Default)]
    struct Samples(parking_lot::Mutex<Vec<(u64, Vec<KeyValue>)>>);

    impl opentelemetry::metrics::SyncInstrument<u64> for Samples {
        fn measure(&self, value: u64, attributes: &[KeyValue]) {
            self.0.lock().push((value, attributes.to_vec()));
        }
    }

    /// A fleet whose provisioner removes instances that never register, and the means to make one
    /// instance fail that way.
    struct Rig {
        fleets: Fleets<gang_testkit::TestPlugins>,
        clock: Arc<gang_clock::TestClock>,
        provisioner: gang_testkit::FakeProvisioner,
        scheduler: gang_testkit::FakeScheduler,
        repository: gang_testkit::FakeRepository,
        lifecycle: crate::worker_lifecycle::WorkerLifecycle,
        _lease: gang_spi::Lease,
        _keeper: gang_spi::Keeper,
    }

    const GRACE: NonZeroDuration = NonZeroDuration::from_secs(90);

    impl Rig {
        async fn new() -> gang_testkit::TestResult<Self> {
            let clock = crate::test_support::clock_at(1_000_000);
            let provisioner = gang_testkit::FakeProvisioner::default();
            provisioner.set_registration_grace(GRACE);
            let repository = gang_testkit::FakeRepository::default();
            let (lifecycle, lease, keeper) =
                crate::worker_lifecycle::tests::term(&repository, &clock, "leader").await?;
            Ok(Self {
                fleets: crate::test_support::fleets(),
                clock,
                provisioner,
                scheduler: gang_testkit::FakeScheduler::new()?,
                repository,
                lifecycle,
                _lease: lease,
                _keeper: keeper,
            })
        }

        fn control(&self) -> TestControl<'_> {
            let (presence, _) = tokio::sync::watch::channel(None);
            control(
                &self.fleets,
                &self.provisioner,
                &self.scheduler,
                &self.repository,
                &self.clock,
            )
            .with_worker_lifecycle(&self.lifecycle, presence)
        }

        fn fleet() -> FleetName {
            FleetName::try_new("example-fleet").expect("the test fleet name is valid")
        }

        /// The provider launches `instance` of `generation` under `target`; no worker registers;
        /// after `registration_grace` the lifecycle commits its removal.
        async fn never_registers(
            &self,
            control: &mut TestControl<'_>,
            instance: &str,
            (target, generation): (u64, gang_spi::InstanceGeneration),
        ) -> gang_testkit::TestResult {
            let id = InstanceId::try_new(instance)?;
            // A launch follows the pass that bought it.
            self.clock.advance(Duration::from_secs(1));
            let supply = |instances: Vec<FleetInstance>| FleetSupply {
                desired: u32::try_from(instances.len()).unwrap_or_default(),
                target_generation: Some(
                    [(
                        Self::fleet().to_string(),
                        gang_spi::LaunchTemplateVersion {
                            id: "lt".to_owned(),
                            version: target,
                        },
                    )]
                    .into(),
                ),
                instances,
                ..FleetSupply::default()
            };
            self.provisioner.set_supply(
                &Self::fleet(),
                supply(vec![FleetInstance {
                    generation,
                    id: id.clone(),
                    lifecycle: InstanceLifecycle::InService,
                    launched_at: self.clock.wall(),
                    release_first: false,
                }]),
            );
            control.pass().await;
            self.clock.advance(GRACE.get());
            let removed = self
                .lifecycle
                .recover(
                    &self.repository,
                    gang_spi::RecoveryMember {
                        incarnation: gang_spi::FleetIncarnation {
                            fleet: Self::fleet(),
                            instance: id,
                            launched_at: self.clock.wall() - GRACE.get(),
                        },
                        health: gang_spi::RecoveryHealth::Healthy,
                        instance_type: Some(gang_types::InstanceType::try_new("r5d.4xlarge")?),
                        generation,
                    },
                    self.clock.wall(),
                    GRACE.get(),
                    GRACE,
                )
                .await?;
            assert_eq!(removed, Some(gang_spi::RemovalCause::NeverRegistered));
            // The provider took the member out of its group, so the reconciler's own orphan rule
            // never sees it: the removal is the only evidence.
            self.provisioner
                .set_supply(&Self::fleet(), supply(Vec::new()));
            Ok(())
        }
    }

    fn strikes_of(control: &TestControl<'_>) -> u32 {
        control.passes[0]
            .startup
            .as_ref()
            .map_or(0, |hold| hold.strikes)
    }

    #[tokio::test]
    async fn a_failed_start_is_counted_once_with_the_labels_the_alarms_read()
    -> gang_testkit::TestResult {
        let rig = Rig::new().await?;
        let mut control = rig.control();
        let failures = Arc::new(Samples::default());
        let strikes = Arc::new(Samples::default());
        control.start_failures = Counter::new(failures.clone());
        control.startup_strikes = Gauge::new(strikes.clone());
        let fleet_label = KeyValue::new("fleet", Rig::fleet().to_string());
        let current = (1, gang_spi::InstanceGeneration::Current);

        // The audit write fails: nothing is counted, the removal stays pending, and the next pass
        // that can write records and counts it once.
        rig.never_registers(&mut control, "boot-0", current).await?;
        rig.repository.fail_scaling_events(true);
        control.pass().await;
        assert!(failures.0.lock().is_empty(), "{:?}", failures.0.lock());
        rig.repository.fail_scaling_events(false);
        control.pass().await;
        control.pass().await;
        assert_eq!(
            *failures.0.lock(),
            [(
                1,
                vec![
                    fleet_label.clone(),
                    KeyValue::new("instance_type", "r5d.4xlarge")
                ]
            )],
            "one failed start, counted once"
        );
        let exited: Vec<_> = rig
            .repository
            .scaling_events()
            .into_iter()
            .filter_map(|event| match event.kind {
                ScalingEventKind::ExitedEarly { failure, .. } => Some(failure),
                _ => None,
            })
            .collect();
        assert_eq!(exited.len(), 1, "{exited:?}");
        assert!(
            exited[0].contains("registration_grace") && exited[0].contains("r5d.4xlarge"),
            "the event names the instance type and the grace: {exited:?}"
        );

        rig.never_registers(&mut control, "boot-1", current).await?;
        control.pass().await;
        assert_eq!(
            strikes.0.lock().last().cloned(),
            Some((2, vec![fleet_label])),
            "the gauge reports the strikes of the fleet"
        );
        Ok(())
    }

    #[tokio::test]
    async fn an_audit_outage_does_not_switch_the_hold_off() -> gang_testkit::TestResult {
        let rig = Rig::new().await?;
        let mut control = rig.control();
        let failures = Arc::new(Samples::default());
        control.start_failures = Counter::new(failures.clone());
        rig.repository.fail_scaling_events(true);
        let current = (1, gang_spi::InstanceGeneration::Current);
        for (round, instance) in ["boot-0", "boot-1"].into_iter().enumerate() {
            rig.never_registers(&mut control, instance, current).await?;
            control.pass().await;
            assert_eq!(
                strikes_of(&control),
                if round == 0 { 0 } else { 2 },
                "the second failed attempt holds the fleet while no audit row can be written"
            );
        }
        assert!(failures.0.lock().is_empty(), "no write, no count");
        rig.repository.fail_scaling_events(false);
        control.pass().await;
        control.pass().await;
        assert_eq!(
            failures.0.lock().len(),
            2,
            "both counted once when writes return"
        );
        assert_eq!(strikes_of(&control), 2, "the retried reports add no strike");
        Ok(())
    }

    #[tokio::test]
    async fn only_an_instance_known_to_run_the_target_strikes() -> gang_testkit::TestResult {
        use gang_spi::InstanceGeneration::{Current, Stale, Unknown};
        let rig = Rig::new().await?;
        let mut control = rig.control();
        for (round, generation) in [Stale, Unknown, Stale, Unknown].into_iter().enumerate() {
            rig.never_registers(&mut control, &format!("odd-{round}"), (2, generation))
                .await?;
            control.pass().await;
        }
        assert_eq!(
            strikes_of(&control),
            0,
            "a Stale or Unknown instance strikes nothing"
        );
        for (round, generation) in [Current, Current].into_iter().enumerate() {
            rig.never_registers(&mut control, &format!("even-{round}"), (2, generation))
                .await?;
            control.pass().await;
        }
        assert_eq!(
            strikes_of(&control),
            2,
            "a Current instance strikes the target"
        );
        Ok(())
    }

    #[tokio::test]
    async fn skipped_pass_records_generation_unknown_for_every_fleet() -> gang_testkit::TestResult {
        for fault in [
            EarlyExit::Snapshot,
            EarlyExit::Supply,
            EarlyExit::LapsedLease,
            EarlyExit::Protection,
            EarlyExit::RetainDrains,
        ] {
            let (samples, names) = generation_known_after(Some(fault)).await?;
            assert!(!names.is_empty(), "{fault:?}: no fleets configured");
            assert_eq!(samples, known_series(&names, 0), "{fault:?}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn completed_pass_records_generation_known_for_every_fleet() -> gang_testkit::TestResult {
        let (samples, names) = generation_known_after(None).await?;
        assert_eq!(samples, known_series(&names, 1));
        Ok(())
    }

    #[tokio::test]
    async fn outstanding_retirement_refusal_is_not_audited_as_cancellation()
    -> gang_testkit::TestResult {
        let fleets = crate::test_support::fleets_of(vec![("first", 4)]);
        let provisioner = gang_testkit::FakeProvisioner::default();
        let scheduler = gang_testkit::FakeScheduler::new()?;
        let repository = gang_testkit::FakeRepository::default();
        let clock = crate::test_support::clock_at(1_000_000);
        let instance = InstanceId::try_new("local-1")?;
        scheduler.refuse_drain_cancellation(FleetName::try_new("first")?, instance.clone());
        let mut control = control(&fleets, &provisioner, &scheduler, &repository, &clock);
        control.plan.steps = vec![PlanStep {
            fleet: 0,
            action: Action::CancelDrain(
                gang_testkit::worker_on(&instance)?,
                gang_reconciler::NeedCause::Demand,
            ),
        }];
        assert_eq!(
            control.apply_plan().await,
            PassOutcome::Completed {
                applied: 0,
                failed: 0
            }
        );
        assert!(repository.scaling_events().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn a_rollout_replacement_is_audited_as_version_skew() -> gang_testkit::TestResult {
        let fleets = crate::test_support::fleets();
        let provisioner = gang_testkit::FakeProvisioner::default();
        let scheduler = gang_testkit::FakeScheduler::new()?;
        let repository = gang_testkit::FakeRepository::default();
        let clock = crate::test_support::clock_at(1_000_000);
        let instance = InstanceId::try_new("local-1")?;
        let fleet = fleets.iter().next().ok_or("no fleet")?.policy.name.clone();
        scheduler.set_fleets(vec![fleet.clone()]);
        provisioner.set_supply(
            &fleet,
            FleetSupply {
                desired: 1,
                instances: vec![FleetInstance {
                    generation: gang_spi::InstanceGeneration::Stale,
                    id: instance.clone(),
                    lifecycle: InstanceLifecycle::InService,
                    launched_at: clock.wall(),
                    release_first: false,
                }],
                ..FleetSupply::default()
            },
        );
        scheduler.set_snapshot(SchedulerSnapshot {
            workers: vec![draining_worker_state(
                gang_testkit::worker_on(&instance)?,
                fleet,
                clock.wall(),
            )?],
            ..SchedulerSnapshot::default()
        });
        let mut control = control(&fleets, &provisioner, &scheduler, &repository, &clock);
        control.plan.steps = vec![PlanStep {
            fleet: 0,
            action: Action::ReplaceInstance(instance.clone()),
        }];
        assert_eq!(
            control.apply_plan().await,
            PassOutcome::Completed {
                applied: 1,
                failed: 0
            }
        );
        assert!(
            repository.scaling_events().is_empty(),
            "the cordon, not the step, is what gets audited"
        );
        control.pass().await;
        let starts: Vec<_> = repository
            .recorded_scaling_events()
            .into_iter()
            .map(crate::events::wire_event)
            .filter(|event| matches!(event.change, gang_wire::EventChange::DrainStarted { .. }))
            .collect();
        assert_eq!(starts.len(), 1, "{starts:?}");
        assert_eq!(starts[0].cause, Some(gang_wire::Cause::VersionSkew));
        Ok(())
    }

    #[tokio::test]
    async fn an_applied_steps_audit_write_may_outlast_the_call_timeout() -> gang_testkit::TestResult
    {
        use gang_reconciler::DrainReason;
        let fleets = crate::test_support::fleets_of(vec![("first", 4)]);
        let provisioner = gang_testkit::FakeProvisioner::default();
        let scheduler = gang_testkit::FakeScheduler::new()?;
        let repository = gang_testkit::FakeRepository::default();
        let clock = crate::test_support::clock_at(1_000_000);
        let (fence, keeper) = gang_spi::Fence::lease(clock.clone(), NonZeroDuration::from_secs(1));
        keeper.extend_to(gang_clock::Tick::from_elapsed(Duration::MAX));
        let instance = InstanceId::try_new("local-1")?;
        let mut control = fenced_control(
            &fleets,
            &crate::control::ControlPorts {
                provisioner: &provisioner,
                scheduler: &scheduler,
                repository: &repository,
                clock: &clock,
            },
            fence,
        );
        control.plan.steps = vec![PlanStep {
            fleet: 0,
            action: Action::StartDrain {
                worker: gang_testkit::worker_on(&instance)?,
                reason: DrainReason::IdleTimeout,
                summary: None,
            },
        }];
        // A throttled write that the client's own retries land after the call timeout passed.
        let (arrived, release) = repository.gate_scaling_write();
        let mut apply = std::pin::pin!(control.apply_plan());
        assert!(poll!(apply.as_mut()).is_pending());
        arrived.notified().await;
        clock.advance(Duration::from_secs(3));
        assert!(
            poll!(apply.as_mut()).is_pending(),
            "the step waits for its audit write past the call timeout"
        );
        release.notify_one();
        assert_eq!(
            apply.await,
            PassOutcome::Completed {
                applied: 1,
                failed: 0
            }
        );
        assert_eq!(
            repository.scaling_events().len(),
            1,
            "the audit row of an applied step is not dropped at the call timeout"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_known_replacement_goes_away_with_its_instance() -> gang_testkit::TestResult {
        let fleets = crate::test_support::fleets();
        let provisioner = gang_testkit::FakeProvisioner::default();
        let scheduler = gang_testkit::FakeScheduler::new()?;
        let repository = gang_testkit::FakeRepository::default();
        let clock = crate::test_support::clock_at(1_000_000);
        let instance = InstanceId::try_new("local-1")?;
        let fleet = fleets.iter().next().ok_or("no fleet")?.policy.name.clone();
        let supply = |present: bool| FleetSupply {
            desired: u32::from(present),
            instances: present
                .then(|| FleetInstance {
                    generation: gang_spi::InstanceGeneration::Unknown,
                    id: instance.clone(),
                    lifecycle: InstanceLifecycle::InService,
                    launched_at: Timestamp::from_unix_millis(0),
                    release_first: false,
                })
                .into_iter()
                .collect(),
            ..FleetSupply::default()
        };
        provisioner.set_supply(&fleet, supply(true));
        scheduler.set_snapshot(SchedulerSnapshot {
            cordons: vec![InstanceCordon {
                fleet: 0,
                instance: Arc::new(instance.clone()),
                replacing: Some(ReplacementReason::SpotInterruption),
            }],
            workers: vec![draining_worker_state(
                gang_testkit::worker_on(&instance)?,
                fleet.clone(),
                clock.wall(),
            )?],
            ..SchedulerSnapshot::default()
        });
        let mut control = control(&fleets, &provisioner, &scheduler, &repository, &clock);
        control.pass().await;
        assert_eq!(control.replacements.known(), 1);
        provisioner.set_supply(&fleet, supply(false));
        scheduler.set_snapshot(SchedulerSnapshot::default());
        control.pass().await;
        assert_eq!(control.replacements.known(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn drain_steps_apply_to_the_physical_fleet_and_instance() -> gang_testkit::TestResult {
        use gang_reconciler::{DrainReason, NeedCause};
        let fleets = crate::test_support::fleets_of(vec![("first", 4), ("second", 4)]);
        let provisioner = gang_testkit::FakeProvisioner::default();
        let scheduler = gang_testkit::FakeScheduler::new()?;
        let repository = gang_testkit::FakeRepository::default();
        let clock = crate::test_support::clock_at(1_000_000);
        let instance = InstanceId::try_new("local-1")?;
        let worker = gang_testkit::worker_on(&instance)?;
        let mut control = control(&fleets, &provisioner, &scheduler, &repository, &clock);
        control.plan.steps = vec![
            PlanStep {
                fleet: 1,
                action: Action::StartDrain {
                    worker: worker.clone(),
                    reason: DrainReason::IdleTimeout,
                    summary: None,
                },
            },
            PlanStep {
                fleet: 1,
                action: Action::ReinforceDrain(worker.clone()),
            },
            PlanStep {
                fleet: 1,
                action: Action::CancelDrain(worker, NeedCause::Demand),
            },
        ];
        assert_eq!(
            control.apply_plan().await,
            PassOutcome::Completed {
                applied: 3,
                failed: 0
            }
        );
        let fleet = FleetName::try_new("second")?;
        assert_eq!(
            scheduler.draining_calls(),
            vec![
                (fleet.clone(), instance.clone(), true),
                (fleet.clone(), instance.clone(), true),
                (fleet, instance, false),
            ]
        );
        let events = repository.scaling_events();
        assert_eq!(events.len(), 2);
        assert!(matches!(
            events[0].kind,
            ScalingEventKind::DrainStarted { .. }
        ));
        assert!(matches!(
            events[1].kind,
            ScalingEventKind::DrainCancelled { .. }
        ));
        Ok(())
    }

    fn draining_worker_state(
        id: WorkerId,
        fleet: FleetName,
        last_seen: Timestamp,
    ) -> gang_testkit::TestResult<WorkerState> {
        Ok(WorkerState {
            placement: gang_spi::WorkerPlacement::default(),
            id,
            fleet,
            environment: Some("host:test".parse()?),
            running_actions: 0,
            max_inflight_actions: Some(4),
            capacity: None,
            reserved: None,
            cache: None,
            current_build: true,
            draining: true,
            paused: false,
            last_seen,
        })
    }

    #[tokio::test]
    async fn unavailable_drain_stops_plan_and_retries_unexecuted_termination()
    -> gang_testkit::TestResult {
        let fleets = crate::test_support::fleets();
        let provisioner = gang_testkit::FakeProvisioner::default();
        let clock = crate::test_support::clock_at(1_000_000);
        let scheduler = gang_testkit::FakeScheduler::with_control_acquire_timeout(
            clock.clone(),
            NonZeroDuration::from_secs(1),
        )?;
        let repository = gang_testkit::FakeRepository::default();
        let fleet = FleetName::try_new("example-fleet")?;
        let instance = InstanceId::try_new("local-1")?;
        let worker = gang_testkit::worker_on(&instance)?;
        provisioner.set_supply(
            &fleet,
            FleetSupply {
                desired: 1,
                instances: vec![FleetInstance {
                    generation: gang_spi::InstanceGeneration::Unknown,
                    id: instance.clone(),
                    lifecycle: InstanceLifecycle::InService,
                    launched_at: clock.wall(),
                    release_first: false,
                }],
                ..FleetSupply::default()
            },
        );
        scheduler.set_snapshot(SchedulerSnapshot {
            cordons: vec![InstanceCordon {
                fleet: 0,
                instance: Arc::new(instance.clone()),
                replacing: None,
            }],
            workers: vec![draining_worker_state(worker.clone(), fleet, clock.wall())?],
            ..SchedulerSnapshot::default()
        });
        let mut control = control(&fleets, &provisioner, &scheduler, &repository, &clock);
        assert!(control.plan_pass().await.is_ok());
        assert!(
            control
                .plan
                .steps
                .iter()
                .any(|step| matches!(step.action, Action::Terminate { .. }))
        );
        control.plan.steps.splice(
            0..0,
            [
                PlanStep {
                    fleet: 0,
                    action: Action::ScaleOut {
                        from: 1,
                        to: 2,
                        need: NeedCause::Demand,
                        summary: ScaleDecision::default(),
                    },
                },
                PlanStep {
                    fleet: 0,
                    action: Action::ReinforceDrain(worker),
                },
            ],
        );
        let guard = scheduler.hold_control_acquisition().await?;
        {
            let apply = control.apply_plan();
            futures::pin_mut!(apply);
            assert!(poll!(apply.as_mut()).is_pending());
            clock.advance(Duration::from_secs(1));
            assert_eq!(
                apply.await,
                PassOutcome::Skipped(SkipReason::SchedulerUnavailable)
            );
        }
        assert_eq!(provisioner.desired_requests().len(), 1);
        assert!(provisioner.terminations().is_empty());
        assert!(scheduler.draining_calls().is_empty());
        assert!(
            repository
                .scaling_events()
                .iter()
                .any(|event| matches!(event.kind, ScalingEventKind::ScaledOut { .. }))
        );
        drop(guard);
        let outcome = control.pass().await;
        assert!(matches!(outcome, PassOutcome::Completed { failed: 0, .. }));
        assert_eq!(provisioner.terminations().len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn unchanged_provider_capacity_writes_no_scale_event() -> gang_testkit::TestResult {
        let fleets = crate::test_support::fleets();
        let provisioner = gang_testkit::FakeProvisioner::default();
        let scheduler = gang_testkit::FakeScheduler::new()?;
        let repository = gang_testkit::FakeRepository::default();
        let clock = crate::test_support::clock_at(1_000_000);
        let fleet = FleetName::try_new("example-fleet")?;
        provisioner.set_supply(
            &fleet,
            FleetSupply {
                desired: 12,
                requested: Some(12),
                ..FleetSupply::default()
            },
        );
        let mut control = control(&fleets, &provisioner, &scheduler, &repository, &clock);
        control.plan.steps.push(PlanStep {
            fleet: 0,
            action: Action::ScaleOut {
                from: 11,
                to: 12,
                need: NeedCause::Demand,
                summary: ScaleDecision::default(),
            },
        });
        for _ in 0..3 {
            assert_eq!(
                control.apply_plan().await,
                PassOutcome::Completed {
                    applied: 0,
                    failed: 0
                }
            );
        }
        assert_eq!(provisioner.desired_requests().len(), 3);
        assert!(repository.scaling_events().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn reinforcing_drain_passes_write_no_audit_rows() -> gang_testkit::TestResult {
        let fleets = crate::test_support::fleets();
        let provisioner = gang_testkit::FakeProvisioner::default();
        let scheduler = gang_testkit::FakeScheduler::new()?;
        let repository = gang_testkit::FakeRepository::default();
        let clock = crate::test_support::clock_at(1_000_000);
        let instance = InstanceId::try_new("local-1")?;
        let worker = gang_testkit::worker_on(&instance)?;
        let mut control = control(&fleets, &provisioner, &scheduler, &repository, &clock);
        control.plan.steps.push(PlanStep {
            fleet: 0,
            action: Action::ReinforceDrain(worker),
        });
        for _ in 0..8 {
            assert_eq!(
                control.apply_plan().await,
                PassOutcome::Completed {
                    applied: 1,
                    failed: 0
                }
            );
        }
        assert_eq!(scheduler.draining_calls().len(), 8);
        assert!(repository.scaling_events().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn applied_purchase_and_utilization_cordon_publish_detail() -> gang_testkit::TestResult {
        use gang_reconciler::{CordonDecision, DrainReason, NeedCause, ScaleDecision};
        let fleets = crate::test_support::fleets();
        let provisioner = gang_testkit::FakeProvisioner::default();
        let scheduler = gang_testkit::FakeScheduler::new()?;
        let repository = gang_testkit::FakeRepository::default();
        let clock = crate::test_support::clock_at(1_000_000);
        let instance = InstanceId::try_new("local-1")?;
        let mut control = control(&fleets, &provisioner, &scheduler, &repository, &clock);
        control.plan.steps = vec![
            PlanStep {
                fleet: 0,
                action: Action::ScaleOut {
                    from: 0,
                    to: 1,
                    need: NeedCause::Demand,
                    summary: ScaleDecision {
                        needed: 1,
                        reliable: 0,
                        ..ScaleDecision::default()
                    },
                },
            },
            PlanStep {
                fleet: 0,
                action: Action::StartDrain {
                    worker: gang_testkit::worker_on(&instance)?,
                    reason: DrainReason::Utilization,
                    summary: Some(CordonDecision {
                        serving_instances: 2,
                        waterline_percent: 70,
                        dwell: Duration::from_mins(5),
                        ..CordonDecision::default()
                    }),
                },
            },
        ];
        assert_eq!(
            control.apply_plan().await,
            PassOutcome::Completed {
                applied: 2,
                failed: 0
            }
        );
        let events = repository.scaling_events();
        assert_eq!(events.len(), 2);
        let detail = match &events[0].kind {
            ScalingEventKind::ScaledOut {
                detail: Some(detail),
                ..
            } => detail,
            kind => panic!("missing purchase detail: {kind:?}"),
        };
        assert!(detail.contains("needed=1"));
        assert!(detail.contains("reliable=0"));
        let purchase = crate::events::wire_event(RecordedScalingEvent {
            seq: gang_spi::ScalingEventSeq::new(1),
            event: events[0].clone(),
        });
        assert!(
            matches!(&purchase.change, gang_wire::EventChange::ScaledOut {
            detail: Some(value), ..
        } if value == detail)
        );
        assert_eq!(events[1].cause, Some(gang_types::ScalingCause::Utilization));
        let detail = match &events[1].kind {
            ScalingEventKind::DrainStarted {
                detail: Some(detail),
                ..
            } => detail,
            kind => panic!("missing cordon detail: {kind:?}"),
        };
        assert!(detail.contains("serving_instances=2"));
        let wire = crate::events::wire_event(RecordedScalingEvent {
            seq: gang_spi::ScalingEventSeq::new(2),
            event: events[1].clone(),
        });
        assert_eq!(
            wire.cause,
            Some(gang_wire::Cause::from(
                gang_types::ScalingCause::Utilization
            ))
        );
        assert!(
            matches!(&wire.change, gang_wire::EventChange::DrainStarted { detail: Some(value), .. } if value == detail)
        );
        Ok(())
    }

    fn retention_fleets() -> gang_testkit::TestResult<Fleets<gang_testkit::TestPlugins>> {
        let base = crate::test_support::fleets_of(vec![("first", 4), ("second", 4)]);
        Ok(Fleets::<gang_testkit::TestPlugins>::try_new(
            base.policies()
                .iter()
                .cloned()
                .enumerate()
                .map(|(index, mut policy)| {
                    policy.boot_grace = Duration::from_secs(if index == 0 { 30 } else { 90 });
                    gang_config::FleetMember {
                        policy,
                        sandbox: gang_testkit::SandboxKey::Noop,
                        options: gang_testkit::Opaque::default(),
                    }
                })
                .collect(),
        )?)
    }

    #[tokio::test]
    async fn retention_uses_only_complete_censuses_and_includes_every_lifecycle()
    -> gang_testkit::TestResult {
        let fleets = retention_fleets()?;
        let provisioner = gang_testkit::FakeProvisioner::default();
        let scheduler = gang_testkit::FakeScheduler::new()?;
        let repository = gang_testkit::FakeRepository::default();
        let clock = crate::test_support::clock_at(1_000_000);
        let first = FleetName::try_new("first")?;
        let second = FleetName::try_new("second")?;
        let ids = [
            InstanceId::try_new("local-1")?,
            InstanceId::try_new("local-2")?,
            InstanceId::try_new("local-3")?,
        ];
        let instances = [
            InstanceLifecycle::Pending,
            InstanceLifecycle::InService,
            InstanceLifecycle::Terminating,
        ]
        .into_iter()
        .zip(&ids)
        .map(|(lifecycle, id)| gang_spi::FleetInstance {
            generation: gang_spi::InstanceGeneration::Unknown,
            id: id.clone(),
            lifecycle,
            launched_at: clock.wall(),
            release_first: false,
        })
        .collect();
        provisioner.set_supply(
            &first,
            gang_spi::FleetSupply {
                instances,
                desired: 3,
                ..Default::default()
            },
        );
        provisioner.set_supply(
            &second,
            gang_spi::FleetSupply {
                instances: vec![gang_spi::FleetInstance {
                    generation: gang_spi::InstanceGeneration::Unknown,
                    id: ids[0].clone(),
                    lifecycle: InstanceLifecycle::Pending,
                    launched_at: clock.wall(),
                    release_first: false,
                }],
                desired: 1,
                ..Default::default()
            },
        );
        let mut control = control(&fleets, &provisioner, &scheduler, &repository, &clock);
        scheduler.fail_snapshot(true);
        assert_eq!(
            control.pass().await,
            PassOutcome::Skipped(SkipReason::SchedulerUnavailable)
        );
        scheduler.fail_snapshot(false);
        provisioner.fail_supply(true);
        assert_eq!(
            control.pass().await,
            PassOutcome::Skipped(SkipReason::ProvisionerUnavailable)
        );
        assert!(scheduler.retain_drains_calls().is_empty());
        provisioner.fail_supply(false);
        let converges = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        provisioner.on_converge(move || {
            if converges.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1 {
                Err(PortError::unavailable("second fleet census is incomplete"))
            } else {
                Ok(())
            }
        });
        assert_eq!(
            control.pass().await,
            PassOutcome::Skipped(SkipReason::ProvisionerUnavailable)
        );
        assert!(
            scheduler.retain_drains_calls().is_empty(),
            "a partial provider census must not sweep intents"
        );
        let now = clock.monotonic();
        assert!(matches!(
            control.pass().await,
            PassOutcome::Completed { .. }
        ));
        assert_eq!(
            scheduler.retain_drains_calls(),
            vec![(
                now,
                Duration::from_secs(90),
                vec![
                    (first.clone(), ids[0].clone()),
                    (first.clone(), ids[1].clone()),
                    (first, ids[2].clone()),
                    (second, ids[0].clone())
                ],
            )]
        );
        Ok(())
    }

    #[tokio::test]
    async fn skipped_pass_restarts_utilization_dwell() -> gang_testkit::TestResult {
        let base = crate::test_support::fleets();
        let mut policy = base.policies()[0].clone();
        policy.idle_timeout = Duration::from_hours(1);
        let fleets =
            Fleets::<gang_testkit::TestPlugins>::try_new(vec![gang_config::FleetMember {
                policy,
                sandbox: gang_testkit::SandboxKey::Noop,
                options: gang_testkit::Opaque::default(),
            }])?;
        let provisioner = gang_testkit::FakeProvisioner::default();
        let scheduler = gang_testkit::FakeScheduler::new()?;
        let repository = gang_testkit::FakeRepository::default();
        let clock = crate::test_support::clock_at(1_000_000);
        let instance = InstanceId::try_new("local-1")?;
        let fleet = fleets.policies()[0].name.clone();
        provisioner.set_supply(
            &fleet,
            gang_spi::FleetSupply {
                instances: vec![gang_spi::FleetInstance {
                    generation: gang_spi::InstanceGeneration::Unknown,
                    id: instance.clone(),
                    lifecycle: InstanceLifecycle::InService,
                    launched_at: clock.wall(),
                    release_first: false,
                }],
                desired: 1,
                ..Default::default()
            },
        );
        scheduler.set_snapshot(SchedulerSnapshot {
            workers: vec![WorkerState {
                placement: gang_spi::WorkerPlacement::default(),
                id: gang_testkit::worker_on(&instance)?,
                fleet,
                environment: Some("host:test".parse()?),
                running_actions: 0,
                max_inflight_actions: Some(4),
                capacity: None,
                reserved: None,
                cache: None,
                current_build: true,
                draining: false,
                paused: false,
                last_seen: clock.wall(),
            }],
            ..Default::default()
        });
        let mut control = control(&fleets, &provisioner, &scheduler, &repository, &clock);
        control.pass().await;
        clock.advance(gang_types::health::CLIENT_REROUTE_BOUND);
        control.pass().await;
        clock.advance(Duration::from_secs(299));
        scheduler.fail_snapshot(true);
        assert_eq!(
            control.pass().await,
            PassOutcome::Skipped(SkipReason::SchedulerUnavailable)
        );
        scheduler.fail_snapshot(false);
        clock.advance(Duration::from_secs(1));
        control.pass().await;
        assert!(
            scheduler.draining_calls().is_empty(),
            "the skipped interval cannot satisfy dwell"
        );
        clock.advance(Duration::from_secs(299));
        control.pass().await;
        assert!(scheduler.draining_calls().is_empty());
        clock.advance(Duration::from_secs(1));
        control.pass().await;
        assert_eq!(scheduler.draining_calls().len(), 1);
        assert!(
            repository
                .scaling_events()
                .iter()
                .any(|event| event.cause == Some(gang_types::ScalingCause::Utilization))
        );
        Ok(())
    }

    fn at() -> Timestamp {
        Timestamp::from_unix_millis(5_000)
    }

    fn worker(id: &str, fleet: &str) -> WorkerState {
        WorkerState {
            placement: gang_spi::WorkerPlacement::default(),
            id: WorkerId::try_new(id).unwrap(),
            fleet: FleetName::try_new(fleet).unwrap(),
            environment: Some("host:test".parse().unwrap()),
            running_actions: 0,
            max_inflight_actions: Some(1),
            capacity: None,
            reserved: None,
            cache: None,
            current_build: true,
            draining: false,
            paused: false,
            last_seen: at(),
        }
    }

    /// Connected workers in the roster's id order.
    fn seen(entries: &[(&str, &str)]) -> WorkerRoster {
        let mut connected: Vec<(WorkerId, FleetName)> = entries
            .iter()
            .map(|(id, fleet)| {
                (
                    WorkerId::try_new(*id).unwrap(),
                    FleetName::try_new(*fleet).unwrap(),
                )
            })
            .collect();
        connected.sort_by(|a, b| a.0.cmp(&b.0));
        WorkerRoster { connected }
    }

    fn registered(id: &str, fleet: &str) -> ScalingAuditEvent {
        ScalingAuditEvent {
            at: at(),
            fleet: FleetName::try_new(fleet).unwrap(),
            kind: ScalingEventKind::WorkerRegistered {
                worker: WorkerId::try_new(id).unwrap(),
            },
            cause: None,
        }
    }

    fn deregistered(id: &str, fleet: &str) -> ScalingAuditEvent {
        ScalingAuditEvent {
            at: at(),
            fleet: FleetName::try_new(fleet).unwrap(),
            kind: ScalingEventKind::WorkerDeregistered {
                worker: WorkerId::try_new(id).unwrap(),
            },
            cause: None,
        }
    }

    /// Runs one roster pass and returns the events it recorded.
    fn events_of(connected: &mut WorkerRoster, workers: &[WorkerState]) -> Vec<ScalingAuditEvent> {
        let mut into = Vec::new();
        let fleets = crate::test_support::fleets_of(vec![("x86", 4), ("arm", 4)]);
        connected.diff(workers, &fleets, at(), &mut into);
        into
    }

    #[test]
    fn first_observation_registers_every_worker_in_id_order() {
        let mut connected = seen(&[]);
        let workers = [worker("local-1", "arm"), worker("local-2", "x86")];
        assert_eq!(
            events_of(&mut connected, &workers),
            vec![registered("local-1", "arm"), registered("local-2", "x86")]
        );
    }

    #[test]
    fn new_worker_registers_alone() {
        let mut connected = seen(&[("local-1", "x86")]);
        let workers = [worker("local-1", "x86"), worker("local-2", "x86")];
        assert_eq!(
            events_of(&mut connected, &workers),
            vec![registered("local-2", "x86")]
        );
    }

    #[test]
    fn missing_worker_deregisters_on_the_fleet_it_was_seen_on() {
        let mut connected = seen(&[("local-1", "x86"), ("local-2", "arm")]);
        let workers = [worker("local-1", "x86")];
        assert_eq!(
            events_of(&mut connected, &workers),
            vec![deregistered("local-2", "arm")]
        );
    }

    #[test]
    fn unchanged_workers_record_nothing() {
        let mut connected = seen(&[("local-1", "x86")]);
        let workers = [worker("local-1", "x86")];
        assert!(events_of(&mut connected, &workers).is_empty());
        assert_eq!(connected, seen(&[("local-1", "x86")]));
    }

    #[test]
    fn deregistered_worker_registers_again_when_it_returns() {
        let mut connected = seen(&[("local-1", "x86")]);
        assert_eq!(
            events_of(&mut connected, &[]),
            vec![deregistered("local-1", "x86")]
        );
        // The pass that recorded the deregistration remembers the empty snapshot.
        assert_eq!(
            events_of(&mut connected, &[worker("local-1", "x86")]),
            vec![registered("local-1", "x86")]
        );
    }

    #[test]
    fn worker_that_changes_fleet_keeps_its_id_without_an_event() {
        let mut connected = seen(&[("local-1", "x86")]);
        assert!(events_of(&mut connected, &[worker("local-1", "arm")]).is_empty());
        assert_eq!(connected, seen(&[("local-1", "arm")]));
    }

    #[test]
    fn missing_worker_deregisters_on_the_fleet_it_was_last_seen_on() {
        let mut connected = seen(&[]);
        assert_eq!(
            events_of(&mut connected, &[worker("local-1", "x86")]),
            vec![registered("local-1", "x86")]
        );
        assert!(events_of(&mut connected, &[worker("local-1", "arm")]).is_empty());
        assert_eq!(
            events_of(&mut connected, &[]),
            vec![deregistered("local-1", "arm")]
        );
    }

    #[test]
    fn registrations_follow_worker_id_order_and_deregistrations_follow_id_order() {
        let mut connected = seen(&[("c-old", "x86"), ("a-old", "arm")]);
        let workers = [worker("local-3", "arm"), worker("local-9", "x86")];
        assert_eq!(
            events_of(&mut connected, &workers),
            vec![
                registered("local-3", "arm"),
                registered("local-9", "x86"),
                deregistered("a-old", "arm"),
                deregistered("c-old", "x86"),
            ]
        );
    }

    #[test]
    fn registrations_follow_snapshot_worker_id_order() {
        let mut connected = seen(&[]);
        let workers = [
            worker("local-a", "x86"),
            worker("local-b", "x86"),
            worker("local-c", "x86"),
        ];
        assert_eq!(
            events_of(&mut connected, &workers),
            vec![
                registered("local-a", "x86"),
                registered("local-b", "x86"),
                registered("local-c", "x86"),
            ]
        );
        assert_eq!(
            connected,
            seen(&[("local-a", "x86"), ("local-b", "x86"), ("local-c", "x86")])
        );
    }

    #[test]
    fn registrations_among_known_workers_follow_id_order_and_connected_stays_sorted() {
        let mut connected = seen(&[("local-b", "x86")]);
        let workers = [
            worker("local-a", "x86"),
            worker("local-b", "x86"),
            worker("local-c", "arm"),
            worker("local-d", "arm"),
        ];
        assert_eq!(
            events_of(&mut connected, &workers),
            vec![
                registered("local-a", "x86"),
                registered("local-c", "arm"),
                registered("local-d", "arm"),
            ]
        );
        assert_eq!(
            connected,
            seen(&[
                ("local-a", "x86"),
                ("local-b", "x86"),
                ("local-c", "arm"),
                ("local-d", "arm"),
            ])
        );
    }

    #[test]
    fn registrations_precede_deregistrations() {
        let mut connected = seen(&[("local-x", "x86")]);
        let workers = [worker("local-k", "x86"), worker("local-m", "x86")];
        assert_eq!(
            events_of(&mut connected, &workers),
            vec![
                registered("local-k", "x86"),
                registered("local-m", "x86"),
                deregistered("local-x", "x86"),
            ]
        );
        assert_eq!(connected, seen(&[("local-k", "x86"), ("local-m", "x86")]));
    }

    #[test]
    fn unchanged_worker_set_allocates_nothing_once_tracked() {
        const PASSES: usize = 10;
        let workers = [
            worker("local-1", "arm"),
            worker("local-2", "x86"),
            worker("local-3", "x86"),
        ];
        let mut connected = WorkerRoster::default();
        let fleets = crate::test_support::fleets_of(vec![("x86", 4), ("arm", 4)]);
        let mut into = Vec::new();
        connected.diff(&workers, &fleets, at(), &mut into);
        assert_eq!(into.len(), workers.len());
        into.clear();
        let counts = allocation_counter::measure(|| {
            for _ in 0..PASSES {
                connected.diff(&workers, &fleets, at(), &mut into);
            }
        });
        assert_eq!(counts.count_total, 0, "unchanged worker set allocated");
        assert!(into.is_empty());
    }

    #[test]
    fn staging_unchanged_workers_reuses_roster_storage() {
        const PASSES: usize = 10;
        let workers = [
            worker("local-1", "arm"),
            worker("local-2", "x86"),
            worker("local-3", "x86"),
        ];
        let fleets = crate::test_support::fleets_of(vec![("x86", 4), ("arm", 4)]);
        let now = at();
        let mut committed = seen(&[("local-1", "arm"), ("local-2", "x86"), ("local-3", "x86")]);
        let mut pending = WorkerRoster::default();
        let mut events = Vec::with_capacity(workers.len());
        pending.clone_from(&committed);
        pending.diff(&workers, &fleets, now, &mut events);
        std::mem::swap(&mut committed, &mut pending);
        assert!(events.is_empty());

        let counts = allocation_counter::measure(|| {
            for _ in 0..PASSES {
                pending.clone_from(&committed);
                pending.diff(&workers, &fleets, now, &mut events);
                std::mem::swap(&mut committed, &mut pending);
            }
        });
        assert_eq!(counts.count_total, 0, "unchanged roster staging allocated");
        assert!(events.is_empty());
    }
}
