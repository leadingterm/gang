//! Auto scaling groups as fleets: their size, their instances, and how they grow and shrink.
//!
//! Each fleet is one Auto Scaling group named `Fleet::name`. A fleet that opts into spot fallback
//! also owns its on-demand twin, the group named `Fleet::name` followed by `-on-demand`. The
//! groups' capacity and instance types are their own configuration, so the adapter reads no
//! fleet options beyond the fallback choice.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use aws_config::SdkConfig;
use aws_sdk_autoscaling::operation::describe_auto_scaling_groups::DescribeAutoScalingGroupsOutput;
use aws_sdk_autoscaling::types::Filter as ScalingFilter;
use aws_sdk_ec2::types::builders::FilterBuilder;
use aws_sdk_ec2::types::{Filter, Instance, InstanceStateName};
use aws_smithy_types::retry::RetryConfig;
use gang_aws_sdk::call_error;
use gang_clock::{Clock, Tick, Timestamp};
use gang_spi::{
    Fence, FleetIncarnation, FleetInstance, FleetSupply, Held, LaunchFailure, RecoveryHealth,
    RecoveryMember, RemovalIntent, RemovalProgress, TerminationMode, WorkerRetirementApproval,
};
use gang_types::{Fleet, InstanceId, InstanceLifecycle, NonZeroDuration};
use tokio::sync::Mutex;

use crate::admission::{self, Admission};
use crate::config::{
    AwsFleetOptions, CooldownPolicy, DEFAULT_MUTATION_DEADLINE, DEFAULT_MUTATION_GRACE,
    DEFAULT_SUPPLY_POLL_INTERVAL, ON_DEMAND_SUFFIX, SpotFallback,
};
use crate::errors::AwsError;
use crate::events::Events;
use crate::fallback::{self, Counts, Tier};
use crate::group::{DESCRIBE_GROUPS, Group, Member};
use crate::launch_failure::{Assessment, assess};
use crate::mutation::{self, MutationMetrics, WriteScope};
use crate::retirement::{self, Removal};

const SET_DESIRED_CAPACITY: &str = "SetDesiredCapacity";
const UPDATE_AUTO_SCALING_GROUP: &str = "UpdateAutoScalingGroup";
const SET_INSTANCE_PROTECTION: &str = "SetInstanceProtection";
const TERMINATE_INSTANCE: &str = "TerminateInstanceInAutoScalingGroup";
const DESCRIBE_INSTANCES: &str = "DescribeInstances";
const DESCRIBE_SCALING_ACTIVITIES: &str = "DescribeScalingActivities";

/// EC2 tag that auto scaling sets to the name of the group an instance belongs to.
const GROUP_TAG_FILTER: &str = "tag:aws:autoscaling:groupName";
/// Activity filter that selects activities that started at or after a time.
const START_TIME_FILTER: &str = "StartTimeLowerBound";
/// The Auto Scaling API permits at most 100 activities per page.
const ACTIVITY_PAGE_LIMIT: usize = 100;

/// A complete batch, shared without copying its AWS group payload between supply calls.
struct Observation {
    output: Arc<DescribeAutoScalingGroupsOutput>,
    observed: Tick,
    revision: u64,
}

/// The auto scaling groups and EC2 instances behind the fleets of one AWS account and region.
///
/// Each fleet is one group named `Fleet::name`, plus the on-demand twin for an opted-in fleet.
pub(crate) struct Fleets {
    autoscaling: aws_sdk_autoscaling::Client,
    ec2: aws_sdk_ec2::Client,
    clock: Arc<dyn Clock>,
    /// Applied to every desired-capacity write: raises, spot withdrawals and release lowerings.
    cooldown: CooldownPolicy,
    events: Events,
    observation_interval: Duration,
    observation: Mutex<Option<Observation>>,
    mutation_deadline: NonZeroDuration,
    mutation_grace: NonZeroDuration,
    admission: Admission,
    metrics: MutationMetrics,
    pending_capacity: Mutex<HashMap<String, (Tick, &'static str)>>,
    pending_removals: Mutex<HashMap<InstanceId, (Tick, &'static str)>>,
}

impl Fleets {
    pub(crate) fn confirms_worker_absent(&self, incarnation: &FleetIncarnation) -> bool {
        self.admission.confirms_absent(
            incarnation,
            self.clock.monotonic(),
            self.admission_freshness(),
        )
    }

    fn admission_freshness(&self) -> Duration {
        self.mutation_deadline
            .get()
            .saturating_add(self.observation_interval.saturating_mul(2))
    }

    pub(crate) fn admit(
        &self,
        fleet: &gang_types::FleetName,
        instance: &InstanceId,
        identity: Option<&gang_types::Ec2InstanceArn>,
    ) -> Result<FleetIncarnation, AwsError> {
        self.admission.admit(
            fleet,
            instance,
            identity,
            self.ec2.config().region().map(AsRef::as_ref),
            self.clock.monotonic(),
            self.admission_freshness(),
        )
    }

    pub(crate) async fn restore_protection(
        &self,
        fence: &Fence,
        fleet: Fleet<'_, AwsFleetOptions>,
    ) -> Result<(), AwsError> {
        const BATCH_LIMIT: usize = 50;
        let names = GroupNames::of(fleet);
        let output = self.observe_groups(&names).await?;
        let groups = FleetGroups::read(&output, &names)?;
        if let Err(error) = groups.require_mutation_safety() {
            self.metrics.paused("group_configuration");
            return Err(error);
        }
        for group in groups.groups() {
            let unprotected: Vec<_> = group
                .members
                .iter()
                .filter(|member| {
                    member.lifecycle == InstanceLifecycle::InService && !member.protected
                })
                .map(|member| member.id.as_str().to_owned())
                .collect();
            for instances in unprotected.chunks(BATCH_LIMIT) {
                *self.observation.lock().await = None;
                let request = self
                    .autoscaling
                    .set_instance_protection()
                    .auto_scaling_group_name(&group.name)
                    .set_instance_ids(Some(instances.to_vec()))
                    .protected_from_scale_in(true)
                    .customize()
                    .config_override(
                        aws_sdk_autoscaling::config::Builder::new()
                            .retry_config(RetryConfig::disabled()),
                    )
                    .send();
                mutation::send(
                    self.clock.as_ref(),
                    self.mutation_deadline,
                    WriteScope::Prepared(fence),
                    &self.metrics,
                    SET_INSTANCE_PROTECTION,
                    request,
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Creates the fleet adapter from the shared SDK config; `clock` stamps instances EC2 does
    /// not know about, and `cooldown` decides whether every desired-capacity write (raises, spot
    /// withdrawals and release lowerings alike) honors the group's cooldown.
    pub(crate) fn new(
        sdk: &SdkConfig,
        clock: Arc<dyn Clock>,
        cooldown: CooldownPolicy,
        events: Events,
        autoscaling: aws_sdk_autoscaling::Client,
    ) -> Self {
        Self {
            autoscaling,
            ec2: aws_sdk_ec2::Client::new(sdk),
            clock,
            cooldown,
            events,
            observation_interval: DEFAULT_SUPPLY_POLL_INTERVAL.get(),
            observation: Mutex::new(None),
            mutation_deadline: DEFAULT_MUTATION_DEADLINE,
            mutation_grace: DEFAULT_MUTATION_GRACE,
            admission: Admission::default(),
            metrics: MutationMetrics::new(),
            pending_capacity: Mutex::new(HashMap::new()),
            pending_removals: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn with_observation_interval(mut self, interval: Duration) -> Self {
        self.observation_interval = interval;
        self
    }

    pub(crate) fn with_mutation_timing(
        mut self,
        deadline: NonZeroDuration,
        grace: NonZeroDuration,
    ) -> Self {
        self.mutation_deadline = deadline;
        self.mutation_grace = grace;
        self
    }

    pub(crate) fn events(&self) -> &Events {
        &self.events
    }

    pub(crate) async fn verify_retirement(
        &self,
        fence: &Fence,
        fleet: Fleet<'_, AwsFleetOptions>,
        approval: &WorkerRetirementApproval,
    ) -> Result<FleetIncarnation, AwsError> {
        let instance = approval.instance.instance();
        let names = GroupNames::of(fleet);
        let output = self.describe_groups(names.iter()).await?;
        let groups = FleetGroups::read(&output, &names)?;
        groups.require_mutation_safety()?;
        let current_member = groups.groups().any(|group| {
            group.member(instance).is_some_and(|member| {
                member.lifecycle == InstanceLifecycle::InService && member.protected
            })
        });
        if !current_member
            || !self
                .ec2
                .config()
                .region()
                .is_some_and(|region| region.as_ref() == approval.instance.region())
        {
            return Err(retirement::identity_mismatch());
        }
        let observed = self
            .ec2
            .describe_instances()
            .instance_ids(instance.as_str())
            .send()
            .await
            .map_err(|error| call_error(DESCRIBE_INSTANCES, error))?;
        let Some(member) = observed
            .reservations()
            .iter()
            .filter(|reservation| reservation.owner_id() == Some(approval.instance.account()))
            .flat_map(aws_sdk_ec2::types::Reservation::instances)
            .find(|member| member.instance_id() == Some(instance.as_str()))
        else {
            return Err(retirement::identity_mismatch());
        };
        if retirement::incarnation(member) != Some(approval.incarnation) {
            return Err(retirement::identity_mismatch());
        }
        if fence.active_epoch() != Some(approval.epoch) {
            return Err(gang_spi::LeaseLapsed.into());
        }
        Ok(FleetIncarnation {
            fleet: fleet.name.clone(),
            instance: instance.clone(),
            launched_at: approval.incarnation,
        })
    }

    pub(crate) async fn reconcile_removal(
        &self,
        fence: &Fence,
        fleet: Fleet<'_, AwsFleetOptions>,
        worker: &FleetIncarnation,
        intent: RemovalIntent,
    ) -> Result<RemovalProgress, AwsError> {
        if fleet.name != &worker.fleet {
            return Err(retirement::identity_mismatch());
        }
        let mut pending = self.pending_removals.lock().await;
        if pending
            .get(&worker.instance)
            .is_some_and(|(until, _)| self.clock.monotonic() < *until)
        {
            return Ok(RemovalProgress::Pending);
        }
        let names = GroupNames::of(fleet);
        let output = self.describe_groups(names.iter()).await?;
        FleetGroups::read(&output, &names)?.require_mutation_safety()?;
        let removal = Removal {
            autoscaling: &self.autoscaling,
            ec2: &self.ec2,
            clock: self.clock.as_ref(),
            deadline: self.mutation_deadline,
            metrics: &self.metrics,
        };
        let result = removal
            .reconcile(fence, worker, intent, |group| {
                names.iter().any(|owned| owned == group)
            })
            .await;
        if (result.is_ok() || matches!(&result, Err(AwsError::UnknownMutation { .. })))
            && let Some((_, operation)) = pending.remove(&worker.instance)
        {
            self.metrics.reconciled(operation);
        }
        if let Err(AwsError::UnknownMutation { operation, .. }) = &result {
            pending.insert(
                worker.instance.clone(),
                (
                    self.clock.monotonic() + self.mutation_grace.get(),
                    *operation,
                ),
            );
            return Ok(RemovalProgress::Pending);
        }
        result
    }

    pub(crate) async fn recovery_members(
        &self,
        fleet: Fleet<'_, AwsFleetOptions>,
        into: &mut Vec<RecoveryMember>,
    ) -> Result<(), AwsError> {
        into.clear();
        let names = GroupNames::of(fleet);
        let groups = self.observe_groups(&names).await?;
        let mut members = HashMap::new();
        for group in groups.auto_scaling_groups().iter().filter(|group| {
            group
                .auto_scaling_group_name()
                .is_some_and(|name| names.iter().any(|owned| owned == name))
        }) {
            for member in group.instances() {
                if let Some(id) = member.instance_id()
                    && member
                        .lifecycle_state()
                        .is_some_and(|state| state.as_str() == "InService")
                {
                    members.insert(id, member.health_status());
                }
            }
        }
        if members.is_empty() {
            return Ok(());
        }
        self.visit_group_instances(names.iter(), |current, _| {
            let (Some(id), Some(launched_at), Some(state)) = (
                current.instance_id(),
                retirement::incarnation(current),
                current.state().and_then(|state| state.name()),
            ) else {
                return Ok(());
            };
            let Some(health) = members.get(id) else {
                return Ok(());
            };
            let physical_health = if matches!(
                state,
                InstanceStateName::Stopping
                    | InstanceStateName::Stopped
                    | InstanceStateName::ShuttingDown
                    | InstanceStateName::Terminated
            ) || health
                .is_some_and(|health| health.eq_ignore_ascii_case("unhealthy"))
            {
                RecoveryHealth::Dead
            } else if state == &InstanceStateName::Running
                && health.is_some_and(|health| health.eq_ignore_ascii_case("healthy"))
            {
                RecoveryHealth::Healthy
            } else {
                return Ok(());
            };
            let id = InstanceId::try_new(id.to_owned())
                .map_err(|_| AwsError::malformed(DESCRIBE_INSTANCES, "instance id"))?;
            into.push(RecoveryMember {
                incarnation: FleetIncarnation {
                    fleet: fleet.name.clone(),
                    instance: id,
                    launched_at,
                },
                health: physical_health,
            });
            Ok(())
        })
        .await
    }

    /// Purely reads the fleet's desired capacity and instances. An opted-in fleet merges its
    /// Spot group and twin, Spot first, and reports a down Spot group's unmet request as abandoned.
    pub(crate) async fn supply(
        &self,
        fleet: Fleet<'_, AwsFleetOptions>,
        into: &mut FleetSupply,
    ) -> Result<(), AwsError> {
        let names = GroupNames::of(fleet);
        let output = self.observe_groups(&names).await?;
        let groups = FleetGroups::read(&output, &names)?;
        let launched = self.observe_admission(fleet.name, &names, &groups).await?;
        let (desired, spot_down, abandoned) = match &groups {
            FleetGroups::Plain(group) => (group.reported(), false, 0),
            FleetGroups::Fallback { spot, twin, policy } => {
                let gap = Counts::from(spot).gap();
                let down = gap > 0 && self.spot_down(spot, *policy).await?.is_some();
                (
                    fallback::reported(Counts::from(spot), Counts::from(twin), down),
                    down,
                    if down { gap } else { 0 },
                )
            }
        };
        let mut launch_failure = None;
        if !groups.groups().any(Group::launching) {
            for (index, group) in groups.groups().enumerate() {
                if (index == 0 && spot_down) || group.desired <= group.live() {
                    continue;
                }
                if let Some(failure) = self.latest_launch_failure(group).await? {
                    launch_failure.get_or_insert(failure);
                } else {
                    launch_failure = None;
                    break;
                }
            }
        }
        let member_count: usize = groups.groups().map(|group| group.members.len()).sum();
        let now = self.clock.wall();
        into.desired = desired;
        into.requested = Some(
            groups
                .groups()
                .fold(0_u32, |sum, group| sum.saturating_add(group.desired))
                .saturating_sub(abandoned),
        );
        if let Err(error) = self
            .events
            .supply(fleet.name.as_str(), names.iter(), &mut into.events)
            .await
        {
            tracing::warn!(
                fleet = fleet.name.as_str(),
                %error,
                "AWS infrastructure activity history unavailable; continuing fleet supply"
            );
        }
        into.abandoned = abandoned;
        into.launch_failure = launch_failure;
        into.warm = groups
            .groups()
            .fold(0_u32, |warm, group| warm.saturating_add(group.warm));
        into.instances.clear();
        into.exits.clear();
        into.instances.reserve(member_count);
        match &groups {
            FleetGroups::Plain(group) => into.instances.extend(
                group
                    .members
                    .iter()
                    .map(|member| fleet_instance(member, false, &launched, now)),
            ),
            FleetGroups::Fallback { spot, twin, policy } => {
                into.instances.extend(
                    spot.members
                        .iter()
                        .map(|member| fleet_instance(member, false, &launched, now)),
                );
                into.instances.extend(twin.members.iter().map(|member| {
                    fleet_instance(member, policy.drain_on_demand_first, &launched, now)
                }));
            }
        }
        Ok(())
    }

    /// Sets the fleet request, withdrawing unmet capacity without removing live instances.
    /// An opted-in fleet lowers the on-demand twin before healthy Spot.
    pub(crate) async fn set_desired_capacity<'scope>(
        &self,
        scope: impl Into<WriteScope<'scope>> + Send,
        fleet: Fleet<'_, AwsFleetOptions>,
        desired: u32,
    ) -> Result<(), AwsError> {
        let scope = scope.into();
        // Serialize fresh mutation reads and writes with observation fills.
        let mut observation = self.observation.lock().await;
        *observation = None;
        let names = GroupNames::of(fleet);
        if self
            .capacity_unsettled(names.primary, self.clock.monotonic())
            .await
        {
            return Err(AwsError::MutationUnsettled);
        }
        let output = self.describe_groups(names.iter()).await?;
        let groups = FleetGroups::read(&output, &names)?;
        groups.require_mutation_safety()?;
        self.record_capacity_observation(names.primary, self.clock.monotonic())
            .await;
        let result = self.apply_capacity(scope, fleet, groups, desired).await;
        if let Err(AwsError::UnknownMutation { operation, .. }) = &result {
            self.pending_capacity.lock().await.insert(
                names.primary.to_owned(),
                (
                    self.clock.monotonic() + self.mutation_grace.get(),
                    *operation,
                ),
            );
        }
        result
    }

    async fn capacity_unsettled(&self, fleet: &str, now: Tick) -> bool {
        self.pending_capacity
            .lock()
            .await
            .get(fleet)
            .is_some_and(|(until, _)| now < *until)
    }

    async fn record_capacity_observation(&self, fleet: &str, started: Tick) {
        let mut pending = self.pending_capacity.lock().await;
        if pending
            .get(fleet)
            .is_some_and(|(until, _)| *until <= started)
            && let Some((_, operation)) = pending.remove(fleet)
        {
            self.metrics.reconciled(operation);
        }
    }

    async fn apply_capacity(
        &self,
        scope: WriteScope<'_>,
        fleet: Fleet<'_, AwsFleetOptions>,
        groups: FleetGroups<'_>,
        desired: u32,
    ) -> Result<(), AwsError> {
        match groups {
            FleetGroups::Plain(group) => {
                if group.reported() < desired {
                    self.set_capacity(scope, &group, desired).await?;
                } else {
                    let target = desired.max(group.live());
                    if target < group.desired {
                        self.set_capacity(scope, &group, target).await?;
                    }
                }
                Ok(())
            }
            FleetGroups::Fallback { spot, twin, policy } => {
                let failed = self.spot_down(&spot, policy).await?;
                let down = failed.is_some();
                for write in
                    fallback::writes(Counts::from(&spot), Counts::from(&twin), down, desired)
                {
                    let group = match write.tier {
                        Tier::Spot => &spot,
                        Tier::OnDemand => &twin,
                    };
                    if down {
                        tracing::info!(
                            fleet = %fleet.name,
                            group = %group.name,
                            desired = write.desired,
                            status_message = failed.as_ref().map(|failed| failed.reason.as_str()),
                            "spot fallback: writing desired capacity"
                        );
                    }
                    self.set_capacity(scope, group, write.desired).await?;
                }
                Ok(())
            }
        }
    }

    /// Retires an instance. Scale-in may reuse the warm pool when its launch-template id and
    /// immutable version match the group's current template. Replacement and unknown or stale
    /// generations are terminated, decrementing desired capacity when it is nonzero.
    pub(crate) async fn terminate(
        &self,
        held: &Held,
        fleet: Fleet<'_, AwsFleetOptions>,
        instance: &InstanceId,
        mode: TerminationMode,
    ) -> Result<(), AwsError> {
        let mut observation = self.observation.lock().await;
        *observation = None;
        let names = GroupNames::of(fleet);
        let output = self.describe_groups(names.iter()).await?;
        let groups = FleetGroups::read(&output, &names)?;
        let Some((group, member)) = groups
            .groups()
            .find_map(|group| group.member(instance).map(|member| (group, member)))
        else {
            return Ok(());
        };
        if member.lifecycle == InstanceLifecycle::Terminating {
            return Ok(());
        }
        if mode == TerminationMode::ScaleIn
            && member.lifecycle == InstanceLifecycle::InService
            && group.reuse_on_scale_in
            && member.generation == gang_spi::InstanceGeneration::Current
        {
            return self.release(held, group, member, instance).await;
        }
        held.check()?;
        self.autoscaling
            .terminate_instance_in_auto_scaling_group()
            .instance_id(instance.as_str())
            .should_decrement_desired_capacity(group.desired != 0)
            .send()
            .await
            .map(|_| ())
            .map_err(|e| call_error(TERMINATE_INSTANCE, e).into())
    }

    /// Releases an in-service instance of a warm-pool group. The release target is computed
    /// first, so a refusal leaves the group untouched; then the instance's scale-in protection
    /// is lifted and the group's desired capacity lowered to the target.
    async fn release(
        &self,
        held: &Held,
        group: &Group<'_>,
        member: &Member,
        instance: &InstanceId,
    ) -> Result<(), AwsError> {
        let target = group.release_target(instance)?;
        if member.protected {
            self.set_protection(held, &group.name, instance, false)
                .await?;
        }
        if target < group.desired {
            self.set_capacity(held.into(), group, target).await?;
        }
        Ok(())
    }

    /// Raises the physical limit when necessary before writing desired capacity. The logical
    /// fleet bound is enforced by the reconciler, not by this retained ASG limit.
    async fn set_capacity(
        &self,
        scope: WriteScope<'_>,
        group: &Group<'_>,
        desired: u32,
    ) -> Result<(), AwsError> {
        let desired = group.capacity_target(desired);
        if desired == group.desired {
            return Ok(());
        }
        let wanted = i32::try_from(desired).map_err(|_| AwsError::Config {
            field: "desired",
            reason: "exceeds the largest capacity an auto scaling group accepts".to_owned(),
        })?;
        if desired > group.max_size {
            let maximum = desired.max(group.desired).max(group.live());
            let maximum = i32::try_from(maximum).map_err(|_| AwsError::Config {
                field: "desired",
                reason: "exceeds the largest capacity an auto scaling group accepts".to_owned(),
            })?;
            let request = self
                .autoscaling
                .update_auto_scaling_group()
                .auto_scaling_group_name(&group.name)
                .max_size(maximum)
                .customize()
                .config_override(
                    aws_sdk_autoscaling::config::Builder::new()
                        .retry_config(RetryConfig::disabled()),
                )
                .send();
            mutation::send(
                self.clock.as_ref(),
                self.mutation_deadline,
                scope,
                &self.metrics,
                UPDATE_AUTO_SCALING_GROUP,
                request,
            )
            .await?;
        }
        let request = self
            .autoscaling
            .set_desired_capacity()
            .auto_scaling_group_name(&group.name)
            .desired_capacity(wanted)
            .honor_cooldown(self.cooldown.honors())
            .customize()
            .config_override(
                aws_sdk_autoscaling::config::Builder::new().retry_config(RetryConfig::disabled()),
            )
            .send();
        mutation::send(
            self.clock.as_ref(),
            self.mutation_deadline,
            scope,
            &self.metrics,
            SET_DESIRED_CAPACITY,
            request,
        )
        .await
    }

    /// Sets one instance's scale-in protection within its group.
    async fn set_protection(
        &self,
        held: &Held,
        group: &str,
        instance: &InstanceId,
        protected: bool,
    ) -> Result<(), AwsError> {
        held.check()?;
        self.autoscaling
            .set_instance_protection()
            .auto_scaling_group_name(group)
            .instance_ids(instance.as_str())
            .protected_from_scale_in(protected)
            .send()
            .await
            .map(|_| ())
            .map_err(|e| call_error(SET_INSTANCE_PROTECTION, e).into())
    }

    /// Spot is down only when recent activity proves growth blocked and no instance is launching.
    async fn spot_down(
        &self,
        spot: &Group<'_>,
        policy: SpotFallback,
    ) -> Result<Option<LaunchFailure>, AwsError> {
        if spot.launching() {
            return Ok(None);
        }
        let since = self.clock.wall() - policy.retry_spot_after.get();
        self.launch_assessment(spot, since).await
    }

    /// Assesses bounded, newest-first launch activity since the applicable history boundary.
    async fn launch_assessment(
        &self,
        group: &Group<'_>,
        since: Timestamp,
    ) -> Result<Option<LaunchFailure>, AwsError> {
        let limit = usize::try_from(self.events.activity_limit()).unwrap_or(usize::MAX);
        let start = since.to_rfc3339();
        let mut activities = Vec::new();
        let mut token = None;
        while activities.len() < limit {
            let remaining = limit - activities.len();
            let page_size = i32::try_from(remaining.min(ACTIVITY_PAGE_LIMIT)).map_err(|_| {
                AwsError::malformed(DESCRIBE_SCALING_ACTIVITIES, "activity page size")
            })?;
            let mut output = self
                .autoscaling
                .describe_scaling_activities()
                .auto_scaling_group_name(&group.name)
                .filters(
                    ScalingFilter::builder()
                        .name(START_TIME_FILTER)
                        .values(&start)
                        .build(),
                )
                .max_records(page_size)
                .set_next_token(token)
                .send()
                .await
                .map_err(|e| call_error(DESCRIBE_SCALING_ACTIVITIES, e))?;
            let mut page = output.activities.take().unwrap_or_default();
            let empty = page.is_empty();
            let truncated = page.len() > remaining;
            page.truncate(remaining);
            if activities.is_empty() {
                activities = page;
            } else {
                activities.append(&mut page);
            }
            token = output.next_token.take().filter(|token| !token.is_empty());
            let history_complete = !truncated && token.is_none();
            match assess(
                &activities,
                group.launch_candidates.as_ref(),
                history_complete,
            ) {
                Assessment::Blocked(reason) => {
                    return Ok(Some(LaunchFailure {
                        reason: reason.to_owned(),
                    }));
                }
                Assessment::NotBlocked => return Ok(None),
                Assessment::Incomplete if truncated || empty || token.is_none() => return Ok(None),
                Assessment::Incomplete => {}
            }
        }
        // More history exists beyond the configured bound, so exhaustion is not proven.
        Ok(None)
    }

    async fn latest_launch_failure(
        &self,
        group: &Group<'_>,
    ) -> Result<Option<LaunchFailure>, AwsError> {
        if group.launching() {
            return Ok(None);
        }
        self.launch_assessment(group, self.clock.wall() - self.events.activity_window())
            .await
    }

    /// Coalesces supply reads into one complete snapshot of all managed groups.
    async fn observe_groups(
        &self,
        requested: &GroupNames<'_>,
    ) -> Result<Arc<DescribeAutoScalingGroupsOutput>, AwsError> {
        let mut cached = self.observation.lock().await;
        let managed = self.events.managed();
        let revision = managed.revision();
        let now = self.clock.monotonic();
        let awaiting_observation = self
            .pending_capacity
            .lock()
            .await
            .get(requested.primary)
            .is_some_and(|(until, _)| *until <= now);
        if let Some(observation) = cached.as_ref()
            && !awaiting_observation
            && observation.revision == revision
            && now.saturating_duration_since(observation.observed) < self.observation_interval
            && requested.iter().all(|name| {
                observation
                    .output
                    .auto_scaling_groups()
                    .iter()
                    .any(|group| group.auto_scaling_group_name() == Some(name))
            })
        {
            return Ok(Arc::clone(&observation.output));
        }
        let mut names = managed.group_names();
        for name in requested.iter() {
            if !names.iter().any(|candidate| candidate == name) {
                names.push(name.to_owned());
            }
        }
        let output = Arc::new(
            self.describe_groups(names.iter().map(String::as_str))
                .await?,
        );
        if awaiting_observation && FleetGroups::read(&output, requested).is_ok() {
            self.record_capacity_observation(requested.primary, now)
                .await;
        }
        self.events.observe_groups(&output).await;
        *cached = Some(Observation {
            output: Arc::clone(&output),
            observed: self.clock.monotonic(),
            revision,
        });
        Ok(output)
    }

    /// Reads every page of the named groups in API-sized batches.
    async fn describe_groups<'n>(
        &self,
        names: impl Iterator<Item = &'n str>,
    ) -> Result<DescribeAutoScalingGroupsOutput, AwsError> {
        let names: Vec<_> = names.collect();
        let mut groups = Vec::new();
        for chunk in names.chunks(50) {
            let mut request = self.autoscaling.describe_auto_scaling_groups();
            for name in chunk {
                request = request.auto_scaling_group_names(*name);
            }
            let mut pages = request.into_paginator().send();
            while let Some(page) = pages.next().await {
                let page = page.map_err(|e| call_error(DESCRIBE_GROUPS, e))?;
                groups.extend(page.auto_scaling_groups.unwrap_or_default());
            }
        }
        Ok(DescribeAutoScalingGroupsOutput::builder()
            .set_auto_scaling_groups(Some(groups))
            .build())
    }

    async fn observe_admission(
        &self,
        fleet: &gang_types::FleetName,
        names: &GroupNames<'_>,
        groups: &FleetGroups<'_>,
    ) -> Result<HashMap<String, Timestamp>, AwsError> {
        let mut members: HashMap<_, _> = groups
            .groups()
            .flat_map(|group| &group.members)
            .map(|member| {
                (
                    member.id.clone(),
                    admission::Member {
                        launch: None,
                        account: None,
                        ready: member.healthy && member.lifecycle == InstanceLifecycle::InService,
                        protected: member.protected,
                    },
                )
            })
            .collect();
        let mut launches = HashMap::new();
        if !members.is_empty() {
            self.visit_group_instances(names.iter(), |instance, owner| {
                if let (Some(id), Some(launched)) = (instance.instance_id(), instance.launch_time())
                {
                    let millis = launched
                        .to_millis()
                        .map_err(|_| AwsError::malformed(DESCRIBE_INSTANCES, "launch time"))?;
                    launches.insert(id.to_owned(), timestamp_of(millis));
                    if let Ok(id) = InstanceId::try_new(id)
                        && let Some(member) = members.get_mut(&id)
                    {
                        member.launch = retirement::incarnation(instance);
                        member.account = owner.map(Arc::from);
                        member.ready &= instance.state().and_then(|state| state.name())
                            == Some(&InstanceStateName::Running);
                    }
                }
                Ok(())
            })
            .await?;
        }
        self.admission.observe(
            fleet,
            admission::Census {
                observed: self.clock.monotonic(),
                members,
            },
        );
        Ok(launches)
    }

    async fn visit_group_instances<'n>(
        &self,
        groups: impl Iterator<Item = &'n str>,
        mut visit: impl FnMut(&Instance, Option<&str>) -> Result<(), AwsError>,
    ) -> Result<(), AwsError> {
        let filter = groups
            .fold(
                Filter::builder().name(GROUP_TAG_FILTER),
                FilterBuilder::values,
            )
            .build();
        let mut pages = self
            .ec2
            .describe_instances()
            .filters(filter)
            .into_paginator()
            .send();
        while let Some(page) = pages.next().await {
            let page = page.map_err(|e| call_error(DESCRIBE_INSTANCES, e))?;
            for reservation in page.reservations() {
                for instance in reservation.instances() {
                    visit(instance, reservation.owner_id())?;
                }
            }
        }
        Ok(())
    }
}

/// The groups a fleet's operations read, built once per call: its own group, and its on-demand
/// twin with the spot fallback policy when the fleet opts in.
struct GroupNames<'a> {
    primary: &'a str,
    twin: Option<(String, SpotFallback)>,
}

impl<'a> GroupNames<'a> {
    /// The names of the groups behind `fleet`.
    fn of(fleet: Fleet<'a, AwsFleetOptions>) -> Self {
        Self {
            primary: fleet.name.as_str(),
            twin: fleet
                .options
                .fallback
                .map(|policy| (format!("{}{ON_DEMAND_SUFFIX}", fleet.name.as_str()), policy)),
        }
    }

    /// The names to read: the primary group, then the twin.
    fn iter(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.primary).chain(self.twin.as_ref().map(|(name, _)| name.as_str()))
    }
}

/// Fleet operational state with candidate metadata borrowed from one immutable AWS response.
enum FleetGroups<'snapshot> {
    /// A fleet that is its one group.
    Plain(Group<'snapshot>),
    /// A spot fleet with its on-demand twin.
    Fallback {
        spot: Group<'snapshot>,
        twin: Group<'snapshot>,
        policy: SpotFallback,
    },
}

impl<'snapshot> FleetGroups<'snapshot> {
    /// Reads a fleet's groups from `output`.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Group::read`].
    fn read(
        output: &'snapshot DescribeAutoScalingGroupsOutput,
        names: &GroupNames<'_>,
    ) -> Result<Self, AwsError> {
        let spot = Group::read(output, names.primary)?;
        let Some((twin_name, policy)) = &names.twin else {
            return Ok(Self::Plain(spot));
        };
        let twin = Group::read(output, twin_name)?;
        Ok(Self::Fallback {
            spot,
            twin,
            policy: *policy,
        })
    }

    fn require_mutation_safety(&self) -> Result<(), AwsError> {
        for group in self.groups() {
            group.require_mutation_safety()?;
        }
        Ok(())
    }

    /// The spot group, or the fleet's one group.
    fn spot(&self) -> &Group<'snapshot> {
        match self {
            Self::Plain(group) => group,
            Self::Fallback { spot, .. } => spot,
        }
    }

    /// The fleet's groups: spot first, then the on-demand twin.
    fn groups(&self) -> impl Iterator<Item = &Group<'snapshot>> {
        let twin = match self {
            Self::Plain(_) => None,
            Self::Fallback { twin, .. } => Some(twin),
        };
        std::iter::once(self.spot()).chain(twin)
    }
}

/// Maps one group member to the provisioner's view of the instance; an instance EC2 does not
/// know about is stamped with `now`.
fn fleet_instance(
    member: &Member,
    release_first: bool,
    launched: &HashMap<String, Timestamp>,
    now: Timestamp,
) -> FleetInstance {
    FleetInstance {
        generation: member.generation,
        id: member.id.clone(),
        lifecycle: member.lifecycle,
        launched_at: launched.get(member.id.as_str()).copied().unwrap_or(now),
        release_first,
    }
}

/// Converts an EC2 launch time in Unix milliseconds; a time before the epoch is the epoch.
fn timestamp_of(millis: i64) -> Timestamp {
    Timestamp::from_unix_millis(u64::try_from(millis).unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Capacity, CooldownPolicy, RetrySpotAfter};
    use crate::fake_aws::{FakeActivity, FakeFailure, FakeGroup, FakeTemplateKind};
    use crate::fleet_harness::{FLEET, Harness, NOW_MILLIS, fleet, fleet_with, rfc3339_ago};
    use std::error::Error;
    use std::future::{Future, poll_fn};
    use std::task::Poll;
    use std::time::Duration;

    type TestResult = Result<(), Box<dyn Error>>;

    /// `2026-01-01T00:00:00Z` in Unix milliseconds.
    const LAUNCHED_MILLIS: u64 = 1_767_225_600_000;
    const LAUNCHED_RFC3339: &str = "2026-01-01T00:00:00.000Z";

    #[tokio::test]
    async fn supply_batches_concurrent_fleets_and_expires_at_interval() -> TestResult {
        let harness = Harness::start().await?;
        let first = fleet(FLEET)?;
        let second = fleet("second")?;
        harness.add_group(FLEET, 0, &[]);
        harness.add_group("second", 0, &[]);
        harness.fleets.events().managed().add(first.view());
        harness.fleets.events().managed().add(second.view());
        let mut control = FleetSupply::default();
        let mut observer = FleetSupply::default();
        let (a, b) = tokio::join!(
            harness.fleets.supply(first.view(), &mut control),
            harness.fleets.supply(second.view(), &mut observer),
        );
        a?;
        b?;
        assert_eq!(harness.requests(DESCRIBE_GROUPS), 1);
        harness.clock.advance(Duration::from_millis(999));
        harness.fleets.supply(first.view(), &mut control).await?;
        assert_eq!(harness.requests(DESCRIBE_GROUPS), 1);
        harness.clock.advance(Duration::from_millis(1));
        harness.fleets.supply(second.view(), &mut observer).await?;
        assert_eq!(harness.requests(DESCRIBE_GROUPS), 2);
        Ok(())
    }

    #[tokio::test]
    async fn slow_batch_is_fresh_when_completed() -> TestResult {
        let harness = Harness::start().await?;
        let first = fleet(FLEET)?;
        let second = fleet("second")?;
        harness.add_group(FLEET, 0, &[]);
        harness.add_group("second", 0, &[]);
        harness.fleets.events().managed().add(first.view());
        harness.fleets.events().managed().add(second.view());

        let mut supply = FleetSupply::default();
        {
            let fetch = harness.fleets.supply(first.view(), &mut supply);
            tokio::pin!(fetch);
            poll_fn(|cx| match fetch.as_mut().poll(cx) {
                Poll::Pending => Poll::Ready(()),
                Poll::Ready(_) => panic!("the fake AWS request must yield before completing"),
            })
            .await;
            harness.clock.advance(Duration::from_secs(1));
            fetch.await?;
        }

        harness.fleets.supply(second.view(), &mut supply).await?;
        assert_eq!(harness.requests(DESCRIBE_GROUPS), 1);
        Ok(())
    }

    #[tokio::test]
    async fn managed_revision_and_unregistered_names_refresh_snapshot() -> TestResult {
        let harness = Harness::start().await?;
        let first = fleet(FLEET)?;
        let second = fleet("second")?;
        let third = fleet("third")?;
        for name in [FLEET, "second", "third"] {
            harness.add_group(name, 0, &[]);
        }
        harness.fleets.events().managed().add(first.view());
        let mut supply = FleetSupply::default();
        harness.fleets.supply(first.view(), &mut supply).await?;
        harness.fleets.events().managed().add(second.view());
        harness.fleets.supply(first.view(), &mut supply).await?;
        assert_eq!(harness.requests(DESCRIBE_GROUPS), 2);
        harness.fleets.supply(second.view(), &mut supply).await?;
        assert_eq!(harness.requests(DESCRIBE_GROUPS), 2);
        harness.fleets.supply(third.view(), &mut supply).await?;
        assert_eq!(harness.requests(DESCRIBE_GROUPS), 3);
        Ok(())
    }

    #[tokio::test]
    async fn supply_batches_and_paginates_more_than_fifty_groups() -> TestResult {
        let harness = Harness::start().await?;
        harness.fake.state().group_page_size = Some(10);
        for index in 0..51 {
            let name = format!("fleet-{index:02}");
            harness.add_group(&name, 0, &[]);
            harness.fleets.events().managed().add(fleet(&name)?.view());
        }
        let mut supply = FleetSupply::default();
        harness
            .fleets
            .supply(fleet("fleet-50")?.view(), &mut supply)
            .await?;
        assert_eq!(harness.requests(DESCRIBE_GROUPS), 6);
        harness
            .fleets
            .supply(fleet("fleet-00")?.view(), &mut supply)
            .await?;
        assert_eq!(harness.requests(DESCRIBE_GROUPS), 6);
        let requests = harness.request_log();
        let group_requests: Vec<_> = requests
            .iter()
            .filter(|(operation, _)| operation == DESCRIBE_GROUPS)
            .collect();
        assert!(
            group_requests
                .iter()
                .any(|(_, params)| params.contains_key("NextToken"))
        );
        assert!(group_requests.iter().all(|(_, params)| {
            params
                .keys()
                .filter(|key| key.starts_with("AutoScalingGroupNames.member."))
                .count()
                <= 50
        }));
        Ok(())
    }

    #[tokio::test]
    async fn mutation_reads_fresh_and_invalidates_observation() -> TestResult {
        let harness = Harness::start().await?;
        let test_fleet = fleet(FLEET)?;
        harness.add_group(FLEET, 1, &[]);
        let mut supply = FleetSupply::default();
        harness
            .fleets
            .supply(test_fleet.view(), &mut supply)
            .await?;
        harness.fake.state().groups[0].desired = 3;
        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, test_fleet.view(), 2)
                .await
        })
        .await?;
        assert_eq!(harness.desired(FLEET), Some(2));
        harness
            .fleets
            .supply(test_fleet.view(), &mut supply)
            .await?;
        assert_eq!(supply.desired, 2);
        assert_eq!(harness.requests(DESCRIBE_GROUPS), 3);
        Ok(())
    }

    #[tokio::test]
    async fn terminate_reads_fresh_and_invalidates_observation() -> TestResult {
        let harness = Harness::start().await?;
        let test_fleet = fleet(FLEET)?;
        harness.add_group(FLEET, 1, &[]);
        let mut supply = FleetSupply::default();
        harness
            .fleets
            .supply(test_fleet.view(), &mut supply)
            .await?;
        harness.fake.state().groups[0] = FakeGroup::new(FLEET, 1, &[("i-new", "Pending")]);
        let instance = InstanceId::try_new("i-new")?;
        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .terminate(held, test_fleet.view(), &instance, TerminationMode::ScaleIn)
                .await
        })
        .await?;
        assert_eq!(harness.requests(TERMINATE_INSTANCE), 1);
        harness
            .fleets
            .supply(test_fleet.view(), &mut supply)
            .await?;
        assert_eq!(supply.desired, 0);
        assert_eq!(harness.requests(DESCRIBE_GROUPS), 3);
        Ok(())
    }

    #[tokio::test]
    async fn expired_observation_is_not_used_when_refresh_is_throttled() -> TestResult {
        let harness = Harness::start().await?;
        let test_fleet = fleet(FLEET)?;
        harness.add_group(FLEET, 1, &[]);
        let mut supply = FleetSupply::default();
        harness
            .fleets
            .supply(test_fleet.view(), &mut supply)
            .await?;
        harness.clock.advance(Duration::from_secs(1));
        harness.fail(
            DESCRIBE_GROUPS,
            FakeFailure {
                status: 400,
                code: "Throttling",
                message: "rate exceeded",
            },
        );
        let result = harness.fleets.supply(test_fleet.view(), &mut supply).await;
        assert!(matches!(
            result,
            Err(AwsError::Call(gang_aws_sdk::CallError::Transient { .. }))
        ));
        assert_eq!(harness.requests(SET_DESIRED_CAPACITY), 0);
        assert_eq!(harness.requests(TERMINATE_INSTANCE), 0);
        Ok(())
    }

    #[tokio::test]
    async fn failed_later_page_never_publishes_partial_snapshot() -> TestResult {
        let harness = Harness::start().await?;
        let first = fleet(FLEET)?;
        let second = fleet("second")?;
        harness.add_group(FLEET, 0, &[]);
        harness.add_group("second", 0, &[]);
        harness.fleets.events().managed().add(first.view());
        harness.fleets.events().managed().add(second.view());
        harness.fake.state().group_page_size = Some(1);
        let mut supply = FleetSupply::default();
        harness.fleets.supply(first.view(), &mut supply).await?;
        harness.clock.advance(Duration::from_secs(1));
        harness.fake.state().group_page_failure = Some((
            "1".to_owned(),
            FakeFailure {
                status: 400,
                code: "Throttling",
                message: "rate exceeded",
            },
        ));
        for _ in 0..2 {
            assert!(matches!(
                harness.fleets.supply(first.view(), &mut supply).await,
                Err(AwsError::Call(gang_aws_sdk::CallError::Transient { .. }))
            ));
        }
        assert_eq!(harness.requests(DESCRIBE_GROUPS), 6);
        harness.fake.state().group_page_failure = None;
        harness.fleets.supply(second.view(), &mut supply).await?;
        assert_eq!(harness.requests(DESCRIBE_GROUPS), 8);
        assert_eq!(harness.requests(SET_DESIRED_CAPACITY), 0);
        assert_eq!(harness.requests(TERMINATE_INSTANCE), 0);
        Ok(())
    }

    #[test]
    fn launch_times_before_the_epoch_clamp_to_the_epoch() {
        assert_eq!(timestamp_of(-1), Timestamp::UNIX_EPOCH);
        assert_eq!(
            timestamp_of(1_767_225_600_000),
            Timestamp::from_unix_millis(LAUNCHED_MILLIS)
        );
    }

    const LAUNCH: &str = "Launching a new EC2 instance";
    const QUOTA: &str = "MaxSpotInstanceCountExceeded: spot quota exhausted";
    const UNSUPPORTED: &str = "The instance type 'r8id.4xlarge' is not supported in your requested Availability Zone 'us-east-1b'. Launching EC2 instance failed. Status Reason: InvalidFleetConfiguration";
    const UNSUPPORTED_CURRENT: &str = "The instance type 'r8id.4xlarge' is not supported in your requested Availability Zone 'us-east-1a'. Launching EC2 instance failed. Status Reason: InvalidFleetConfiguration";
    const STOCKOUT: &str = "InsufficientInstanceCapacity: insufficient capacity";
    const UNFULFILLABLE: &str = "UnfulfillableCapacity: capacity unavailable";

    fn two_zone_group(name: &str, desired: i32, members: &[(&str, &str)]) -> FakeGroup {
        let mut group = candidates(name, desired, members, false);
        group.availability_zones = vec!["us-east-1a".to_owned(), "us-east-1b".to_owned()];
        group
    }

    fn candidates(name: &str, desired: i32, members: &[(&str, &str)], multiple: bool) -> FakeGroup {
        let mut group = FakeGroup::new(name, desired, members);
        group.template_kind = FakeTemplateKind::Mixed;
        group.instance_types = if multiple {
            vec!["r8id.4xlarge".to_owned(), "r7i.4xlarge".to_owned()]
        } else {
            vec!["r8id.4xlarge".to_owned()]
        };
        if multiple {
            group.availability_zones = vec!["us-east-1a".to_owned(), "us-east-1b".to_owned()];
        }
        group
    }

    fn activity(
        harness: &Harness,
        status: &str,
        age: u64,
        description: &str,
        message: Option<&str>,
    ) {
        let mut state = harness.fake.state();
        let index = state.activities.len();
        state.activities.push(FakeActivity {
            group: FLEET.to_owned(),
            status_code: status.to_owned(),
            start_time: rfc3339_ago(age),
            message: message.map(str::to_owned),
        });
        state.activity_details.insert(
            index,
            (
                format!("activity-{index}"),
                "capacity change".to_owned(),
                description.to_owned(),
            ),
        );
    }

    fn zoned_activity(harness: &Harness, age: u64, zone: &str, message: &str) {
        activity(harness, "Failed", age, LAUNCH, Some(message));
        let mut state = harness.fake.state();
        let index = state.activities.len() - 1;
        state.activity_zones.insert(index, zone.to_owned());
    }

    #[tokio::test]
    async fn complete_zone_stockout_blocks_growth_and_enables_fallback() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group_with(two_zone_group(FLEET, 2, &[]));
        zoned_activity(&harness, 60, "us-east-1a", STOCKOUT);
        zoned_activity(&harness, 30, "us-east-1b", UNFULFILLABLE);
        let mut supply = FleetSupply::default();
        harness
            .fleets
            .supply(fleet(FLEET)?.view(), &mut supply)
            .await?;
        assert_eq!(
            supply
                .launch_failure
                .as_ref()
                .map(|failure| failure.reason.as_str()),
            Some(UNFULFILLABLE)
        );

        let fallback = Harness::start().await?;
        let mut spot = two_zone_group(FLEET, 2, &[]);
        spot.new_instances_protected = true;
        fallback.add_group_with(spot);
        let mut twin = FakeGroup::new("gang-fleet-on-demand", 0, &[]);
        twin.new_instances_protected = true;
        fallback.add_group_with(twin);
        zoned_activity(&fallback, 60, "us-east-1a", STOCKOUT);
        zoned_activity(&fallback, 30, "us-east-1b", UNFULFILLABLE);
        let fleet = fleet_with(
            FLEET,
            AwsFleetOptions {
                capacity: Capacity::Spot,
                machine_class: None,
                fallback: Some(SpotFallback {
                    retry_spot_after: RetrySpotAfter::try_new(Duration::from_mins(5))?,
                    drain_on_demand_first: true,
                }),
            },
        )?;
        fallback.fleets.supply(fleet.view(), &mut supply).await?;
        assert_eq!(supply.abandoned, 2);
        gang_testkit::fence::with_held(async |held| {
            fallback
                .fleets
                .set_desired_capacity(held, fleet.view(), 2)
                .await
        })
        .await?;
        assert_eq!(fallback.desired("gang-fleet-on-demand"), Some(2));
        Ok(())
    }

    #[tokio::test]
    async fn partial_zone_or_invalid_pair_does_not_block_or_fallback() -> TestResult {
        for invalid in [false, true] {
            let harness = Harness::start().await?;
            let mut spot = two_zone_group(FLEET, 2, &[]);
            spot.new_instances_protected = true;
            harness.add_group_with(spot);
            let mut twin = FakeGroup::new("gang-fleet-on-demand", 0, &[]);
            twin.new_instances_protected = true;
            harness.add_group_with(twin);
            let reason = if invalid { UNSUPPORTED } else { STOCKOUT };
            zoned_activity(&harness, 30, "us-east-1b", reason);
            let fleet = fleet_with(
                FLEET,
                AwsFleetOptions {
                    capacity: Capacity::Spot,
                    machine_class: None,
                    fallback: Some(SpotFallback {
                        retry_spot_after: RetrySpotAfter::try_new(Duration::from_mins(5))?,
                        drain_on_demand_first: true,
                    }),
                },
            )?;
            let mut supply = FleetSupply::default();
            harness.fleets.supply(fleet.view(), &mut supply).await?;
            assert_eq!(supply.launch_failure, None);
            assert_eq!(supply.abandoned, 0);
            assert!(supply.events.iter().any(|event| matches!(
                &event.kind,
                gang_spi::InfrastructureEventKind::CapacityUnavailable { reason: observed }
                    if observed == reason
            )));
            gang_testkit::fence::with_held(async |held| {
                harness
                    .fleets
                    .set_desired_capacity(held, fleet.view(), 2)
                    .await
            })
            .await?;
            assert_eq!(harness.desired("gang-fleet-on-demand"), Some(0));
        }
        Ok(())
    }

    #[tokio::test]
    async fn ordinary_failure_and_fallback_use_their_own_windows() -> TestResult {
        let harness = Harness::start().await?;
        let mut spot = two_zone_group(FLEET, 2, &[]);
        spot.new_instances_protected = true;
        harness.add_group_with(spot);
        let mut twin = FakeGroup::new("gang-fleet-on-demand", 0, &[]);
        twin.new_instances_protected = true;
        harness.add_group_with(twin);
        zoned_activity(&harness, 370, "us-east-1a", STOCKOUT);
        zoned_activity(&harness, 360, "us-east-1b", UNFULFILLABLE);
        let fleet = fleet_with(
            FLEET,
            AwsFleetOptions {
                capacity: Capacity::Spot,
                machine_class: None,
                fallback: Some(SpotFallback {
                    retry_spot_after: RetrySpotAfter::try_new(Duration::from_mins(5))?,
                    drain_on_demand_first: true,
                }),
            },
        )?;
        let mut supply = FleetSupply::default();
        harness.fleets.supply(fleet.view(), &mut supply).await?;
        assert_eq!(supply.abandoned, 0);
        assert_eq!(
            supply
                .launch_failure
                .as_ref()
                .map(|failure| failure.reason.as_str()),
            Some(UNFULFILLABLE)
        );
        Ok(())
    }

    #[tokio::test]
    async fn unread_or_older_active_launch_prevents_failure_and_fallback() -> TestResult {
        for global in [false, true] {
            let harness = Harness::start().await?;
            let mut spot = two_zone_group(FLEET, 2, &[]);
            spot.new_instances_protected = true;
            harness.add_group_with(spot);
            let mut twin = FakeGroup::new("gang-fleet-on-demand", 0, &[]);
            twin.new_instances_protected = true;
            harness.add_group_with(twin);
            zoned_activity(
                &harness,
                1,
                "us-east-1a",
                if global { QUOTA } else { STOCKOUT },
            );
            zoned_activity(&harness, 2, "us-east-1b", UNFULFILLABLE);
            for age in 3..=100 {
                activity(
                    &harness,
                    "Failed",
                    age,
                    "Terminating EC2 instance: i-old",
                    None,
                );
            }
            activity(&harness, "InProgress", 120, LAUNCH, None);
            let fleet = fleet_with(
                FLEET,
                AwsFleetOptions {
                    capacity: Capacity::Spot,
                    machine_class: None,
                    fallback: Some(SpotFallback {
                        retry_spot_after: RetrySpotAfter::try_new(Duration::from_mins(5))?,
                        drain_on_demand_first: true,
                    }),
                },
            )?;
            let mut supply = FleetSupply::default();
            harness.fleets.supply(fleet.view(), &mut supply).await?;
            assert_eq!(supply.launch_failure, None);
            assert_eq!(supply.abandoned, 0);

            let sdk = harness.fake.sdk_config().await;
            let config: crate::config::AwsConfig = serde_json::from_value(serde_json::json!({
                "region": "us-east-1",
                "scratch_mount_point": "/mnt/scratch",
                "activity_limit": 101
            }))?;
            let autoscaling = aws_sdk_autoscaling::Client::new(&sdk);
            let events = Events::new(
                &sdk,
                &config,
                harness.clock.clone(),
                Arc::new(crate::events::Managed::default()),
                autoscaling.clone(),
            );
            let fleets = Fleets::new(
                &sdk,
                harness.clock.clone(),
                CooldownPolicy::Ignore,
                events,
                autoscaling,
            );
            fleets.supply(fleet.view(), &mut supply).await?;
            assert_eq!(supply.launch_failure, None);
            assert_eq!(supply.abandoned, 0);
            gang_testkit::fence::with_held(async |held| {
                fleets.set_desired_capacity(held, fleet.view(), 2).await
            })
            .await?;
            assert_eq!(harness.desired("gang-fleet-on-demand"), Some(0));
            assert!(harness.request_log().iter().any(|(operation, parameters)| {
                operation == "DescribeScalingActivities"
                    && parameters
                        .get("NextToken")
                        .is_some_and(|value| value == "100")
            }));
        }
        Ok(())
    }

    #[tokio::test]
    async fn assessment_paginates_within_the_configured_activity_limit() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group_with(two_zone_group(FLEET, 2, &[]));
        zoned_activity(&harness, 120, "us-east-1a", STOCKOUT);
        for age in 1..=100 {
            zoned_activity(&harness, age, "us-east-1b", UNFULFILLABLE);
        }
        let output = harness
            .fleets
            .describe_groups(std::iter::once(FLEET))
            .await?;
        let group = Group::read(&output, FLEET)?;
        let since = harness.clock.wall() - Duration::from_mins(5);
        assert!(
            harness
                .fleets
                .launch_assessment(&group, since)
                .await?
                .is_none()
        );

        let sdk = harness.fake.sdk_config().await;
        let config: crate::config::AwsConfig = serde_json::from_value(serde_json::json!({
            "region": "us-east-1",
            "scratch_mount_point": "/mnt/scratch",
            "activity_limit": 101
        }))?;
        let autoscaling = aws_sdk_autoscaling::Client::new(&sdk);
        let events = Events::new(
            &sdk,
            &config,
            harness.clock.clone(),
            Arc::new(crate::events::Managed::default()),
            autoscaling.clone(),
        );
        let fleets = Fleets::new(
            &sdk,
            harness.clock.clone(),
            CooldownPolicy::Ignore,
            events,
            autoscaling,
        );
        assert_eq!(
            fleets
                .launch_assessment(&group, since)
                .await?
                .map(|failure| failure.reason),
            Some(UNFULFILLABLE.to_owned())
        );
        let requests = harness.request_log();
        assert!(requests.iter().any(|(operation, parameters)| {
            operation == "DescribeScalingActivities"
                && parameters
                    .get("MaxRecords")
                    .is_some_and(|value| value == "1")
                && parameters
                    .get("NextToken")
                    .is_some_and(|value| value == "100")
        }));
        activity(&harness, "Successful", 0, LAUNCH, None);
        let before = harness.requests(DESCRIBE_SCALING_ACTIVITIES);
        assert!(fleets.launch_assessment(&group, since).await?.is_none());
        assert_eq!(harness.requests(DESCRIBE_SCALING_ACTIVITIES), before + 1);
        Ok(())
    }

    #[tokio::test]
    async fn assessment_stops_only_when_the_classifier_has_enough_evidence() -> TestResult {
        for scenario in ["progress", "unknown", "older-active", "bounded-coverage"] {
            let harness = Harness::start().await?;
            if scenario == "unknown" {
                harness.add_group_with(FakeGroup::new(FLEET, 2, &[]));
            } else {
                harness.add_group_with(two_zone_group(FLEET, 2, &[]));
            }
            zoned_activity(&harness, 1, "us-east-1a", STOCKOUT);
            if scenario == "progress" {
                activity(&harness, "Successful", 2, LAUNCH, None);
            } else if scenario == "bounded-coverage" {
                zoned_activity(&harness, 2, "us-east-1b", UNFULFILLABLE);
            } else {
                activity(
                    &harness,
                    "Failed",
                    2,
                    "Terminating EC2 instance: i-old",
                    None,
                );
            }
            for age in 3..=100 {
                activity(
                    &harness,
                    "Failed",
                    age,
                    "Terminating EC2 instance: i-old",
                    None,
                );
            }
            activity(
                &harness,
                if scenario == "older-active" {
                    "InProgress"
                } else {
                    "Failed"
                },
                120,
                if scenario == "older-active" {
                    LAUNCH
                } else {
                    "Terminating EC2 instance: i-old"
                },
                None,
            );

            let sdk = harness.fake.sdk_config().await;
            let config: crate::config::AwsConfig = serde_json::from_value(serde_json::json!({
                "region": "us-east-1",
                "scratch_mount_point": "/mnt/scratch",
                "activity_limit": if scenario == "bounded-coverage" { 100 } else { 101 }
            }))?;
            let autoscaling = aws_sdk_autoscaling::Client::new(&sdk);
            let events = Events::new(
                &sdk,
                &config,
                harness.clock.clone(),
                Arc::new(crate::events::Managed::default()),
                autoscaling.clone(),
            );
            let fleets = Fleets::new(
                &sdk,
                harness.clock.clone(),
                CooldownPolicy::Ignore,
                events,
                autoscaling,
            );
            let output = fleets.describe_groups(std::iter::once(FLEET)).await?;
            let group = Group::read(&output, FLEET)?;
            let since = harness.clock.wall() - Duration::from_mins(5);
            assert!(
                fleets.launch_assessment(&group, since).await?.is_none(),
                "{scenario}"
            );
            assert_eq!(
                harness.requests(DESCRIBE_SCALING_ACTIVITIES),
                if scenario == "older-active" { 2 } else { 1 },
                "{scenario}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn launch_failure_requires_proven_blocking_failure() -> TestResult {
        for (multiple, pending, description, message, expected) in [
            (false, false, LAUNCH, Some(UNSUPPORTED), None),
            (
                false,
                false,
                LAUNCH,
                Some(UNSUPPORTED_CURRENT),
                Some(UNSUPPORTED_CURRENT),
            ),
            (true, false, LAUNCH, Some(UNSUPPORTED), None),
            (true, false, LAUNCH, Some(QUOTA), Some(QUOTA)),
            (true, true, LAUNCH, Some(QUOTA), None),
            (
                false,
                false,
                "Terminating EC2 instance: i-old",
                Some(QUOTA),
                None,
            ),
            (false, false, LAUNCH, None, None),
            (false, false, LAUNCH, Some(""), None),
        ] {
            let harness = Harness::start().await?;
            let members = if pending {
                vec![("i-pending", "Pending")]
            } else {
                vec![]
            };
            harness.add_group_with(candidates(FLEET, 2, &members, multiple));
            activity(&harness, "Failed", 30, description, message);
            let mut supply = FleetSupply::default();
            harness
                .fleets
                .supply(fleet(FLEET)?.view(), &mut supply)
                .await?;
            assert_eq!(
                supply
                    .launch_failure
                    .as_ref()
                    .map(|failure| failure.reason.as_str()),
                expected
            );
            if message == Some(UNSUPPORTED) {
                assert!(supply.events.iter().any(|event| matches!(
                    &event.kind,
                    gang_spi::InfrastructureEventKind::CapacityUnavailable { reason }
                        if reason == UNSUPPORTED
                )));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn pending_in_one_group_prevents_other_group_failure() -> TestResult {
        let harness = Harness::start().await?;
        let mut spot = candidates(FLEET, 1, &[("i-pending", "Pending")], true);
        spot.new_instances_protected = true;
        harness.add_group_with(spot);
        let mut twin = candidates("gang-fleet-on-demand", 1, &[], true);
        twin.new_instances_protected = true;
        harness.add_group_with(twin);
        activity(&harness, "Failed", 30, LAUNCH, Some(QUOTA));
        harness.fake.state().activities[0].group = "gang-fleet-on-demand".to_owned();
        let fleet = fleet_with(
            FLEET,
            AwsFleetOptions {
                capacity: Capacity::Spot,
                machine_class: None,
                fallback: Some(SpotFallback {
                    retry_spot_after: RetrySpotAfter::try_new(Duration::from_mins(5))?,
                    drain_on_demand_first: true,
                }),
            },
        )?;
        let mut supply = FleetSupply::default();
        harness.fleets.supply(fleet.view(), &mut supply).await?;
        assert_eq!(supply.launch_failure, None);
        Ok(())
    }

    #[tokio::test]
    async fn pending_launch_or_failed_termination_does_not_trigger_fallback() -> TestResult {
        for (pending, description) in [(true, LAUNCH), (false, "Terminating EC2 instance: i-old")] {
            let harness = Harness::start().await?;
            let members = if pending {
                vec![("i-pending", "Pending")]
            } else {
                vec![]
            };
            let mut spot = candidates(FLEET, 2, &members, true);
            spot.new_instances_protected = true;
            harness.add_group_with(spot);
            let mut twin = FakeGroup::new("gang-fleet-on-demand", 0, &[]);
            twin.new_instances_protected = true;
            harness.add_group_with(twin);
            activity(&harness, "Failed", 30, description, Some(QUOTA));
            let fleet = fleet_with(
                FLEET,
                AwsFleetOptions {
                    capacity: Capacity::Spot,
                    machine_class: None,
                    fallback: Some(SpotFallback {
                        retry_spot_after: RetrySpotAfter::try_new(Duration::from_mins(5))?,
                        drain_on_demand_first: true,
                    }),
                },
            )?;
            let mut supply = FleetSupply::default();
            harness.fleets.supply(fleet.view(), &mut supply).await?;
            assert_eq!(supply.launch_failure, None);
            assert_eq!(supply.abandoned, 0);
            gang_testkit::fence::with_held(async |held| {
                harness
                    .fleets
                    .set_desired_capacity(held, fleet.view(), 2)
                    .await
            })
            .await?;
            assert_eq!(harness.desired("gang-fleet-on-demand"), Some(0));
        }
        Ok(())
    }

    #[tokio::test]
    async fn one_unavailable_candidate_keeps_fleet_growing_and_warns() -> TestResult {
        let harness = Harness::start().await?;
        let ids: Vec<String> = (0..17).map(|index| format!("i-{index:08x}")).collect();
        let members: Vec<(&str, &str)> = ids.iter().map(|id| (id.as_str(), "InService")).collect();
        let mut spot = candidates(FLEET, 18, &members, true);
        spot.new_instances_protected = true;
        harness.add_group_with(spot);
        let mut twin = FakeGroup::new("gang-fleet-on-demand", 0, &[]);
        twin.new_instances_protected = true;
        harness.add_group_with(twin);
        activity(&harness, "Failed", 30, LAUNCH, Some(UNSUPPORTED));
        let fleet = fleet_with(
            FLEET,
            AwsFleetOptions {
                capacity: Capacity::Spot,
                machine_class: None,
                fallback: Some(SpotFallback {
                    retry_spot_after: RetrySpotAfter::try_new(Duration::from_mins(5))?,
                    drain_on_demand_first: true,
                }),
            },
        )?;
        let mut supply = FleetSupply::default();
        harness.fleets.supply(fleet.view(), &mut supply).await?;
        assert_eq!(supply.desired, 18);
        assert_eq!(supply.requested, Some(18));
        assert_eq!(supply.abandoned, 0);
        assert_eq!(supply.launch_failure, None);
        assert!(supply.events.iter().any(|event| matches!(
            &event.kind,
            gang_spi::InfrastructureEventKind::CapacityUnavailable { reason } if reason == UNSUPPORTED
        )));
        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet.view(), 18)
                .await
        })
        .await?;
        assert_eq!(harness.desired(FLEET), Some(18));
        assert_eq!(harness.desired("gang-fleet-on-demand"), Some(0));
        Ok(())
    }

    #[tokio::test]
    async fn newest_progress_clears_failure_and_spot_fallback() -> TestResult {
        for newest in ["InProgress", "Successful"] {
            let harness = Harness::start().await?;
            let mut spot = two_zone_group(FLEET, 2, &[("i-live", "InService")]);
            spot.new_instances_protected = true;
            harness.add_group_with(spot);
            let mut twin = FakeGroup::new("gang-fleet-on-demand", 0, &[]);
            twin.new_instances_protected = true;
            harness.add_group_with(twin);
            zoned_activity(&harness, 90, "us-east-1a", STOCKOUT);
            zoned_activity(&harness, 60, "us-east-1b", UNFULFILLABLE);
            activity(&harness, newest, 30, LAUNCH, None);
            let fleet = fleet_with(
                FLEET,
                AwsFleetOptions {
                    capacity: Capacity::Spot,
                    machine_class: None,
                    fallback: Some(SpotFallback {
                        retry_spot_after: RetrySpotAfter::try_new(Duration::from_mins(5))?,
                        drain_on_demand_first: true,
                    }),
                },
            )?;
            let mut supply = FleetSupply::default();
            harness.fleets.supply(fleet.view(), &mut supply).await?;
            assert_eq!(supply.launch_failure, None);
            assert_eq!(supply.abandoned, 0);
            gang_testkit::fence::with_held(async |held| {
                harness
                    .fleets
                    .set_desired_capacity(held, fleet.view(), 2)
                    .await
            })
            .await?;
            assert_eq!(harness.desired("gang-fleet-on-demand"), Some(0));
            let requests = harness.request_log();
            let (_, parameters) = requests
                .iter()
                .find(|(operation, parameters)| {
                    operation == "DescribeScalingActivities"
                        && parameters
                            .get("MaxRecords")
                            .is_some_and(|value| value == "100")
                        && parameters.keys().any(|key| key.starts_with("Filters."))
                })
                .ok_or("missing fallback activity probe")?;
            assert!(
                !parameters
                    .values()
                    .any(|value| value == "Status" || value == "Failed")
            );
            assert!(
                parameters
                    .values()
                    .any(|value| value == "StartTimeLowerBound")
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn supply_skips_activity_probe_when_request_is_met() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, 1, &[("i-live", "InService")]);
        harness.add_activity(FLEET, "Failed", "2026-01-01T00:00:00Z");
        let mut supply = FleetSupply::default();
        harness
            .fleets
            .supply(fleet(FLEET)?.view(), &mut supply)
            .await?;
        assert_eq!(supply.launch_failure, None);
        // Only the event-history read remains; a met request needs no assessment.
        assert_eq!(harness.requests("DescribeScalingActivities"), 1);
        Ok(())
    }

    #[tokio::test]
    async fn an_expired_permission_writes_no_capacity() -> TestResult {
        let harness = Harness::start().await?;
        let mut group = FakeGroup::new(FLEET, 1, &[("i-1", "InService")]);
        group.max_size = 1;
        harness.add_group_with(group);
        let test_fleet = fleet(FLEET)?;
        let result = gang_testkit::fence::with_expired_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, test_fleet.view(), 5)
                .await
        })
        .await;

        assert!(matches!(
            result,
            Err(gang_spi::RunError::Failed(AwsError::LeaseLapsed(_))
                | gang_spi::RunError::Overran(_))
        ));
        assert_eq!(harness.requests("SetDesiredCapacity"), 0);
        assert_eq!(harness.requests(UPDATE_AUTO_SCALING_GROUP), 0);
        Ok(())
    }

    #[tokio::test]
    async fn set_desired_capacity_withdraws_only_unmet_requests() -> TestResult {
        for (current, requested, expected, writes) in [(4, 2, 2, 1), (4, 0, 2, 1), (2, 0, 2, 0)] {
            let harness = Harness::start().await?;
            harness.add_group(FLEET, current, &[("i-1", "InService"), ("i-2", "Pending")]);
            gang_testkit::fence::with_held(async |held| {
                harness
                    .fleets
                    .set_desired_capacity(
                        held,
                        fleet(FLEET).expect("test value is valid").view(),
                        requested,
                    )
                    .await
            })
            .await?;
            assert_eq!(harness.desired(FLEET), Some(expected));
            assert_eq!(harness.requests("SetDesiredCapacity"), writes);
        }
        Ok(())
    }

    #[tokio::test]
    async fn supply_maps_instances_with_desired_capacity_and_launch_times() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(
            FLEET,
            3,
            &[
                ("i-pending", "Pending"),
                ("i-service", "InService"),
                ("i-ending", "Terminating:Wait"),
            ],
        );
        harness.add_launch("i-pending", LAUNCHED_RFC3339);
        harness.add_launch("i-service", "2026-01-01T00:00:30Z");
        harness.add_launch("i-ending", LAUNCHED_RFC3339);

        let mut into = FleetSupply::default();
        harness
            .fleets
            .supply(fleet(FLEET)?.view(), &mut into)
            .await?;

        assert_eq!(
            into,
            FleetSupply {
                abandoned: 0,
                desired: 3,
                requested: Some(3),
                events: Vec::new(),
                instances: vec![
                    FleetInstance {
                        generation: gang_spi::InstanceGeneration::Current,
                        id: InstanceId::try_new("i-pending")?,
                        lifecycle: InstanceLifecycle::Pending,
                        launched_at: Timestamp::from_unix_millis(LAUNCHED_MILLIS),
                        release_first: false,
                    },
                    FleetInstance {
                        generation: gang_spi::InstanceGeneration::Current,
                        id: InstanceId::try_new("i-service")?,
                        lifecycle: InstanceLifecycle::InService,
                        launched_at: Timestamp::from_unix_millis(LAUNCHED_MILLIS + 30_000),
                        release_first: false,
                    },
                    FleetInstance {
                        generation: gang_spi::InstanceGeneration::Current,
                        id: InstanceId::try_new("i-ending")?,
                        lifecycle: InstanceLifecycle::Terminating,
                        launched_at: Timestamp::from_unix_millis(LAUNCHED_MILLIS),
                        release_first: false,
                    },
                ],
                warm: 0,
                exits: Vec::new(),
                launch_failure: None,
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn supply_stamps_instances_unknown_to_ec2_with_the_clock() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, 1, &[("i-unknown", "InService")]);

        let mut into = FleetSupply::default();
        harness
            .fleets
            .supply(fleet(FLEET)?.view(), &mut into)
            .await?;

        assert_eq!(
            into.instances,
            vec![FleetInstance {
                generation: gang_spi::InstanceGeneration::Current,
                id: InstanceId::try_new("i-unknown")?,
                lifecycle: InstanceLifecycle::InService,
                launched_at: Timestamp::from_unix_millis(NOW_MILLIS),
                release_first: false,
            }]
        );
        Ok(())
    }

    #[tokio::test]
    async fn supply_skips_ec2_for_a_group_without_instances() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, 2, &[]);

        let mut into = FleetSupply::default();
        harness
            .fleets
            .supply(fleet(FLEET)?.view(), &mut into)
            .await?;

        assert_eq!(into.desired, 2);
        assert!(into.instances.is_empty());
        assert_eq!(harness.requests("DescribeInstances"), 0);
        Ok(())
    }

    #[tokio::test]
    async fn supply_clamps_a_negative_desired_capacity_to_zero() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, -1, &[]);

        let mut into = FleetSupply::default();
        harness
            .fleets
            .supply(fleet(FLEET)?.view(), &mut into)
            .await?;

        assert_eq!(into.desired, 0);
        Ok(())
    }

    #[tokio::test]
    async fn supply_overwrites_a_prefilled_supply() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, 1, &[("i-new", "InService")]);
        let mut into = FleetSupply {
            abandoned: 0,
            desired: 99,
            requested: None,
            events: Vec::new(),
            instances: vec![FleetInstance {
                generation: gang_spi::InstanceGeneration::Unknown,
                id: InstanceId::try_new("i-stale")?,
                lifecycle: InstanceLifecycle::Terminating,
                launched_at: Timestamp::UNIX_EPOCH,
                release_first: false,
            }],
            warm: 0,
            exits: Vec::new(),
            launch_failure: Some(LaunchFailure {
                reason: "stale".to_owned(),
            }),
        };

        harness
            .fleets
            .supply(fleet(FLEET)?.view(), &mut into)
            .await?;

        assert_eq!(
            into,
            FleetSupply {
                abandoned: 0,
                warm: 0,
                exits: Vec::new(),
                launch_failure: None,
                desired: 1,
                requested: Some(1),
                events: Vec::new(),
                instances: vec![FleetInstance {
                    generation: gang_spi::InstanceGeneration::Current,
                    id: InstanceId::try_new("i-new")?,
                    lifecycle: InstanceLifecycle::InService,
                    launched_at: Timestamp::from_unix_millis(NOW_MILLIS),
                    release_first: false,
                }],
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn supply_of_a_missing_group_is_missing_group() -> TestResult {
        let harness = Harness::start().await?;
        let mut into = FleetSupply::default();

        let result = harness.fleets.supply(fleet(FLEET)?.view(), &mut into).await;

        assert!(matches!(result, Err(AwsError::MissingGroup(_))));
        Ok(())
    }

    #[tokio::test]
    async fn throttled_describe_is_transient() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, 1, &[]);
        harness.fail(
            "DescribeAutoScalingGroups",
            FakeFailure {
                status: 400,
                code: "Throttling",
                message: "rate exceeded",
            },
        );

        let mut into = FleetSupply::default();
        let result = harness.fleets.supply(fleet(FLEET)?.view(), &mut into).await;

        assert!(matches!(
            result,
            Err(AwsError::Call(gang_aws_sdk::CallError::Transient { .. }))
        ));
        Ok(())
    }

    fn honor_cooldown_sent(harness: &Harness) -> Option<String> {
        harness
            .fake
            .state()
            .requests
            .iter()
            .find(|request| request.operation == SET_DESIRED_CAPACITY)
            .and_then(|request| request.parameters.get("HonorCooldown").cloned())
    }

    #[tokio::test]
    async fn set_desired_capacity_sends_honor_cooldown_when_configured() -> TestResult {
        let harness = Harness::start_with(CooldownPolicy::Honor).await?;
        harness.add_group(FLEET, 2, &[]);

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet(FLEET).expect("test value is valid").view(), 5)
                .await
        })
        .await?;

        assert_eq!(honor_cooldown_sent(&harness).as_deref(), Some("true"));
        Ok(())
    }

    #[tokio::test]
    async fn set_desired_capacity_ignores_cooldown_when_configured() -> TestResult {
        let harness = Harness::start_with(CooldownPolicy::Ignore).await?;
        harness.add_group(FLEET, 2, &[]);

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet(FLEET).expect("test value is valid").view(), 5)
                .await
        })
        .await?;

        assert_eq!(honor_cooldown_sent(&harness).as_deref(), Some("false"));
        Ok(())
    }

    #[tokio::test]
    async fn set_desired_capacity_raises_the_group() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, 2, &[]);

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet(FLEET).expect("test value is valid").view(), 5)
                .await
        })
        .await?;

        assert_eq!(harness.desired(FLEET), Some(5));
        assert_eq!(harness.requests("SetDesiredCapacity"), 1);
        Ok(())
    }

    #[tokio::test]
    async fn rollout_grows_physical_maximum_for_each_larger_request() -> TestResult {
        let harness = Harness::start().await?;
        let mut group = FakeGroup::new(
            FLEET,
            2,
            &[("i-old-1", "InService"), ("i-old-2", "InService")],
        );
        group.min_size = 1;
        group.max_size = 2;
        group.stale_instances = vec!["i-old-1".to_owned(), "i-old-2".to_owned()];
        group.simulate = true;
        harness.add_group_with(group);
        let fleet = fleet(FLEET)?;

        for target in [4, 6, 6] {
            gang_testkit::fence::with_held(async |held| {
                harness
                    .fleets
                    .set_desired_capacity(held, fleet.view(), target)
                    .await
            })
            .await?;
        }
        let state = harness.fake.state();
        let group = &state.groups[0];
        assert_eq!((group.min_size, group.max_size, group.desired), (1, 6, 6));
        assert_eq!(group.instances.len(), 6);
        let writes: Vec<_> = state
            .requests
            .iter()
            .filter(|request| {
                matches!(
                    request.operation.as_str(),
                    UPDATE_AUTO_SCALING_GROUP | SET_DESIRED_CAPACITY
                )
            })
            .map(|request| (request.operation.as_str(), &request.parameters))
            .collect();
        assert_eq!(writes.len(), 4);
        assert_eq!(writes[0].0, UPDATE_AUTO_SCALING_GROUP);
        assert_eq!(writes[0].1.get("MaxSize").map(String::as_str), Some("4"));
        assert_eq!(writes[1].0, SET_DESIRED_CAPACITY);
        assert_eq!(writes[2].0, UPDATE_AUTO_SCALING_GROUP);
        assert_eq!(writes[2].1.get("MaxSize").map(String::as_str), Some("6"));
        assert_eq!(writes[3].0, SET_DESIRED_CAPACITY);
        Ok(())
    }

    #[tokio::test]
    async fn failed_maximum_growth_never_sends_desired_and_retry_is_safe() -> TestResult {
        let harness = Harness::start().await?;
        let mut group = FakeGroup::new(FLEET, 2, &[("i-old", "InService")]);
        group.max_size = 2;
        harness.add_group_with(group);
        harness.fail(
            UPDATE_AUTO_SCALING_GROUP,
            FakeFailure {
                status: 400,
                code: "ValidationError",
                message: "maximum update refused",
            },
        );
        let fleet = fleet(FLEET)?;
        let result = gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet.view(), 4)
                .await
        })
        .await;
        assert!(result.is_err());
        assert_eq!(harness.requests(SET_DESIRED_CAPACITY), 0);
        assert_eq!(harness.desired(FLEET), Some(2));
        harness.clear_failure(UPDATE_AUTO_SCALING_GROUP);
        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet.view(), 4)
                .await
        })
        .await?;
        assert_eq!(harness.desired(FLEET), Some(4));
        Ok(())
    }

    #[tokio::test]
    async fn existing_maximum_needs_no_update() -> TestResult {
        let harness = Harness::start().await?;
        let mut group = FakeGroup::new(FLEET, 2, &[]);
        group.max_size = 4;
        harness.add_group_with(group);
        let fleet = fleet(FLEET)?;
        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet.view(), 4)
                .await
        })
        .await?;
        assert_eq!(harness.requests(UPDATE_AUTO_SCALING_GROUP), 0);
        assert_eq!(harness.desired(FLEET), Some(4));
        Ok(())
    }

    #[tokio::test]
    async fn cooldown_failure_retains_grown_maximum_and_retry_only_sets_desired() -> TestResult {
        let harness = Harness::start_with(CooldownPolicy::Honor).await?;
        let mut group = FakeGroup::new(FLEET, 2, &[]);
        group.max_size = 2;
        group.in_cooldown = true;
        harness.add_group_with(group);
        let fleet = fleet(FLEET)?;
        let result = gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet.view(), 4)
                .await
        })
        .await;
        assert!(result.is_err());
        assert_eq!(harness.desired(FLEET), Some(2));
        assert_eq!(harness.requests(UPDATE_AUTO_SCALING_GROUP), 1);
        harness.fake.state().groups[0].in_cooldown = false;
        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet.view(), 4)
                .await
        })
        .await?;
        assert_eq!(harness.requests(UPDATE_AUTO_SCALING_GROUP), 1);
        assert_eq!(harness.desired(FLEET), Some(4));
        Ok(())
    }

    #[tokio::test]
    async fn set_desired_capacity_keeps_live_group_members() -> TestResult {
        let harness = Harness::start().await?;
        let members = [
            ("i-1", "InService"),
            ("i-2", "InService"),
            ("i-3", "InService"),
            ("i-4", "InService"),
            ("i-5", "InService"),
        ];
        harness.add_group(FLEET, 5, &members);

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet(FLEET).expect("test value is valid").view(), 2)
                .await
        })
        .await?;

        assert_eq!(harness.requests("SetDesiredCapacity"), 0);
        assert_eq!(harness.desired(FLEET), Some(5));
        let mut into = FleetSupply::default();
        harness
            .fleets
            .supply(fleet(FLEET)?.view(), &mut into)
            .await?;
        assert_eq!(into.desired, 5);
        Ok(())
    }

    #[tokio::test]
    async fn set_desired_capacity_keeps_live_fallback_members() -> TestResult {
        const TWIN: &str = "gang-fleet-on-demand";
        let harness = Harness::start().await?;
        let members = [
            ("i-1", "InService"),
            ("i-2", "InService"),
            ("i-3", "InService"),
            ("i-4", "InService"),
            ("i-5", "InService"),
        ];
        for group in [
            FakeGroup {
                new_instances_protected: true,
                ..FakeGroup::new(FLEET, 5, &members)
            },
            FakeGroup {
                new_instances_protected: true,
                ..FakeGroup::new(TWIN, 0, &[])
            },
        ] {
            harness.add_group_with(group);
        }
        let options = AwsFleetOptions {
            capacity: Capacity::Spot,
            machine_class: None,
            fallback: Some(SpotFallback {
                retry_spot_after: RetrySpotAfter::try_new(Duration::from_mins(5))?,
                drain_on_demand_first: true,
            }),
        };
        let fleet = fleet_with(FLEET, options)?;

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet.view(), 2)
                .await
        })
        .await?;

        assert_eq!(harness.requests("SetDesiredCapacity"), 0);
        assert_eq!(harness.desired(FLEET), Some(5));
        let mut into = FleetSupply::default();
        harness.fleets.supply(fleet.view(), &mut into).await?;
        assert_eq!(into.desired, 5);
        Ok(())
    }

    #[tokio::test]
    async fn set_desired_capacity_above_the_scale_limit_is_a_config_error() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, 1, &[]);

        let result = gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(
                    held,
                    fleet(FLEET).expect("test value is valid").view(),
                    u32::MAX,
                )
                .await
        })
        .await;

        assert!(matches!(
            result,
            Err(gang_spi::RunError::Failed(AwsError::Config {
                field: "desired",
                ..
            }))
        ));
        assert_eq!(harness.requests("SetDesiredCapacity"), 0);
        Ok(())
    }

    #[tokio::test]
    async fn set_desired_capacity_of_a_missing_group_is_missing_group() -> TestResult {
        let harness = Harness::start().await?;

        let result = gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet(FLEET).expect("test value is valid").view(), 1)
                .await
        })
        .await;

        assert!(matches!(
            result,
            Err(gang_spi::RunError::Failed(AwsError::MissingGroup(_)))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn denied_set_desired_capacity_is_refused() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, 1, &[]);
        harness.fail(
            "SetDesiredCapacity",
            FakeFailure {
                status: 403,
                code: "AccessDenied",
                message: "not authorized",
            },
        );

        let result = gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet(FLEET).expect("test value is valid").view(), 3)
                .await
        })
        .await;

        assert!(matches!(
            result,
            Err(gang_spi::RunError::Failed(AwsError::Call(
                gang_aws_sdk::CallError::Refused { .. }
            )))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn an_expired_permission_terminates_nothing() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, 1, &[("i-1", "InService")]);
        let test_fleet = fleet(FLEET)?;
        let instance = InstanceId::try_new("i-1")?;
        let result = gang_testkit::fence::with_expired_held(async |held| {
            harness
                .fleets
                .terminate(held, test_fleet.view(), &instance, TerminationMode::ScaleIn)
                .await
        })
        .await;

        assert!(matches!(
            result,
            Err(gang_spi::RunError::Failed(AwsError::LeaseLapsed(_))
                | gang_spi::RunError::Overran(_))
        ));
        assert_eq!(harness.requests("TerminateInstanceInAutoScalingGroup"), 0);
        Ok(())
    }

    #[tokio::test]
    async fn terminate_removes_the_instance_and_lowers_desired() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, 2, &[("i-a", "InService"), ("i-b", "InService")]);

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .terminate(
                    held,
                    fleet(FLEET).expect("test value is valid").view(),
                    &InstanceId::try_new("i-a").expect("test value is valid"),
                    TerminationMode::ScaleIn,
                )
                .await
        })
        .await?;

        assert_eq!(harness.instance_ids(FLEET), vec!["i-b".to_owned()]);
        assert_eq!(harness.desired(FLEET), Some(1));
        assert_eq!(harness.requests("TerminateInstanceInAutoScalingGroup"), 1);
        let decrements = harness
            .fake
            .state()
            .requests
            .iter()
            .filter(|request| request.operation == "TerminateInstanceInAutoScalingGroup")
            .all(|request| {
                request
                    .parameters
                    .get("ShouldDecrementDesiredCapacity")
                    .map(String::as_str)
                    == Some("true")
            });
        assert!(decrements);
        Ok(())
    }

    #[tokio::test]
    async fn terminating_twice_is_ok_and_sends_one_request() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, 1, &[("i-a", "InService")]);
        let fleet = fleet(FLEET)?;
        let instance = InstanceId::try_new("i-a")?;

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .terminate(held, fleet.view(), &instance, TerminationMode::ScaleIn)
                .await
        })
        .await?;
        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .terminate(held, fleet.view(), &instance, TerminationMode::ScaleIn)
                .await
        })
        .await?;

        assert_eq!(harness.requests("TerminateInstanceInAutoScalingGroup"), 1);
        Ok(())
    }

    #[tokio::test]
    async fn terminating_an_instance_that_is_already_ending_is_ok() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, 1, &[("i-t", "Terminating")]);

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .terminate(
                    held,
                    fleet(FLEET).expect("test value is valid").view(),
                    &InstanceId::try_new("i-t").expect("test value is valid"),
                    TerminationMode::ScaleIn,
                )
                .await
        })
        .await?;

        assert_eq!(harness.requests("TerminateInstanceInAutoScalingGroup"), 0);
        Ok(())
    }

    #[tokio::test]
    async fn terminating_an_absent_instance_is_ok() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, 1, &[]);

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .terminate(
                    held,
                    fleet(FLEET).expect("test value is valid").view(),
                    &InstanceId::try_new("i-gone").expect("test value is valid"),
                    TerminationMode::ScaleIn,
                )
                .await
        })
        .await?;

        assert_eq!(harness.requests("TerminateInstanceInAutoScalingGroup"), 0);
        Ok(())
    }

    #[tokio::test]
    async fn terminate_of_an_instance_in_another_group_is_ok() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group("other-fleet", 1, &[("i-x", "InService")]);
        harness.add_group(FLEET, 1, &[]);

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .terminate(
                    held,
                    fleet(FLEET).expect("test value is valid").view(),
                    &InstanceId::try_new("i-x").expect("test value is valid"),
                    TerminationMode::ScaleIn,
                )
                .await
        })
        .await?;

        assert!(
            harness
                .request_log()
                .iter()
                .all(|(operation, _)| operation != "TerminateInstanceInAutoScalingGroup")
        );
        assert_eq!(harness.instance_ids("other-fleet"), vec!["i-x".to_owned()]);
        assert_eq!(harness.desired("other-fleet"), Some(1));
        Ok(())
    }

    #[tokio::test]
    async fn terminate_with_a_missing_group_is_missing_group() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group("other-fleet", 1, &[("i-x", "InService")]);

        let result = gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .terminate(
                    held,
                    fleet(FLEET).expect("test value is valid").view(),
                    &InstanceId::try_new("i-x").expect("test value is valid"),
                    TerminationMode::ScaleIn,
                )
                .await
        })
        .await;

        assert!(matches!(
            result,
            Err(gang_spi::RunError::Failed(AwsError::MissingGroup(_)))
        ));
        assert_eq!(harness.requests("TerminateInstanceInAutoScalingGroup"), 0);
        Ok(())
    }

    #[tokio::test]
    async fn terminate_cancels_a_pending_instance() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(FLEET, 1, &[("i-p", "Pending")]);

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .terminate(
                    held,
                    fleet(FLEET).expect("test value is valid").view(),
                    &InstanceId::try_new("i-p").expect("test value is valid"),
                    TerminationMode::ScaleIn,
                )
                .await
        })
        .await?;

        assert!(harness.instance_ids(FLEET).is_empty());
        assert_eq!(harness.desired(FLEET), Some(0));
        Ok(())
    }

    #[tokio::test]
    async fn fleets_of_one_isa_address_their_own_groups() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group("fleet-a", 1, &[("i-a", "InService")]);
        harness.add_group("fleet-b", 2, &[("i-b", "InService")]);

        let mut into = FleetSupply::default();
        harness
            .fleets
            .supply(fleet("fleet-b")?.view(), &mut into)
            .await?;
        assert_eq!(into.desired, 2);
        let ids: Vec<&str> = into.instances.iter().map(|i| i.id.as_str()).collect();
        assert_eq!(ids, ["i-b"]);

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(
                    held,
                    fleet("fleet-a").expect("test value is valid").view(),
                    3,
                )
                .await
        })
        .await?;
        assert_eq!(harness.desired("fleet-a"), Some(3));
        assert_eq!(harness.desired("fleet-b"), Some(2));

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .terminate(
                    held,
                    fleet("fleet-a").expect("test value is valid").view(),
                    &InstanceId::try_new("i-b").expect("test value is valid"),
                    TerminationMode::ScaleIn,
                )
                .await
        })
        .await?;
        assert_eq!(harness.instance_ids("fleet-b"), vec!["i-b".to_owned()]);
        assert_eq!(harness.requests("TerminateInstanceInAutoScalingGroup"), 0);
        Ok(())
    }

    /// A group with no members that is inside a scaling cooldown.
    fn cooling_group(name: &str, desired: i32) -> FakeGroup {
        let mut group = FakeGroup::new(name, desired, &[]);
        group.in_cooldown = true;
        group
    }

    #[tokio::test]
    async fn supply_takes_launch_times_only_for_its_own_instances() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group("fleet-a", 1, &[("i-a", "InService")]);
        harness.add_group(
            "fleet-b",
            2,
            &[("i-b1", "InService"), ("i-b2", "InService")],
        );
        harness.add_launch("i-a", LAUNCHED_RFC3339);
        harness.add_launch("i-b1", "2026-03-01T00:00:00Z");
        harness.add_launch("i-b2", "2026-03-02T00:00:00Z");

        let mut into = FleetSupply::default();
        harness
            .fleets
            .supply(fleet("fleet-a")?.view(), &mut into)
            .await?;

        assert_eq!(
            into.instances,
            vec![FleetInstance {
                generation: gang_spi::InstanceGeneration::Current,
                id: InstanceId::try_new("i-a")?,
                lifecycle: InstanceLifecycle::InService,
                launched_at: Timestamp::from_unix_millis(LAUNCHED_MILLIS),
                release_first: false,
            }]
        );
        let filtered_groups: Vec<String> = harness
            .request_log()
            .into_iter()
            .filter(|(operation, _)| operation == DESCRIBE_INSTANCES)
            .flat_map(|(_, parameters)| {
                parameters
                    .into_iter()
                    .filter(|(key, _)| key.starts_with("Filter.") && key.contains(".Value."))
                    .map(|(_, value)| value)
            })
            .collect();
        assert_eq!(filtered_groups, vec!["fleet-a".to_owned()]);
        Ok(())
    }

    #[tokio::test]
    async fn supply_reads_launch_times_of_every_page() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group(
            FLEET,
            3,
            &[
                ("i-1", "InService"),
                ("i-2", "InService"),
                ("i-3", "InService"),
            ],
        );
        harness.add_launch("i-1", LAUNCHED_RFC3339);
        harness.add_launch("i-2", "2026-01-01T00:00:30Z");
        harness.add_launch("i-3", "2026-01-01T00:01:00Z");
        harness.fake.state().page_size = Some(1);

        let mut into = FleetSupply::default();
        harness
            .fleets
            .supply(fleet(FLEET)?.view(), &mut into)
            .await?;

        let launched: Vec<(&str, Timestamp)> = into
            .instances
            .iter()
            .map(|instance| (instance.id.as_str(), instance.launched_at))
            .collect();
        assert_eq!(
            launched,
            vec![
                ("i-1", Timestamp::from_unix_millis(LAUNCHED_MILLIS)),
                ("i-2", Timestamp::from_unix_millis(LAUNCHED_MILLIS + 30_000)),
                ("i-3", Timestamp::from_unix_millis(LAUNCHED_MILLIS + 60_000)),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn raise_into_a_cooldown_is_transient_when_honoring_cooldown() -> TestResult {
        let harness = Harness::start_with(CooldownPolicy::Honor).await?;
        harness.add_group_with(cooling_group(FLEET, 2));

        let result = gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet(FLEET).expect("test value is valid").view(), 5)
                .await
        })
        .await;

        assert!(matches!(
            result,
            Err(gang_spi::RunError::Failed(AwsError::Call(
                gang_aws_sdk::CallError::Transient { .. }
            )))
        ));
        assert_eq!(harness.desired(FLEET), Some(2));
        Ok(())
    }

    #[tokio::test]
    async fn raise_into_a_cooldown_applies_when_ignoring_cooldown() -> TestResult {
        let harness = Harness::start().await?;
        harness.add_group_with(cooling_group(FLEET, 2));

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet(FLEET).expect("test value is valid").view(), 5)
                .await
        })
        .await?;

        assert_eq!(harness.desired(FLEET), Some(5));
        Ok(())
    }

    #[tokio::test]
    async fn refused_maximum_growth_leaves_capacity_unchanged() -> TestResult {
        let harness = Harness::start().await?;
        let mut group = FakeGroup::new(FLEET, 2, &[]);
        group.max_size = 4;
        harness.add_group_with(group);
        harness.fail(
            UPDATE_AUTO_SCALING_GROUP,
            FakeFailure {
                status: 403,
                code: "AccessDenied",
                message: "maximum update denied",
            },
        );

        let result = gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet(FLEET).expect("test value is valid").view(), 5)
                .await
        })
        .await;

        assert!(matches!(
            result,
            Err(gang_spi::RunError::Failed(AwsError::Call(
                gang_aws_sdk::CallError::Refused { .. }
            )))
        ));
        assert_eq!(harness.desired(FLEET), Some(2));
        assert_eq!(harness.requests(SET_DESIRED_CAPACITY), 0);
        assert_eq!(harness.requests(UPDATE_AUTO_SCALING_GROUP), 1);
        let state = harness.fake.state();
        assert_eq!(state.groups[0].max_size, 4);
        let update = state
            .requests
            .iter()
            .find(|request| request.operation == UPDATE_AUTO_SCALING_GROUP)
            .expect("the maximum update was requested");
        assert_eq!(
            update.parameters.get("MaxSize").map(String::as_str),
            Some("5")
        );
        Ok(())
    }

    #[tokio::test]
    async fn raise_to_exactly_the_max_size_is_applied() -> TestResult {
        let harness = Harness::start().await?;
        let mut group = FakeGroup::new(FLEET, 2, &[]);
        group.max_size = 4;
        harness.add_group_with(group);

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .set_desired_capacity(held, fleet(FLEET).expect("test value is valid").view(), 4)
                .await
        })
        .await?;

        assert_eq!(harness.desired(FLEET), Some(4));
        Ok(())
    }

    #[tokio::test]
    async fn release_scales_in_the_oldest_unprotected_instance() -> TestResult {
        let harness = Harness::start().await?;
        let mut group = FakeGroup::new(
            FLEET,
            2,
            &[
                ("i-a", "InService"),
                ("i-b", "InService"),
                ("i-k", "InService"),
                ("i-r", "InService"),
            ],
        );
        for instance in &mut group.instances {
            instance.protected = matches!(instance.id.as_str(), "i-k" | "i-r");
        }
        group.reuse_on_scale_in = Some(true);
        group.new_instances_protected = true;
        group.simulate = true;
        harness.add_group_with(group);
        harness.add_launch("i-b", "2026-01-01T00:00:00Z");
        harness.add_launch("i-r", "2026-01-01T00:01:00Z");
        harness.add_launch("i-a", "2026-01-01T00:02:00Z");
        harness.add_launch("i-k", "2026-01-01T00:03:00Z");

        gang_testkit::fence::with_held(async |held| {
            harness
                .fleets
                .terminate(
                    held,
                    fleet(FLEET).expect("test value is valid").view(),
                    &InstanceId::try_new("i-r").expect("test value is valid"),
                    TerminationMode::ScaleIn,
                )
                .await
        })
        .await?;

        assert_eq!(harness.instance_ids(FLEET), vec!["i-k".to_owned()]);
        assert_eq!(harness.desired(FLEET), Some(1));
        assert_eq!(
            harness.warm_ids(FLEET),
            vec!["i-b".to_owned(), "i-r".to_owned(), "i-a".to_owned()]
        );
        Ok(())
    }
}
