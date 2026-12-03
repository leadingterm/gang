//! One auto scaling group as read from AWS: its desired capacity, its instances, and the
//! warm-pool rules that decide how it shrinks.

use aws_sdk_autoscaling::operation::describe_auto_scaling_groups::DescribeAutoScalingGroupsOutput;
use aws_sdk_autoscaling::types::{
    AutoScalingGroup, Instance as AutoScalingInstance, InstanceReusePolicy,
    LaunchTemplateOverrides, LifecycleState,
};
use gang_spi::InstanceGeneration;
use gang_types::{FleetName, InstanceId, InstanceLifecycle};

use crate::errors::AwsError;
use crate::fallback::Counts;

/// The operation whose response describes the groups.
pub(crate) const DESCRIBE_GROUPS: &str = "DescribeAutoScalingGroups";

/// One instance of a group, with the lifecycle and scale-in protection it had when read.
#[derive(Debug)]
pub(crate) struct Member {
    /// The instance's EC2 id.
    pub id: InstanceId,
    /// The provisioner's view of the instance's lifecycle.
    pub lifecycle: InstanceLifecycle,
    /// Whether the group protects the instance from scale-in.
    pub protected: bool,
    /// Whether Auto Scaling reports this member healthy.
    pub(crate) healthy: bool,
    /// The instance's relation to the group's immutable launch template version.
    pub generation: InstanceGeneration,
}

/// Borrowed explicit overrides and zones for a completely known set of launch candidates.
///
/// Both lists are nonempty, every zone and instance type is nonempty, and no override has
/// instance requirements. Duplicates are retained; callers must not count pairs as distinct.
/// The immutable AWS snapshot retains ownership of both lists.
#[derive(Debug)]
pub(crate) struct LaunchCandidates<'snapshot> {
    overrides: &'snapshot [LaunchTemplateOverrides],
    zones: &'snapshot [String],
}

impl LaunchCandidates<'_> {
    /// Iterates over the configured instance-type and availability-zone Cartesian product.
    pub(crate) fn pairs(&self) -> impl Iterator<Item = (&str, &str)> {
        self.overrides
            .iter()
            .filter_map(|item| item.instance_type())
            .flat_map(move |instance_type| {
                self.zones
                    .iter()
                    .map(move |zone| (instance_type, zone.as_str()))
            })
    }
}

/// An auto scaling group with owned operational state and metadata borrowed from its snapshot.
#[derive(Debug)]
pub(crate) struct Group<'snapshot> {
    /// The group's name.
    pub name: String,
    /// The desired capacity; a negative capacity reads as zero.
    pub desired: u32,
    /// The group's current physical capacity limit.
    pub max_size: u32,
    /// Every instance the group lists, in the order AWS lists them.
    pub members: Vec<Member>,
    /// Whether scale-in parks instances in the warm pool instead of terminating them.
    pub reuse_on_scale_in: bool,
    /// Whether instances the group launches are protected from scale-in.
    pub protects_new_instances: bool,
    // AWS SDK AutoScalingGroup reports suspended_processes and capacity_rebalance separately.
    terminate_suspended: bool,
    az_rebalance_suspended: bool,
    capacity_rebalance: bool,
    /// The instances parked in the group's warm pool; `0` without one.
    pub warm: u32,
    /// Complete configured candidate metadata, or `None` when it is not fully known.
    pub(crate) launch_candidates: Option<LaunchCandidates<'snapshot>>,
}

impl<'snapshot> Group<'snapshot> {
    /// Reads the group named `name` from a `DescribeAutoScalingGroups` response.
    ///
    /// Complete candidate metadata is borrowed without changing the immutable response.
    ///
    /// # Errors
    ///
    /// Returns [`AwsError::MissingGroup`] when the response lacks the group,
    /// [`AwsError::MalformedResponse`] when the group or an instance lacks a field the adapter
    /// needs.
    pub(crate) fn read(
        output: &'snapshot DescribeAutoScalingGroupsOutput,
        name: &str,
    ) -> Result<Self, AwsError> {
        let group = output
            .auto_scaling_groups()
            .iter()
            .find(|group| group.auto_scaling_group_name() == Some(name))
            .ok_or_else(|| missing(name))?;
        let reuse_on_scale_in = group
            .warm_pool_configuration()
            .and_then(|pool| pool.instance_reuse_policy())
            .and_then(InstanceReusePolicy::reuse_on_scale_in)
            .unwrap_or_default();
        let protects_new_instances = group
            .new_instances_protected_from_scale_in()
            .unwrap_or_default();
        let desired = group
            .desired_capacity()
            .ok_or_else(|| AwsError::malformed(DESCRIBE_GROUPS, "desired capacity"))?;
        let max_size = group
            .max_size()
            .ok_or_else(|| AwsError::malformed(DESCRIBE_GROUPS, "maximum size"))?;
        let template = group.launch_template().or_else(|| {
            group
                .mixed_instances_policy()
                .and_then(|policy| policy.launch_template())
                .and_then(|launch| launch.launch_template_specification())
        });
        let members = group
            .instances()
            .iter()
            .map(|instance| member(instance, template))
            .collect::<Result<Vec<_>, _>>()?;
        let warm = group.warm_pool_size().map_or(0, capacity_of);
        let launch_candidates = launch_candidates(group);
        Ok(Self {
            name: name.to_owned(),
            desired: capacity_of(desired),
            max_size: capacity_of(max_size),
            members,
            reuse_on_scale_in,
            protects_new_instances,
            terminate_suspended: group
                .suspended_processes()
                .iter()
                .any(|p| p.process_name() == Some("Terminate")),
            az_rebalance_suspended: group
                .suspended_processes()
                .iter()
                .any(|p| p.process_name() == Some("AZRebalance")),
            capacity_rebalance: group.capacity_rebalance().unwrap_or_default(),
            warm,
            launch_candidates,
        })
    }

    /// Checks the ASG settings required before changing fleet state.
    pub(crate) fn require_mutation_safety(&self) -> Result<(), AwsError> {
        let requirement = if !self.terminate_suspended {
            Some("Terminate must be suspended")
        } else if !self.az_rebalance_suspended {
            Some("AZRebalance must be suspended")
        } else if self.capacity_rebalance {
            Some("CapacityRebalance must be disabled")
        } else if !self.protects_new_instances {
            Some("NewInstancesProtectedFromScaleIn must be enabled")
        } else {
            None
        };
        if let Some(requirement) = requirement {
            return Err(AwsError::UnsafeFleetGroup {
                group: self.name.clone(),
                requirement,
            });
        }
        Ok(())
    }

    /// Limits a decrease to capacity for which AWS lists no member yet.
    pub(crate) fn capacity_target(&self, wanted: u32) -> u32 {
        if wanted >= self.desired {
            return wanted;
        }
        let members = u32::try_from(self.members.len()).unwrap_or(u32::MAX);
        wanted.max(self.desired.min(members))
    }

    /// The number of instances that are pending or in service; only these count toward capacity.
    #[must_use]
    pub(crate) fn live(&self) -> u32 {
        let count = self.members.iter().filter(|member| is_live(member)).count();
        u32::try_from(count).unwrap_or(u32::MAX)
    }

    /// Whether any group member is still launching.
    #[must_use]
    pub(crate) fn launching(&self) -> bool {
        self.members
            .iter()
            .any(|member| member.lifecycle == InstanceLifecycle::Pending)
    }

    /// The capacity the group reports: its desired capacity, or its live instances if those
    /// are more, so an instance AWS still holds is never invisible to the fleet.
    #[must_use]
    pub(crate) fn reported(&self) -> u32 {
        Counts::from(self).reported()
    }

    /// The member with the given instance id, if the group lists it.
    #[must_use]
    pub(crate) fn member(&self, id: &InstanceId) -> Option<&Member> {
        self.members.iter().find(|member| member.id == *id)
    }

    /// The desired capacity that releases `releasing` into the warm pool and keeps the rest.
    ///
    /// The target keeps every pending member, every protected in-service member other than
    /// `releasing`, and the capacity requested but not yet live (`desired` minus `live`).
    /// Unprotected in-service members are not kept, so scale-in may remove them. A target at or
    /// above `desired` means the group needs no write.
    ///
    /// # Errors
    ///
    /// Returns [`AwsError::Config`] when an in-service member other than `releasing` is
    /// unprotected and the group is not already lowering (`desired` is at least `live`): such a
    /// member predates scale-in protection, and a lowering would move it into the warm pool.
    pub(crate) fn release_target(&self, releasing: &InstanceId) -> Result<u32, AwsError> {
        if self.reuse_on_scale_in && !self.protects_new_instances {
            return Err(AwsError::Config {
                field: "warm_pool",
                reason: format!(
                    "group {} reuses warm instances without protecting new instances from scale in",
                    self.name
                ),
            });
        }
        let live = self.live();
        if self.desired >= live {
            let unprotected = self.members.iter().find(|member| {
                member.id != *releasing
                    && member.lifecycle == InstanceLifecycle::InService
                    && !member.protected
            });
            if let Some(member) = unprotected {
                return Err(AwsError::Config {
                    field: "scale_in_protection",
                    reason: format!(
                        "group {} has instance {} unprotected from scale in because it launched before protection was enabled; replace it before the group can release instances",
                        self.name,
                        member.id.as_str(),
                    ),
                });
            }
        }
        let keepers = self
            .members
            .iter()
            .filter(|member| member.id != *releasing && is_kept(member))
            .count();
        let keepers = u32::try_from(keepers).unwrap_or(u32::MAX);
        let in_flight = self.desired.saturating_sub(live);
        Ok(keepers.saturating_add(in_flight))
    }
}

impl From<&Group<'_>> for Counts {
    /// Counts the group's desired capacity and its live members.
    fn from(group: &Group<'_>) -> Self {
        Self {
            desired: group.desired,
            live: group.live(),
        }
    }
}

/// Borrows candidate metadata only when the entire configured set is known.
fn launch_candidates(group: &AutoScalingGroup) -> Option<LaunchCandidates<'_>> {
    let zones = group.availability_zones();
    if zones.is_empty() || zones.iter().any(String::is_empty) {
        return None;
    }
    let overrides = group
        .mixed_instances_policy()?
        .launch_template()?
        .overrides();
    if overrides.is_empty()
        || overrides.iter().any(|item| {
            item.instance_requirements().is_some() || item.instance_type().is_none_or(str::is_empty)
        })
    {
        return None;
    }
    Some(LaunchCandidates { overrides, zones })
}

/// Converts one listed instance of a group to a member.
fn member(
    instance: &AutoScalingInstance,
    template: Option<&aws_sdk_autoscaling::types::LaunchTemplateSpecification>,
) -> Result<Member, AwsError> {
    let raw_id = instance
        .instance_id()
        .ok_or_else(|| AwsError::malformed(DESCRIBE_GROUPS, "instance id"))?;
    let id = InstanceId::try_new(raw_id)
        .map_err(|_| AwsError::malformed(DESCRIBE_GROUPS, "instance id"))?;
    let state = instance
        .lifecycle_state()
        .ok_or_else(|| AwsError::malformed(DESCRIBE_GROUPS, "lifecycle state"))?;
    Ok(Member {
        id,
        lifecycle: lifecycle_of(state),
        protected: instance.protected_from_scale_in().unwrap_or_default(),
        healthy: instance
            .health_status()
            .is_some_and(|state| state.eq_ignore_ascii_case("healthy")),
        generation: template.zip(instance.launch_template()).map_or(
            InstanceGeneration::Unknown,
            |(current, launched)| match (
                current.launch_template_id(),
                current.version(),
                launched.launch_template_id(),
                launched.version(),
            ) {
                (Some(id), Some(version), Some(actual_id), Some(actual_version))
                    if !id.is_empty()
                        && id == actual_id
                        && !version.is_empty()
                        && !actual_version.is_empty()
                        && version.bytes().all(|byte| byte.is_ascii_digit())
                        && actual_version.bytes().all(|byte| byte.is_ascii_digit()) =>
                {
                    match (version.parse::<u64>(), actual_version.parse::<u64>()) {
                        (Ok(target), Ok(actual))
                            if target > 0 && actual > 0 && target == actual =>
                        {
                            InstanceGeneration::Current
                        }
                        (Ok(target), Ok(actual)) if actual > 0 && actual < target => {
                            InstanceGeneration::Stale
                        }
                        _ => InstanceGeneration::Unknown,
                    }
                }
                _ => InstanceGeneration::Unknown,
            },
        ),
    })
}

/// Whether a member counts toward its group's live capacity.
fn is_live(member: &Member) -> bool {
    matches!(
        member.lifecycle,
        InstanceLifecycle::Pending | InstanceLifecycle::InService
    )
}

/// Whether a member stays in its group when another member is released.
fn is_kept(member: &Member) -> bool {
    match member.lifecycle {
        InstanceLifecycle::Pending => true,
        InstanceLifecycle::InService => member.protected,
        InstanceLifecycle::Terminating => false,
    }
}

/// The error for a group the response does not list: the name must be a fleet name to be
/// reported as missing, and a name that cannot be one is a configuration error.
fn missing(name: &str) -> AwsError {
    match FleetName::try_new(name) {
        Ok(fleet) => AwsError::MissingGroup(fleet),
        Err(error) => AwsError::Config {
            field: "fleet",
            reason: format!("{name} is not a valid fleet name: {error}"),
        },
    }
}

/// Converts an auto scaling capacity to a group size; a negative capacity is an empty group.
fn capacity_of(desired: i32) -> u32 {
    u32::try_from(desired).unwrap_or_default()
}

/// Maps an auto scaling lifecycle state to the provisioner's view of the instance.
pub(crate) fn lifecycle_of(state: &LifecycleState) -> InstanceLifecycle {
    match state {
        LifecycleState::Pending | LifecycleState::PendingWait | LifecycleState::PendingProceed => {
            InstanceLifecycle::Pending
        }
        LifecycleState::InService => InstanceLifecycle::InService,
        _ => InstanceLifecycle::Terminating,
    }
}

#[cfg(test)]
mod tests {
    use aws_sdk_autoscaling::operation::describe_auto_scaling_groups::DescribeAutoScalingGroupsOutput;
    use aws_sdk_autoscaling::types::{
        AutoScalingGroup, Instance, InstanceRequirements, InstanceReusePolicy, LaunchTemplate,
        LaunchTemplateOverrides, LaunchTemplateSpecification, LifecycleState, MixedInstancesPolicy,
        WarmPoolConfiguration,
    };
    use gang_testkit::{GenerationCase, assert_generation_contract};
    use gang_types::InstanceId;

    use super::{AwsError, Group, InstanceGeneration, InstanceLifecycle, lifecycle_of, member};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    const GROUP: &str = "gang-fleet";

    fn instance(id: &str, state: &str, protected: bool) -> Instance {
        Instance::builder()
            .instance_id(id)
            .lifecycle_state(LifecycleState::from(state))
            .protected_from_scale_in(protected)
            .build()
    }

    /// A group that reuses warm instances on scale-in, with new instances protected or not.
    fn reuse_group(desired: i32, instances: Vec<Instance>, protects: bool) -> AutoScalingGroup {
        let policy = InstanceReusePolicy::builder()
            .reuse_on_scale_in(true)
            .build();
        AutoScalingGroup::builder()
            .auto_scaling_group_name(GROUP)
            .desired_capacity(desired)
            .max_size(1000)
            .new_instances_protected_from_scale_in(protects)
            .warm_pool_configuration(
                WarmPoolConfiguration::builder()
                    .instance_reuse_policy(policy)
                    .build(),
            )
            .set_instances(Some(instances))
            .build()
    }

    fn snapshot(group: AutoScalingGroup) -> DescribeAutoScalingGroupsOutput {
        DescribeAutoScalingGroupsOutput::builder()
            .auto_scaling_groups(group)
            .build()
    }

    fn candidates(zones: &[&str], overrides: Vec<LaunchTemplateOverrides>) -> AutoScalingGroup {
        AutoScalingGroup::builder()
            .auto_scaling_group_name(GROUP)
            .desired_capacity(1)
            .max_size(1000)
            .set_availability_zones(Some(zones.iter().map(|zone| (*zone).to_owned()).collect()))
            .mixed_instances_policy(
                MixedInstancesPolicy::builder()
                    .launch_template(
                        LaunchTemplate::builder()
                            .set_overrides(Some(overrides))
                            .build(),
                    )
                    .build(),
            )
            .build()
    }

    fn explicit(instance_type: &str) -> LaunchTemplateOverrides {
        LaunchTemplateOverrides::builder()
            .instance_type(instance_type)
            .build()
    }

    #[test]
    fn borrows_original_candidate_vectors_and_iterates_all_pairs() -> TestResult {
        let raw = candidates(
            &["us-east-1a", "us-east-1b", "us-east-1a"],
            vec![
                explicit("c7g.large"),
                explicit("m7g.large"),
                explicit("c7g.large"),
            ],
        );
        let zones_ptr = raw
            .availability_zones
            .as_ref()
            .ok_or("missing zones")?
            .as_ptr();
        let overrides_ptr = raw
            .mixed_instances_policy
            .as_ref()
            .and_then(|policy| policy.launch_template.as_ref())
            .and_then(|launch| launch.overrides.as_ref())
            .ok_or("missing overrides")?
            .as_ptr();
        let output = snapshot(raw);
        let group = Group::read(&output, GROUP)?;
        let launch = group.launch_candidates.ok_or("missing candidates")?;
        assert_eq!(launch.zones.as_ptr(), zones_ptr);
        assert_eq!(launch.overrides.as_ptr(), overrides_ptr);
        let raw = &output.auto_scaling_groups()[0];
        assert!(std::ptr::eq(launch.zones, raw.availability_zones()));
        let overrides = raw
            .mixed_instances_policy()
            .and_then(|policy| policy.launch_template())
            .ok_or("missing launch template")?
            .overrides();
        assert!(std::ptr::eq(launch.overrides, overrides));
        // A second view borrows the same intact snapshot, as a cached observation does.
        let reread = Group::read(&output, GROUP)?;
        let reread = reread
            .launch_candidates
            .ok_or("missing reread candidates")?;
        assert!(std::ptr::eq(reread.zones, launch.zones));
        assert!(std::ptr::eq(reread.overrides, launch.overrides));
        assert_eq!(
            launch.pairs().collect::<Vec<_>>(),
            vec![
                ("c7g.large", "us-east-1a"),
                ("c7g.large", "us-east-1b"),
                ("c7g.large", "us-east-1a"),
                ("m7g.large", "us-east-1a"),
                ("m7g.large", "us-east-1b"),
                ("m7g.large", "us-east-1a"),
                ("c7g.large", "us-east-1a"),
                ("c7g.large", "us-east-1b"),
                ("c7g.large", "us-east-1a"),
            ]
        );
        Ok(())
    }

    #[test]
    fn generation_contract() -> TestResult {
        let target = LaunchTemplateSpecification::builder()
            .launch_template_id("lt-123")
            .version("2")
            .build();
        assert_generation_contract(|case| {
            let version = match case {
                GenerationCase::Missing => None,
                GenerationCase::Current => Some("2"),
                GenerationCase::Previous => Some("1"),
            };
            let instance = Instance::builder()
                .instance_id("i-test")
                .lifecycle_state(LifecycleState::InService)
                .set_launch_template(version.map(|version| {
                    LaunchTemplateSpecification::builder()
                        .launch_template_id("lt-123")
                        .version(version)
                        .build()
                }))
                .build();
            Ok(member(&instance, Some(&target))?.generation)
        })
    }

    #[test]
    fn generation_requires_matching_template_ids_and_resolved_positive_versions() -> TestResult {
        let target = LaunchTemplateSpecification::builder()
            .launch_template_id("lt-123")
            .version("2")
            .build();
        for (id, version, expected) in [
            ("lt-123", "1", InstanceGeneration::Stale),
            ("lt-123", "2", InstanceGeneration::Current),
            ("lt-123", "3", InstanceGeneration::Unknown),
            ("lt-123", "$Latest", InstanceGeneration::Unknown),
            ("lt-123", "0", InstanceGeneration::Unknown),
            ("lt-123", "+1", InstanceGeneration::Unknown),
            ("lt-other", "1", InstanceGeneration::Unknown),
        ] {
            let instance = Instance::builder()
                .instance_id("i-test")
                .lifecycle_state(LifecycleState::InService)
                .launch_template(
                    LaunchTemplateSpecification::builder()
                        .launch_template_id(id)
                        .version(version)
                        .build(),
                )
                .build();
            assert_eq!(member(&instance, Some(&target))?.generation, expected);
            assert_eq!(
                member(&instance, None)?.generation,
                InstanceGeneration::Unknown
            );
        }
        Ok(())
    }

    #[test]
    fn borrowing_candidates_preserves_template_and_generation() -> TestResult {
        let template = LaunchTemplateSpecification::builder()
            .launch_template_id("lt-123")
            .version("2")
            .build();
        let instance = Instance::builder()
            .instance_id("i-a")
            .lifecycle_state(LifecycleState::InService)
            .launch_template(template.clone())
            .build();
        let raw = AutoScalingGroup::builder()
            .auto_scaling_group_name(GROUP)
            .desired_capacity(1)
            .max_size(1000)
            .availability_zones("us-east-1a")
            .instances(instance)
            .mixed_instances_policy(
                MixedInstancesPolicy::builder()
                    .launch_template(
                        LaunchTemplate::builder()
                            .launch_template_specification(template)
                            .overrides(explicit("c7g.large"))
                            .build(),
                    )
                    .build(),
            )
            .build();
        let output = snapshot(raw);
        let group = Group::read(&output, GROUP)?;
        assert_eq!(group.members[0].generation, InstanceGeneration::Current);
        assert!(group.launch_candidates.is_some());
        let raw = &output.auto_scaling_groups()[0];
        let launch = raw
            .mixed_instances_policy()
            .and_then(|policy| policy.launch_template())
            .ok_or("missing launch template")?;
        assert_eq!(
            launch
                .launch_template_specification()
                .and_then(|template| template.version()),
            Some("2")
        );
        let candidates = group
            .launch_candidates
            .as_ref()
            .ok_or("missing candidates")?;
        assert!(std::ptr::eq(candidates.zones, raw.availability_zones()));
        assert!(std::ptr::eq(candidates.overrides, launch.overrides()));
        assert_eq!(raw.availability_zones(), &["us-east-1a"]);
        assert_eq!(launch.overrides()[0].instance_type(), Some("c7g.large"));
        Ok(())
    }

    #[test]
    fn unknown_candidate_metadata_cannot_prove_exhaustion() -> TestResult {
        let no_policy = AutoScalingGroup::builder()
            .auto_scaling_group_name(GROUP)
            .desired_capacity(1)
            .max_size(1000)
            .availability_zones("us-east-1a")
            .launch_template(LaunchTemplateSpecification::builder().build())
            .build();
        let no_launch_template = AutoScalingGroup::builder()
            .auto_scaling_group_name(GROUP)
            .desired_capacity(1)
            .max_size(1000)
            .availability_zones("us-east-1a")
            .mixed_instances_policy(MixedInstancesPolicy::builder().build())
            .build();
        let mut no_zones = candidates(&["us-east-1a"], vec![explicit("c7g.large")]);
        no_zones.availability_zones = None;
        let no_overrides = AutoScalingGroup::builder()
            .auto_scaling_group_name(GROUP)
            .desired_capacity(1)
            .max_size(1000)
            .availability_zones("us-east-1a")
            .mixed_instances_policy(
                MixedInstancesPolicy::builder()
                    .launch_template(LaunchTemplate::builder().build())
                    .build(),
            )
            .build();
        let cases = [
            no_policy,
            no_launch_template,
            no_zones,
            no_overrides,
            candidates(&[], vec![explicit("c7g.large")]),
            candidates(&[""], vec![explicit("c7g.large")]),
            candidates(&["us-east-1a", ""], vec![explicit("c7g.large")]),
            candidates(&["us-east-1a"], vec![]),
            candidates(
                &["us-east-1a"],
                vec![LaunchTemplateOverrides::builder().build()],
            ),
            candidates(&["us-east-1a"], vec![explicit("")]),
            candidates(&["us-east-1a"], vec![explicit("c7g.large"), explicit("")]),
            candidates(
                &["us-east-1a"],
                vec![
                    explicit("c7g.large"),
                    LaunchTemplateOverrides::builder()
                        .instance_requirements(InstanceRequirements::builder().build())
                        .build(),
                ],
            ),
            candidates(
                &["us-east-1a"],
                vec![
                    LaunchTemplateOverrides::builder()
                        .instance_type("c7g.large")
                        .instance_requirements(InstanceRequirements::builder().build())
                        .build(),
                ],
            ),
        ];
        for raw in cases {
            let metadata = |group: &AutoScalingGroup| {
                (
                    group.availability_zones.as_ref().map(Vec::as_ptr),
                    group
                        .mixed_instances_policy
                        .as_ref()
                        .and_then(|policy| policy.launch_template.as_ref())
                        .and_then(|launch| launch.overrides.as_ref())
                        .map(Vec::as_ptr),
                )
            };
            let original = metadata(&raw);
            let output = snapshot(raw);
            let group = Group::read(&output, GROUP)?;
            assert!(group.launch_candidates.is_none());
            assert_eq!(metadata(&output.auto_scaling_groups()[0]), original);
        }
        Ok(())
    }

    #[test]
    fn launching_detects_each_pending_state() -> TestResult {
        for state in ["Pending", "Pending:Wait", "Pending:Proceed"] {
            let output = snapshot(reuse_group(
                2,
                vec![
                    instance("i-a", "InService", true),
                    instance("i-b", state, false),
                ],
                true,
            ));
            let group = Group::read(&output, GROUP)?;
            assert!(group.launching(), "state {state}");
        }
        let output = snapshot(reuse_group(
            2,
            vec![
                instance("i-a", "InService", true),
                instance("i-b", "Terminating", false),
            ],
            true,
        ));
        let group = Group::read(&output, GROUP)?;
        assert!(!group.launching());
        let output = snapshot(reuse_group(1, vec![], true));
        assert!(!Group::read(&output, GROUP)?.launching());
        Ok(())
    }

    #[test]
    fn lifecycle_maps_each_state_family() {
        let cases = [
            (LifecycleState::Pending, InstanceLifecycle::Pending),
            (LifecycleState::PendingWait, InstanceLifecycle::Pending),
            (LifecycleState::PendingProceed, InstanceLifecycle::Pending),
            (LifecycleState::InService, InstanceLifecycle::InService),
            (
                LifecycleState::from("InServiceX"),
                InstanceLifecycle::Terminating,
            ),
            (
                LifecycleState::from("in service"),
                InstanceLifecycle::Terminating,
            ),
            (LifecycleState::Terminating, InstanceLifecycle::Terminating),
            (
                LifecycleState::from("Terminating:Wait"),
                InstanceLifecycle::Terminating,
            ),
            (
                LifecycleState::from("Terminated"),
                InstanceLifecycle::Terminating,
            ),
            (
                LifecycleState::from("Detaching"),
                InstanceLifecycle::Terminating,
            ),
            (
                LifecycleState::from("Detached"),
                InstanceLifecycle::Terminating,
            ),
            (
                LifecycleState::from("EnteringStandby"),
                InstanceLifecycle::Terminating,
            ),
            (
                LifecycleState::from("Standby"),
                InstanceLifecycle::Terminating,
            ),
            (
                LifecycleState::from("Warmed:Stopped"),
                InstanceLifecycle::Terminating,
            ),
            (
                LifecycleState::from("Unknown"),
                InstanceLifecycle::Terminating,
            ),
            (LifecycleState::from(""), InstanceLifecycle::Terminating),
        ];
        for (state, expected) in cases {
            assert_eq!(lifecycle_of(&state), expected, "state {state:?}");
        }
    }

    #[test]
    fn reported_is_the_larger_of_desired_and_live() -> TestResult {
        let output = snapshot(reuse_group(
            1,
            vec![
                instance("i-a", "InService", true),
                instance("i-b", "Pending", false),
                instance("i-c", "Terminating:Wait", false),
            ],
            true,
        ));
        let group = Group::read(&output, GROUP)?;
        assert_eq!(group.live(), 2);
        assert_eq!(group.reported(), 2);

        let output = snapshot(reuse_group(
            5,
            vec![instance("i-a", "InService", true)],
            true,
        ));
        let group = Group::read(&output, GROUP)?;
        assert_eq!(group.reported(), 5);

        let output = snapshot(reuse_group(
            -3,
            vec![instance("i-c", "Terminating:Wait", false)],
            true,
        ));
        let group = Group::read(&output, GROUP)?;
        assert_eq!(group.desired, 0);
        assert_eq!(group.reported(), 0);
        Ok(())
    }

    #[test]
    fn release_target_drops_the_releasing_member() -> TestResult {
        let output = snapshot(reuse_group(
            2,
            vec![
                instance("i-a", "InService", true),
                instance("i-b", "InService", true),
            ],
            true,
        ));
        let group = Group::read(&output, GROUP)?;
        assert_eq!(group.release_target(&InstanceId::try_new("i-a")?)?, 1);
        Ok(())
    }

    #[test]
    fn release_target_keeps_in_flight_scale_out() -> TestResult {
        let output = snapshot(reuse_group(
            4,
            vec![
                instance("i-a", "InService", true),
                instance("i-b", "InService", true),
            ],
            true,
        ));
        let group = Group::read(&output, GROUP)?;
        assert_eq!(group.release_target(&InstanceId::try_new("i-a")?)?, 3);
        Ok(())
    }

    #[test]
    fn release_target_is_unchanged_once_desired_is_lowered() -> TestResult {
        let output = snapshot(reuse_group(
            1,
            vec![instance("i-b", "InService", true)],
            true,
        ));
        let group = Group::read(&output, GROUP)?;
        let target = group.release_target(&InstanceId::try_new("i-a")?)?;
        assert_eq!(target, group.desired);
        Ok(())
    }

    #[test]
    fn release_target_keeps_pending_members() -> TestResult {
        let output = snapshot(reuse_group(
            2,
            vec![
                instance("i-a", "InService", true),
                instance("i-p", "Pending", false),
            ],
            true,
        ));
        let group = Group::read(&output, GROUP)?;
        assert_eq!(group.release_target(&InstanceId::try_new("i-a")?)?, 1);
        Ok(())
    }

    #[test]
    fn release_target_refuses_unprotected_member_without_a_lowering() -> TestResult {
        let output = snapshot(reuse_group(
            2,
            vec![
                instance("i-a", "InService", true),
                instance("i-b", "InService", false),
            ],
            true,
        ));
        let group = Group::read(&output, GROUP)?;
        let Err(AwsError::Config { field, reason }) =
            group.release_target(&InstanceId::try_new("i-a")?)
        else {
            return Err("expected a config error".into());
        };
        assert_eq!(field, "scale_in_protection");
        assert!(reason.contains(GROUP), "reason {reason:?}");
        assert!(reason.contains("i-b"), "reason {reason:?}");
        Ok(())
    }

    #[test]
    fn release_target_allows_unprotected_member_while_a_release_is_in_flight() -> TestResult {
        let output = snapshot(reuse_group(
            1,
            vec![
                instance("i-a", "InService", true),
                instance("i-b", "InService", false),
            ],
            true,
        ));
        let group = Group::read(&output, GROUP)?;
        assert_eq!(group.release_target(&InstanceId::try_new("i-a")?)?, 0);
        Ok(())
    }

    #[test]
    fn reuse_without_protected_new_instances_remains_readable() -> TestResult {
        let output = snapshot(reuse_group(
            1,
            vec![instance("i-a", "InService", false)],
            false,
        ));
        let group = Group::read(&output, GROUP)?;
        assert!(matches!(
            group.require_mutation_safety(),
            Err(AwsError::UnsafeFleetGroup { .. })
        ));
        Ok(())
    }

    #[test]
    fn a_missing_group_is_a_missing_group_error() {
        let output = DescribeAutoScalingGroupsOutput::builder().build();
        assert!(matches!(
            Group::read(&output, GROUP),
            Err(AwsError::MissingGroup(_))
        ));
    }
}
