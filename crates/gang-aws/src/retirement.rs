use std::sync::LazyLock;

use aws_sdk_autoscaling::types::{AutoScalingGroup, AutoScalingInstanceDetails};
use aws_sdk_ec2::error::ProvideErrorMetadata;
use aws_sdk_ec2::operation::describe_instances::DescribeInstancesOutput;
use aws_sdk_ec2::types::{Instance, InstanceStateName, Reservation, Tag};
use aws_smithy_types::retry::RetryConfig;
use gang_aws_sdk::call_error;
use gang_clock::{Clock, Timestamp};
use gang_spi::{Fence, FleetIncarnation, RemovalIntent, RemovalProgress, TerminationMode};
use gang_types::NonZeroDuration;
use opentelemetry::KeyValue;
use opentelemetry::metrics::Counter;

use crate::errors::AwsError;
use crate::mutation::{self, MutationMetrics};

const MARKER_KEY: &str = "gang-retirement";
const MARKER_VALUE: &str = "authorized";

pub(crate) fn identity_mismatch() -> AwsError {
    static MISMATCHES: LazyLock<Counter<u64>> = LazyLock::new(|| {
        opentelemetry::global::meter("gang.control")
            .u64_counter("gang.control.worker.identity_mismatches")
            .build()
    });
    MISMATCHES.add(1, &[KeyValue::new("reason", "provider")]);
    tracing::warn!("worker fleet identity rejected");
    AwsError::RetirementIdentity
}

pub(crate) fn incarnation(instance: &Instance) -> Option<Timestamp> {
    let millis = instance.launch_time()?.to_millis().ok()?;
    Some(Timestamp::from_unix_millis(u64::try_from(millis).ok()?))
}

pub(crate) struct Removal<'a> {
    pub(crate) autoscaling: &'a aws_sdk_autoscaling::Client,
    pub(crate) ec2: &'a aws_sdk_ec2::Client,
    pub(crate) clock: &'a dyn Clock,
    pub(crate) deadline: NonZeroDuration,
    pub(crate) metrics: &'a MutationMetrics,
}

impl Removal<'_> {
    pub(crate) async fn reconcile(
        &self,
        fence: &Fence,
        worker: &FleetIncarnation,
        intent: RemovalIntent,
        owned_group: impl Fn(&str) -> bool,
    ) -> Result<RemovalProgress, AwsError> {
        let id = worker.instance.as_str();
        let member = self.membership(id).await?;
        let observation = self.describe_instance(id).await?;
        let instance = observation.as_ref().and_then(|response| {
            response
                .reservations()
                .iter()
                .flat_map(Reservation::instances)
                .find(|instance| instance.instance_id() == Some(id))
        });
        if let Some(instance) = instance
            && incarnation(instance) != Some(worker.launched_at)
        {
            return Err(identity_mismatch());
        }
        if let Some(member) = member {
            let group = member
                .auto_scaling_group_name()
                .ok_or_else(|| AwsError::malformed("DescribeAutoScalingInstances", "group"))?;
            if !owned_group(group) {
                return Err(identity_mismatch());
            }
            let lifecycle = member
                .lifecycle_state()
                .ok_or_else(|| AwsError::malformed("DescribeAutoScalingInstances", "lifecycle"))?;
            if !matches!(lifecycle, "InService" | "Standby" | "Retained") {
                return Ok(RemovalProgress::Pending);
            }
            let Some(instance) = instance else {
                if observation.is_none() {
                    self.detach(fence, id, group, false).await?;
                }
                return Ok(RemovalProgress::Pending);
            };
            let decrement = lifecycle == "InService"
                && intent.mode == TerminationMode::ScaleIn
                && self.can_decrement(group).await?;
            if !is_gone(instance) {
                self.mark(fence, id).await?;
            }
            self.detach(fence, id, group, decrement).await?;
            return Ok(RemovalProgress::Pending);
        }
        let Some(instance) = instance else {
            return Ok(RemovalProgress::Removed);
        };
        if is_gone(instance) {
            return Ok(RemovalProgress::Removed);
        }
        self.mark(fence, id).await?;
        self.terminate(fence, id).await?;
        Ok(RemovalProgress::Pending)
    }

    async fn membership(&self, id: &str) -> Result<Option<AutoScalingInstanceDetails>, AwsError> {
        let response = self
            .autoscaling
            .describe_auto_scaling_instances()
            .instance_ids(id)
            .send()
            .await
            .map_err(|error| call_error("DescribeAutoScalingInstances", error))?;
        match response.auto_scaling_instances() {
            [] => Ok(None),
            [member] if member.instance_id() == Some(id) => Ok(Some(member.clone())),
            _ => Err(AwsError::malformed(
                "DescribeAutoScalingInstances",
                "exact membership",
            )),
        }
    }

    async fn describe_instance(
        &self,
        id: &str,
    ) -> Result<Option<DescribeInstancesOutput>, AwsError> {
        match self.ec2.describe_instances().instance_ids(id).send().await {
            Ok(response) => Ok(Some(response)),
            Err(error)
                if error
                    .as_service_error()
                    .and_then(ProvideErrorMetadata::code)
                    == Some("InvalidInstanceID.NotFound") =>
            {
                Ok(None)
            }
            Err(error) => Err(call_error("DescribeInstances", error).into()),
        }
    }

    async fn can_decrement(&self, group: &str) -> Result<bool, AwsError> {
        let response = self
            .autoscaling
            .describe_auto_scaling_groups()
            .auto_scaling_group_names(group)
            .send()
            .await
            .map_err(|error| call_error("DescribeAutoScalingGroups", error))?;
        let observed = response
            .auto_scaling_groups()
            .iter()
            .find(|observed| observed.auto_scaling_group_name() == Some(group))
            .ok_or_else(|| AwsError::malformed("DescribeAutoScalingGroups", "retiring group"))?;
        Ok(can_decrement(observed))
    }

    async fn mark(&self, fence: &Fence, id: &str) -> Result<(), AwsError> {
        let request = self
            .ec2
            .create_tags()
            .resources(id)
            .tags(Tag::builder().key(MARKER_KEY).value(MARKER_VALUE).build())
            .customize()
            .config_override(
                aws_sdk_ec2::config::Builder::new().retry_config(RetryConfig::disabled()),
            )
            .send();
        mutation::send(
            self.clock,
            self.deadline,
            fence,
            self.metrics,
            "CreateTags",
            request,
        )
        .await
    }

    async fn detach(
        &self,
        fence: &Fence,
        id: &str,
        group: &str,
        decrement: bool,
    ) -> Result<(), AwsError> {
        let request = self
            .autoscaling
            .detach_instances()
            .auto_scaling_group_name(group)
            .instance_ids(id)
            .should_decrement_desired_capacity(decrement)
            .customize()
            .config_override(
                aws_sdk_autoscaling::config::Builder::new().retry_config(RetryConfig::disabled()),
            )
            .send();
        mutation::send(
            self.clock,
            self.deadline,
            fence,
            self.metrics,
            "DetachInstances",
            request,
        )
        .await
    }

    async fn terminate(&self, fence: &Fence, id: &str) -> Result<(), AwsError> {
        let request = self
            .ec2
            .terminate_instances()
            .instance_ids(id)
            .customize()
            .config_override(
                aws_sdk_ec2::config::Builder::new().retry_config(RetryConfig::disabled()),
            )
            .send();
        mutation::send(
            self.clock,
            self.deadline,
            fence,
            self.metrics,
            "TerminateInstances",
            request,
        )
        .await
    }
}

fn can_decrement(group: &AutoScalingGroup) -> bool {
    let (Some(desired), Some(minimum)) = (group.desired_capacity(), group.min_size()) else {
        return false;
    };
    let live = group
        .instances()
        .iter()
        .filter(|instance| {
            instance.lifecycle_state().is_some_and(|state| {
                matches!(
                    state.as_str(),
                    "InService" | "Pending" | "Pending:Wait" | "Pending:Proceed"
                )
            })
        })
        .count();
    desired > minimum && usize::try_from(desired).is_ok_and(|desired| live <= desired)
}

fn is_gone(instance: &Instance) -> bool {
    matches!(
        instance.state().and_then(|state| state.name()),
        Some(InstanceStateName::ShuttingDown | InstanceStateName::Terminated)
    )
}
