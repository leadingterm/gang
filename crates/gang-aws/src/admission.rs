use aws_sdk_ec2::types::{InstanceStateName, Reservation};
use aws_smithy_types::retry::RetryConfig;
use gang_aws_sdk::call_error;
use gang_clock::Clock;
use gang_spi::{Fence, FleetIncarnation};
use gang_types::{Ec2InstanceArn, FleetName, InstanceId, NonZeroDuration};

use crate::errors::AwsError;
use crate::events::Managed;
use crate::mutation::{self, WriteScope};
use crate::retirement;

pub(crate) struct Admission<'a> {
    pub(crate) autoscaling: &'a aws_sdk_autoscaling::Client,
    pub(crate) ec2: &'a aws_sdk_ec2::Client,
    pub(crate) clock: &'a dyn Clock,
    pub(crate) deadline: NonZeroDuration,
    pub(crate) managed: &'a Managed,
}

impl Admission<'_> {
    pub(crate) async fn admit(
        &self,
        fence: &Fence,
        fleet: &FleetName,
        instance: &InstanceId,
        identity: Option<&Ec2InstanceArn>,
    ) -> Result<FleetIncarnation, AwsError> {
        let membership = self
            .autoscaling
            .describe_auto_scaling_instances()
            .instance_ids(instance.as_str())
            .send()
            .await
            .map_err(|error| call_error("DescribeAutoScalingInstances", error))?;
        let [member] = membership.auto_scaling_instances() else {
            return Err(AwsError::AdmissionPending);
        };
        let Some(group) = member.auto_scaling_group_name() else {
            return Err(AwsError::AdmissionPending);
        };
        if member.instance_id() != Some(instance.as_str())
            || self.managed.fleet(group).as_deref() != Some(fleet.as_str())
        {
            return Err(retirement::identity_mismatch());
        }
        if member.lifecycle_state() != Some("InService")
            || member.health_status() != Some("HEALTHY")
        {
            return Err(AwsError::AdmissionPending);
        }

        let described = self
            .ec2
            .describe_instances()
            .instance_ids(instance.as_str())
            .send()
            .await
            .map_err(|error| call_error("DescribeInstances", error))?;
        if let Some(identity) = identity
            && (identity.instance() != instance
                || !self
                    .ec2
                    .config()
                    .region()
                    .is_some_and(|region| region.as_ref() == identity.region())
                || !described.reservations().iter().any(|reservation| {
                    reservation.owner_id() == Some(identity.account())
                        && reservation
                            .instances()
                            .iter()
                            .any(|entry| entry.instance_id() == Some(instance.as_str()))
                }))
        {
            return Err(retirement::identity_mismatch());
        }
        let Some(current) = described
            .reservations()
            .iter()
            .flat_map(Reservation::instances)
            .find(|current| current.instance_id() == Some(instance.as_str()))
        else {
            return Err(AwsError::AdmissionPending);
        };
        let Some(incarnation) = retirement::incarnation(current) else {
            return Err(AwsError::AdmissionPending);
        };
        if current.state().and_then(|state| state.name()) != Some(&InstanceStateName::Running) {
            return Err(AwsError::AdmissionPending);
        }
        if member.protected_from_scale_in() != Some(true) {
            let request = self
                .autoscaling
                .set_instance_protection()
                .auto_scaling_group_name(group)
                .instance_ids(instance.as_str())
                .protected_from_scale_in(true)
                .customize()
                .config_override(
                    aws_sdk_autoscaling::config::Builder::new()
                        .retry_config(RetryConfig::disabled()),
                )
                .send();
            mutation::send(
                self.clock,
                self.deadline,
                WriteScope::Prepared(fence),
                "SetInstanceProtection",
                request,
            )
            .await?;
        }
        Ok(FleetIncarnation {
            fleet: fleet.clone(),
            instance: instance.clone(),
            launched_at: incarnation,
        })
    }
}
