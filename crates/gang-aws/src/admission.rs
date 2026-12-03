use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use gang_clock::{Tick, Timestamp};
use gang_spi::FleetIncarnation;
use gang_types::{Ec2InstanceArn, FleetName, InstanceId};
use parking_lot::RwLock;

use crate::errors::AwsError;
use crate::retirement;

#[derive(Default)]
pub(crate) struct Admission {
    fleets: RwLock<HashMap<FleetName, Census>>,
}

pub(crate) struct Census {
    pub(crate) observed: Tick,
    pub(crate) members: HashMap<InstanceId, Member>,
}

pub(crate) struct Member {
    pub(crate) launch: Option<Timestamp>,
    pub(crate) account: Option<Arc<str>>,
    pub(crate) ready: bool,
    pub(crate) protected: bool,
}

impl Admission {
    pub(crate) fn observe(&self, fleet: &FleetName, census: Census) {
        self.fleets.write().insert(fleet.clone(), census);
    }

    pub(crate) fn confirms_absent(
        &self,
        incarnation: &FleetIncarnation,
        now: Tick,
        freshness: Duration,
    ) -> bool {
        let fleets = self.fleets.read();
        fleets.get(&incarnation.fleet).is_some_and(|census| {
            now.saturating_duration_since(census.observed) <= freshness
                && census
                    .members
                    .get(&incarnation.instance)
                    .is_none_or(|member| {
                        member
                            .launch
                            .is_some_and(|launch| launch != incarnation.launched_at)
                    })
        })
    }

    pub(crate) fn admit(
        &self,
        fleet: &FleetName,
        instance: &InstanceId,
        identity: Option<&Ec2InstanceArn>,
        region: Option<&str>,
        now: Tick,
        freshness: Duration,
    ) -> Result<FleetIncarnation, AwsError> {
        let fleets = self.fleets.read();
        let census = fleets.get(fleet).ok_or(AwsError::AdmissionPending)?;
        if now.saturating_duration_since(census.observed) > freshness {
            return Err(AwsError::AdmissionPending);
        }
        let member = census
            .members
            .get(instance)
            .ok_or(AwsError::AdmissionPending)?;
        if let Some(identity) = identity
            && (identity.instance() != instance
                || region != Some(identity.region())
                || member.account.as_deref() != Some(identity.account()))
        {
            return Err(retirement::identity_mismatch());
        }
        let launched_at = member.launch.ok_or(AwsError::AdmissionPending)?;
        if !member.ready || !member.protected {
            return Err(AwsError::AdmissionPending);
        }
        Ok(FleetIncarnation {
            fleet: fleet.clone(),
            instance: instance.clone(),
            launched_at,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_requires_a_fresh_exact_and_protected_membership() -> gang_testkit::TestResult {
        let admission = Admission::default();
        let fleet = FleetName::try_new("workers")?;
        let instance = InstanceId::try_new("i-1234abcd")?;
        let arn =
            Ec2InstanceArn::try_from("arn:aws:ec2:eu-north-1:123456789012:instance/i-1234abcd")?;
        let foreign =
            Ec2InstanceArn::try_from("arn:aws:ec2:eu-north-1:123456789013:instance/i-1234abcd")?;
        let now = Tick::ORIGIN;
        let freshness = Duration::from_secs(5);
        let launch = Timestamp::from_unix_millis(12_345);
        let publish = |protected, launch| {
            admission.observe(
                &fleet,
                Census {
                    observed: now,
                    members: [(
                        instance.clone(),
                        Member {
                            launch,
                            account: Some(Arc::from(arn.account())),
                            ready: true,
                            protected,
                        },
                    )]
                    .into(),
                },
            )
        };
        publish(false, Some(launch));
        assert!(matches!(
            admission.admit(
                &fleet,
                &instance,
                Some(&arn),
                Some(arn.region()),
                now,
                freshness
            ),
            Err(AwsError::AdmissionPending)
        ));
        publish(true, None);
        assert!(matches!(
            admission.admit(
                &fleet,
                &instance,
                Some(&arn),
                Some(arn.region()),
                now,
                freshness
            ),
            Err(AwsError::AdmissionPending)
        ));
        publish(true, Some(launch));
        assert!(matches!(
            admission.admit(
                &fleet,
                &instance,
                Some(&foreign),
                Some(arn.region()),
                now,
                freshness
            ),
            Err(AwsError::RetirementIdentity)
        ));
        assert!(matches!(
            admission.admit(
                &fleet,
                &instance,
                Some(&arn),
                Some("us-east-1"),
                now,
                freshness
            ),
            Err(AwsError::RetirementIdentity)
        ));
        assert!(matches!(
            admission.admit(
                &fleet,
                &instance,
                Some(&arn),
                Some(arn.region()),
                now + Duration::from_secs(6),
                freshness
            ),
            Err(AwsError::AdmissionPending)
        ));
        for identity in [None, Some(&arn)] {
            assert_eq!(
                admission
                    .admit(
                        &fleet,
                        &instance,
                        identity,
                        Some(arn.region()),
                        now,
                        freshness
                    )?
                    .launched_at,
                launch
            );
        }
        Ok(())
    }
}
