//! The wire form of the scaling events the ledger records.

use gang_spi::{RecordedScalingEvent, ScalingEventKind};
use gang_types::ScalingCause;
use gang_wire::name::{self, Events, Fleets, Instances, Workers};
use gang_wire::{Cause, Event, EventChange};

const ROLLOUT_DETAIL: &str = "reason=version_skew";

/// Persists the rollout reason in the extensible decision detail so N-1 can read the audit log.
pub(crate) fn encode_rollout_cause(event: &mut gang_spi::ScalingAuditEvent) {
    if event.cause != Some(ScalingCause::VersionSkew) {
        return;
    }
    event.cause = match &mut event.kind {
        ScalingEventKind::ScaledOut { detail, .. } => {
            *detail = Some(match detail.take() {
                Some(detail) => format!("{ROLLOUT_DETAIL} {detail}"),
                None => ROLLOUT_DETAIL.to_owned(),
            });
            Some(ScalingCause::Demand)
        }
        ScalingEventKind::DrainStarted { detail, .. } => {
            *detail = Some(ROLLOUT_DETAIL.to_owned());
            None
        }
        _ => None,
    };
}

/// The wire form of one recorded scaling event.
pub(crate) fn wire_event(recorded: RecordedScalingEvent) -> Event {
    let RecordedScalingEvent { seq, event } = recorded;
    let cause = match &event.kind {
        ScalingEventKind::ScaledOut {
            detail: Some(detail),
            ..
        }
        | ScalingEventKind::DrainStarted {
            detail: Some(detail),
            ..
        } if detail.split_ascii_whitespace().next() == Some(ROLLOUT_DETAIL) => {
            Some(Cause::VersionSkew)
        }
        _ => event.cause.map(Cause::from),
    };
    let public_detail = |detail: Option<String>| {
        if cause != Some(Cause::VersionSkew) {
            return detail;
        }
        detail.and_then(|detail| {
            let text = detail
                .strip_prefix(ROLLOUT_DETAIL)
                .unwrap_or(&detail)
                .trim_start();
            (!text.is_empty()).then(|| text.to_owned())
        })
    };
    let change = match event.kind {
        ScalingEventKind::ScaledOut { from, to, detail } => EventChange::ScaledOut {
            from,
            to,
            detail: public_detail(detail),
        },
        ScalingEventKind::LaunchFailed { from, to, reason } => {
            EventChange::LaunchFailed { from, to, reason }
        }
        ScalingEventKind::Withdrawn { from, to } => EventChange::Withdrawn { from, to },
        ScalingEventKind::DrainStarted { worker, detail } => EventChange::DrainStarted {
            worker: name::of::<Workers>(&worker),
            detail: public_detail(detail),
        },
        ScalingEventKind::DrainCancelled { worker } => EventChange::DrainCancelled {
            worker: name::of::<Workers>(&worker),
        },
        ScalingEventKind::Terminated { instance } => EventChange::Terminated {
            instance: name::of::<Instances>(&instance),
        },
        ScalingEventKind::ExitedEarly { instance, failure } => EventChange::ExitedEarly {
            instance: name::of::<Instances>(&instance),
            failure,
        },
        ScalingEventKind::WorkerRegistered { worker } => EventChange::WorkerRegistered {
            worker: name::of::<Workers>(&worker),
        },
        ScalingEventKind::WorkerDeregistered { worker } => EventChange::WorkerDeregistered {
            worker: name::of::<Workers>(&worker),
        },
    };
    Event {
        name: name::of::<Events>(&seq.get()),
        create_time: event.at,
        fleet: name::of::<Fleets>(&event.fleet),
        cause,
        change,
    }
}

#[cfg(test)]
mod tests {
    use gang_clock::Timestamp;
    use gang_spi::{ScalingAuditEvent, ScalingEventSeq};
    use gang_types::FleetName;

    use super::*;

    #[test]
    fn rollout_audit_uses_a_backward_readable_cause() -> gang_testkit::TestResult {
        let mut event = ScalingAuditEvent {
            at: Timestamp::UNIX_EPOCH,
            fleet: FleetName::try_new("workers")?,
            kind: ScalingEventKind::ScaledOut {
                from: 12,
                to: 13,
                detail: Some("capacity=12".to_owned()),
            },
            cause: Some(ScalingCause::VersionSkew),
        };
        encode_rollout_cause(&mut event);
        assert_eq!(event.cause, Some(ScalingCause::Demand));
        let wire = wire_event(RecordedScalingEvent {
            seq: ScalingEventSeq::new(1),
            event,
        });
        assert_eq!(wire.cause, Some(Cause::VersionSkew));
        assert_eq!(
            wire.change,
            EventChange::ScaledOut {
                from: 12,
                to: 13,
                detail: Some("capacity=12".to_owned())
            }
        );
        Ok(())
    }
}
