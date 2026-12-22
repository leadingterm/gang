//! The wire form of the scaling events the ledger records.

use gang_spi::{RecordedScalingEvent, ScalingEventKind};
use gang_types::ScalingCause;
use gang_wire::name::{self, Events, Fleets, Instances, Workers};
use gang_wire::{Cause, Event, EventChange};

const REASON_PREFIX: &str = "reason=";

/// Whether a stored `cause` column can hold a decision cause.
///
/// The column's vocabulary is frozen by the oldest controller a rollback may reach, which fails
/// to decode a value it does not know. Every cause added since lives in the decision detail
/// instead, so a new cause is a deliberate choice here and never a silent storage change.
fn stored_in_cause_column(cause: ScalingCause) -> bool {
    match cause {
        ScalingCause::Demand
        | ScalingCause::Minimum
        | ScalingCause::IdleTimeout
        | ScalingCause::Utilization
        | ScalingCause::Orphan
        | ScalingCause::DrainFinished
        | ScalingCause::MaxDrainWait => true,
        ScalingCause::VersionSkew
        | ScalingCause::SpotInterruption
        | ScalingCause::RebalanceRecommendation
        | ScalingCause::Retirement
        | ScalingCause::BackfillFence => false,
    }
}

/// Persists a cause outside the `cause` column in the extensible decision detail, so an older
/// controller reads the audit log without error after a rollback. A scale-out keeps the nearest
/// older cause; a drain has none.
pub(crate) fn encode_detail_cause(event: &mut gang_spi::ScalingAuditEvent) {
    let Some(cause) = event.cause.filter(|cause| !stored_in_cause_column(*cause)) else {
        return;
    };
    let reason = format!("{REASON_PREFIX}{}", cause.as_str());
    event.cause = match &mut event.kind {
        ScalingEventKind::ScaledOut { detail, .. } => {
            *detail = Some(prefixed(&reason, detail.take()));
            Some(ScalingCause::Demand)
        }
        ScalingEventKind::DrainStarted { detail, .. } => {
            *detail = Some(prefixed(&reason, detail.take()));
            None
        }
        _ => None,
    };
}

fn prefixed(reason: &str, detail: Option<String>) -> String {
    match detail {
        Some(detail) => format!("{reason} {detail}"),
        None => reason.to_owned(),
    }
}

/// The cause a decision detail carries outside the `cause` column.
pub(crate) fn detail_cause(detail: &str) -> Option<ScalingCause> {
    detail
        .split_ascii_whitespace()
        .next()?
        .strip_prefix(REASON_PREFIX)?
        .parse()
        .ok()
        .filter(|cause| !stored_in_cause_column(*cause))
}

/// The wire form of one recorded scaling event.
pub(crate) fn wire_event(recorded: RecordedScalingEvent) -> Event {
    let RecordedScalingEvent { seq, event } = recorded;
    let detail_cause = match &event.kind {
        ScalingEventKind::ScaledOut {
            detail: Some(detail),
            ..
        }
        | ScalingEventKind::DrainStarted {
            detail: Some(detail),
            ..
        } => detail_cause(detail),
        _ => None,
    };
    let cause = detail_cause.or(event.cause).map(Cause::from);
    let public_detail = |detail: Option<String>| {
        if detail_cause.is_none() {
            return detail;
        }
        detail.and_then(|detail| {
            let text = detail
                .split_once(char::is_whitespace)
                .map_or("", |(_, rest)| rest)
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
    use gang_types::{FleetName, WorkerId};

    use super::*;

    /// The causes a controller of the oldest release a rollback may reach decodes from the
    /// `cause` column; any other stored value is a decode error there.
    const N_MINUS_ONE_STORED_CAUSES: [&str; 7] = [
        "demand",
        "minimum",
        "idle_timeout",
        "utilization",
        "orphan",
        "drain_finished",
        "max_drain_wait",
    ];

    fn drain(
        cause: ScalingCause,
        detail: Option<&str>,
    ) -> gang_testkit::TestResult<ScalingAuditEvent> {
        Ok(ScalingAuditEvent {
            at: Timestamp::UNIX_EPOCH,
            fleet: FleetName::try_new("workers")?,
            kind: ScalingEventKind::DrainStarted {
                worker: WorkerId::try_new("i-0abc-6c5e4f3a-9b1d-4e2a-8f7c-000000000001")?,
                detail: detail.map(str::to_owned),
            },
            cause: Some(cause),
        })
    }

    fn scale_out(cause: ScalingCause) -> gang_testkit::TestResult<ScalingAuditEvent> {
        Ok(ScalingAuditEvent {
            at: Timestamp::UNIX_EPOCH,
            fleet: FleetName::try_new("workers")?,
            kind: ScalingEventKind::ScaledOut {
                from: 12,
                to: 13,
                detail: Some("capacity=12".to_owned()),
            },
            cause: Some(cause),
        })
    }

    fn wire(event: ScalingAuditEvent) -> Event {
        wire_event(RecordedScalingEvent {
            seq: ScalingEventSeq::new(1),
            event,
        })
    }

    #[test]
    fn every_cause_is_stored_in_a_form_an_older_controller_decodes() -> gang_testkit::TestResult {
        for cause in ScalingCause::ALL {
            for mut event in [drain(cause, None)?, scale_out(cause)?] {
                encode_detail_cause(&mut event);
                if let Some(stored) = event.cause {
                    assert!(
                        N_MINUS_ONE_STORED_CAUSES.contains(&stored.as_str()),
                        "{cause} stored as {stored}, which an older controller cannot decode",
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn every_cause_survives_the_stored_round_trip() -> gang_testkit::TestResult {
        for cause in ScalingCause::ALL {
            let mut event = drain(cause, None)?;
            encode_detail_cause(&mut event);
            let wire = wire(event);
            assert_eq!(wire.cause, Some(Cause::from(cause)), "{cause}");
            assert_eq!(
                wire.change,
                EventChange::DrainStarted {
                    worker: name::of::<Workers>(&WorkerId::try_new(
                        "i-0abc-6c5e4f3a-9b1d-4e2a-8f7c-000000000001"
                    )?),
                    detail: None,
                },
                "{cause} leaks its storage encoding into the public detail",
            );
        }
        Ok(())
    }

    #[test]
    fn scale_out_keeps_its_detail_beside_a_detail_cause() -> gang_testkit::TestResult {
        let mut event = scale_out(ScalingCause::VersionSkew)?;
        encode_detail_cause(&mut event);
        assert_eq!(event.cause, Some(ScalingCause::Demand));
        let wire = wire(event);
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

    #[test]
    fn a_drain_decision_detail_follows_the_stored_reason() -> gang_testkit::TestResult {
        let mut event = drain(ScalingCause::VersionSkew, Some("zero_overhead=true"))?;
        encode_detail_cause(&mut event);
        assert_eq!(event.cause, None);
        let wire = wire(event);
        assert_eq!(wire.cause, Some(Cause::VersionSkew));
        let EventChange::DrainStarted { detail, .. } = wire.change else {
            return Err("expected a drain".into());
        };
        assert_eq!(detail.as_deref(), Some("zero_overhead=true"));
        Ok(())
    }

    #[test]
    fn a_row_recorded_for_a_rebalance_recommendation_still_decodes() -> gang_testkit::TestResult {
        let stored = ScalingAuditEvent {
            at: Timestamp::UNIX_EPOCH,
            fleet: FleetName::try_new("workers")?,
            kind: ScalingEventKind::DrainStarted {
                worker: WorkerId::try_new("i-0abc-6c5e4f3a-9b1d-4e2a-8f7c-000000000001")?,
                detail: Some("reason=rebalance_recommendation".to_owned()),
            },
            cause: None,
        };
        let wire = wire(stored);
        assert_eq!(wire.cause, Some(Cause::RebalanceRecommendation));
        let EventChange::DrainStarted { detail, .. } = wire.change else {
            return Err("expected a drain".into());
        };
        assert_eq!(detail, None);
        Ok(())
    }

    #[test]
    fn a_reason_of_the_cause_column_is_not_a_detail_cause() {
        assert_eq!(detail_cause("reason=demand"), None);
        assert_eq!(detail_cause("reason=unknown"), None);
        assert_eq!(detail_cause("capacity=12"), None);
    }
}
