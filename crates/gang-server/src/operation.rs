//! Public read-only operation attribution projection.

use std::sync::Arc;

use futures::future::BoxFuture;
use gang_spi::{
    AttemptAttribution, AttemptOutcome, InputHydration, InputSource, OperationAttribution, Phase,
};
use gang_types::OperationId;
use gang_wire::name;
use gang_wire::{
    OperationAttempt, OperationOutcome, OperationPhases, StagingSource, StagingTelemetry,
};

pub(crate) type OperationLookup = Arc<
    dyn Fn(
            OperationId,
        ) -> BoxFuture<'static, Result<Option<OperationAttribution>, gang_spi::PortError>>
        + Send
        + Sync,
>;

#[cfg(test)]
pub(crate) fn empty_lookup() -> OperationLookup {
    Arc::new(|_| Box::pin(async { Ok(None) }))
}

pub(crate) fn view(
    name: String,
    attribution: OperationAttribution,
) -> gang_wire::OperationAttribution {
    gang_wire::OperationAttribution {
        name,
        action_digest: attribution.action_digest.to_string(),
        build: attribution.build.as_ref().map(name::of::<name::Builds>),
        target: attribution.target.map(|target| target.to_string()),
        mnemonic: attribution.mnemonic.map(|mnemonic| mnemonic.to_string()),
        queued_at: attribution.queued_at,
        completed_at: attribution.completed_at,
        attempts: attribution.attempts.iter().map(attempt_view).collect(),
        discarded_attempts: attribution.discarded_attempts,
    }
}

fn attempt_view(attempt: &AttemptAttribution) -> OperationAttempt {
    OperationAttempt {
        id: attempt.id.to_string(),
        worker: name::of::<name::Workers>(&attempt.worker),
        dispatched_at: attempt.dispatched_at,
        accepted_at: attempt.accepted_at,
        finished_at: attempt.finished_at,
        phases: OperationPhases {
            queued_millis: millis(attempt.times.queued),
            input_fetch_millis: millis(attempt.times.input_fetch),
            executing_millis: millis(attempt.times.executing),
            output_upload_millis: millis(attempt.times.output_upload),
        },
        outcome: outcome(attempt.outcome),
        input_fetch: attempt.input_fetch.map(staging),
    }
}

fn millis(phase: Option<Phase>) -> Option<u64> {
    phase.map(|phase| u64::try_from(phase.duration().as_millis()).unwrap_or(u64::MAX))
}

const fn outcome(attempt: AttemptOutcome) -> OperationOutcome {
    match attempt {
        AttemptOutcome::ExitCode(code) => OperationOutcome::ExitCode { code },
        AttemptOutcome::Deadline => OperationOutcome::Deadline,
        AttemptOutcome::Cancelled => OperationOutcome::Cancelled,
        AttemptOutcome::ResourceLimit => OperationOutcome::ResourceLimit,
        AttemptOutcome::Infrastructure(code) => OperationOutcome::Infrastructure { code },
        AttemptOutcome::WorkerLost => OperationOutcome::WorkerLost,
        AttemptOutcome::AckTimeout => OperationOutcome::AckTimeout,
    }
}

const fn staging(staging: InputHydration) -> StagingTelemetry {
    StagingTelemetry {
        local_blobs: staging.local_blobs,
        local_bytes: staging.local_bytes,
        remote_blobs: staging.remote_blobs,
        remote_bytes: staging.remote_bytes,
        relayed_blobs: staging.relayed_blobs,
        relayed_bytes: staging.relayed_bytes,
        source: match staging.source {
            InputSource::Unknown => StagingSource::Unknown,
            InputSource::Direct => StagingSource::Direct,
            InputSource::Controller => StagingSource::Controller,
        },
    }
}
