use std::future::Future;

use aws_smithy_runtime_api::client::{orchestrator::HttpResponse, result::SdkError};
use aws_smithy_types::error::metadata::ProvideErrorMetadata;
use gang_aws_sdk::call_error;
use gang_clock::Clock;
use gang_spi::{Fence, Held, LeaseLapsed, RunError};
use gang_types::NonZeroDuration;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram};

use crate::errors::AwsError;

#[derive(Clone, Copy)]
pub(crate) enum WriteScope<'a> {
    Prepared(&'a Fence),
    Held(&'a Held),
}

impl<'a> From<&'a Held> for WriteScope<'a> {
    fn from(held: &'a Held) -> Self {
        Self::Held(held)
    }
}

pub(crate) struct MutationMetrics {
    latency: Histogram<f64>,
    step_outcomes: Counter<u64>,
    safety_pauses: Counter<u64>,
}

impl MutationMetrics {
    pub(crate) fn new() -> Self {
        let meter = opentelemetry::global::meter("gang.control");
        Self {
            latency: meter
                .f64_histogram("gang.control.fleet_mutation.duration")
                .with_unit("s")
                .with_boundaries(vec![
                    0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 3.0, 5.0, 10.0,
                ])
                .build(),
            step_outcomes: meter.u64_counter("gang.control.step.outcomes").build(),
            safety_pauses: meter
                .u64_counter("gang.control.fleet_mutation.pauses")
                .build(),
        }
    }

    pub(crate) fn reconciled(&self, action: &'static str) {
        self.step_outcomes.add(
            1,
            &[
                KeyValue::new("action", action),
                KeyValue::new("outcome", "unknown_reconciled"),
                KeyValue::new("reason", "fresh_provider_state"),
            ],
        );
    }

    pub(crate) fn paused(&self, reason: &'static str) {
        self.safety_pauses
            .add(1, &[KeyValue::new("reason", reason)]);
    }

    fn observe(&self, seconds: f64, action: &'static str, outcome: &'static str) {
        self.latency.record(
            seconds,
            &[
                KeyValue::new("action", action),
                KeyValue::new("outcome", outcome),
            ],
        );
    }
}

pub(crate) async fn send<T, E>(
    clock: &dyn Clock,
    deadline: NonZeroDuration,
    scope: WriteScope<'_>,
    metrics: &MutationMetrics,
    operation: &'static str,
    request: impl Future<Output = Result<T, SdkError<E, HttpResponse>>> + Send,
) -> Result<(), AwsError>
where
    E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    let mut started = None;
    let invoke = async |held: &Held| {
        held.check()?;
        started = Some(clock.monotonic());
        match Clock::timeout(&clock, deadline.get(), request).await {
            Ok(Ok(_)) => Ok(()),
            Err(error) => Err(AwsError::UnknownMutation {
                operation,
                source: Box::new(error),
            }),
            Ok(Err(error)) => {
                let ambiguous = matches!(
                    &error,
                    SdkError::TimeoutError(_)
                        | SdkError::DispatchFailure(_)
                        | SdkError::ResponseError(_)
                ) || error
                    .raw_response()
                    .is_some_and(|response| response.status().as_u16() >= 500);
                let source = call_error(operation, error);
                if ambiguous {
                    return Err(AwsError::UnknownMutation {
                        operation,
                        source: Box::new(source),
                    });
                }
                Err(source.into())
            }
        }
    };
    let result = match scope {
        WriteScope::Prepared(fence) => match fence.run_with_timeout(deadline, invoke).await {
            Ok(()) => Ok(()),
            Err(RunError::Failed(error)) => Err(error),
            Err(RunError::Overran(elapsed)) => Err(AwsError::UnknownMutation {
                operation,
                source: Box::new(elapsed),
            }),
            Err(RunError::Lapsed(error)) if started.is_some() => Err(AwsError::UnknownMutation {
                operation,
                source: Box::new(error),
            }),
            Err(RunError::Lapsed(_)) => Err(LeaseLapsed.into()),
        },
        WriteScope::Held(held) => invoke(held).await,
    };
    if let Some(started) = started {
        let elapsed = clock.monotonic().saturating_duration_since(started);
        let outcome = match &result {
            Ok(()) => "ok",
            Err(AwsError::UnknownMutation { .. }) => "unknown",
            Err(_) => "failed",
        };
        metrics.observe(elapsed.as_secs_f64(), operation, outcome);
    }
    result
}
