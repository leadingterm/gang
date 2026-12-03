use std::future::Future;

use aws_smithy_runtime_api::client::{orchestrator::HttpResponse, result::SdkError};
use aws_smithy_types::error::metadata::ProvideErrorMetadata;
use gang_aws_sdk::call_error;
use gang_clock::Clock;
use gang_spi::{Fence, Held, LeaseLapsed, RunError};
use gang_types::NonZeroDuration;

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

pub(crate) async fn send<T, E>(
    clock: &dyn Clock,
    deadline: NonZeroDuration,
    scope: WriteScope<'_>,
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
        let elapsed = clock
            .monotonic()
            .saturating_duration_since(started)
            .as_millis();
        let elapsed_ms = u64::try_from(elapsed).unwrap_or(u64::MAX);
        let latency_bucket_ms = elapsed_ms.checked_next_power_of_two().unwrap_or(u64::MAX);
        let outcome = match &result {
            Ok(()) => "ok",
            Err(AwsError::UnknownMutation { .. }) => "unknown",
            Err(_) => "failed",
        };
        tracing::info!(
            operation,
            outcome,
            elapsed_ms,
            latency_bucket_ms,
            fleet_mutation_dispatches = 1
        );
    }
    result
}
