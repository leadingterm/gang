//! Shared AWS SDK configuration.
//!
//! Every AWS client using this loader is built from one explicit HTTP client backed by ring. The SDK's
//! default client would link a second TLS crypto provider (aws-lc) next to the rest of the binary,
//! so the TLS provider is pinned here instead.

use aws_config::{BehaviorVersion, SdkConfig};
use aws_smithy_runtime_api::client::http::SharedHttpClient;
use aws_smithy_types::retry::RetryConfig;
use aws_smithy_types::timeout::TimeoutConfig;

use crate::transport;
use crate::{ClientSettings, Region};

/// HTTP client using ring and the platform trust store, owned by the current runtime.
///
/// # Panics
/// Panics when called outside a Tokio runtime; use [`crate::http_client_on`] with an explicit
/// handle and HTTP client when constructing clients outside their owner runtime.
#[must_use]
pub fn http_client() -> SharedHttpClient {
    transport::http_client_on(
        tokio::runtime::Handle::current(),
        transport::default_http_client(),
    )
}

/// SDK config loader with `region`, the timeouts and retries from `client`, and the shared HTTP
/// client.
#[must_use]
pub fn loader(region: &Region, client: &ClientSettings) -> aws_config::ConfigLoader {
    let mut timeout = TimeoutConfig::builder()
        .connect_timeout(client.connect_timeout.get())
        .operation_timeout(client.request_timeout.get());
    if client.max_attempts.get() > 1 {
        timeout = timeout.operation_attempt_timeout(client.request_timeout.get() / 2);
    }
    aws_config::defaults(BehaviorVersion::latest())
        .region(aws_config::Region::new(region.as_str().to_owned()))
        .http_client(http_client())
        .timeout_config(timeout.build())
        .retry_config(
            RetryConfig::standard()
                .with_max_attempts(client.max_attempts.get())
                .with_initial_backoff(client.retry_initial_backoff.get())
                .with_max_backoff(client.retry_max_backoff.get()),
        )
}

/// Loads the SDK config for `region` with the settings in `client`.
pub async fn load(region: &Region, client: &ClientSettings) -> SdkConfig {
    loader(region, client).load().await
}
