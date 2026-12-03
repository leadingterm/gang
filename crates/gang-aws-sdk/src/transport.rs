//! Runtime ownership of pooled Smithy transports.

use std::future::{self, Future};
use std::pin::Pin;

use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::connector_metadata::ConnectorMetadata;
use aws_smithy_runtime_api::client::http::{
    HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpClient,
    SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
use aws_smithy_runtime_api::client::result::ConnectorError;
use aws_smithy_runtime_api::client::runtime_components::{
    RuntimeComponents, RuntimeComponentsBuilder,
};
use aws_smithy_types::config_bag::ConfigBag;
use tokio::runtime::Handle;

/// Builds a ring-backed SDK HTTP client without binding it to a runtime.
#[must_use]
pub fn default_http_client() -> SharedHttpClient {
    aws_smithy_http_client::Builder::new()
        .tls_provider(aws_smithy_http_client::tls::Provider::rustls(
            aws_smithy_http_client::tls::rustls_provider::CryptoMode::Ring,
        ))
        .build_https()
}

/// Runs a client's connector calls and polls in `owner`'s runtime context.
#[must_use]
pub fn http_client_on(owner: Handle, inner: SharedHttpClient) -> SharedHttpClient {
    SharedHttpClient::new(OwnedClient { inner, owner })
}

/// Builds separate pools for two runtimes, selecting by the runtime making each request.
/// Calls from other runtimes fail closed instead of borrowing another runtime's pool.
#[must_use]
pub fn http_client_for_runtimes(first: Handle, second: Handle) -> SharedHttpClient {
    SharedHttpClient::new(RuntimeClients {
        clients: [
            OwnedClient {
                inner: default_http_client(),
                owner: first,
            },
            OwnedClient {
                inner: default_http_client(),
                owner: second,
            },
        ],
    })
}

#[derive(Debug)]
struct OwnedClient {
    inner: SharedHttpClient,
    owner: Handle,
}

impl HttpClient for OwnedClient {
    fn http_connector(
        &self,
        settings: &HttpConnectorSettings,
        components: &RuntimeComponents,
    ) -> SharedHttpConnector {
        let _entered = self.owner.enter();
        SharedHttpConnector::new(OwnedConnector {
            inner: self.inner.http_connector(settings, components),
            owner: self.owner.clone(),
        })
    }

    fn validate_base_client_config(
        &self,
        components: &RuntimeComponentsBuilder,
        config: &ConfigBag,
    ) -> Result<(), BoxError> {
        self.inner.validate_base_client_config(components, config)
    }

    fn validate_final_config(
        &self,
        components: &RuntimeComponents,
        config: &ConfigBag,
    ) -> Result<(), BoxError> {
        self.inner.validate_final_config(components, config)
    }

    fn connector_metadata(&self) -> Option<ConnectorMetadata> {
        self.inner.connector_metadata()
    }
}

#[derive(Debug)]
struct OwnedConnector {
    inner: SharedHttpConnector,
    owner: Handle,
}

impl HttpConnector for OwnedConnector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let mut response = {
            let _entered = self.owner.enter();
            self.inner.call(request)
        };
        let owner = self.owner.clone();
        HttpConnectorFuture::new(future::poll_fn(move |context| {
            // Hyper spawns drivers and registers sockets while the connector is polled.
            // Enter only for this poll: the request remains cancellation-owned by its caller.
            let _entered = owner.enter();
            Pin::new(&mut response).poll(context)
        }))
    }
}

#[derive(Debug)]
struct RuntimeClients {
    clients: [OwnedClient; 2],
}

impl HttpClient for RuntimeClients {
    fn http_connector(
        &self,
        settings: &HttpConnectorSettings,
        components: &RuntimeComponents,
    ) -> SharedHttpConnector {
        let owner = Handle::try_current().ok().map(|handle| handle.id());
        for client in &self.clients {
            if Some(client.owner.id()) == owner {
                return client.http_connector(settings, components);
            }
        }
        SharedHttpConnector::new(ForeignRuntime)
    }

    fn validate_base_client_config(
        &self,
        components: &RuntimeComponentsBuilder,
        config: &ConfigBag,
    ) -> Result<(), BoxError> {
        self.clients[0].validate_base_client_config(components, config)
    }

    fn validate_final_config(
        &self,
        components: &RuntimeComponents,
        config: &ConfigBag,
    ) -> Result<(), BoxError> {
        self.clients[0].validate_final_config(components, config)
    }

    fn connector_metadata(&self) -> Option<ConnectorMetadata> {
        self.clients[0].connector_metadata()
    }
}

#[derive(Debug, thiserror::Error)]
#[error("http transport called outside its configured runtimes")]
struct ForeignRuntime;

impl HttpConnector for ForeignRuntime {
    fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
        HttpConnectorFuture::ready(Err(ConnectorError::user(Box::new(Self))))
    }
}
