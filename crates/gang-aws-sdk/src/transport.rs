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

/// Builds a ring-backed HTTP pool whose I/O and connection drivers belong to `owner`.
/// Requests may originate on another runtime without transferring ownership of pooled sockets.
#[must_use]
pub fn http_client_on(owner: Handle) -> SharedHttpClient {
    SharedHttpClient::new(OwnedClient::new(owner))
}

/// Builds separate pools for two runtimes, selecting by the runtime making each request.
/// Calls from other runtimes fail closed instead of borrowing another runtime's pool.
#[must_use]
pub fn http_client_for_runtimes(first: Handle, second: Handle) -> SharedHttpClient {
    SharedHttpClient::new(RuntimeClients {
        clients: [OwnedClient::new(first), OwnedClient::new(second)],
    })
}

#[derive(Debug)]
struct OwnedClient {
    inner: SharedHttpClient,
    owner: Handle,
}

impl OwnedClient {
    fn new(owner: Handle) -> Self {
        let inner = aws_smithy_http_client::Builder::new()
            .tls_provider(aws_smithy_http_client::tls::Provider::rustls(
                aws_smithy_http_client::tls::rustls_provider::CryptoMode::Ring,
            ))
            .build_https();
        Self { inner, owner }
    }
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

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::future::{self, Future};
    use std::pin::Pin;
    use std::sync::mpsc;
    use std::time::Duration;

    use aws_smithy_runtime_api::client::http::{
        HttpClient as _, HttpConnector, HttpConnectorFuture, HttpConnectorSettings,
        SharedHttpConnector, http_client_fn,
    };
    use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
    use aws_smithy_runtime_api::client::runtime_components::RuntimeComponentsBuilder;
    use aws_smithy_types::body::SdkBody;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::runtime::{Handle, Id};

    use super::OwnedClient;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Operation {
        Call,
        Poll,
    }

    #[derive(Debug)]
    struct RecordingConnector {
        inner: SharedHttpConnector,
        events: mpsc::Sender<(Operation, Id)>,
    }

    impl HttpConnector for RecordingConnector {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            let _ = self.events.send((Operation::Call, Handle::current().id()));
            let mut response = self.inner.call(request);
            let events = self.events.clone();
            HttpConnectorFuture::new(future::poll_fn(move |context| {
                let _ = events.send((Operation::Poll, Handle::current().id()));
                Pin::new(&mut response).poll(context)
            }))
        }
    }

    #[test]
    fn connector_call_and_polls_use_owner_runtime() -> Result<(), Box<dyn Error>> {
        let control = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let data = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let control_id = control.handle().id();
        let data_id = data.handle().id();
        let (events, recorded) = mpsc::channel();
        let tls = aws_smithy_http_client::tls::TlsContext::builder()
            .with_trust_store(aws_smithy_http_client::tls::TrustStore::empty())
            .build()?;
        let sdk = aws_smithy_http_client::Builder::new()
            .tls_provider(aws_smithy_http_client::tls::Provider::rustls(
                aws_smithy_http_client::tls::rustls_provider::CryptoMode::Ring,
            ))
            .tls_context(tls)
            .build_https();
        let inner = http_client_fn(move |settings, components| {
            SharedHttpConnector::new(RecordingConnector {
                inner: sdk.http_connector(settings, components),
                events: events.clone(),
            })
        });
        let client = OwnedClient {
            inner,
            owner: control.handle().clone(),
        };
        let mut components = RuntimeComponentsBuilder::for_tests();
        components.set_time_source(None);
        components.set_sleep_impl(None);
        let components = components.build()?;
        let connector =
            client.http_connector(&HttpConnectorSettings::builder().build(), &components);
        control.block_on(async {
            tokio::time::timeout(Duration::from_secs(15), async {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
                let address = listener.local_addr()?;
                let server = tokio::spawn(async move {
                    let (mut socket, _) = listener.accept().await?;
                    let mut request = [0; 1024];
                    let mut used = 0;
                    loop {
                        let read = socket.read(&mut request[used..]).await?;
                        assert!(read > 0, "expected a complete HTTP request");
                        used += read;
                        if request[..used].ends_with(b"\r\n\r\n") {
                            break;
                        }
                        assert!(used < request.len(), "HTTP request exceeded the buffer");
                    }
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                        .await
                });
                let mut request = HttpRequest::new(SdkBody::empty());
                request.set_uri(format!("http://{address}/"))?;
                let response = data
                    .spawn(async move { connector.call(request).await })
                    .await??;
                assert_eq!(response.status().as_u16(), 200);
                server.await??;
                Ok::<(), Box<dyn Error>>(())
            })
            .await?
        })?;
        let events: Vec<_> = recorded.try_iter().collect();
        assert!(
            events
                .iter()
                .any(|(operation, _)| *operation == Operation::Call),
            "missing connector call"
        );
        assert!(
            events
                .iter()
                .any(|(operation, _)| *operation == Operation::Poll),
            "missing connector poll"
        );
        assert!(
            events.iter().all(|(_, id)| *id == control_id),
            "connector call or poll did not run on the control runtime: {events:?}"
        );
        assert!(events.iter().all(|(_, id)| *id != data_id));
        Ok(())
    }
}
