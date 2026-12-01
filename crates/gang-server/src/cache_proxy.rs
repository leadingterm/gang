//! Stateless cache listener lifecycle and request authentication, without controller state.

use std::sync::Arc;

use futures::{FutureExt, StreamExt};
use gang_clock::{Clock, Timestamp};
use gang_config::{ServerConfig, Transport};
use gang_mtls::CertificateAuthority;
use gang_spi::{
    Admitted, ApiService, AuthenticationPort, AuthenticationVerifier, CertificateSignerPort,
    Evidence, GateDecision, Listening, Peer, PortError, Rejection, RequestGate, RequestScope,
};
use gang_tls::{Alpn, ClientAuth, Listener, RevocationSet};
use gang_types::{CertSerial, Url};
use tokio::sync::oneshot;

use crate::endpoint::PublicEndpoint;
use crate::errors::ServerError;
use crate::health::{HealthLimits, Readiness, serve_health};
use crate::listeners::{Accepting, TlsPolicy};
use crate::settings::HandshakeSettings;

struct Verifier<S, C> {
    signer: Arc<S>,
    clock: Arc<C>,
    endpoint: Url,
}

impl<S: CertificateSignerPort, C: Clock> AuthenticationVerifier for Verifier<S, C> {
    type Signer = S;
    fn signer(&self) -> &S {
        &self.signer
    }
    fn now(&self) -> Timestamp {
        self.clock.wall()
    }
    fn endpoint(&self) -> &Url {
        &self.endpoint
    }
    async fn certificate(
        &self,
        _serial: &CertSerial,
    ) -> Result<Option<gang_spi::IssuedCertRecord>, PortError> {
        Err(PortError::Unsupported {
            operation: "stateless certificate lookup",
        })
    }
}

/// Authenticates cache requests against process readiness and the client credential verifier.
pub struct CacheProxyGate<S, C, P> {
    host: Arc<Verifier<S, C>>,
    clients: Arc<P>,
    readiness: Readiness,
}

impl<S, C, P> Clone for CacheProxyGate<S, C, P> {
    fn clone(&self) -> Self {
        Self {
            host: Arc::clone(&self.host),
            clients: Arc::clone(&self.clients),
            readiness: self.readiness.clone(),
        }
    }
}

impl<S: CertificateSignerPort + 'static, C: Clock + 'static, P: AuthenticationPort + 'static>
    RequestGate for CacheProxyGate<S, C, P>
{
    async fn admit(
        &self,
        _scope: RequestScope,
        peer: &Peer,
        parts: &mut http::request::Parts,
    ) -> Result<GateDecision, PortError> {
        if parts.uri.path() == "/health" {
            return Ok(GateDecision::Admit(Admitted::Anonymous));
        }
        if !self.readiness.ready() {
            return Err(PortError::unavailable("cache proxy is draining"));
        }
        let authenticated = self
            .clients
            .authenticate(
                &*self.host,
                &Evidence {
                    peer,
                    headers: &parts.headers,
                    session: None,
                },
            )
            .await?
            .ok_or_else(|| PortError::refused(Rejection::InvalidProof))?;
        Ok(GateDecision::Admit(Admitted::Authenticated(authenticated)))
    }
}

/// Readiness API of the stateless frontend.
#[derive(Clone)]
pub struct CacheProxyHealth(Readiness);

impl ApiService for CacheProxyHealth {
    async fn call(
        &self,
        request: http::Request<gang_spi::ApiRequestBody>,
    ) -> http::Response<gang_spi::ApiResponseBody> {
        use http_body_util::BodyExt as _;
        let mut response = http::Response::new(
            http_body_util::Empty::<bytes::Bytes>::new()
                .map_err(|never| match never {})
                .boxed_unsync(),
        );
        *response.status_mut() =
            if request.method() == http::Method::GET && request.uri().path() == "/health" {
                self.0.status("/health")
            } else {
                http::StatusCode::NOT_FOUND
            };
        response
    }
}

/// A public cache listener with no leader lease, repository, reconciler, actor, or worker socket.
pub struct CacheProxy<L: Listener, S, C, P> {
    listener: Accepting<L, Arc<S>, C>,
    gate: CacheProxyGate<S, C, P>,
    health: Option<L>,
    config: ServerConfig,
    ca_pin: Option<gang_types::CaPin>,
}

impl<
    L: Listener,
    S: CertificateSignerPort + 'static,
    C: Clock + 'static,
    P: AuthenticationPort + 'static,
> CacheProxy<L, S, C, P>
{
    /// Secures a prebound listener and constructs stateless client admission.
    ///
    /// # Errors
    /// Returns certificate, listener, or unsupported client-authentication errors.
    pub async fn prepare(
        listener: L,
        endpoint: Url,
        signer: S,
        clock: Arc<C>,
        clients: P,
        config: ServerConfig,
        data_plane: tokio::runtime::Handle,
    ) -> Result<Self, ServerError> {
        if clients.scheme() == gang_spi::Scheme::Mtls {
            return Err(ServerError::CacheProxy(PortError::config(
                "cache_proxy requires token or none client authentication",
            )));
        }
        let signer = Arc::new(signer);
        let proxy = config.proxy_protocol.clone().map(Arc::new);
        let mut ca_pin = None;
        let listener = match &config.transport {
            Transport::Plaintext => Accepting::plain(
                listener,
                config.accept_error_backoff,
                Arc::clone(&clock),
                proxy,
            ),
            Transport::Tls { trust_domain } => {
                let name = PublicEndpoint::try_new(endpoint.clone())?.server_name()?;
                let authority = Arc::new(
                    CertificateAuthority::establish(
                        Arc::clone(&signer),
                        Arc::clone(&clock),
                        trust_domain.clone(),
                        config.certificate_backdate,
                    )
                    .await
                    .map_err(ServerError::Authority)?,
                );
                ca_pin = Some(gang_tls::ca_pin_of_certificate(authority.certificate())?);
                Accepting::secured(
                    listener,
                    authority,
                    TlsPolicy {
                        runtime: Some(data_plane),
                        names: vec![name],
                        client_auth: ClientAuth::None,
                        revoked_certificates: RevocationSet::default(),
                        certificate_ttl: config.certificate_ttl,
                        reissue_at_percent: config.reissue_at_percent,
                        handshake: HandshakeSettings {
                            handshake_timeout: config.handshake_timeout,
                            max_pending_handshakes: config.max_pending_handshakes,
                            refusal_linger: config.refusal_linger,
                        },
                        accept_error_backoff: config.accept_error_backoff,
                        alpn: Alpn::H2AndHttp1,
                        proxy_protocol: proxy,
                    },
                    Arc::clone(&clock),
                )
                .await?
            }
        };
        Ok(Self {
            listener,
            gate: CacheProxyGate {
                host: Arc::new(Verifier {
                    signer,
                    clock,
                    endpoint,
                }),
                clients: Arc::new(clients),
                readiness: Readiness::cache_proxy(),
            },
            health: None,
            config,
            ca_pin,
        })
    }

    /// The TLS authority pin, when this process terminates TLS.
    #[must_use]
    pub fn ca_pin(&self) -> Option<gang_types::CaPin> {
        self.ca_pin
    }

    /// Adds the optional control-runtime health socket.
    #[must_use]
    pub fn with_health(mut self, health: Option<L>) -> Self {
        self.health = health;
        self
    }

    /// The public health fallback served beside cache RPCs.
    #[must_use]
    pub fn api(&self) -> CacheProxyHealth {
        CacheProxyHealth(self.gate.readiness.clone())
    }

    /// Runs public serving and optional health until shutdown, then waits for graceful drain.
    ///
    /// # Errors
    /// Returns serving errors or a configured shutdown deadline failure.
    pub async fn run<F: Future<Output = Result<(), PortError>>>(
        self,
        serve: impl FnOnce(Listening<CacheProxyGate<S, C, P>>) -> F,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), ServerError> {
        let readiness = self.gate.readiness.clone();
        let clock = Arc::clone(&self.gate.host.clock);
        readiness.serve();
        let stopping = readiness.clone();
        let shutdown = async move {
            shutdown.await;
            stopping.stop();
        }
        .boxed()
        .shared();
        let (ended, _end) = oneshot::channel();
        let connections = self
            .listener
            .into_stream(ended)
            .take_until(shutdown.clone())
            .boxed();
        let serving = serve(Listening {
            connections,
            gate: self.gate,
        });
        tokio::pin!(serving);
        let health = async {
            if let Some(listener) = self.health {
                serve_health(
                    listener,
                    readiness,
                    &clock,
                    HealthLimits {
                        max_connections: self.config.health_max_connections,
                        max_header_size: self.config.health_max_header_size.as_usize(),
                        accept_error_backoff: self.config.accept_error_backoff,
                        proxy_protocol: self.config.proxy_protocol.map(Arc::new),
                    },
                )
                .await;
            }
            std::future::pending::<()>().await;
        };
        tokio::pin!(health);
        let lifecycle = async {
            tokio::select! {
                result = &mut serving => result.map_err(ServerError::CacheProxy),
                () = shutdown => clock.timeout(self.config.stop_timeout.get(), &mut serving).await.map_err(ServerError::ShutdownTimedOut)?.map_err(ServerError::CacheProxy),
            }
        };
        tokio::select! {
            result = lifecycle => result,
            () = &mut health => std::future::pending().await,
        }
    }
}
