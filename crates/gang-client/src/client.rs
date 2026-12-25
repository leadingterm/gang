//! The client operations: interactive and workload login, the bearer tokens that Bazel's
//! credential helper presents, the Bazel settings of a server, and the administrative calls.
//!
//! Operations that rewrite the client's files hold the client lock while they do so, so
//! concurrent processes never interleave their writes.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use gang_clock::{Clock, Patience, Timestamp};
use gang_spi::{LoginGrant, LoginPort, LoginRequest, LoginSupport, PortError};
use gang_tls::{Dialing, ServerTrust};
use gang_types::{
    AccessToken, CaPin, CertSerial, Identity, Proof, ProviderName, RefreshToken, Url,
};
use gang_wire::{
    AuthenticateRequest, AuthenticateResponse, Authentication, Certificate, Credential, Principal,
    RevokePrincipalResponse, Server,
};
use serde_json::Value;

use crate::api::ServerApi;
use crate::bazelrc;
use crate::browser::LocalBrowser;
use crate::console::Console;
use crate::credential_helper::{CredentialRequest, credential_reply};
use crate::errors::ClientError;
use crate::home::ClientHome;
use crate::lock::RenewalLock;
use crate::loopback::LoopbackListener;
use crate::options::ClientOptions;
use crate::proof_source::ProofSource;
use crate::providers::LoginProviders;
use crate::refresh::{
    Freshness, RecordedFailure, Refresh, RefreshStarter, RenewalNotes, RenewalRecord, RenewalStall,
    Zone,
};
use crate::session::{LoginGeneration, Session, SessionKind};
use crate::stored::{StoredToken, jwt_expiry};

/// The client: keeps the session of one Gang client in its home directory and mints the
/// bearer tokens that the client presents to the server.
pub struct Client<P, C, K> {
    home: ClientHome,
    options: ClientOptions,
    providers: P,
    console: C,
    clock: Arc<K>,
}

/// Who waits for the token an exchange mints, and so how long the exchange may take.
#[derive(Clone, Copy)]
enum Waiter {
    /// A caller waits: the exchange keeps the options' short limits.
    Caller,
    /// Nobody waits, as in the background renewal: the exchange may go on until the stored token
    /// stops being usable.
    Nobody,
}

/// What an exchange under the renewal lock came to.
enum Exchanged {
    /// The stored token was fresh: no exchange was needed.
    Current(Lease),
    /// A token was minted and stored.
    Minted(Lease),
    /// A login replaced the stored one while the exchange ran, and the result was dropped.
    Superseded,
}

/// What an exchange does besides asking the server: it says what it is doing, and has patience
/// when nobody waits for it.
struct Renewal {
    notes: Arc<RenewalNotes>,
    patience: Option<Patience>,
}

/// The stored login as an exchange reads it, once, under the client lock, when it begins. The
/// exchange never reads those files again: a login that replaces them while it runs is a
/// different login, whose refresh token the exchange must not spend.
struct Login {
    /// The session, with the generation the exchange's results are written under.
    session: Session,
    generation: LoginGeneration,
    token: Option<StoredToken>,
    refresh_token: Option<RefreshToken>,
    /// The identity provider's proof as stored, fresh or not.
    id_token: Option<String>,
}

/// The successful authorization from either login path.
enum LoginOutcome {
    /// A browser returned an identity-provider grant.
    Interactive(LoginGrant),
    /// The server redeemed a device authorization.
    Device {
        /// The server's answer.
        response: AuthenticateResponse,
        /// When the successful redemption was sent.
        requested_at: Timestamp,
    },
}

/// An interactive login through a browser, in the server's identity-provider list.
pub struct InteractiveLogin<'a> {
    /// The Gang server URL.
    pub server: &'a Url,
    /// The provider to log in with; `None` requires the server to offer exactly one.
    pub provider: Option<&'a ProviderName>,
    /// The pin of the Gang CA public key; `None` trusts the system roots.
    pub ca_pin: Option<&'a CaPin>,
    /// Whether a local browser can be opened.
    pub browser: LocalBrowser,
}

/// A login from a proof source the caller provides, such as a CI job token.
pub struct WorkloadLogin<'a> {
    /// The Gang server URL.
    pub server: &'a Url,
    /// The identity provider that vouches for the proof.
    pub provider: &'a ProviderName,
    /// Where the proof of identity is read from each time a token is minted.
    pub source: ProofSource,
    /// The pin of the Gang CA public key; `None` trusts the system roots.
    pub ca_pin: Option<&'a CaPin>,
}

/// The outcome of a successful login.
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoggedIn {
    /// The identity provider the login used.
    pub provider: ProviderName,
    /// Expiry of the bearer token minted by the login.
    pub expires_at: Timestamp,
}

/// Whether a stored session can be reused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionState {
    /// The session is usable, with an optional identified principal.
    Active {
        /// The decoded identity, or `None` for an anonymous session.
        principal: Option<String>,
    },
    /// A new login is needed.
    NeedsLogin,
}

/// A bearer token for the server, with its expiry.
#[derive(Debug, Clone)]
pub struct BearerToken {
    /// The token text, sent as `authorization: Bearer <value>`.
    pub value: AccessToken,
    /// When the server stops accepting the token.
    pub expires_at: Timestamp,
}

/// The server and the Bazel helper a `.bazelrc` is rendered for.
pub struct BazelrcRequest<'a> {
    /// The Gang server URL.
    pub server: &'a Url,
    /// The pin of the Gang CA public key; `None` trusts the system roots.
    pub ca_pin: Option<&'a CaPin>,
    /// The credential helper Bazel runs for the server's host; `gang bazelrc` passes the running
    /// `gang` by absolute path, because Bazel looks a bare name up on its own `PATH`.
    pub helper: &'a str,
}

/// The Bazel settings a server calls for, with the CA certificate the rc file refers to.
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bazelrc {
    /// The rc file text.
    pub text: String,
    /// The CA certificate to write next to the rc file, when the server has one.
    pub ca_certificate: Option<gang_types::CertificatePem>,
}

impl<P: LoginProviders, C: Console, K: Clock + 'static> Client<P, C, K> {
    /// Creates a client that keeps its state in `home`.
    #[must_use]
    pub fn new(
        home: ClientHome,
        options: ClientOptions,
        providers: P,
        console: C,
        clock: K,
    ) -> Self {
        Self {
            home,
            options,
            providers,
            console,
            clock: Arc::new(clock),
        }
    }

    /// Logs in through the browser with one of the server's interactive identity providers,
    /// stores the session, and mints the first bearer token.
    ///
    /// The client lock is taken only once the browser has answered, so a login that waits for
    /// the user blocks no other process.
    ///
    /// # Errors
    ///
    /// [`ClientError::NoAuthentication`] when the server has no login; the transport and server
    /// errors of [`ClientError::Transport`], [`ClientError::Server`], and [`ClientError::Body`];
    /// [`ClientError::ProviderNotOffered`], [`ClientError::AmbiguousProvider`], or
    /// [`ClientError::NoInteractiveProvider`] when the provider cannot be chosen;
    /// [`ClientError::LoginTimedOut`] when no browser redirect arrives in time;
    /// [`ClientError::DeviceApprovalTimedOut`] when device approval does not arrive in time;
    /// [`ClientError::Provider`] when the identity provider rejects the login; and the storage
    /// errors of [`ClientError::Io`] and [`ClientError::Session`].
    pub async fn login(&self, request: &InteractiveLogin<'_>) -> Result<LoggedIn, ClientError> {
        let api = ServerApi::try_new(
            request.server,
            ServerTrust::from(request.ca_pin),
            &self.options,
            self.clock.clone(),
        )?;
        let info = api.server(None).await?;
        let (logins, device) = match info.authentication {
            Authentication::Token(token) => (token.login, token.device_login),
            Authentication::None(_) => return Err(ClientError::NoAuthentication),
            Authentication::Unrecognized(_) => return Err(ClientError::UnsupportedAuthentication),
        };
        let device =
            device.filter(|device| request.provider.is_none_or(|name| *name == device.provider));
        let name = match &device {
            Some(device) => device.provider.clone(),
            None => choose_provider(&logins, request.provider)?,
        };
        let outcome = if device.is_some() {
            let mut poll = Box::pin(self.device_login(&api));
            if request.browser == LocalBrowser::Available {
                let mut browser = Box::pin(self.loopback_login(&name, &logins, false));
                tokio::select! {
                    result = &mut browser => match result {
                        Ok(grant) => LoginOutcome::Interactive(grant),
                        Err(_) => poll.await?,
                    },
                    result = &mut poll => match result {
                        Ok(outcome) => outcome,
                        Err(_) => LoginOutcome::Interactive(browser.await?),
                    },
                }
            } else {
                poll.await?
            }
        } else {
            LoginOutcome::Interactive(Box::pin(self.loopback_login(&name, &logins, true)).await?)
        };
        let generation = Some(LoginGeneration::generate()?);
        let (session, stored, proof, refresh) = match outcome {
            LoginOutcome::Interactive(grant) => {
                let session = Session {
                    generation,
                    server: request.server.clone(),
                    ca_pin: request.ca_pin.copied(),
                    provider: name.clone(),
                    kind: SessionKind::Interactive {
                        login: section_of(&logins, &name)?.clone(),
                    },
                };
                let requested_at = self.clock.wall();
                let response = api
                    .authenticate(&AuthenticateRequest {
                        provider: name.clone(),
                        credential: Credential::Proof(grant.proof.clone()),
                    })
                    .await?;
                let stored = response_token(&session, response, requested_at);
                (session, stored, Some(grant.proof), grant.refresh_token)
            }
            LoginOutcome::Device {
                mut response,
                requested_at,
            } => {
                let refresh = response
                    .refresh_token
                    .take()
                    .ok_or(ClientError::NoRefreshToken)?;
                let session = Session {
                    generation,
                    server: request.server.clone(),
                    ca_pin: request.ca_pin.copied(),
                    provider: name.clone(),
                    kind: SessionKind::Device,
                };
                let stored = response_token(&session, response, requested_at);
                (session, stored, None, Some(refresh))
            }
        };
        let _lock = self.home.lock().await?;
        session.replace(&self.home, &stored, proof.as_ref(), refresh.as_ref())?;
        Ok(LoggedIn {
            provider: name,
            expires_at: stored.expires_at,
        })
    }

    /// Runs a browser login, optionally accepting a pasted callback.
    async fn loopback_login(
        &self,
        name: &ProviderName,
        logins: &BTreeMap<ProviderName, Value>,
        paste: bool,
    ) -> Result<LoginGrant, ClientError> {
        let provider = self.interactive_provider(name, logins)?;
        let listener = LoopbackListener::bind().await?;
        let challenge = provider
            .begin_login(&LoginRequest {
                redirect_uri: listener.redirect_uri(),
                client: None,
                offline: true,
            })
            .await
            .map_err(ClientError::Provider)?;
        self.console.announce(&challenge.authorization_url);
        let callback = if paste {
            self.await_redirect(listener).await?
        } else {
            Clock::timeout(
                &self.clock,
                self.options.login_timeout.get(),
                listener.callback(
                    &self.clock,
                    self.options.callback_read_timeout.get(),
                    self.options.callback_max_head_size.get().as_usize(),
                ),
            )
            .await
            .map_err(|_| ClientError::LoginTimedOut)??
        };
        provider
            .complete_login(challenge.session, &callback)
            .await
            .map_err(ClientError::Provider)
    }

    /// Creates and polls a device authorization until approval or expiry.
    async fn device_login(&self, api: &ServerApi) -> Result<LoginOutcome, ClientError> {
        let started = self.clock.monotonic();
        let operation = async {
            let authorization = api.create_device_authorization().await?;
            let created = self.clock.monotonic();
            self.console.announce_device(&authorization);
            let secret = authorization
                .secret
                .as_ref()
                .ok_or(ClientError::DeviceLoginInvalid)?;
            let code = authorization
                .name
                .strip_prefix("deviceAuthorizations/")
                .ok_or(ClientError::DeviceLoginInvalid)?;
            let remaining = authorization
                .expire_time
                .saturating_duration_since(authorization.create_time)
                .saturating_sub(self.clock.monotonic().saturating_duration_since(created));
            let poll = async {
                let mut delay = authorization.poll_interval;
                loop {
                    self.clock.sleep(delay).await;
                    let requested_at = self.clock.wall();
                    match api.redeem_device_authorization(code, secret).await {
                        Err(ClientError::AuthorizationPending) => {
                            delay = authorization.poll_interval;
                        }
                        Err(ClientError::RateLimited { retry_after }) => {
                            delay = retry_after.unwrap_or(authorization.poll_interval);
                        }
                        result => {
                            return result.map(|response| LoginOutcome::Device {
                                response,
                                requested_at,
                            });
                        }
                    }
                }
            };
            Clock::timeout(&self.clock, remaining, poll)
                .await
                .map_err(|_| ClientError::DeviceApprovalTimedOut)?
        };
        let remaining = self
            .options
            .login_timeout
            .get()
            .saturating_sub(self.clock.monotonic().saturating_duration_since(started));
        Clock::timeout(&self.clock, remaining, operation)
            .await
            .map_err(|_| ClientError::DeviceApprovalTimedOut)?
    }

    /// Logs in with a proof source and stores the session. A workload session has no refresh
    /// token: every bearer token is minted from a fresh read of the source.
    ///
    /// The client lock is taken once the server has answered, and held until the session is
    /// stored.
    ///
    /// # Errors
    ///
    /// [`ClientError::NoAuthentication`] when the server has no login; the transport and server
    /// errors of [`ClientError::Transport`], [`ClientError::Server`], and [`ClientError::Body`];
    /// the proof-source errors of [`ClientError::EmptyToken`], [`ClientError::TokenCommand`],
    /// [`ClientError::TokenCommandFailed`], and [`ClientError::Io`]; and the storage errors of
    /// [`ClientError::Session`].
    pub async fn login_workload(
        &self,
        request: WorkloadLogin<'_>,
    ) -> Result<LoggedIn, ClientError> {
        let WorkloadLogin {
            server,
            provider,
            source,
            ca_pin,
        } = request;
        let source = source.bind()?;
        let api = ServerApi::try_new(
            server,
            ServerTrust::from(ca_pin),
            &self.options,
            self.clock.clone(),
        )?;
        token_logins(api.server(None).await?)?;
        let proof = source.read(&self.clock, &self.options).await?;
        let requested_at = self.clock.wall();
        let response = api
            .authenticate(&AuthenticateRequest {
                provider: provider.clone(),
                credential: Credential::Proof(proof),
            })
            .await?;
        let session = Session {
            generation: Some(LoginGeneration::generate()?),
            server: server.clone(),
            ca_pin: ca_pin.copied(),
            provider: provider.clone(),
            kind: SessionKind::Workload { source },
        };
        let stored = response_token(&session, response, requested_at);

        let _lock = self.home.lock().await?;
        session.replace(&self.home, &stored, None, None)?;
        Ok(LoggedIn {
            provider: provider.clone(),
            expires_at: stored.expires_at,
        })
    }

    /// Returns a bearer token for the stored session: the cached one unless it is inside its
    /// refresh margin, otherwise a freshly minted one.
    ///
    /// Concurrent refreshes are serialized; callers may use the still-valid cached bearer
    /// while another process refreshes it. [`Client::get`] is the one caller that answers from a
    /// token inside the refresh margin without waiting.
    ///
    /// # Errors
    ///
    /// [`ClientError::NotLoggedIn`] when no session is stored; [`ClientError::NoRefreshToken`]
    /// and [`ClientError::RenewalRejected`] when an interactive session cannot be renewed; the
    /// proof-source errors of a workload session; [`ClientError::Transport`],
    /// [`ClientError::Server`], and [`ClientError::Body`] when the server refuses or cannot be
    /// reached; and the storage errors of [`ClientError::Io`] and [`ClientError::Session`].
    pub async fn token(&self) -> Result<BearerToken, ClientError> {
        self.session_token().await.map(|lease| lease.token)
    }

    /// Returns the stored session's provider, if a login exists.
    ///
    /// # Errors
    ///
    /// Returns a storage or session decoding error.
    pub async fn stored_provider(&self) -> Result<Option<ProviderName>, ClientError> {
        if !self.home.has_file(&self.home.session_file())? {
            return Ok(None);
        }
        let _lock = self.home.lock().await?;
        Ok(Session::load(&self.home)?.map(|session| session.provider))
    }

    /// Returns the decoded identity of the stored bearer token's session, if identified.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Client::token`] or the session request, including an invalid
    /// principal resource name.
    pub async fn whoami(&self) -> Result<Option<String>, ClientError> {
        let (api, bearer) = self.authorized().await?;
        Self::session_identity(&api, &bearer).await
    }

    /// Checks whether the stored session can be reused and identifies its principal.
    ///
    /// # Errors
    ///
    /// Propagates token and session-request errors other than missing or rejected credentials.
    pub async fn session_state(&self) -> Result<SessionState, ClientError> {
        let result = async {
            let (api, bearer) = self.authorized().await?;
            Self::session_identity(&api, &bearer).await
        }
        .await;
        match result {
            Ok(principal) => Ok(SessionState::Active { principal }),
            Err(
                ClientError::NotLoggedIn
                | ClientError::NoRefreshToken
                | ClientError::RenewalRejected(_)
                | ClientError::LoginRejected
                | ClientError::DeviceLoginInvalid
                | ClientError::Server {
                    status: 401 | 403, ..
                },
            ) => Ok(SessionState::NeedsLogin),
            Err(error) => Err(error),
        }
    }

    /// Reads and decodes the identity of an authorized session.
    async fn session_identity(
        api: &ServerApi,
        bearer: &BearerToken,
    ) -> Result<Option<String>, ClientError> {
        api.session(Some(&bearer.value))
            .await?
            .principal
            .map(|principal| {
                gang_wire::name::parse::<gang_wire::name::Principals>(&principal)
                    .map(|identity| identity.to_string())
                    .map_err(|error| ClientError::Body(serde::de::Error::custom(error)))
            })
            .transpose()
    }

    /// Reads a committed bearer without joining the refresh queue.
    /// The journal is read between the records: rollback restores the old bearer before
    /// removing the journal, and another login cannot publish the same generation.
    fn cached_session_token(&self) -> Result<Option<(Session, StoredToken)>, ClientError> {
        let Some(session) = Session::load(&self.home)? else {
            return Ok(None);
        };
        if session.generation.is_none() || Session::replacement_pending(&self.home)? {
            return Ok(None);
        }
        Ok(self
            .stored_token()?
            .filter(|stored| stored.generation == session.generation)
            .map(|stored| (session, stored)))
    }

    /// The stored session's bearer token: the cached one while it is fresh, otherwise a freshly
    /// minted one under the renewal lock.
    ///
    /// A caller that finds the renewal lock taken uses a cached token that has not expired,
    /// since the holder is replacing it; one that has none waits for the lock within the retry
    /// budget, and says what the renewal is stuck on when that is not enough.
    async fn session_token(&self) -> Result<Lease, ClientError> {
        loop {
            let mut held = None;
            let cached = match self.cached_session_token() {
                Ok(cached) => cached,
                Err(ClientError::Session { .. }) => None,
                Err(error) => return Err(error),
            };
            if let Some((session, stored)) = cached {
                let now = self.clock.wall();
                let lease = Lease::new(session, &stored, now, &self.options);
                if lease.freshness.zone == Zone::Fresh {
                    return Ok(lease);
                }
                if stored.expires_at > now {
                    held = self.home.try_lock_renewal()?;
                    if held.is_none() && stored.expires_at > self.clock.wall() {
                        return Ok(lease);
                    }
                }
            }
            let lock = match held {
                Some(lock) => lock,
                None => self.await_renewal_lock().await?,
            };
            match self.token_under_renewal(&lock, Waiter::Caller).await? {
                Exchanged::Current(lease) | Exchanged::Minted(lease) => return Ok(lease),
                Exchanged::Superseded => {}
            }
        }
    }

    /// Takes the renewal lock, waiting for the exchange that holds it within the retry budget.
    async fn await_renewal_lock(&self) -> Result<RenewalLock, ClientError> {
        let budget = self.options.api_retry_budget.get();
        Clock::timeout(&self.clock, budget, self.lock_renewal())
            .await
            .map_err(|_| ClientError::TokenRefreshTimedOut {
                deadline: budget,
                stalled: self.stall(),
            })?
    }

    /// Takes the renewal lock, trying it again after each retry delay on the client's clock until
    /// it is free. Nothing blocks a thread, so a caller that gives up leaves nothing behind.
    async fn lock_renewal(&self) -> Result<RenewalLock, ClientError> {
        let every = self.options.api_retry_initial_backoff.get();
        loop {
            if let Some(lock) = self.home.try_lock_renewal()? {
                return Ok(lock);
            }
            self.clock.sleep(every).await;
        }
    }

    /// The stored login as an exchange under the renewal lock sees it, read under the client lock,
    /// which is held only for that. A login from before bearer generations is given one.
    async fn current_login(&self) -> Result<Login, ClientError> {
        let _lock = self.home.lock().await?;
        let mut session = Session::load(&self.home)?.ok_or(ClientError::NotLoggedIn)?;
        let mut token = self
            .stored_token()?
            .filter(|stored| stored.generation == session.generation);
        let generation = match session.generation {
            Some(generation) => generation,
            None => {
                let generation = LoginGeneration::generate()?;
                session.generation = Some(generation);
                if let Some(token) = &mut token {
                    token.generation = Some(generation);
                    self.write_bearer(token)?;
                }
                session.store(&self.home)?;
                generation
            }
        };
        let read = |path: PathBuf| self.home.read(&path);
        Ok(Login {
            refresh_token: read(self.home.refresh_token_file())?
                .map(|bytes| RefreshToken::new(String::from_utf8_lossy(&bytes).trim())),
            id_token: read(self.home.id_token_file())?
                .map(|bytes| String::from_utf8_lossy(&bytes).trim().to_owned()),
            session,
            generation,
            token,
        })
    }

    /// Whether a login other than the one `generation` names is stored now.
    async fn replaced_since(&self, generation: LoginGeneration) -> Result<bool, ClientError> {
        let _lock = self.home.lock().await?;
        Ok(Session::load(&self.home)?
            .and_then(|session| session.generation)
            .is_some_and(|stored| stored != generation))
    }

    /// The stored session's token as the holder of the renewal lock sees it: the stored one when
    /// it is fresh, otherwise a freshly minted one.
    ///
    /// The exchange holds no lock on the identity files: those are taken, briefly, to write its
    /// results, and only if the login is still the one the exchange began with.
    async fn token_under_renewal(
        &self,
        _lock: &RenewalLock,
        waiter: Waiter,
    ) -> Result<Exchanged, ClientError> {
        // The exchange begins by overwriting the record of the one before it, before anything
        // else that can wait.
        let notes = Arc::new(RenewalNotes::begin(self.home.clone(), self.clock.clone())?);
        let login = self.current_login().await;
        let login = match login {
            Ok(login) => login,
            Err(error) => {
                notes.ended(Err(&error));
                return Err(error);
            }
        };
        let now = self.clock.wall();
        // How long the stored token can still be served as it is: nobody is hurt by an exchange
        // that takes until then. No token, or one that is expiring, leaves the limits of an
        // interactive command.
        let mut servable = now + self.options.api_retry_budget.get();
        if let Some(token) = &login.token {
            let lease = Lease::new(login.session.clone(), token, now, &self.options);
            if lease.freshness.zone == Zone::Fresh {
                notes.ended(Ok(()));
                return Ok(Exchanged::Current(lease));
            }
            servable = servable.max(lease.freshness.reuse_until);
        }
        let patience = match waiter {
            Waiter::Caller => None,
            Waiter::Nobody => Some(Patience::until(
                servable,
                self.options.api_retry_initial_backoff.get(),
                self.options.api_retry_max_backoff.get(),
            )),
        };
        let renewal = Renewal { notes, patience };
        renewal.notes.login(login.generation, "starting");
        let api = ServerApi::for_exchange(
            &login.session.server,
            ServerTrust::from(login.session.ca_pin.as_ref()),
            &self.options,
            self.clock.clone(),
            Dialing {
                patience,
                progress: Some(renewal.notes.clone()),
                ..Dialing::default()
            },
        );
        let minted = match api {
            Ok(api) => self.mint(&api, &login, &renewal).await,
            Err(error) => Err(error),
        };
        // Whatever the exchange came to, a login that replaced the one it began with is the one
        // that stands: the command that asked uses it.
        let minted = match minted {
            Err(_) if self.replaced_since(login.generation).await.unwrap_or(false) => Ok(None),
            other => other,
        };
        renewal.notes.ended(minted.as_ref().map(|_| ()));
        Ok(match minted? {
            Some(minted) => {
                let lease = Lease::new(login.session, &minted, self.clock.wall(), &self.options);
                Exchanged::Minted(lease)
            }
            None => Exchanged::Superseded,
        })
    }

    /// Runs `write` under the client lock, and only if the stored login is still the one
    /// `generation` names: a login that replaced it meanwhile wins, and `None` says that `write`
    /// did not run.
    async fn commit<T>(
        &self,
        generation: LoginGeneration,
        write: impl FnOnce() -> Result<T, ClientError>,
    ) -> Result<Option<T>, ClientError> {
        let _lock = self.home.lock().await?;
        let stored = Session::load(&self.home)?.and_then(|session| session.generation);
        if stored != Some(generation) {
            return Ok(None);
        }
        write().map(Some)
    }

    /// Replaces the stored bearer token when it is outside its fresh zone. This is the one place
    /// the helper's token exchange runs: `gang get` starts it detached ([`RefreshStarter`]) and
    /// never cancels it, so a deadline cannot lose a rotated refresh token. One exchange runs at
    /// a time, under the renewal lock, which only another exchange waits for.
    ///
    /// A renewal that finds the lock taken while the stored token is still usable has nothing to
    /// do and ends at once: the holder renews it. One that waits for the lock finds how the
    /// exchange it waited for ended: a failure is its own, so that waiters are not served by one
    /// more exchange against a server that has just refused or not answered, a holder that died
    /// leaves it to try, and success leaves a fresh token to find.
    ///
    /// A failure is kept in the client directory, stamped with the login it belongs to, until
    /// the next exchange begins ([`ClientHome::refresh_failure`], `gang doctor`). The stored
    /// session and token are untouched by a failed refresh, except that a login the server
    /// refuses outright is forgotten, as when any other caller finds it out.
    ///
    /// # Errors
    ///
    /// The errors of [`Client::token`].
    pub async fn refresh(&self) -> Result<Refresh, ClientError> {
        // A failure already in the record when this renewal queues is an earlier exchange's:
        // the one waited for either overwrites it as its first act, or died before it could.
        // Note which it is before queueing; the record of an exchange under way is no failure.
        let earlier_failure = match self.home.read_renewal()? {
            Some(RenewalRecord::Failed { id, .. }) => Some(id),
            _ => None,
        };
        let (lock, waited) = match self.home.try_lock_renewal()? {
            Some(lock) => (lock, false),
            None if self.stored_token_is_usable()? => return Ok(Refresh::Running),
            None => (self.lock_renewal().await?, true),
        };
        if waited {
            let current = Session::load(&self.home)?.and_then(|session| session.generation);
            // A failure that is not the one noted before queueing is the failure of an exchange
            // that began since, the one waited for: the record's identity says so, where the
            // reading of a clock could not, and a holder that died leaves the record it found.
            if let Some(RenewalRecord::Failed { id, failure }) = self.home.read_renewal()?
                && Some(id) != earlier_failure
                && current == Some(failure.generation)
            {
                return Err(ClientError::TokenRefreshFailed(failure.failure));
            }
        }
        Ok(
            match self.token_under_renewal(&lock, Waiter::Nobody).await? {
                Exchanged::Minted(_) => Refresh::Minted,
                Exchanged::Current(_) | Exchanged::Superseded => Refresh::Current,
            },
        )
    }

    /// Whether the stored token has more than the expiry margin of its life left.
    fn stored_token_is_usable(&self) -> Result<bool, ClientError> {
        let cached = match self.cached_session_token() {
            Ok(cached) => cached,
            Err(ClientError::Session { .. }) => None,
            Err(error) => return Err(error),
        };
        Ok(cached.is_some_and(|(session, stored)| {
            Lease::new(session, &stored, self.clock.wall(), &self.options)
                .freshness
                .zone
                != Zone::Expiring
        }))
    }

    /// Answers one Bazel credential helper request: the JSON request on standard input, the
    /// JSON reply on standard output.
    ///
    /// A stored token that has more than the expiry margin left is answered at once, with no
    /// network and without the client lock; a stale one also has `starter` begin its
    /// replacement. The reply's `expires` is when Bazel must ask again.
    ///
    /// A token inside the expiry margin, or none, has `starter` begin the replacement first,
    /// then waits, within [`ClientOptions::token_refresh_deadline`], for the stored token to be
    /// replaced (or for the replacement to fail). The exchange runs only in the process
    /// `starter` starts; the deadline stops this wait and never that exchange.
    ///
    /// # Errors
    ///
    /// [`ClientError::CredentialRequest`] when the request is not valid JSON of the expected
    /// shape; [`ClientError::NotLoggedIn`] when no session is stored; [`ClientError::HostMismatch`]
    /// when the request is for another host than the session's server;
    /// [`ClientError::TokenRefreshFailed`] when the replacement fails;
    /// [`ClientError::TokenRefreshTimedOut`] when it takes longer than the deadline; and the
    /// storage errors of [`ClientError::Io`] and [`ClientError::Session`].
    pub async fn get(
        &self,
        request_json: &str,
        starter: &impl RefreshStarter,
    ) -> Result<String, ClientError> {
        let request: CredentialRequest =
            serde_json::from_str(request_json).map_err(ClientError::CredentialRequest)?;
        let lease = if let Some(lease) = self.usable_lease(&request)? {
            lease
        } else {
            let session = Session::load(&self.home)?.ok_or(ClientError::NotLoggedIn)?;
            check_host(&request.uri, &session.server)?;
            self.await_renewal(starter, &request).await?
        };
        if lease.freshness.zone == Zone::Stale {
            // The renewal outlives this process: its end is not awaited.
            drop(starter.start());
        }
        Ok(credential_reply(&lease.token, lease.freshness.reuse_until))
    }

    /// The stored token and session as a credential for `request`, when the token has more than
    /// the expiry margin left.
    fn usable_lease(&self, request: &CredentialRequest) -> Result<Option<Lease>, ClientError> {
        let cached = match self.cached_session_token() {
            Ok(cached) => cached,
            Err(ClientError::Session { .. }) => None,
            Err(error) => return Err(error),
        };
        let Some((session, stored)) = cached else {
            return Ok(None);
        };
        check_host(&request.uri, &session.server)?;
        let lease = Lease::new(session, &stored, self.clock.wall(), &self.options);
        Ok((lease.freshness.zone != Zone::Expiring).then_some(lease))
    }

    /// Has `starter` begin the replacement of the stored token and waits, within the deadline,
    /// for it to end. Waiting on the client lock instead would race the replacement for it: a
    /// waiter that wins takes the lock the replacement needs.
    async fn await_renewal(
        &self,
        starter: &impl RefreshStarter,
        request: &CredentialRequest,
    ) -> Result<Lease, ClientError> {
        let deadline = self.options.token_refresh_deadline.get();
        Clock::timeout(&self.clock, deadline, starter.start())
            .await
            .map_err(|_| ClientError::TokenRefreshTimedOut {
                deadline,
                stalled: self.stall(),
            })?;
        if let Some(lease) = self.usable_lease(request)? {
            return Ok(lease);
        }
        // The failure of a login the server refused outright is of a login that is gone.
        let current = Session::load(&self.home)?.and_then(|session| session.generation);
        let failure = match self.home.read_renewal()? {
            Some(RenewalRecord::Failed { failure, .. })
                if current.is_none_or(|generation| generation == failure.generation) =>
            {
                failure.failure
            }
            _ => RecordedFailure::new(
                "the bearer token refresh ended without storing a token",
                "run gang doctor; run gang login again if it keeps failing",
            ),
        };
        Err(ClientError::TokenRefreshFailed(failure))
    }

    /// What the exchange that holds the renewal lock says it is doing, as a [`RenewalStall`],
    /// when it says. A record that cannot be read is no reason to hide that the renewal is late,
    /// and one that says an exchange is under way while none holds the lock is a holder that
    /// died: it is not reported.
    fn stall(&self) -> Option<RenewalStall> {
        if !self.home.renewal_running().ok()? {
            return None;
        }
        let RenewalRecord::Renewing {
            generation,
            since,
            doing,
            last_failure,
            ..
        } = self.home.read_renewal().ok().flatten()?
        else {
            return None;
        };
        let current = Session::load(&self.home).ok().flatten()?.generation;
        (current == Some(generation)).then(|| RenewalStall {
            doing,
            for_how_long: self.clock.wall().saturating_duration_since(since),
            last_failure,
        })
    }

    /// Renders the Bazel settings of a server, without touching the client's state.
    ///
    /// # Errors
    ///
    /// [`ClientError::UnsupportedServerUrl`] for a server URL that is not `http` or `https`, or
    /// that has no host; [`ClientError::Tls`] when the trust anchor cannot be used; and the
    /// transport and server errors of [`ClientError::Transport`], [`ClientError::Server`], and
    /// [`ClientError::Body`].
    pub async fn bazelrc(&self, request: &BazelrcRequest<'_>) -> Result<Bazelrc, ClientError> {
        let api = ServerApi::try_new(
            request.server,
            ServerTrust::from(request.ca_pin),
            &self.options,
            self.clock.clone(),
        )?;
        let host = request
            .server
            .host_str()
            .ok_or_else(|| ClientError::UnsupportedServerUrl {
                url: request.server.clone(),
            })?;
        let info = api.server(None).await?;
        let text = bazelrc::render(
            &info,
            host,
            request.helper,
            bazelrc::CA_FILE_NAME,
            bazelrc::BazelrcWriter::Bazelrc,
        );
        Ok(Bazelrc {
            text,
            ca_certificate: info.ca_certificate,
        })
    }

    /// Revokes one certificate through the server, with the stored session's bearer token.
    /// The server decides whether the caller is an administrator.
    ///
    /// # Errors
    ///
    /// The errors of [`Client::token`] and [`ServerApi::revoke_certificate`].
    pub async fn revoke_certificate(
        &self,
        serial: &CertSerial,
    ) -> Result<Certificate, ClientError> {
        let (api, bearer) = self.authorized().await?;
        api.revoke_certificate(Some(&bearer.value), serial).await
    }

    /// Revokes a principal and its certificates through the server, with the stored session's
    /// bearer token. The server decides whether the caller is an administrator.
    ///
    /// # Errors
    ///
    /// The errors of [`Client::token`] and [`ServerApi::revoke_principal`].
    pub async fn revoke_principal(
        &self,
        identity: &Identity,
    ) -> Result<RevokePrincipalResponse, ClientError> {
        let (api, bearer) = self.authorized().await?;
        api.revoke_principal(Some(&bearer.value), identity).await
    }

    /// Restores a principal the server revoked, with the stored session's bearer token.
    ///
    /// # Errors
    ///
    /// The errors of [`Client::token`] and [`ServerApi::restore_principal`].
    pub async fn restore_principal(&self, identity: &Identity) -> Result<Principal, ClientError> {
        let (api, bearer) = self.authorized().await?;
        api.restore_principal(Some(&bearer.value), identity).await
    }

    /// A server API and a fresh bearer token from the stored session. The bearer is presented
    /// per request, not stored in the API.
    async fn authorized(&self) -> Result<(ServerApi, BearerToken), ClientError> {
        let lease = self.session_token().await?;
        let api = ServerApi::try_new(
            &lease.session.server,
            ServerTrust::from(lease.session.ca_pin.as_ref()),
            &self.options,
            self.clock.clone(),
        )?;
        Ok((api, lease.token))
    }

    /// Mints a bearer token from the session's proof, stores it, and returns it, or `None` when a
    /// login replaced the stored one meanwhile. An interactive session presents its stored
    /// identity-provider proof while it is fresh; the server's refusal of a stored proof renews
    /// it once. The caller holds the renewal lock; each result is written under the client lock,
    /// the rotated refresh token before the bearer token so that a failed exchange does not lose
    /// it.
    async fn mint(
        &self,
        api: &ServerApi,
        login: &Login,
        renewal: &Renewal,
    ) -> Result<Option<StoredToken>, ClientError> {
        let session = &login.session;
        let generation = login.generation;
        if matches!(&session.kind, SessionKind::Device) {
            let request = AuthenticateRequest {
                provider: session.provider.clone(),
                credential: Credential::RefreshToken(
                    login
                        .refresh_token
                        .clone()
                        .ok_or(ClientError::NoRefreshToken)?,
                ),
            };
            let requested_at = self.clock.wall();
            let response = match api.authenticate(&request).await {
                Err(ClientError::LoginRejected) => {
                    self.commit(generation, || {
                        self.home.remove(&self.home.session_file())?;
                        self.home.remove(&self.home.token_file())?;
                        self.forget_interactive_login()
                    })
                    .await?;
                    return Err(ClientError::LoginRejected);
                }
                result => result?,
            };
            return self
                .commit(generation, || {
                    if let Some(refresh) = &response.refresh_token {
                        self.write_refresh_token(refresh)?;
                    }
                    self.store_response(session, response, requested_at)
                })
                .await;
        }
        let stored = match &session.kind {
            SessionKind::Interactive { .. } => self.stored_id_token(login),
            SessionKind::Workload { .. } | SessionKind::Device => None,
        };
        let mut from_store = stored.is_some();
        let mut proof = match stored {
            Some(proof) => proof,
            None => match self.renew_proof(login, renewal).await? {
                Some(proof) => proof,
                None => return Ok(None),
            },
        };
        let mut requested_at;
        let response = loop {
            let request = AuthenticateRequest {
                provider: session.provider.clone(),
                credential: Credential::Proof(proof.clone()),
            };
            requested_at = self.clock.wall();
            match api.authenticate(&request).await {
                Err(
                    ClientError::LoginRejected
                    | ClientError::Server {
                        status: 401 | 403, ..
                    },
                ) if from_store => {
                    from_store = false;
                    proof = match self.renew_proof(login, renewal).await? {
                        Some(proof) => proof,
                        None => return Ok(None),
                    };
                }
                result => break result?,
            }
        };
        self.commit(generation, || {
            self.store_response(session, response, requested_at)
        })
        .await
    }

    /// Stores a server-issued bearer token.
    fn store_response(
        &self,
        session: &Session,
        response: AuthenticateResponse,
        requested_at: Timestamp,
    ) -> Result<StoredToken, ClientError> {
        let stored = response_token(session, response, requested_at);
        self.write_bearer(&stored)?;
        Ok(stored)
    }

    fn write_bearer(&self, stored: &StoredToken) -> Result<(), ClientError> {
        let bytes = serde_json::to_vec(stored).map_err(|source| ClientError::Session {
            path: self.home.token_file(),
            source,
        })?;
        self.home.write_private(&self.home.token_file(), &bytes)
    }

    /// The proof a session presents when no stored one is usable: a fresh identity-provider
    /// proof for an interactive session, a read of the source for a workload session. `None`
    /// when a login replaced the stored one meanwhile.
    async fn renew_proof(
        &self,
        login: &Login,
        renewal: &Renewal,
    ) -> Result<Option<Proof>, ClientError> {
        let session = &login.session;
        match &session.kind {
            SessionKind::Interactive { login: section } => {
                self.renew(&session.provider, section, login, renewal).await
            }
            SessionKind::Workload { source } => {
                source.read(&self.clock, &self.options).await.map(Some)
            }
            SessionKind::Device => Err(ClientError::DeviceLoginInvalid),
        }
    }

    /// Renews an interactive login from its stored refresh token. A rotated refresh token and
    /// the new identity-provider proof are stored as soon as the provider returns them.
    async fn renew(
        &self,
        name: &ProviderName,
        section: &Value,
        login: &Login,
        renewal: &Renewal,
    ) -> Result<Option<Proof>, ClientError> {
        let token = login
            .refresh_token
            .as_ref()
            .ok_or(ClientError::NoRefreshToken)?;
        let generation = login.generation;
        let provider = self.build_provider(name, section)?;
        renewal.notes.doing(format!("signing in with {name}"));
        let grant = provider
            .renew(token, None, renewal.patience)
            .await
            .map_err(renewal_error)?;
        self.commit(generation, || {
            if let Some(rotated) = grant.refresh_token.as_ref() {
                self.write_refresh_token(rotated)?;
            }
            self.write_id_token(&grant.proof)?;
            Ok(grant.proof)
        })
        .await
    }

    /// The identity-provider proof of the login as it was read when the exchange began, when it
    /// stays valid beyond the configured margin.
    fn stored_id_token(&self, login: &Login) -> Option<Proof> {
        let text = login.id_token.as_ref()?;
        id_token_fresh(
            text,
            self.clock.wall(),
            self.options.id_token_refresh_margin,
        )
        .then(|| Proof::new(text.clone()))
    }

    /// The stored bearer token, when one has been minted.
    fn stored_token(&self) -> Result<Option<StoredToken>, ClientError> {
        let path = self.home.token_file();
        self.home
            .read(&path)?
            .map(|bytes| {
                serde_json::from_slice::<StoredToken>(&bytes).map_err(|source| {
                    ClientError::Session {
                        path: path.clone(),
                        source,
                    }
                })
            })
            .transpose()
    }

    /// Writes the identity-provider proof the session presents.
    fn write_id_token(&self, proof: &Proof) -> Result<(), ClientError> {
        self.home
            .write_private(&self.home.id_token_file(), proof.expose().as_bytes())
    }

    /// Writes the refresh token the provider issued.
    fn write_refresh_token(&self, token: &RefreshToken) -> Result<(), ClientError> {
        self.home
            .write_private(&self.home.refresh_token_file(), token.expose().as_bytes())
    }

    /// Removes the stored refresh token, for a login that brings none.
    fn remove_refresh_token(&self) -> Result<(), ClientError> {
        self.home.remove(&self.home.refresh_token_file())
    }

    /// Removes the interactive login's refresh token and identity-provider proof.
    fn forget_interactive_login(&self) -> Result<(), ClientError> {
        self.remove_refresh_token()?;
        self.home.remove(&self.home.id_token_file())
    }

    /// Builds the provider of an interactive login and checks that it offers one.
    fn interactive_provider(
        &self,
        name: &ProviderName,
        logins: &BTreeMap<ProviderName, Value>,
    ) -> Result<P::Provider, ClientError> {
        let provider = self.build_provider(name, section_of(logins, name)?)?;
        if provider.login() == LoginSupport::Interactive {
            Ok(provider)
        } else {
            Err(ClientError::ProviderNotOffered {
                provider: name.clone(),
            })
        }
    }

    /// Turns a provider's published login section into a provider.
    fn build_provider(
        &self,
        name: &ProviderName,
        section: &Value,
    ) -> Result<P::Provider, ClientError> {
        let config: P::Config =
            serde_json::from_value(section.clone()).map_err(|source| ClientError::LoginConfig {
                provider: name.clone(),
                source,
            })?;
        self.providers.build(config).map_err(ClientError::Provider)
    }

    /// Waits for the browser redirect, either on the loopback listener or as a pasted URL.
    async fn await_redirect(&self, listener: LoopbackListener) -> Result<Url, ClientError> {
        let read_timeout = self.options.callback_read_timeout.get();
        let max_head = self.options.callback_max_head_size.get().as_usize();
        first_redirect(
            &self.clock,
            self.options.login_timeout.get(),
            listener.callback(&self.clock, read_timeout, max_head),
            self.console.pasted_redirect(),
        )
        .await
    }
}

/// Waits for the first login redirect within `timeout`: the loopback callback or a pasted URL,
/// whichever completes first. A failed callback ends the wait with its error.
async fn first_redirect(
    clock: &impl Clock,
    timeout: Duration,
    callback: impl Future<Output = Result<Url, ClientError>>,
    pasted: impl Future<Output = Url>,
) -> Result<Url, ClientError> {
    let redirect = async {
        tokio::select! {
            url = callback => url,
            url = pasted => Ok(url),
        }
    };
    match Clock::timeout(clock, timeout, redirect).await {
        Ok(result) => result,
        Err(_) => Err(ClientError::LoginTimedOut),
    }
}

/// The providers of a server that authenticates with bearer tokens.
fn token_logins(info: Server<Value>) -> Result<BTreeMap<ProviderName, Value>, ClientError> {
    match info.authentication {
        Authentication::Token(token) => Ok(token.login),
        Authentication::None(_) => Err(ClientError::NoAuthentication),
        Authentication::Unrecognized(_) => Err(ClientError::UnsupportedAuthentication),
    }
}

/// Whether an ID token stays valid for more than the configured margin.
fn id_token_fresh(token: &str, now: Timestamp, margin: Duration) -> bool {
    jwt_expiry(token).is_some_and(|expiry| expiry.saturating_duration_since(now) > margin)
}

/// A session's bearer token as handed to a caller, with how fresh it was then.
struct Lease {
    session: Session,
    token: BearerToken,
    freshness: Freshness,
}

impl Lease {
    fn new(
        session: Session,
        stored: &StoredToken,
        now: Timestamp,
        options: &ClientOptions,
    ) -> Self {
        Self {
            session,
            token: BearerToken {
                value: stored.token.clone(),
                expires_at: stored.expires_at,
            },
            freshness: Freshness::of(stored, now, options),
        }
    }
}

/// Prepares the stored bearer token from a server response to a request sent at `requested_at`.
/// The token counts as issued when the request was sent, so the time the exchange took, and the
/// clock skew it hides, only shorten the stored life: the server's expiry is never earlier than
/// the client's.
fn response_token(
    session: &Session,
    response: AuthenticateResponse,
    requested_at: Timestamp,
) -> StoredToken {
    StoredToken {
        generation: session.generation,
        token: response.token,
        issued_at: requested_at,
        expires_at: requested_at + response.lifetime,
    }
}

/// Requires a credential request's host to be the session server's host.
fn check_host(requested: &Url, server: &Url) -> Result<(), ClientError> {
    if requested.host_str() == server.host_str() {
        return Ok(());
    }
    Err(ClientError::HostMismatch {
        requested: requested.host_str().unwrap_or_default().to_owned(),
        server: server.host_str().unwrap_or_default().to_owned(),
    })
}

/// Chooses the provider of an interactive login from the server's offered providers.
fn choose_provider(
    login: &BTreeMap<ProviderName, Value>,
    requested: Option<&ProviderName>,
) -> Result<ProviderName, ClientError> {
    if let Some(name) = requested {
        return if login.contains_key(name) {
            Ok(name.clone())
        } else {
            Err(ClientError::ProviderNotOffered {
                provider: name.clone(),
            })
        };
    }
    let mut names = login.keys();
    match (names.next(), names.next()) {
        (None, _) => Err(ClientError::NoInteractiveProvider),
        (Some(only), None) => Ok(only.clone()),
        _ => Err(ClientError::AmbiguousProvider {
            offered: login
                .keys()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
        }),
    }
}

/// The login section the server published for `name`.
fn section_of<'a>(
    login: &'a BTreeMap<ProviderName, Value>,
    name: &ProviderName,
) -> Result<&'a Value, ClientError> {
    login
        .get(name)
        .ok_or_else(|| ClientError::ProviderNotOffered {
            provider: name.clone(),
        })
}

/// Maps a renewal failure: a refused refresh token is reported as such, anything else as a
/// provider failure.
fn renewal_error(error: PortError) -> ClientError {
    if matches!(error, PortError::Rejected { .. }) {
        ClientError::RenewalRejected(error)
    } else {
        ClientError::Provider(error)
    }
}

#[cfg(test)]
mod tests {
    use gang_clock::TestClock;

    use super::*;

    #[test]
    fn host_mismatch_is_refused_and_matching_host_accepted() {
        let server = Url::parse("https://gang.example.test:8443/").expect("valid url");
        let same = Url::parse("https://gang.example.test/cache/x").expect("valid url");
        let other = Url::parse("https://cache.example.test/").expect("valid url");
        assert!(check_host(&same, &server).is_ok());
        assert!(matches!(
            check_host(&other, &server),
            Err(ClientError::HostMismatch { requested, server })
                if requested == "cache.example.test" && server == "gang.example.test"
        ));
    }

    #[tokio::test]
    async fn silent_login_times_out_at_the_login_timeout() {
        let clock = TestClock::default();
        let started = clock.monotonic();
        let timeout = Duration::from_mins(5);
        let (result, ()) = tokio::join!(
            first_redirect(
                &clock,
                timeout,
                std::future::pending::<Result<Url, ClientError>>(),
                std::future::pending::<Url>(),
            ),
            async {
                clock.advance(timeout);
            },
        );
        let error = result.expect_err("nothing arrives, so the login times out");
        assert!(
            matches!(error, ClientError::LoginTimedOut),
            "unexpected error: {error}"
        );
        assert_eq!(
            clock.monotonic().saturating_duration_since(started),
            timeout
        );
    }

    #[tokio::test]
    async fn callback_within_the_timeout_is_the_redirect() {
        let callback = Url::parse("http://127.0.0.1:1/callback?code=a&state=b").expect("valid url");
        let redirect = first_redirect(
            &TestClock::default(),
            Duration::from_mins(5),
            async { Ok(callback.clone()) },
            std::future::pending::<Url>(),
        )
        .await
        .expect("the callback completes the login");
        assert_eq!(redirect, callback);
    }

    #[tokio::test]
    async fn pasted_url_within_the_timeout_is_the_redirect() {
        let pasted = Url::parse("http://127.0.0.1:1/callback?code=a&state=b").expect("valid url");
        let redirect = first_redirect(
            &TestClock::default(),
            Duration::from_mins(5),
            std::future::pending::<Result<Url, ClientError>>(),
            async { pasted.clone() },
        )
        .await
        .expect("the pasted URL completes the login");
        assert_eq!(redirect, pasted);
    }

    #[tokio::test]
    async fn failed_callback_ends_the_wait_with_its_error() {
        let error = first_redirect(
            &TestClock::default(),
            Duration::from_mins(5),
            async {
                Err(ClientError::Loopback(std::io::Error::other(
                    "listener failed",
                )))
            },
            std::future::pending::<Url>(),
        )
        .await
        .expect_err("the callback error is returned");
        assert!(
            matches!(error, ClientError::Loopback(_)),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn unknown_authentication_scheme_is_unsupported() {
        let info = Server {
            name: gang_wire::name::SERVER.to_owned(),
            remote_executor: Url::parse("grpcs://exec.example.test:443").expect("valid url"),
            remote_cache: Url::parse("grpcs://cache.example.test:443").expect("valid url"),
            ca_certificate: None,
            default_isa: gang_wire::Isa::X86_64,
            action_environments: Vec::new(),
            version: None,
            authentication: Authentication::Unrecognized(serde_json::Map::new()),
        };
        assert!(matches!(
            token_logins(info),
            Err(ClientError::UnsupportedAuthentication)
        ));
    }

    #[test]
    fn id_token_at_the_margin_is_not_fresh() {
        let token = "e30.eyJleHAiOjE4OTM0NTYwMDB9.c2ln";
        let expiry = Timestamp::from_unix_millis(1_893_456_000_000);
        let margin = Duration::from_secs(15);

        assert!(!id_token_fresh(token, expiry - margin, margin));
        assert!(id_token_fresh(
            token,
            expiry - margin - Duration::from_millis(1),
            margin
        ));
        assert!(!id_token_fresh(token, expiry, Duration::ZERO));
    }
}
