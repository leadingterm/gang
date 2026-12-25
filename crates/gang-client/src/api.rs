//! The HTTP client for a Gang server: its server information, token minting, certificate
//! issuance, revocation, and principal restoration.

use std::borrow::Cow;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use gang_clock::{Clock, Patience, Tick, Timestamp};
use gang_tls::{
    Dialing, HttpClient, HttpError, HttpProtocol, HttpReply, HttpRequest, HttpScheme, HttpSettings,
    HttpTransport, Progress, RequestBody, ServerTrust,
};
use gang_types::{AccessToken, CertSerial, DeviceSecret, Identity, Url};
use gang_wire::routes::{self, Method, Route};
use gang_wire::{
    AuthenticateRequest, AuthenticateResponse, Certificate, CreateCertificateRequest,
    DeviceAuthorization, ErrorReason, ErrorResponse, Principal, RedeemDeviceAuthorizationRequest,
    RevokePrincipalResponse, Server, Session,
};
use http::header::{DATE, RETRY_AFTER};
use http::{HeaderMap, StatusCode};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::errors::ClientError;
use crate::options::ClientOptions;

/// How an exchange that is not an interactive command's is carried out.
#[derive(Clone, Default)]
pub(crate) struct Exchange {
    /// Told the stages the exchange's connections reach.
    pub progress: Option<Arc<dyn Progress>>,
    /// When nobody waits for the exchange: how long it may go on. Every connection and every
    /// request takes its share of the time left, never less than the interactive limits, and a
    /// request that was sent and not answered is sent again, on a new connection.
    ///
    /// Sending it again until the time is up is never worse than giving up. If the first request
    /// was processed, its answer is lost and so is anything it rotated, whether this exchange or
    /// the next presents the old credential once the server no longer shares the grant between
    /// presentations; if it never arrived, the old credential is still good and only a repeat
    /// uses it. Many repeats fall inside the server's reuse window, which is what the short wait
    /// for each answer buys.
    pub patience: Option<Patience>,
}

/// An HTTP client bound to one Gang server.
///
/// Only `http` and `https` base URLs are accepted. Over `https`, TLS verifies the server
/// according to the [`ServerTrust`] given to [`ServerApi::try_new`]. Over `http` there is no TLS
/// and no certificate store is read. The client holds no bearer token: each request takes the
/// bearer token to present, if any. Redirects are not followed. Each attempt is bounded by the
/// HTTP timeout, while attempts and retry delays share the API retry budget. Every response body
/// is capped at the configured size.
pub struct ServerApi {
    http: HttpClient,
    base: Url,
    /// The longest server error text quoted in a message, in characters.
    max_error_chars: NonZeroUsize,
    clock: Arc<dyn Clock>,
    retry_initial: Duration,
    retry_max: Duration,
    retry_budget: Duration,
    patience: Option<Patience>,
}

impl ServerApi {
    /// Builds a client for the server at `base`. Performs no I/O.
    ///
    /// `trust` decides how an `https` server's certificate is verified. Plain `http` ignores
    /// it. An `https` server is offered `h2` then `http/1.1` in ALPN; a plain `http` server is
    /// reached over HTTP/2 with prior knowledge.
    ///
    /// `clock` judges whether an `https` server's certificate is within its validity period.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::UnsupportedServerUrl`] when `base` is neither `http` nor
    /// `https`, before any TLS configuration is built; [`ClientError::Tls`] when the TLS
    /// configuration is rejected; and [`ClientError::Transport`] when the HTTP client cannot
    /// be built.
    pub fn try_new(
        base: &Url,
        trust: ServerTrust<'_>,
        options: &ClientOptions,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ClientError> {
        Self::for_exchange(base, trust, options, clock, Exchange::default())
    }

    /// As [`ServerApi::try_new`], for an exchange carried out as `exchange` says.
    pub(crate) fn for_exchange(
        base: &Url,
        trust: ServerTrust<'_>,
        options: &ClientOptions,
        clock: Arc<dyn Clock>,
        exchange: Exchange,
    ) -> Result<Self, ClientError> {
        let scheme = HttpScheme::of(base)
            .ok_or_else(|| ClientError::UnsupportedServerUrl { url: base.clone() })?;
        let (transport, protocol) = match scheme {
            HttpScheme::Https => (HttpTransport::Tls { trust }, HttpProtocol::Negotiated),
            HttpScheme::Http => (HttpTransport::Plain, HttpProtocol::Http2),
        };
        let http = HttpClient::try_new_dialing(
            &HttpSettings {
                transport,
                protocol,
                timeout: options.http_timeout,
                max_body: options.max_response_size,
                clock: clock.clone(),
            },
            Dialing {
                patience: exchange.patience,
                progress: exchange.progress,
            },
        )
        .map_err(|error| client_error(base, error))?;
        Ok(Self {
            http,
            base: base.clone(),
            max_error_chars: options.max_error_message_chars,
            clock,
            retry_initial: options.api_retry_initial_backoff.get(),
            retry_max: options.api_retry_max_backoff.get(),
            retry_budget: options.api_retry_budget.get(),
            patience: exchange.patience,
        })
    }

    /// Fetches the server's public information from its unauthenticated endpoint.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::RateLimited`] for a 429 answer, [`ClientError::Server`] for another
    /// non-2xx answer, [`ClientError::BodyTooLarge`]
    /// for an oversized body, [`ClientError::Body`] when the body is not a server
    /// document, and [`ClientError::Transport`] when the server cannot be reached.
    pub async fn server(
        &self,
        bearer: Option<&AccessToken>,
    ) -> Result<Server<serde_json::Value>, ClientError> {
        self.execute(
            bearer,
            &routes::GET_SERVER,
            routes::GET_SERVER.template,
            None,
        )
        .await
    }

    /// Fetches the caller's session, optionally presenting its bearer token.
    ///
    /// # Errors
    ///
    /// Returns a transport, server, or response decoding error.
    pub async fn session(&self, bearer: Option<&AccessToken>) -> Result<Session, ClientError> {
        self.execute(
            bearer,
            &routes::GET_SESSION,
            routes::GET_SESSION.template,
            None,
        )
        .await
    }

    /// Fetches the server document together with the server's wall clock, read from the `Date`
    /// header of the answer (`None` when it is absent or not an HTTP date).
    ///
    /// # Errors
    ///
    /// As [`ServerApi::server`].
    pub async fn server_and_time(
        &self,
        bearer: Option<&AccessToken>,
    ) -> Result<(Server<serde_json::Value>, Option<Timestamp>), ClientError> {
        self.execute_timed(
            bearer,
            &routes::GET_SERVER,
            routes::GET_SERVER.template,
            None,
        )
        .await
    }

    /// Exchanges an identity-provider proof for a short-lived Gang bearer token.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::RateLimited`] for a 429 answer, [`ClientError::Server`] for another
    /// non-2xx answer (for example when the proof is
    /// rejected; the server's reason is in its message), [`ClientError::BodyTooLarge`] for an
    /// oversized body, [`ClientError::Body`] when the body is not an authentication response,
    /// and [`ClientError::Transport`] when the server cannot be reached.
    pub async fn authenticate(
        &self,
        request: &AuthenticateRequest,
    ) -> Result<AuthenticateResponse, ClientError> {
        let result = self
            .execute(
                None,
                &routes::AUTHENTICATE_SESSION,
                routes::AUTHENTICATE_SESSION.template,
                Some(encode(request)?),
            )
            .await;
        match result {
            Err(ClientError::LoginRejected)
                if matches!(&request.credential, gang_wire::Credential::Proof(_)) =>
            {
                Err(ClientError::Server {
                    status: 401,
                    message: "proof rejected".to_owned(),
                    retry_after: None,
                })
            }
            other => other,
        }
    }

    /// Starts a device authorization.
    ///
    /// # Errors
    ///
    /// Returns a transport, server, or response decoding error.
    pub async fn create_device_authorization(&self) -> Result<DeviceAuthorization, ClientError> {
        self.execute(
            None,
            &routes::CREATE_DEVICE_AUTHORIZATION,
            routes::CREATE_DEVICE_AUTHORIZATION.template,
            None,
        )
        .await
    }

    /// Redeems a device authorization with its secret.
    ///
    /// # Errors
    ///
    /// Returns a pending, expired, rate-limit, transport, server, or decoding error.
    pub async fn redeem_device_authorization(
        &self,
        code: &str,
        secret: &DeviceSecret,
    ) -> Result<AuthenticateResponse, ClientError> {
        let path = routes::REDEEM_DEVICE_AUTHORIZATION.path(&code.to_owned());
        match self
            .execute(
                None,
                &routes::REDEEM_DEVICE_AUTHORIZATION,
                &path,
                Some(encode(&RedeemDeviceAuthorizationRequest {
                    secret: secret.clone(),
                })?),
            )
            .await
        {
            Err(ClientError::Server { status: 404, .. }) => Err(ClientError::DeviceLoginExpired),
            result => result,
        }
    }

    /// Submits a certificate signing request and returns the issued certificate.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::RateLimited`] for a 429 answer, [`ClientError::Server`] for another
    /// non-2xx answer (the server's refusal reason
    /// is in its message), [`ClientError::BodyTooLarge`] for an oversized body,
    /// [`ClientError::Body`] when the body is not a certificate, and
    /// [`ClientError::Transport`] when the server cannot be reached.
    pub async fn create_certificate(
        &self,
        bearer: Option<&AccessToken>,
        request: &CreateCertificateRequest,
    ) -> Result<Certificate, ClientError> {
        self.execute(
            bearer,
            &routes::CREATE_CERTIFICATE,
            routes::CREATE_CERTIFICATE.template,
            Some(encode(request)?),
        )
        .await
    }

    /// Revokes one certificate. The server decides whether the bearer token's holder may
    /// revoke.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::RateLimited`] for a 429 answer, [`ClientError::Server`] for another
    /// non-2xx answer (the server's refusal reason
    /// is in its message), [`ClientError::BodyTooLarge`] for an oversized body,
    /// [`ClientError::Body`] when the body is not a certificate, and
    /// [`ClientError::Transport`] when the server cannot be reached.
    pub async fn revoke_certificate(
        &self,
        bearer: Option<&AccessToken>,
        serial: &CertSerial,
    ) -> Result<Certificate, ClientError> {
        let path = routes::REVOKE_CERTIFICATE.path(serial);
        self.execute(bearer, &routes::REVOKE_CERTIFICATE, &path, None)
            .await
    }

    /// Revokes a principal and the certificates it holds. The server decides whether the
    /// bearer token's holder may revoke.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::RateLimited`] for a 429 answer, [`ClientError::Server`] for another
    /// non-2xx answer (the server's refusal reason
    /// is in its message), [`ClientError::BodyTooLarge`] for an oversized body,
    /// [`ClientError::Body`] when the body is not a revocation response, and
    /// [`ClientError::Transport`] when the server cannot be reached.
    pub async fn revoke_principal(
        &self,
        bearer: Option<&AccessToken>,
        identity: &Identity,
    ) -> Result<RevokePrincipalResponse, ClientError> {
        let path = routes::REVOKE_PRINCIPAL.path(identity);
        self.execute(bearer, &routes::REVOKE_PRINCIPAL, &path, None)
            .await
    }

    /// Restores a revoked principal. The server decides whether the bearer token's holder may
    /// restore.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::RateLimited`] for a 429 answer, [`ClientError::Server`] for another
    /// non-2xx answer (the server's refusal reason
    /// is in its message), [`ClientError::BodyTooLarge`] for an oversized body,
    /// [`ClientError::Body`] when the body is not a principal, and
    /// [`ClientError::Transport`] when the server cannot be reached.
    pub async fn restore_principal(
        &self,
        bearer: Option<&AccessToken>,
        identity: &Identity,
    ) -> Result<Principal, ClientError> {
        let path = routes::RESTORE_PRINCIPAL.path(identity);
        self.execute(bearer, &routes::RESTORE_PRINCIPAL, &path, None)
            .await
    }

    /// Sends the request for `route` to `path`, with `json` as its body, `bearer` as its
    /// authorization, and decodes a success answer as `T`.
    async fn execute<T: DeserializeOwned>(
        &self,
        bearer: Option<&AccessToken>,
        route: &Route,
        path: &str,
        json: Option<Bytes>,
    ) -> Result<T, ClientError> {
        self.execute_timed(bearer, route, path, json)
            .await
            .map(|(value, _)| value)
    }

    /// As [`ServerApi::execute`], with the server's clock reading from the answer's `Date`
    /// header.
    async fn execute_timed<T: DeserializeOwned>(
        &self,
        bearer: Option<&AccessToken>,
        route: &Route,
        path: &str,
        json: Option<Bytes>,
    ) -> Result<(T, Option<Timestamp>), ClientError> {
        let (reply, envelope) = self.send(bearer, route, path, json).await?;
        let server_time = server_time(&reply.headers);
        if reply.status == StatusCode::TOO_MANY_REQUESTS {
            return Err(ClientError::RateLimited {
                retry_after: retry_after_header(&reply.headers, self.clock.wall()).or_else(|| {
                    envelope
                        .as_ref()
                        .and_then(|value| value.error.retry_delay())
                }),
            });
        }
        if !reply.status.is_success() || grpc_unavailable(&reply.headers) {
            if let Some(envelope) = &envelope {
                match (reply.status, envelope.error.reason()) {
                    (StatusCode::BAD_REQUEST, Some(ErrorReason::AuthorizationPending)) => {
                        return Err(ClientError::AuthorizationPending);
                    }
                    (StatusCode::NOT_FOUND, Some(ErrorReason::DeviceAuthorizationNotFound)) => {
                        return Err(ClientError::DeviceLoginExpired);
                    }
                    (StatusCode::UNAUTHORIZED, Some(ErrorReason::ProofRejected))
                        if route.template == routes::AUTHENTICATE_SESSION.template =>
                    {
                        return Err(ClientError::LoginRejected);
                    }
                    _ => {}
                }
            }
            // A 503 asks for a wait like a 429: its header first, else the envelope parsed above.
            let retry_after = if reply.status == StatusCode::SERVICE_UNAVAILABLE
                || grpc_unavailable(&reply.headers)
            {
                retry_after_header(&reply.headers, self.clock.wall()).or_else(|| {
                    envelope
                        .as_ref()
                        .and_then(|envelope| envelope.error.retry_delay())
                })
            } else {
                None
            };
            let status = if grpc_unavailable(&reply.headers) {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                reply.status
            };
            return Err(ClientError::Server {
                status: status.as_u16(),
                message: server_message(envelope, status, &reply.body, self.max_error_chars),
                retry_after,
            });
        }
        let value = serde_json::from_slice(&reply.body).map_err(ClientError::Body)?;
        Ok((value, server_time))
    }

    /// The time left for attempts and retry delays that began at `started`: the retry budget,
    /// or, for an exchange with patience, the time its patience has left if that is longer.
    fn remaining(&self, started: Tick) -> Duration {
        let budget = self
            .retry_budget
            .saturating_sub(self.clock.monotonic().saturating_duration_since(started));
        self.patience
            .map_or(budget, |patience| budget.max(patience.left(&self.clock)))
    }

    /// Sends only explicitly safe refusals again, within one budget.
    async fn send(
        &self,
        bearer: Option<&AccessToken>,
        route: &Route,
        path: &str,
        json: Option<Bytes>,
    ) -> Result<(HttpReply, Option<ErrorResponse>), ClientError> {
        let url = self.base.join(path)?;
        let method = match route.method {
            Method::Get => http::Method::GET,
            Method::Post => http::Method::POST,
        };
        let started = self.clock.monotonic();
        let mut backoff = self.retry_initial.min(self.retry_max);
        loop {
            let remaining = self.remaining(started);
            if remaining.is_zero() {
                return Err(client_error(&self.base, HttpError::TimedOut));
            }
            let body = json.clone().map(|bytes| RequestBody {
                content_type: "application/json",
                bytes,
            });
            let request = HttpRequest {
                method: method.clone(),
                url: &url,
                bearer,
                headers: &[],
                body,
            };
            let reply = if self.patience.is_some() {
                // Bounded by the patience, which the client holds.
                self.http.send_patiently(request).await
            } else {
                Clock::timeout(&self.clock, remaining, self.http.send(request))
                    .await
                    .map_err(|_| client_error(&self.base, HttpError::TimedOut))?
            }
            .map_err(|error| client_error(&self.base, error))?;
            let envelope = if !reply.status.is_success() || grpc_unavailable(&reply.headers) {
                serde_json::from_slice::<ErrorResponse>(&reply.body).ok()
            } else {
                None
            };
            let unavailable = reply.status != StatusCode::TOO_MANY_REQUESTS
                && (reply.status == StatusCode::SERVICE_UNAVAILABLE
                    || grpc_unavailable(&reply.headers));
            let safe = method == http::Method::GET
                || method == http::Method::HEAD
                || reply
                    .headers
                    .get(gang_types::handover::REQUEST_NOT_STARTED_HEADER)
                    .is_some_and(|value| value == "true");
            if !unavailable || !safe {
                return Ok((reply, envelope));
            }
            let requested = retry_after_header(&reply.headers, self.clock.wall())
                .or_else(|| {
                    envelope
                        .as_ref()
                        .and_then(|value| value.error.retry_delay())
                })
                .unwrap_or_default();
            let delay = backoff.max(requested);
            let remaining = self.remaining(started);
            if remaining.is_zero() {
                return Ok((reply, envelope));
            }
            self.clock.sleep(delay.min(remaining)).await;
            if self.remaining(started).is_zero() {
                return Ok((reply, envelope));
            }
            backoff = backoff.saturating_mul(2).min(self.retry_max);
        }
    }
}

/// The client error for a failed HTTP exchange with the server at `server`.
fn client_error(server: &Url, error: HttpError) -> ClientError {
    match error {
        HttpError::Tls(error) => ClientError::Tls(error),
        HttpError::BodyTooLarge { limit, .. } => ClientError::BodyTooLarge { limit },
        other => ClientError::transport(server, other),
    }
}

/// The server's clock reading in the `Date` header of an answer; `None` when the header is
/// absent or not an HTTP date.
fn server_time(headers: &HeaderMap) -> Option<Timestamp> {
    headers
        .get(DATE)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_http_date)
}

/// Parses an HTTP `Date` header into a timestamp. `None` for text that is not an HTTP date or
/// that lies before the Unix epoch.
pub(crate) fn parse_http_date(text: &str) -> Option<Timestamp> {
    let time = httpdate::parse_http_date(text).ok()?;
    let millis = time.duration_since(UNIX_EPOCH).ok()?.as_millis();
    u64::try_from(millis).ok().map(Timestamp::from_unix_millis)
}

/// The minimum wait requested by a numeric or HTTP-date Retry-After header.
fn retry_after_header(headers: &HeaderMap, now: Timestamp) -> Option<Duration> {
    let text = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(seconds) = text.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    Some(parse_http_date(text)?.saturating_duration_since(now))
}

fn grpc_unavailable(headers: &HeaderMap) -> bool {
    headers
        .get("grpc-status")
        .is_some_and(|value| value == "14")
}

/// Encodes a request body as JSON.
fn encode(request: &impl Serialize) -> Result<Bytes, ClientError> {
    serde_json::to_vec(request)
        .map(Bytes::from)
        .map_err(ClientError::Request)
}

/// The human-readable reason of a non-2xx answer: the `message` of its parsed error `envelope`
/// when it has one, else the `body` text cut to `max_chars` characters, else the status reason.
/// The envelope is taken by value so its message moves out without a copy.
fn server_message(
    envelope: Option<ErrorResponse>,
    status: StatusCode,
    body: &[u8],
    max_chars: NonZeroUsize,
) -> String {
    if let Some(envelope) = envelope {
        return envelope.error.message;
    }
    let text = String::from_utf8_lossy(body);
    let text = text.trim();
    if text.is_empty() {
        return status
            .canonical_reason()
            .map_or_else(|| status.to_string(), str::to_owned);
    }
    truncate_chars(text, max_chars).into_owned()
}

/// Borrows text within the character limit, or returns its prefix followed by an ellipsis.
#[must_use]
pub(crate) fn truncate_chars(text: &str, max_chars: NonZeroUsize) -> Cow<'_, str> {
    match text.char_indices().nth(max_chars.get()) {
        Some((cut, _)) => Cow::Owned(format!("{}...", &text[..cut])),
        None => Cow::Borrowed(text),
    }
}

#[cfg(test)]
mod tests {
    use gang_clock::{TestClock, Timestamp};
    use gang_tls::ServerTrust;
    use gang_types::{CaPin, Url};
    use gang_wire::{ErrorReason, ErrorResponse, Status};
    use http::header::RETRY_AFTER;
    use http::{HeaderMap, HeaderValue, StatusCode};

    use std::borrow::Cow;
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    use super::{ServerApi, parse_http_date, retry_after_header, server_message, truncate_chars};
    use crate::errors::ClientError;
    use crate::options::ClientOptions;

    fn max_chars() -> NonZeroUsize {
        ClientOptions::default().max_error_message_chars
    }

    #[test]
    fn truncate_chars_borrows_shorter_text() {
        let limit = NonZeroUsize::new(3).expect("3 is non-zero");
        assert!(matches!(truncate_chars("ab", limit), Cow::Borrowed("ab")));
    }

    #[test]
    fn truncate_chars_borrows_exact_length_text() {
        let limit = NonZeroUsize::new(3).expect("3 is non-zero");
        assert!(matches!(truncate_chars("abc", limit), Cow::Borrowed("abc")));
    }

    #[test]
    fn truncate_chars_owns_truncated_text() {
        let limit = NonZeroUsize::new(3).expect("3 is non-zero");
        assert!(matches!(truncate_chars("abcd", limit), Cow::Owned(text) if text == "abc..."));
    }

    #[test]
    fn truncate_chars_cuts_at_multibyte_boundary() {
        let limit = NonZeroUsize::new(2).expect("2 is non-zero");
        assert!(matches!(truncate_chars("aé界", limit), Cow::Owned(text) if text == "aé..."));
    }

    #[test]
    fn error_envelope_yields_its_message() {
        let envelope = ErrorResponse::from(Status::new(
            ErrorReason::ProofRejected,
            "proof rejected",
            [],
        ));
        let body = serde_json::to_vec(&envelope).expect("error serializes");
        assert_eq!(
            server_message(Some(envelope), StatusCode::UNAUTHORIZED, &body, max_chars()),
            "proof rejected"
        );
    }

    #[test]
    fn plain_text_body_is_trimmed_and_used() {
        assert_eq!(
            server_message(
                None,
                StatusCode::BAD_GATEWAY,
                b"  upstream down\n",
                max_chars()
            ),
            "upstream down"
        );
    }

    #[test]
    fn empty_body_uses_the_status_reason() {
        assert_eq!(
            server_message(None, StatusCode::NOT_FOUND, b"", max_chars()),
            "Not Found"
        );
    }

    #[test]
    fn long_text_body_is_cut_at_the_configured_limit() {
        let limit = NonZeroUsize::new(5).expect("5 is non-zero");

        let message = server_message(None, StatusCode::BAD_GATEWAY, b"abcdefgh", limit);

        assert_eq!(message, "abcde...");
    }

    #[test]
    fn parses_the_rfc_example_date() {
        let parsed = parse_http_date("Sun, 06 Nov 1994 08:49:37 GMT");

        assert_eq!(parsed, Some(Timestamp::from_unix_millis(784_111_777_000)));
    }

    #[test]
    fn the_epoch_is_a_date() {
        let parsed = parse_http_date("Thu, 01 Jan 1970 00:00:00 GMT");

        assert_eq!(parsed, Some(Timestamp::UNIX_EPOCH));
    }

    #[test]
    fn garbage_is_not_a_date() {
        assert_eq!(parse_http_date("next tuesday, probably"), None);
        assert_eq!(parse_http_date(""), None);
    }

    fn headers_with_retry_after(value: &'static str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(RETRY_AFTER, HeaderValue::from_static(value));
        headers
    }

    #[test]
    fn retry_after_seconds_are_the_wait() {
        let wait = retry_after_header(&headers_with_retry_after("7"), Timestamp::UNIX_EPOCH);

        assert_eq!(wait, Some(std::time::Duration::from_secs(7)));
    }

    #[test]
    fn retry_after_seconds_are_trimmed() {
        let wait = retry_after_header(&headers_with_retry_after("  12 "), Timestamp::UNIX_EPOCH);

        assert_eq!(wait, Some(std::time::Duration::from_secs(12)));
    }

    #[test]
    fn retry_after_http_date_is_a_wait() {
        let date = "Wed, 21 Oct 2015 07:28:00 GMT";
        let now = Timestamp::from_unix_millis(1_445_412_479_000);
        let wait = retry_after_header(&headers_with_retry_after(date), now);
        assert_eq!(wait, Some(std::time::Duration::from_secs(1)));
    }

    #[test]
    fn absent_retry_after_is_no_wait() {
        assert_eq!(
            retry_after_header(&HeaderMap::new(), Timestamp::UNIX_EPOCH),
            None
        );
    }

    fn pin() -> CaPin {
        CaPin::of_spki(b"test")
    }

    fn clock() -> Arc<TestClock> {
        Arc::new(TestClock::new(Timestamp::UNIX_EPOCH))
    }

    #[test]
    fn non_http_scheme_is_unsupported() {
        let base = Url::parse("ftp://gang.example/").expect("the url parses");
        let pin = pin();
        let error = ServerApi::try_new(
            &base,
            ServerTrust::Pin(&pin),
            &ClientOptions::default(),
            clock(),
        )
        .err()
        .expect("an ftp base is refused");
        match error {
            ClientError::UnsupportedServerUrl { url } => assert_eq!(url, base),
            other => panic!("expected UnsupportedServerUrl, got {other}"),
        }
    }

    #[test]
    fn plain_http_base_is_accepted() {
        let base = Url::parse("http://gang.example/").expect("the url parses");
        let pin = pin();
        let result = ServerApi::try_new(
            &base,
            ServerTrust::Pin(&pin),
            &ClientOptions::default(),
            clock(),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn https_base_with_pin_is_accepted() {
        let base = Url::parse("https://gang.example/").expect("the url parses");
        let pin = pin();
        let result = ServerApi::try_new(
            &base,
            ServerTrust::Pin(&pin),
            &ClientOptions::default(),
            clock(),
        );
        assert!(result.is_ok());
    }
}
