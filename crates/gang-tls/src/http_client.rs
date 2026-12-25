//! One HTTP client for Gang: plain HTTP, or HTTPS through this crate's [`TlsConnector`].
//!
//! Buffered requests enforce a whole-request timeout and a response-body cap. Streaming requests
//! bound only the response head; callers bound their own body reads. Redirects are never followed.
//!
//! ```
//! use std::sync::Arc;
//! use gang_clock::SystemClock;
//! use gang_tls::{HttpClient, HttpError, HttpProtocol, HttpRequest, HttpSettings, HttpTransport};
//! use gang_types::{NonZeroBytes, NonZeroDuration, Url};
//!
//! let settings = HttpSettings {
//!     transport: HttpTransport::Plain,
//!     protocol: HttpProtocol::Negotiated,
//!     timeout: NonZeroDuration::from_secs(5),
//!     max_body: NonZeroBytes::kib(1),
//!     clock: Arc::new(SystemClock::default()),
//! };
//! let client = HttpClient::try_new(&settings)?;
//! let url = Url::parse("https://localhost/")?;
//! let request = HttpRequest {
//!     method: http::Method::GET,
//!     url: &url,
//!     bearer: None,
//!     headers: &[],
//!     body: None,
//! };
//! let outcome = tokio::runtime::Builder::new_current_thread()
//!     .enable_all()
//!     .build()?
//!     .block_on(client.send(request));
//! assert!(matches!(outcome, Err(HttpError::UnsupportedScheme { .. })));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::error::Error;
use std::pin::pin;
use std::sync::Arc;

use bytes::Bytes;
use gang_clock::{Clock, Patience};
use gang_types::{AccessToken, NonZeroBytes, NonZeroDuration, Url};
use http::header::{AUTHORIZATION, CONTENT_TYPE};
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::Incoming;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use tokio::sync::Notify;

use crate::{
    Alpn, ConnectorSettings, Dialer, Progress, ServerTrust, TlsConnector, TransportError,
    is_certificate_refused,
};
type StreamingBody =
    http_body_util::combinators::UnsyncBoxBody<Bytes, Box<dyn Error + Send + Sync>>;

/// How a client reaches servers.
pub enum HttpTransport<'a> {
    /// Plain TCP. Refuses `https` URLs; builds no TLS configuration.
    Plain,
    /// TLS 1.3 trusting servers as `trust` says. Refuses `http` URLs.
    Tls {
        /// How the server certificate is trusted.
        trust: ServerTrust<'a>,
    },
}

/// The URL scheme a transport serves: each [`HttpTransport`] serves exactly one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpScheme {
    /// `http`, served by [`HttpTransport::Plain`].
    Http,
    /// `https`, served by [`HttpTransport::Tls`].
    Https,
}

impl HttpScheme {
    /// The scheme of `url`; `None` when it is neither `http` nor `https`.
    #[must_use]
    pub fn of(url: &Url) -> Option<Self> {
        match url.scheme() {
            "http" => Some(Self::Http),
            "https" => Some(Self::Https),
            _ => None,
        }
    }
}

impl HttpTransport<'_> {
    /// The scheme this transport serves.
    #[must_use]
    pub fn scheme(&self) -> HttpScheme {
        match self {
            Self::Plain => HttpScheme::Http,
            Self::Tls { .. } => HttpScheme::Https,
        }
    }
}

/// The HTTP versions a client uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpProtocol {
    /// HTTP/2 only: `h2` over TLS, or prior knowledge (h2c) over plain TCP.
    Http2,
    /// `h2` then `http/1.1` over TLS, with hyper choosing from the negotiated protocol; HTTP/1.1
    /// over plain TCP.
    Negotiated,
}

/// Settings of an [`HttpClient`].
pub struct HttpSettings<'a> {
    /// How servers are reached and trusted.
    pub transport: HttpTransport<'a>,
    /// The HTTP versions used.
    pub protocol: HttpProtocol,
    /// Limit on the whole buffered request, or through the response head for a stream.
    pub timeout: NonZeroDuration,
    /// Largest response body accepted by buffered requests.
    pub max_body: NonZeroBytes,
    /// Clock used for request deadlines and TLS certificate validity.
    pub clock: Arc<dyn Clock>,
}

/// How long a request that was sent is waited for before it is sent again, for a client with
/// patience.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Answer {
    /// The settings' timeout, counted from the connection coming up. For a server that treats a
    /// request that arrives twice as the one: a repeat is then never worse than waiting longer.
    #[default]
    Timeout,
    /// The share a connection is given: half of the patience that is left when the connection
    /// comes up, at least the timeout. For a server that does not: a repeat may be refused as
    /// the reuse of something already spent, and is the wrong default for an answer that is only
    /// slow.
    Share,
}

/// How a client for a single exchange that nobody waits for opens its connections, beyond the
/// plain single try.
///
/// With a [`patience`](Dialing::patience) the client dials until it runs out (see
/// [`Dialer::with_redial`]), and its [`timeout`](HttpSettings::timeout) is the time the answer
/// may take once the connection is up and the request is written: the connection has the
/// patience, the answer the timeout. A request that was sent and not answered ends with
/// [`HttpError::NoAnswer`]; sending it again, on a new connection, is for the caller to decide.
/// Such a client keeps no idle connection, so every request dials.
#[derive(Default)]
pub struct Dialing {
    /// How long to go on dialing; the settings' timeout is the shortest a dial is given.
    pub patience: Option<Patience>,
    /// Told the stages the client's connections reach.
    pub progress: Option<Arc<dyn Progress>>,
    /// How long a sent request is waited for. Only a client with patience repeats it.
    pub answer: Answer,
}

/// A request body and the content type that describes it.
#[derive(Clone)]
pub struct RequestBody {
    /// Value of the `content-type` header.
    pub content_type: &'static str,
    /// The body bytes.
    pub bytes: Bytes,
}

/// A request to send.
#[derive(Clone)]
pub struct HttpRequest<'a> {
    /// The request method.
    pub method: Method,
    /// The absolute URL to request.
    pub url: &'a Url,
    /// Bearer token sent in the `authorization` header, when present.
    pub bearer: Option<&'a AccessToken>,
    /// Extra request headers, sent as given after bearer and content-type headers.
    pub headers: &'a [(HeaderName, HeaderValue)],
    /// Request body, when present.
    pub body: Option<RequestBody>,
}

/// A complete response.
#[derive(Debug)]
pub struct HttpReply {
    /// The response status.
    pub status: StatusCode,
    /// The response headers.
    pub headers: HeaderMap,
    /// The response body, within the configured cap.
    pub body: Bytes,
}

/// A response whose body can be read incrementally without a timeout or size cap.
#[derive(Debug)]
pub struct HttpStream {
    /// The response status.
    pub status: StatusCode,
    /// The response headers.
    pub headers: HeaderMap,
    body: Incoming,
}

impl HttpStream {
    /// Returns the next data frame, skipping trailers, or `None` at the end of the body.
    ///
    /// # Errors
    ///
    /// Returns [`HttpError::Body`] if reading the body fails.
    pub async fn next_chunk(&mut self) -> Result<Option<Bytes>, HttpError> {
        while let Some(frame) = self.body.frame().await {
            let frame = frame.map_err(|error| HttpError::Body(Box::new(error)))?;
            if let Ok(data) = frame.into_data() {
                return Ok(Some(data));
            }
        }
        Ok(None)
    }
}

/// An error raised while sending a request.
#[derive(Debug, thiserror::Error)]
pub enum HttpError {
    /// The TLS configuration could not be built.
    #[error("tls configuration failed")]
    Tls(#[from] TransportError),
    /// The URL scheme is not served by this client's transport.
    #[error("url scheme `{scheme}` is not served by this client")]
    UnsupportedScheme {
        /// The scheme of the rejected URL.
        scheme: String,
    },
    /// The request could not be built.
    #[error("request could not be built")]
    Request(#[source] http::Error),
    /// The connection or protocol failed.
    #[error("request failed")]
    Connect(#[source] hyper_util::client::legacy::Error),
    /// Reading the response body failed.
    #[error("reading the response body failed")]
    Body(#[source] Box<dyn Error + Send + Sync>),
    /// The response head arrived, but its body exceeds the configured cap.
    #[error("response body exceeds the {limit} limit")]
    BodyTooLarge {
        /// The status of the oversized response.
        status: StatusCode,
        /// The cap that was exceeded, the client's `max_body`.
        limit: NonZeroBytes,
    },
    /// The request timeout elapsed.
    #[error("request timed out")]
    TimedOut,
    /// The request was sent on a connection of a client with [`Dialing::patience`], and nothing
    /// came back within the timeout.
    #[error("the request was sent and not answered")]
    NoAnswer,
}

/// A client that sends requests over plain HTTP or HTTPS.
pub struct HttpClient {
    client: Client<Dialer, StreamingBody>,
    /// The scheme the transport serves; requests to any other scheme are refused.
    scheme: HttpScheme,
    timeout: NonZeroDuration,
    /// Largest response body accepted.
    max_body: NonZeroBytes,
    clock: Arc<dyn Clock>,
    /// Woken when a connection is up, when the client has patience for dialing: the timeout
    /// then counts from there.
    connected: Option<Arc<Notify>>,
    patience: Option<Patience>,
    answer: Answer,
    /// Told when an attempt failed and is made again.
    progress: Option<Arc<dyn Progress>>,
}

impl HttpClient {
    /// Builds a client for `settings`.
    ///
    /// # Errors
    ///
    /// Returns [`HttpError::Tls`] when the TLS configuration cannot be built.
    pub fn try_new(settings: &HttpSettings<'_>) -> Result<Self, HttpError> {
        Self::try_new_dialing(settings, Dialing::default())
    }

    /// Builds a client for `settings` whose connections are opened as `dialing` says.
    ///
    /// # Errors
    ///
    /// Returns [`HttpError::Tls`] when the TLS configuration cannot be built.
    pub fn try_new_dialing(
        settings: &HttpSettings<'_>,
        dialing: Dialing,
    ) -> Result<Self, HttpError> {
        let alpn = match settings.protocol {
            HttpProtocol::Http2 => Alpn::H2,
            HttpProtocol::Negotiated => Alpn::H2AndHttp1,
        };
        let tls = match &settings.transport {
            HttpTransport::Plain => None,
            HttpTransport::Tls { trust } => {
                // A handshake may take as long as the patience for dialing allows.
                let handshake_timeout = dialing
                    .patience
                    .and_then(|patience| {
                        NonZeroDuration::try_new(patience.left(&settings.clock)).ok()
                    })
                    .map_or(settings.timeout, |left| settings.timeout.max(left));
                let connector = TlsConnector::try_new(&ConnectorSettings {
                    trust: *trust,
                    identity: None,
                    handshake_timeout,
                    alpn,
                    clock: Arc::clone(&settings.clock),
                })?;
                Some(connector)
            }
        };
        let mut dialer = Dialer::new(tls);
        let mut builder = Client::builder(TokioExecutor::new());
        let mut connected = None;
        let patience = dialing.patience;
        if let Some(patience) = patience {
            dialer = dialer.with_redial(Arc::clone(&settings.clock), patience, settings.timeout);
            connected = Some(Arc::clone(dialer.connected()));
            builder.pool_max_idle_per_host(0);
        }
        let progress = dialing.progress;
        if let Some(progress) = &progress {
            dialer = dialer.with_progress(Arc::clone(progress));
        }
        let client = builder
            .http2_only(settings.protocol == HttpProtocol::Http2)
            .build::<_, StreamingBody>(dialer);
        Ok(Self {
            client,
            scheme: settings.transport.scheme(),
            timeout: settings.timeout,
            max_body: settings.max_body,
            clock: Arc::clone(&settings.clock),
            connected,
            patience,
            answer: dialing.answer,
            progress,
        })
    }

    /// Sends `request` and reads the whole reply, within the configured timeout and body cap.
    ///
    /// # Errors
    ///
    /// Returns [`HttpError::UnsupportedScheme`] before any I/O when the URL scheme does not match
    /// the transport, and the other [`HttpError`] variants for request, connection, body and
    /// timeout failures.
    pub async fn send(&self, request: HttpRequest<'_>) -> Result<HttpReply, HttpError> {
        let built = self.prepare(request)?;
        self.bounded(self.exchange(built)).await
    }

    /// Sends `request` as [`HttpClient::send`] does, and sends it again, on a new connection,
    /// when the connection is lost or nothing is answered, until the patience of a client built
    /// with [`Dialing::patience`] runs out: the last error is returned then. A client without
    /// patience sends once.
    ///
    /// Sending again a request that may have reached the server is safe only for a caller whose
    /// request the server treats the same twice, or for which sending it again is never worse
    /// than not: a request whose answer was lost has had its effect or has not, and only sending
    /// it again can tell the caller which.
    ///
    /// # Errors
    ///
    /// As [`HttpClient::send`], and the error of the last attempt when the patience is spent.
    pub async fn send_patiently(&self, request: HttpRequest<'_>) -> Result<HttpReply, HttpError> {
        let Some(patience) = self.patience else {
            return self.send(request).await;
        };
        let mut failures = 0_u32;
        loop {
            let error = match self.send(request.clone()).await {
                Err(error @ (HttpError::NoAnswer | HttpError::Connect(_))) => error,
                other => return other,
            };
            let left = patience.left(&self.clock);
            if left.is_zero() || is_certificate_refused(&error) {
                return Err(error);
            }
            if let Some(progress) = &self.progress {
                progress.failed(&error);
            }
            if matches!(error, HttpError::Connect(_)) {
                self.clock
                    .sleep(patience.retry_delay(failures).min(left))
                    .await;
                failures = failures.saturating_add(1);
            }
        }
    }

    /// Opens a response for long-lived streams such as server-sent events.
    ///
    /// The configured timeout covers connection, request, and response head only. The body has
    /// no size cap or timeout; the caller must bound its own reads.
    ///
    /// # Errors
    ///
    /// Returns [`HttpError::UnsupportedScheme`] before I/O for a mismatched scheme, or another
    /// [`HttpError`] for request, connection, or timeout failures.
    pub async fn open(&self, request: HttpRequest<'_>) -> Result<HttpStream, HttpError> {
        let built = self.prepare(request)?;
        self.bounded(self.head(built)).await
    }
    /// Opens a streamed response to an already constructed, streaming request.
    ///
    /// The request URI must be absolute and use the scheme served by this client. The timeout
    /// covers the response head, not the response body.
    ///
    /// # Errors
    ///
    /// Returns [`HttpError::UnsupportedScheme`] for a mismatched scheme and an [`HttpError`]
    /// when the connection, request, or response head fails.
    pub async fn open_request(
        &self,
        request: http::Request<
            http_body_util::combinators::UnsyncBoxBody<Bytes, Box<dyn Error + Send + Sync>>,
        >,
    ) -> Result<HttpStream, HttpError> {
        let scheme = request.uri().scheme_str().unwrap_or_default();
        let expected = match self.scheme {
            HttpScheme::Http => "http",
            HttpScheme::Https => "https",
        };
        if scheme != expected {
            return Err(HttpError::UnsupportedScheme {
                scheme: scheme.to_owned(),
            });
        }
        self.bounded(self.head(request)).await
    }

    /// Runs `exchange` within the timeout: counted from the call, or, for a client with patience
    /// for dialing, from the moment its connection is up.
    async fn bounded<T>(
        &self,
        exchange: impl Future<Output = Result<T, HttpError>>,
    ) -> Result<T, HttpError> {
        let Some(connected) = &self.connected else {
            return Clock::timeout(&self.clock, self.timeout.get(), exchange)
                .await
                .unwrap_or(Err(HttpError::TimedOut));
        };
        let mut exchange = pin!(exchange);
        let mut up = pin!(connected.notified());
        up.as_mut().enable();
        tokio::select! {
            result = &mut exchange => return result,
            () = &mut up => {}
        }
        let answer = match (self.answer, self.patience) {
            (Answer::Share, Some(patience)) => {
                (patience.left(&self.clock) / 2).max(self.timeout.get())
            }
            _ => self.timeout.get(),
        };
        Clock::timeout(&self.clock, answer, exchange)
            .await
            .unwrap_or(Err(HttpError::NoAnswer))
    }

    /// Validates the transport scheme and builds the request before any I/O.
    fn prepare(&self, request: HttpRequest<'_>) -> Result<http::Request<StreamingBody>, HttpError> {
        if HttpScheme::of(request.url) != Some(self.scheme) {
            return Err(HttpError::UnsupportedScheme {
                scheme: request.url.scheme().to_owned(),
            });
        }
        Self::build_request(request)
    }

    fn build_request(request: HttpRequest<'_>) -> Result<http::Request<StreamingBody>, HttpError> {
        let mut builder = http::Request::builder()
            .method(request.method)
            .uri(request.url.as_str());
        if let Some(token) = request.bearer {
            let mut value = HeaderValue::from_str(&format!("Bearer {}", token.expose()))
                .map_err(|error| HttpError::Request(error.into()))?;
            value.set_sensitive(true);
            builder = builder.header(AUTHORIZATION, value);
        }
        let body = match request.body {
            Some(body) => {
                builder = builder.header(CONTENT_TYPE, body.content_type);
                body.bytes
            }
            None => Bytes::new(),
        };
        for (name, value) in request.headers {
            builder = builder.header(name, value);
        }
        builder
            .body(
                Full::new(body)
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
            .map_err(HttpError::Request)
    }

    /// Acquires a response head without consuming its body.
    async fn head(&self, request: http::Request<StreamingBody>) -> Result<HttpStream, HttpError> {
        let response = self
            .client
            .request(request)
            .await
            .map_err(HttpError::Connect)?;
        let (parts, body) = response.into_parts();
        Ok(HttpStream {
            status: parts.status,
            headers: parts.headers,
            body,
        })
    }

    async fn exchange(
        &self,
        request: http::Request<StreamingBody>,
    ) -> Result<HttpReply, HttpError> {
        let HttpStream {
            status,
            headers,
            body,
        } = self.head(request).await?;
        let body = Limited::new(body, self.max_body.get().as_usize())
            .collect()
            .await
            .map_err(|error| {
                if error.downcast_ref::<LengthLimitError>().is_some() {
                    HttpError::BodyTooLarge {
                        status,
                        limit: self.max_body,
                    }
                } else {
                    HttpError::Body(error)
                }
            })?
            .to_bytes();
        Ok(HttpReply {
            status,
            headers,
            body,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn open_request_streams_request_and_response() -> gang_testkit::TestResult {
        use gang_clock::SystemClock;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::{mpsc, oneshot};
        use tokio_stream::wrappers::ReceiverStream;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let (received, wait_received) = oneshot::channel();
        let (finish, wait_finish) = oneshot::channel();
        let (respond, wait_respond) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let mut request = Vec::new();
            let mut byte = [0; 1];
            while !request.ends_with(b"5\r\nhello\r\n") {
                socket.read_exact(&mut byte).await?;
                request.push(byte[0]);
            }
            let _ = received.send(());
            let _ = wait_respond.await;
            let mut terminator = [0; 5];
            socket.read_exact(&mut terminator).await?;
            assert_eq!(&terminator, b"0\r\n\r\n");
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nfirst\r\n")
                .await?;
            let _ = wait_finish.await;
            socket.write_all(b"0\r\n\r\n").await
        });
        let client = HttpClient::try_new(&HttpSettings {
            transport: HttpTransport::Plain,
            protocol: HttpProtocol::Negotiated,
            timeout: NonZeroDuration::from_secs(5),
            max_body: NonZeroBytes::kib(1),
            clock: Arc::new(SystemClock::default()),
        })?;
        let (send, receive) = mpsc::channel(1);
        send.send(Ok::<_, Box<dyn Error + Send + Sync>>(
            hyper::body::Frame::data(Bytes::from_static(b"hello")),
        ))
        .await
        .map_err(|_| "request receiver stopped")?;
        let body = http_body_util::StreamBody::new(ReceiverStream::new(receive)).boxed_unsync();
        let request = http::Request::post(format!("http://{address}/")).body(body)?;
        let response = client.open_request(request);
        tokio::pin!(response);
        tokio::select! {
            result = &mut response => return Err(format!("response arrived before request ended: {result:?}").into()),
            result = wait_received => result?,
        }
        drop(send);
        respond.send(()).map_err(|()| "server stopped")?;
        let mut response = response.await?;
        assert_eq!(
            response.next_chunk().await?,
            Some(Bytes::from_static(b"first"))
        );
        finish.send(()).map_err(|()| "server stopped")?;
        assert_eq!(response.next_chunk().await?, None);
        server.await??;
        Ok(())
    }

    #[test]
    fn no_http_error_repeats_its_source() {
        let request_error = http::Request::builder()
            .method("invalid method")
            .body(())
            .expect_err("a method containing a space is invalid");
        // hyper_util::client::legacy::Error has no public constructor.
        let errors = [
            HttpError::Tls(TransportError::HandshakeTimeout),
            HttpError::UnsupportedScheme {
                scheme: "ftp".to_owned(),
            },
            HttpError::Request(request_error),
            HttpError::Body(Box::new(std::io::Error::other("connection broke"))),
            HttpError::BodyTooLarge {
                status: StatusCode::OK,
                limit: NonZeroBytes::kib(1),
            },
            HttpError::TimedOut,
        ];

        gang_testkit::assert_sources_not_repeated(&errors);
    }
}
