//! HTTP client behaviour: protocols, bearer and body handling, body caps, redirects, pinned TLS
//! trust and request timeouts. Servers are loopback hyper services, one task per connection.

use std::convert::Infallible;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::Duration;

use bytes::Bytes;
use gang_clock::{Clock, Patience, SystemClock, TestClock};
use gang_tls::{
    Alpn, Answer, Dialing, HttpClient, HttpError, HttpProtocol, HttpReply, HttpRequest,
    HttpSettings, HttpTransport, Progress, RequestBody, ServerTrust, Stage, is_certificate_refused,
};
use gang_types::{AccessToken, NonZeroBytes, NonZeroDuration, Url};
use http::header::{AUTHORIZATION, CONTENT_TYPE, HeaderName, LOCATION};
use http::{HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::{http1, http2};
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use crate::support::{ServerChain, TransportFixture};

const TIMEOUT: NonZeroDuration = NonZeroDuration::from_secs(5);
const MAX_BODY: NonZeroBytes = NonZeroBytes::kib(1);

/// Which HTTP version a loopback server speaks.
#[derive(Clone, Copy)]
enum Speaks {
    Http1,
    Http2,
}

fn header_text(request: &Request<Incoming>, name: HeaderName) -> String {
    request
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned()
}

async fn respond(request: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
    let path = request.uri().path().to_owned();
    let authorization = header_text(&request, AUTHORIZATION);
    let content_type = header_text(&request, CONTENT_TYPE);
    let extra = header_text(&request, HeaderName::from_static("x-extra"));
    let body = request
        .into_body()
        .collect()
        .await
        .expect("request body reads")
        .to_bytes();
    let reply = match path.as_str() {
        "/echo" => Response::builder()
            .status(StatusCode::OK)
            .body(Full::new(Bytes::from(format!(
                "{authorization}|{content_type}|{}",
                String::from_utf8_lossy(&body)
            )))),
        "/headers" => Response::builder()
            .status(StatusCode::OK)
            .body(Full::new(Bytes::from(extra))),
        "/redirect" => Response::builder()
            .status(StatusCode::FOUND)
            .header(LOCATION, "/elsewhere")
            .body(Full::new(Bytes::new())),
        sized if sized.starts_with("/body/") => {
            let length: usize = sized["/body/".len()..]
                .parse()
                .expect("body length is a number");
            Response::builder()
                .status(StatusCode::OK)
                .body(Full::new(Bytes::from(vec![b'x'; length])))
        }
        _ => Response::builder()
            .status(StatusCode::OK)
            .header("x-reply", "pong")
            .body(Full::new(Bytes::from_static(b"hello"))),
    };
    Ok(reply.expect("reply is valid"))
}

async fn serve_connection<IO>(io: IO, speaks: Speaks)
where
    IO: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    let service = service_fn(respond);
    // A connection error ends only that connection; the client observes it as its own failure.
    let _ = match speaks {
        Speaks::Http1 => http1::Builder::new().serve_connection(io, service).await,
        Speaks::Http2 => {
            http2::Builder::new(TokioExecutor::new())
                .serve_connection(io, service)
                .await
        }
    };
}

/// Binds a plain loopback server and returns its port.
async fn serve_plain(speaks: Speaks) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener binds");
    let port = listener
        .local_addr()
        .expect("listener has an address")
        .port();
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(serve_connection(TokioIo::new(tcp), speaks));
        }
    });
    port
}

/// Binds a TLS loopback server presenting `fixture`'s certificate and returns its port.
async fn serve_tls(fixture: &TransportFixture) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener binds");
    let port = listener
        .local_addr()
        .expect("listener has an address")
        .port();
    let acceptor = fixture.acceptor().clone();
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                if let Ok(tls) = acceptor.accept(tcp).await {
                    serve_connection(TokioIo::new(tls), Speaks::Http2).await;
                }
            });
        }
    });
    port
}

fn cap(bytes: u64) -> NonZeroBytes {
    NonZeroBytes::new(gang_types::Bytes::new(bytes)).expect("test cap is non-zero")
}

fn plain_settings(protocol: HttpProtocol, max_body: NonZeroBytes) -> HttpSettings<'static> {
    HttpSettings {
        transport: HttpTransport::Plain,
        protocol,
        timeout: TIMEOUT,
        max_body,
        clock: Arc::new(SystemClock::default()),
    }
}

fn tls_settings(trust: ServerTrust<'_>, clock: Arc<dyn Clock>) -> HttpSettings<'_> {
    HttpSettings {
        transport: HttpTransport::Tls { trust },
        protocol: HttpProtocol::Http2,
        timeout: TIMEOUT,
        max_body: MAX_BODY,
        clock,
    }
}

fn url(text: &str) -> Url {
    Url::parse(text).expect("test url parses")
}

/// The URL of a TLS test server by the IPv4 address it listens on. `localhost` would also
/// resolve to `::1`, where the server does not listen and another process may, so a test could
/// reach a server that is not its own.
fn tls_url(port: u16) -> Url {
    url(&format!("https://127.0.0.1:{port}/"))
}

fn get(url: &Url) -> HttpRequest<'_> {
    HttpRequest {
        method: Method::GET,
        url,
        bearer: None,
        headers: &[],
        body: None,
    }
}

#[tokio::test]
async fn plain_http2_prior_knowledge_get_returns_status_headers_and_body() {
    let port = serve_plain(Speaks::Http2).await;
    let client = HttpClient::try_new(&plain_settings(HttpProtocol::Http2, MAX_BODY))
        .expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/"));
    let reply: HttpReply = client
        .send(get(&target))
        .await
        .expect("prior-knowledge request succeeds");
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers["x-reply"], "pong");
    assert_eq!(reply.body, Bytes::from_static(b"hello"));
}

#[tokio::test]
async fn bearer_and_body_are_sent() {
    let port = serve_plain(Speaks::Http2).await;
    let client = HttpClient::try_new(&plain_settings(HttpProtocol::Http2, MAX_BODY))
        .expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/echo"));
    let token = AccessToken::new("secret-token");
    let reply = client
        .send(HttpRequest {
            method: Method::POST,
            url: &target,
            bearer: Some(&token),
            headers: &[],
            body: Some(RequestBody {
                content_type: "application/json",
                bytes: Bytes::from_static(b"{\"a\":1}"),
            }),
        })
        .await
        .expect("request with body succeeds");
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.body,
        Bytes::from_static(b"Bearer secret-token|application/json|{\"a\":1}")
    );
}

#[tokio::test]
async fn extra_request_headers_arrive_at_the_server() {
    let port = serve_plain(Speaks::Http2).await;
    let client = HttpClient::try_new(&plain_settings(HttpProtocol::Http2, MAX_BODY))
        .expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/headers"));
    let headers = [(
        HeaderName::from_static("x-extra"),
        HeaderValue::from_static("custom value"),
    )];
    let mut request = get(&target);
    request.headers = &headers;
    let reply = client.send(request).await.expect("request succeeds");
    assert_eq!(reply.body, Bytes::from_static(b"custom value"));
}

#[tokio::test]
async fn open_returns_the_head_and_streams_chunks_in_order() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener binds");
    let port = listener
        .local_addr()
        .expect("listener has an address")
        .port();
    let (release, gate) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut tcp, _) = listener.accept().await.expect("client connects");
        let mut request = [0; 4096];
        assert_ne!(tcp.read(&mut request).await.expect("request reads"), 0);
        tcp.write_all(b"HTTP/1.1 200 OK\r\nx-reply: streaming\r\ntransfer-encoding: chunked\r\n\r\n5\r\nfirst\r\n")
            .await
            .expect("head and first chunk are sent");
        gate.await.expect("second chunk is released");
        tcp.write_all(b"6\r\nsecond\r\n0\r\n\r\n")
            .await
            .expect("second chunk is sent");
    });
    let client = HttpClient::try_new(&plain_settings(HttpProtocol::Negotiated, cap(1)))
        .expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/"));
    let mut stream = client
        .open(get(&target))
        .await
        .expect("response head arrives");
    assert_eq!(stream.status, StatusCode::OK);
    assert_eq!(stream.headers["x-reply"], "streaming");
    assert_eq!(
        stream.next_chunk().await.expect("first chunk reads"),
        Some(Bytes::from_static(b"first"))
    );
    release.send(()).expect("server awaits release");
    assert_eq!(
        stream.next_chunk().await.expect("second chunk reads"),
        Some(Bytes::from_static(b"second"))
    );
    assert_eq!(stream.next_chunk().await.expect("body ends"), None);
    server.await.expect("server task completes");
}

#[tokio::test]
async fn open_refuses_a_foreign_scheme_without_io() {
    let client = HttpClient::try_new(&plain_settings(HttpProtocol::Negotiated, MAX_BODY))
        .expect("plain client builds");
    let target = url("https://localhost:1/");
    let error = client
        .open(get(&target))
        .await
        .expect_err("a plain client refuses https");
    assert!(
        matches!(error, HttpError::UnsupportedScheme { ref scheme } if scheme == "https"),
        "got {error:?}"
    );
}

#[tokio::test]
async fn body_larger_than_the_cap_is_refused() {
    let port = serve_plain(Speaks::Http1).await;
    let client = HttpClient::try_new(&plain_settings(HttpProtocol::Negotiated, cap(8)))
        .expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/body/9"));
    let error = client
        .send(get(&target))
        .await
        .expect_err("a body over the cap is refused");
    assert!(
        matches!(error, HttpError::BodyTooLarge { status, limit } if status == StatusCode::OK && limit == cap(8)),
        "got {error:?}"
    );
}

#[tokio::test]
async fn body_exactly_at_the_cap_is_accepted() {
    let port = serve_plain(Speaks::Http1).await;
    let client = HttpClient::try_new(&plain_settings(HttpProtocol::Negotiated, cap(8)))
        .expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/body/8"));
    let reply = client
        .send(get(&target))
        .await
        .expect("a body at the cap is accepted");
    assert_eq!(reply.body, Bytes::from(vec![b'x'; 8]));
}

#[tokio::test]
async fn redirect_is_returned_not_followed() {
    let port = serve_plain(Speaks::Http2).await;
    let client = HttpClient::try_new(&plain_settings(HttpProtocol::Http2, MAX_BODY))
        .expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/redirect"));
    let reply = client
        .send(get(&target))
        .await
        .expect("redirect reply is returned");
    assert_eq!(reply.status, StatusCode::FOUND);
    assert_eq!(reply.headers[LOCATION], "/elsewhere");
}

#[tokio::test]
async fn negotiated_protocol_reaches_an_http1_only_server() {
    let port = serve_plain(Speaks::Http1).await;
    let client = HttpClient::try_new(&plain_settings(HttpProtocol::Negotiated, MAX_BODY))
        .expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/"));
    let reply = client
        .send(get(&target))
        .await
        .expect("http/1.1 over plain tcp succeeds");
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.body, Bytes::from_static(b"hello"));
}

#[tokio::test]
async fn http2_protocol_fails_against_an_http1_only_server() {
    let port = serve_plain(Speaks::Http1).await;
    let client = HttpClient::try_new(&plain_settings(HttpProtocol::Http2, MAX_BODY))
        .expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/"));
    let error = client
        .send(get(&target))
        .await
        .expect_err("h2 prior knowledge is refused by an http/1.1 server");
    assert!(matches!(error, HttpError::Connect(_)), "got {error:?}");
}

#[tokio::test]
async fn https_with_a_pinned_ca_succeeds() {
    let fixture = TransportFixture::with_alpn(Alpn::H2);
    let pin = fixture.ca_pin();
    let port = serve_tls(&fixture).await;
    let client = HttpClient::try_new(&tls_settings(ServerTrust::Pin(&pin), fixture.clock()))
        .expect("tls client builds");
    let target = tls_url(port);
    let reply = client
        .send(get(&target))
        .await
        .expect("pinned https request succeeds");
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.body, Bytes::from_static(b"hello"));
}

#[tokio::test]
async fn https_with_the_wrong_pin_is_a_refused_certificate() {
    let fixture = TransportFixture::with_alpn(Alpn::H2);
    let port = serve_tls(&fixture).await;
    let other = TransportFixture::new();
    let wrong_pin = other.ca_pin();
    let client = HttpClient::try_new(&tls_settings(ServerTrust::Pin(&wrong_pin), fixture.clock()))
        .expect("tls client builds");
    let target = tls_url(port);
    let error = client
        .send(get(&target))
        .await
        .expect_err("a server certificate outside the pin is refused");
    assert!(matches!(error, HttpError::Connect(_)), "got {error:?}");
    assert!(is_certificate_refused(&error), "got {error:?}");
}

/// Serves one connection on a loopback listener: answers the client hello with the server's
/// whole first flight, then closes its write side and reads until the client hangs up.
async fn serve_flight_then_close(config: Arc<rustls::ServerConfig>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener binds");
    let port = listener
        .local_addr()
        .expect("listener has an address")
        .port();
    tokio::spawn(async move {
        let (mut tcp, _) = listener.accept().await.expect("the client connects");
        let mut connection =
            rustls::ServerConnection::new(config).expect("the server connection builds");
        let mut buffer = vec![0_u8; 16 * 1024];
        while !connection.wants_write() {
            let read = tcp
                .read(&mut buffer)
                .await
                .expect("the client hello arrives");
            connection
                .read_tls(&mut &buffer[..read])
                .expect("the client hello is buffered");
            connection
                .process_new_packets()
                .expect("the client hello is valid");
        }
        let mut flight = Vec::new();
        while connection.wants_write() {
            connection
                .write_tls(&mut flight)
                .expect("the flight is written to memory");
        }
        tcp.write_all(&flight).await.expect("the flight is sent");
        tcp.shutdown().await.expect("the write side closes");
        while tcp.read(&mut buffer).await.is_ok_and(|read| read > 0) {}
    });
    port
}

#[tokio::test]
async fn a_refusal_after_the_server_closed_its_side_is_still_a_refused_certificate() {
    let fixture = TransportFixture::with_alpn(Alpn::H2);
    let port = serve_flight_then_close(fixture.raw_server_config(ServerChain::LeafAndCa)).await;
    let other = TransportFixture::new();
    let wrong_pin = other.ca_pin();
    let client = HttpClient::try_new(&tls_settings(ServerTrust::Pin(&wrong_pin), fixture.clock()))
        .expect("tls client builds");
    let error = client
        .send(get(&tls_url(port)))
        .await
        .expect_err("a server certificate outside the pin is refused");
    assert!(is_certificate_refused(&error), "got {error:?}");
}

#[tokio::test]
async fn plain_client_refuses_https_urls_without_io() {
    let client = HttpClient::try_new(&plain_settings(HttpProtocol::Negotiated, MAX_BODY))
        .expect("plain client builds");
    let target = url("https://localhost:1/");
    let error = client
        .send(get(&target))
        .await
        .expect_err("a plain client refuses https");
    assert!(
        matches!(error, HttpError::UnsupportedScheme { ref scheme } if scheme == "https"),
        "got {error:?}"
    );
}

#[tokio::test]
async fn tls_client_refuses_http_urls() {
    let fixture = TransportFixture::new();
    let pin = fixture.ca_pin();
    let client = HttpClient::try_new(&tls_settings(ServerTrust::Pin(&pin), fixture.clock()))
        .expect("tls client builds");
    let target = url("http://localhost:1/");
    let error = client
        .send(get(&target))
        .await
        .expect_err("a tls client refuses http");
    assert!(
        matches!(error, HttpError::UnsupportedScheme { ref scheme } if scheme == "http"),
        "got {error:?}"
    );
}

#[tokio::test]
async fn request_timeout_fires_when_the_server_never_answers() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener binds");
    let port = listener
        .local_addr()
        .expect("listener has an address")
        .port();
    let (release, held) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let Ok((_tcp, _)) = listener.accept().await else {
            return;
        };
        // Keeps the accepted socket open and silent until the test has finished.
        let _ = held.await;
    });
    let clock = Arc::new(TestClock::default());
    let settings = HttpSettings {
        transport: HttpTransport::Plain,
        protocol: HttpProtocol::Http2,
        timeout: TIMEOUT,
        max_body: MAX_BODY,
        clock: clock.clone(),
    };
    let client = HttpClient::try_new(&settings).expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/"));
    let mut request = pin!(client.send(get(&target)));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(request.as_mut().poll(&mut cx).is_pending());
    clock.advance(TIMEOUT.get());
    let error = request
        .await
        .expect_err("a silent server exceeds the timeout");
    assert!(matches!(error, HttpError::TimedOut), "got {error:?}");
    let mut request = pin!(client.open(get(&target)));
    assert!(request.as_mut().poll(&mut cx).is_pending());
    clock.advance(TIMEOUT.get());
    let error = request
        .await
        .expect_err("a silent server exceeds the timeout");
    assert!(matches!(error, HttpError::TimedOut), "got {error:?}");
    drop(release);
}

/// Records the stages a client's connections reach.
#[derive(Default)]
struct Stages(
    parking_lot::Mutex<Vec<Stage>>,
    parking_lot::Mutex<Vec<String>>,
);

impl Stages {
    /// How each attempt that was made again failed, in order.
    fn failures(&self) -> Vec<String> {
        self.1.lock().clone()
    }
}

impl Progress for Stages {
    fn reached(&self, stage: Stage) {
        self.0.lock().push(stage);
    }

    fn failed(&self, error: &(dyn std::error::Error + 'static)) {
        self.1
            .lock()
            .push(gang_types::error_chain(error).to_string());
    }
}

fn observed(stages: &Arc<Stages>) -> Dialing {
    Dialing {
        progress: Some(stages.clone()),
        ..Dialing::default()
    }
}

#[tokio::test]
async fn a_plain_connection_reports_the_stages_it_goes_through() {
    let port = serve_plain(Speaks::Http2).await;
    let stages = Arc::new(Stages::default());
    let client = HttpClient::try_new_dialing(
        &plain_settings(HttpProtocol::Http2, MAX_BODY),
        observed(&stages),
    )
    .expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/"));

    client.send(get(&target)).await.expect("the server answers");

    assert_eq!(
        *stages.0.lock(),
        [Stage::Connecting, Stage::Awaiting],
        "an address needs no lookup"
    );
}

#[tokio::test]
async fn a_connection_to_a_name_reports_the_lookup_and_a_tls_one_the_handshake() {
    let fixture = TransportFixture::new();
    let port = serve_tls(&fixture).await;
    let stages = Arc::new(Stages::default());
    let pin = fixture.ca_pin();
    let client = HttpClient::try_new_dialing(
        &tls_settings(ServerTrust::Pin(&pin), fixture.clock()),
        observed(&stages),
    )
    .expect("tls client builds");
    // The certificate names 127.0.0.1 only: the handshake fails, after the stages up to it.
    let target = url(&format!("https://localhost:{port}/"));

    let _ = client.send(get(&target)).await;

    let seen = stages.0.lock().clone();
    assert_eq!(
        seen.get(..3),
        Some(&[Stage::Resolving, Stage::Connecting, Stage::Handshaking][..]),
        "{seen:?}"
    );
}

/// A TLS server that accepts the first `silent` connections and never answers them, then serves.
async fn serve_after_silence(
    fixture: &TransportFixture,
    silent: usize,
) -> (u16, Arc<std::sync::atomic::AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener binds");
    let port = listener
        .local_addr()
        .expect("listener has an address")
        .port();
    let arrivals = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = arrivals.clone();
    let acceptor = fixture.acceptor().clone();
    tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            if counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < silent {
                held.push(tcp);
            } else {
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    if let Ok(tls) = acceptor.accept(tcp).await {
                        serve_connection(TokioIo::new(tls), Speaks::Http2).await;
                    }
                });
            }
        }
    });
    (port, arrivals)
}

/// Patience until `seconds` after the clock's present wall time.
fn patience_of(clock: &TestClock, seconds: u64) -> Patience {
    Patience::until(
        clock.wall() + Duration::from_secs(seconds),
        Duration::from_millis(100),
        Duration::from_secs(5),
    )
}

fn patient(patience: Patience, stages: Option<&Arc<Stages>>) -> Dialing {
    Dialing {
        patience: Some(patience),
        progress: stages.map(|stages| stages.clone() as Arc<dyn Progress>),
        ..Dialing::default()
    }
}

/// Drives `request` to its end, advancing the test clock by `step` whenever it waits, at most
/// `steps` times, and lets other tasks run in between.
async fn drive<T>(
    request: impl Future<Output = T>,
    clock: &TestClock,
    step: Duration,
    steps: usize,
) -> T {
    let mut request = pin!(request);
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..steps {
        for _ in 0..200 {
            if let std::task::Poll::Ready(output) = request.as_mut().poll(&mut cx) {
                return output;
            }
            tokio::task::yield_now().await;
        }
        clock.advance(step);
    }
    panic!("the request did not end after {steps} steps of {step:?}");
}

/// A connection that does not come up is begun again at half of the time left, and the
/// connection has the patience while the answer has the timeout.
#[tokio::test]
async fn a_connection_that_does_not_come_up_is_begun_again_at_half_of_the_time_left() {
    let fixture = TransportFixture::with_alpn(Alpn::H2);
    let (port, arrivals) = serve_after_silence(&fixture, 1).await;
    let clock = fixture.clock();
    let pin = fixture.ca_pin();
    // 100 s of patience: the first connection is given 50 s, longer than the 5 s timeout.
    let client = HttpClient::try_new_dialing(
        &tls_settings(ServerTrust::Pin(&pin), clock.clone()),
        patient(patience_of(&clock, 100), None),
    )
    .expect("tls client builds");
    let target = tls_url(port);
    let mut request = pin!(client.send(get(&target)));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(request.as_mut().poll(&mut cx).is_pending());
    while arrivals.load(std::sync::atomic::Ordering::SeqCst) < 1 {
        tokio::task::yield_now().await;
    }

    clock.advance(Duration::from_secs(49));
    assert!(
        request.as_mut().poll(&mut cx).is_pending(),
        "the connection is still being waited for, past the 5 s the answer would have had"
    );
    assert_eq!(arrivals.load(std::sync::atomic::Ordering::SeqCst), 1);
    clock.advance(Duration::from_secs(1));
    let reply = drive(request, &clock, Duration::from_millis(1), 50)
        .await
        .expect("the second connection is served");

    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(arrivals.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_request_that_was_sent_and_not_answered_ends_after_the_timeout_from_the_connection() {
    let (port, _arrivals) = serve_plain_after_silence(usize::MAX).await;
    let clock = Arc::new(TestClock::default());
    let settings = HttpSettings {
        clock: clock.clone(),
        ..plain_settings(HttpProtocol::Http2, MAX_BODY)
    };
    let client = HttpClient::try_new_dialing(&settings, patient(patience_of(&clock, 100), None))
        .expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/"));
    let started = clock.wall();

    let error = drive(
        client.send(get(&target)),
        &clock,
        Duration::from_secs(1),
        20,
    )
    .await
    .expect_err("nobody answers");

    assert!(matches!(error, HttpError::NoAnswer), "got {error:?}");
    assert_eq!(
        clock.wall().saturating_duration_since(started),
        TIMEOUT.get(),
        "the answer was waited for exactly the timeout, counted from the connection"
    );
}

/// The share of an answer: the first request is waited for half of the patience left, not the
/// timeout, and is then sent again on a new connection.
#[tokio::test]
async fn an_answer_with_a_share_is_waited_for_half_of_the_time_left() {
    let (port, arrivals) = serve_plain_after_silence(1).await;
    let clock = Arc::new(TestClock::default());
    let settings = HttpSettings {
        clock: clock.clone(),
        ..plain_settings(HttpProtocol::Http2, MAX_BODY)
    };
    let dialing = Dialing {
        answer: Answer::Share,
        ..patient(patience_of(&clock, 100), None)
    };
    let client = HttpClient::try_new_dialing(&settings, dialing).expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/"));
    let mut request = pin!(client.send_patiently(get(&target)));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(request.as_mut().poll(&mut cx).is_pending());
    while arrivals.load(std::sync::atomic::Ordering::SeqCst) < 1 {
        tokio::task::yield_now().await;
        assert!(request.as_mut().poll(&mut cx).is_pending());
    }

    // Past the 5 s timeout the answer is still waited for: its share is 50 s.
    clock.advance(Duration::from_secs(49));
    assert!(request.as_mut().poll(&mut cx).is_pending());
    assert_eq!(arrivals.load(std::sync::atomic::Ordering::SeqCst), 1);
    clock.advance(Duration::from_secs(1));
    let reply = drive(request, &clock, Duration::from_millis(1), 50)
        .await
        .expect("the second connection is served");

    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(arrivals.load(std::sync::atomic::Ordering::SeqCst), 2);
}

/// A dial that fails is dialed again after the wait the patience prescribes, until a server
/// listens. The port is bound and not yet listened on, so it refuses.
#[tokio::test]
async fn a_dial_that_is_refused_is_dialed_again_until_the_server_listens() {
    let socket = tokio::net::TcpSocket::new_v4().expect("a socket");
    socket
        .bind(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
        .expect("the port is bound");
    let port = socket.local_addr().expect("an address").port();
    let clock = Arc::new(TestClock::default());
    let settings = HttpSettings {
        clock: clock.clone(),
        ..plain_settings(HttpProtocol::Http2, MAX_BODY)
    };
    let stages = Arc::new(Stages::default());
    let client =
        HttpClient::try_new_dialing(&settings, patient(patience_of(&clock, 60), Some(&stages)))
            .expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/"));
    let mut request = pin!(client.send(get(&target)));
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..200 {
        assert!(request.as_mut().poll(&mut cx).is_pending());
        tokio::task::yield_now().await;
        clock.advance(Duration::from_millis(100));
    }

    let listener = socket.listen(16).expect("the server starts listening");
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(serve_connection(TokioIo::new(tcp), Speaks::Http2));
        }
    });
    let reply = drive(request, &clock, Duration::from_secs(1), 120)
        .await
        .expect("a dial after the server listens works");

    assert_eq!(reply.status, StatusCode::OK);
    let failures = stages.failures();
    assert!(!failures.is_empty(), "every refused dial was reported");
    assert!(
        failures
            .iter()
            .all(|failure| failure.to_lowercase().contains("refused")),
        "each names why: {failures:?}"
    );
}

#[tokio::test]
async fn a_dial_the_server_refuses_for_its_certificate_is_not_dialed_again() {
    let fixture = TransportFixture::with_alpn(Alpn::H2);
    let port = serve_tls(&fixture).await;
    let clock = fixture.clock();
    let other = TransportFixture::new();
    let wrong_pin = other.ca_pin();
    let client = HttpClient::try_new_dialing(
        &tls_settings(ServerTrust::Pin(&wrong_pin), clock.clone()),
        patient(patience_of(&clock, 600), None),
    )
    .expect("tls client builds");
    let target = tls_url(port);

    let error = drive(client.send(get(&target)), &clock, Duration::ZERO, 1)
        .await
        .expect_err("the certificate is refused");

    assert!(is_certificate_refused(&error), "got {error:?}");
}

/// A plain HTTP/2 server that takes the first `silent` connections and never answers them, then
/// serves, and counts the connections.
async fn serve_plain_after_silence(silent: usize) -> (u16, Arc<std::sync::atomic::AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener binds");
    let port = listener.local_addr().expect("an address").port();
    let arrivals = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = arrivals.clone();
    tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            if counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < silent {
                held.push(tcp);
            } else {
                tokio::spawn(serve_connection(TokioIo::new(tcp), Speaks::Http2));
            }
        }
    });
    (port, arrivals)
}

#[tokio::test]
async fn a_request_that_is_not_answered_is_sent_again_on_a_new_connection() {
    let (port, arrivals) = serve_plain_after_silence(2).await;
    let clock = Arc::new(TestClock::default());
    let settings = HttpSettings {
        clock: clock.clone(),
        ..plain_settings(HttpProtocol::Http2, MAX_BODY)
    };
    let stages = Arc::new(Stages::default());
    let client =
        HttpClient::try_new_dialing(&settings, patient(patience_of(&clock, 300), Some(&stages)))
            .expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/"));

    let reply = drive(
        client.send_patiently(get(&target)),
        &clock,
        TIMEOUT.get(),
        10,
    )
    .await
    .expect("the third connection answers");

    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        arrivals.load(std::sync::atomic::Ordering::SeqCst),
        3,
        "every request went out on a connection of its own"
    );
    assert_eq!(
        stages.failures(),
        [
            "the request was sent and not answered",
            "the request was sent and not answered"
        ]
    );
}

#[tokio::test]
async fn a_request_is_not_sent_again_once_the_patience_is_spent() {
    let (port, arrivals) = serve_plain_after_silence(usize::MAX).await;
    let clock = Arc::new(TestClock::default());
    let settings = HttpSettings {
        clock: clock.clone(),
        ..plain_settings(HttpProtocol::Http2, MAX_BODY)
    };
    let client = HttpClient::try_new_dialing(&settings, patient(patience_of(&clock, 12), None))
        .expect("plain client builds");
    let target = url(&format!("http://127.0.0.1:{port}/"));

    let error = drive(
        client.send_patiently(get(&target)),
        &clock,
        TIMEOUT.get(),
        10,
    )
    .await
    .expect_err("nothing ever answers");

    assert!(matches!(error, HttpError::NoAnswer), "got {error:?}");
    assert_eq!(
        arrivals.load(std::sync::atomic::Ordering::SeqCst),
        3,
        "asked at 0 s, 5 s and 10 s; the 12 s were spent after the third"
    );
}
