//! Opening client connections: TCP, then TLS through this crate's [`TlsConnector`].

use std::error::Error;
use std::io;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use gang_clock::{Clock, Tick};
use gang_types::NonZeroDuration;
use http::Uri;
use hyper_util::client::legacy::connect::dns::{GaiResolver, Name};
use hyper_util::client::legacy::connect::{Connected, Connection, HttpConnector};
use hyper_util::rt::TokioIo;
use rustls_pki_types::ServerName;
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tower::Service;

use crate::TlsConnector;
use crate::acceptor::ALPN_H2;
use crate::progress::{Progress, Stage};
use crate::revoked_alert::{AlertWatched, RevokedAlert};

type BoxError = Box<dyn Error + Send + Sync>;

/// A connection opened by a [`Dialer`]: TCP, or TLS over TCP watched for the server's
/// `certificate_revoked` alert.
pub struct DialedStream(Stream);

enum Stream {
    Plain(TcpStream),
    Tls(Box<AlertWatched<TlsStream<TcpStream>>>),
}

impl tokio::io::AsyncRead for DialedStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match &mut self.get_mut().0 {
            Stream::Plain(stream) => Pin::new(stream).poll_read(cx, buf),
            Stream::Tls(stream) => Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl tokio::io::AsyncWrite for DialedStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match &mut self.get_mut().0 {
            Stream::Plain(stream) => Pin::new(stream).poll_write(cx, buf),
            Stream::Tls(stream) => Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut self.get_mut().0 {
            Stream::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Stream::Tls(stream) => Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut self.get_mut().0 {
            Stream::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Stream::Tls(stream) => Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
}

impl Connection for DialedStream {
    fn connected(&self) -> Connected {
        match &self.0 {
            Stream::Plain(_) => Connected::new(),
            Stream::Tls(stream) => {
                let connected = Connected::new();
                if stream.get_ref().get_ref().1.alpn_protocol() == Some(ALPN_H2) {
                    connected.negotiated_h2()
                } else {
                    connected
                }
            }
        }
    }
}

/// Opens connections to the host and port of a URI: TCP, then TLS when built with a
/// [`TlsConnector`]. The URI's scheme is not consulted: the caller chooses the transport.
/// Every TLS stream reports the server's `certificate_revoked` alert to [`Dialer::revoked`].
#[derive(Clone)]
pub struct Dialer {
    tls: Option<TlsConnector>,
    revoked: RevokedAlert,
    keepalive: Option<Duration>,
    progress: Option<Arc<dyn Progress>>,
    redial: Option<Redial>,
}

/// When a connection that has not come up is begun again.
#[derive(Clone)]
struct Redial {
    clock: Arc<dyn Clock>,
    /// The end of the window the connection must come up within.
    deadline: Tick,
    /// The shortest time a connection is given.
    floor: Duration,
}

impl Redial {
    /// How long the next connection is given: half of the time left, but never less than the
    /// floor nor more than what is left. `None` when nothing is left.
    fn allowance(&self) -> Option<Duration> {
        let left = self
            .deadline
            .saturating_duration_since(self.clock.monotonic());
        (!left.is_zero()).then(|| (left / 2).max(self.floor).min(left))
    }
}

impl Dialer {
    /// A dialer that runs TLS through `tls` when it is set.
    #[must_use]
    pub fn new(tls: Option<TlsConnector>) -> Self {
        Self {
            tls,
            revoked: RevokedAlert::default(),
            keepalive: None,
            progress: None,
            redial: None,
        }
    }

    /// Reports the stages its connections reach to `progress`.
    #[must_use]
    pub fn with_progress(mut self, progress: Arc<dyn Progress>) -> Self {
        self.progress = Some(progress);
        self
    }

    /// Begins a connection again, abandoning the one under way, when it has not come up within
    /// half of the time left of `window` (counted from now on `clock`), but at least `floor`.
    /// Nothing is sent before a connection is up, so beginning again is safe, and the name is
    /// looked up again, which finds a host that has been replaced. The caller bounds the whole
    /// connection by `window`.
    #[must_use]
    pub fn with_redial(
        mut self,
        clock: Arc<dyn Clock>,
        window: NonZeroDuration,
        floor: NonZeroDuration,
    ) -> Self {
        self.redial = Some(Redial {
            deadline: clock.monotonic() + window.get(),
            clock,
            floor: floor.get(),
        });
        self
    }

    /// Sends TCP keepalive probes on dialed connections idle for `interval`.
    #[must_use]
    pub fn with_tcp_keepalive(mut self, interval: Duration) -> Self {
        self.keepalive = Some(interval);
        self
    }

    /// Raised when a server refuses this dialer's client certificate as revoked.
    #[must_use]
    pub fn revoked(&self) -> &RevokedAlert {
        &self.revoked
    }
}

type ConnectFuture = Pin<Box<dyn Future<Output = Result<TokioIo<DialedStream>, BoxError>> + Send>>;

impl Service<Uri> for Dialer {
    type Response = TokioIo<DialedStream>;
    type Error = BoxError;
    type Future = ConnectFuture;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        Box::pin(self.clone().connect(uri))
    }
}

impl Dialer {
    /// Opens a connection, begun again as the redial rule says.
    async fn connect(self, uri: Uri) -> Result<TokioIo<DialedStream>, BoxError> {
        let Some(redial) = &self.redial else {
            return self.dial(&uri).await;
        };
        loop {
            let allowance = redial.allowance().ok_or_else(|| {
                io::Error::new(io::ErrorKind::TimedOut, "no connection came up in time")
            })?;
            if let Ok(dialed) = Clock::timeout(&redial.clock, allowance, self.dial(&uri)).await {
                return dialed;
            }
        }
    }

    /// One attempt: the name, TCP, then TLS when this dialer has it.
    async fn dial(&self, uri: &Uri) -> Result<TokioIo<DialedStream>, BoxError> {
        let host = uri.host().ok_or("uri has no host")?;
        let host = host
            .strip_prefix('[')
            .and_then(|inner| inner.strip_suffix(']'))
            .unwrap_or(host);
        // An address is not looked up; a name is, and the lookup reports when it is done.
        self.report(if host.parse::<IpAddr>().is_ok() {
            Stage::Connecting
        } else {
            Stage::Resolving
        });
        let tcp = Service::call(&mut self.connector(), uri.clone())
            .await?
            .into_inner();
        let stream = match &self.tls {
            Some(tls) => {
                self.report(Stage::Handshaking);
                let name = ServerName::try_from(host.to_owned())?;
                let tls = tls.connect(name, tcp).await?;
                Stream::Tls(Box::new(self.revoked.watch(tls)))
            }
            None => Stream::Plain(tcp),
        };
        self.report(Stage::Awaiting);
        Ok(TokioIo::new(DialedStream(stream)))
    }

    /// The TCP connector, which looks names up through [`Lookup`].
    fn connector(&self) -> HttpConnector<Lookup> {
        let mut http = HttpConnector::new_with_resolver(Lookup {
            system: GaiResolver::new(),
            progress: self.progress.clone(),
        });
        http.enforce_http(false);
        http.set_nodelay(true);
        http.set_keepalive(self.keepalive);
        http
    }

    fn report(&self, stage: Stage) {
        if let Some(progress) = &self.progress {
            progress.reached(stage);
        }
    }
}

/// The system's name lookup, which says when a name has been found: the next stage is the TCP
/// connection to what it found.
#[derive(Clone)]
struct Lookup {
    system: GaiResolver,
    progress: Option<Arc<dyn Progress>>,
}

impl Service<Name> for Lookup {
    type Response = <GaiResolver as Service<Name>>::Response;
    type Error = <GaiResolver as Service<Name>>::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.system.poll_ready(cx)
    }

    fn call(&mut self, name: Name) -> Self::Future {
        let lookup = self.system.call(name);
        let progress = self.progress.clone();
        Box::pin(async move {
            let found = lookup.await?;
            if let Some(progress) = progress {
                progress.reached(Stage::Connecting);
            }
            Ok(found)
        })
    }
}
