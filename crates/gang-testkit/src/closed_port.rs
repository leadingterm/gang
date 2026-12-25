use std::io;
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};

/// A loopback port that refuses every connection, and that no test which binds port 0 is
/// given while this value lives.
///
/// The port is the local port of a connection the value holds, the two ends of which it keeps:
/// a connection to it is refused at once, because nothing listens there, and it is in use, so
/// the system does not hand it out again. Dropping a listener instead frees its port: a server
/// that another test binds meanwhile (every test that binds port 0 draws from one pool) could
/// then answer the connection the test expects to be refused.
///
/// A port that is merely bound and not listened on refuses on Linux and silently drops the
/// connection on macOS, where the test would wait for a refusal that never comes.
pub struct ClosedPort {
    address: SocketAddr,
    /// Held so that the connection stays up and its local port stays in use.
    _listener: TcpListener,
    _client: TcpStream,
}

impl ClosedPort {
    /// Opens a loopback connection and holds both of its ends.
    ///
    /// # Errors
    ///
    /// The operating system's error when no port can be bound or connected.
    pub fn bind() -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let client = TcpStream::connect(listener.local_addr()?)?;
        Ok(Self {
            address: client.local_addr()?,
            _listener: listener,
            _client: client,
        })
    }

    /// The address that refuses connections.
    #[must_use]
    pub fn address(&self) -> SocketAddr {
        self.address
    }
}

#[cfg(test)]
mod tests {
    use std::io::ErrorKind;
    use std::time::Duration;

    use tokio::net::TcpStream;
    use tokio::time::timeout;

    use super::ClosedPort;

    /// A connection to the port is refused at once, on every platform the workspace tests on.
    /// The deadline turns a platform that drops the connection into a failure that says so.
    #[tokio::test]
    async fn the_port_refuses_connections() {
        let closed = ClosedPort::bind().expect("a port is bound");

        let outcome = timeout(
            Duration::from_secs(10),
            TcpStream::connect(closed.address()),
        )
        .await
        .expect("the connection was neither accepted nor refused within 10 s");

        let error = outcome.expect_err("nothing listens on the port");
        assert_eq!(error.kind(), ErrorKind::ConnectionRefused);
    }
}
