use std::io;
use std::net::SocketAddr;

use tokio::net::TcpSocket;

/// A loopback port that refuses every connection and that no other socket can take while this
/// value lives.
///
/// The port is bound and never listened on, so connecting to it is refused, and binding it
/// again, in this process or another, fails. Dropping a listener instead frees the port: a
/// listener another test binds meanwhile (every test that binds port 0 draws from the same
/// pool) would answer the connection the test expects to be refused.
pub struct ClosedPort {
    address: SocketAddr,
    /// Held for its binding.
    _socket: TcpSocket,
}

impl ClosedPort {
    /// Binds a free loopback port and holds it.
    ///
    /// # Errors
    ///
    /// The operating system's error when no socket can be created or bound.
    pub fn bind() -> io::Result<Self> {
        let socket = TcpSocket::new_v4()?;
        socket.bind(SocketAddr::from(([127, 0, 0, 1], 0)))?;
        let address = socket.local_addr()?;
        Ok(Self {
            address,
            _socket: socket,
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

    use tokio::net::{TcpListener, TcpStream};

    use super::ClosedPort;

    #[tokio::test]
    async fn the_port_refuses_connections() {
        let closed = ClosedPort::bind().expect("a port is bound");

        let error = TcpStream::connect(closed.address())
            .await
            .expect_err("nothing listens on the port");

        assert_eq!(error.kind(), ErrorKind::ConnectionRefused);
    }

    /// The mechanism: while the value lives nobody else can listen on the port, which is what
    /// makes the refusal certain, where a port whose listener was dropped is a port someone else
    /// may be listening on a moment later.
    #[tokio::test]
    async fn nothing_else_can_listen_on_the_port() {
        let closed = ClosedPort::bind().expect("a port is bound");

        let error = TcpListener::bind(closed.address())
            .await
            .expect_err("the port is taken");

        assert_eq!(error.kind(), ErrorKind::AddrInUse);
    }
}
