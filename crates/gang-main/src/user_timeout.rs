//! A TCP listener whose connections the kernel aborts when their peer stops answering.
//!
//! hyper's HTTP/2 keepalive cannot close a peer that stopped reading its socket: its GOAWAY waits
//! behind the bytes the peer never reads. The kernel can, with `TCP_USER_TIMEOUT`, which also
//! covers data held back by a zero receive window.

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};

/// A bound listener that sets `TCP_USER_TIMEOUT` on every connection it accepts, where the
/// platform has one.
pub(crate) struct UserTimeoutListener {
    listener: TcpListener,
    timeout: Duration,
}

impl UserTimeoutListener {
    /// `listener`, whose accepted connections are aborted by the kernel after `timeout` without an
    /// acknowledgement.
    pub(crate) const fn new(listener: TcpListener, timeout: Duration) -> Self {
        Self { listener, timeout }
    }
}

impl gang_tls::Listener for UserTimeoutListener {
    type Io = TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> io::Result<(TcpStream, SocketAddr)> {
        let (stream, address) = self.listener.accept().await?;
        gang_os::set_tcp_user_timeout(&stream, self.timeout)?;
        Ok((stream, address))
    }

    fn peer_ip(address: &SocketAddr) -> Option<IpAddr> {
        Some(address.ip())
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use gang_testkit::TestResult;
    use gang_tls::Listener as _;

    use super::*;

    /// A connection accepted through the production adapter carries the configured user timeout, so
    /// the kernel, which hyper's keepalive cannot replace, ends a connection whose peer stopped
    /// reading. The kernel's abort itself is not tested: it takes real time and depends on the
    /// kernel.
    #[tokio::test]
    async fn accepted_connections_carry_the_configured_user_timeout() -> TestResult {
        let bound = TcpListener::bind("127.0.0.1:0").await?;
        let address = bound.local_addr()?;
        let mut listener = UserTimeoutListener::new(bound, Duration::from_millis(1500));
        let _client = TcpStream::connect(address).await?;
        let (server, _) = listener.accept().await?;
        assert_eq!(rustix::net::sockopt::tcp_user_timeout(&server)?, 1500);
        Ok(())
    }

    #[tokio::test]
    async fn the_timeout_is_the_keepalive_timeout_of_the_server_config() -> TestResult {
        let tuning = gang_config::Http2Config::default();
        let bound = TcpListener::bind("127.0.0.1:0").await?;
        let address = bound.local_addr()?;
        let mut listener = UserTimeoutListener::new(bound, tuning.keepalive_timeout.get());
        let _client = TcpStream::connect(address).await?;
        let (server, _) = listener.accept().await?;
        let expected = u32::try_from(tuning.keepalive_timeout.get().as_millis())?;
        assert_eq!(rustix::net::sockopt::tcp_user_timeout(&server)?, expected);
        Ok(())
    }
}
