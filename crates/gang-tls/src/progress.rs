//! What a client's exchange with a server is waiting for, so that a caller that gives up can say
//! why.

use std::error::Error;
use std::fmt;

/// A step an exchange with a server goes through, in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    /// Looking up the server's name.
    Resolving,
    /// Opening the TCP connection.
    Connecting,
    /// Running the TLS handshake.
    Handshaking,
    /// The connection is up and the request has been handed to it: the answer is awaited.
    Awaiting,
}

impl fmt::Display for Stage {
    /// What the exchange is doing at this stage, as the end of "the exchange has been ...".
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Resolving => "looking up the server's name",
            Self::Connecting => "connecting to the server",
            Self::Handshaking => "setting up TLS with the server",
            Self::Awaiting => "waiting for the server's answer",
        })
    }
}

/// Told each [`Stage`] a client's connections reach, as they reach it.
///
/// A client opens its connections one exchange at a time for the purpose this serves; with
/// several exchanges in flight the stage is the latest any of them reached.
pub trait Progress: Send + Sync {
    /// The latest connection has reached `stage`.
    fn reached(&self, stage: Stage);

    /// An attempt failed and is being made again: a connection that did not come up, or a
    /// request that was sent and not answered.
    fn failed(&self, error: &(dyn Error + 'static));
}
