//! HTTP/2 connection limits and timeouts for the server.

use std::num::{NonZeroU32, NonZeroUsize};

use gang_types::{BoundedBytes, NonZeroBytes, NonZeroDuration};
use serde::{Deserialize, Serialize};

use crate::Http2BudgetError;
use crate::WholeSeconds;

/// The smallest receive window HTTP/2 can honour (RFC 9113, section 6.9.2).
pub const MIN_RECEIVE_WINDOW: u64 = 65_535;

/// Send buffer of one HTTP/2 stream: one 16 KiB frame. The peer's receive window, not this
/// buffer, bounds a download's throughput, because the writer refills it as the connection drains.
pub const STREAM_SEND_BUFFER: u64 = 16 * 1024;

/// Fewest concurrent streams a connection that holds only the minimum charge runs.
pub const MIN_CONNECTION_STREAMS: u64 = 4;

/// The least transport memory one connection is charged: the minimum receive window and the send
/// buffers of its minimum streams. The deployment module's `transport.json` mirrors it.
pub const MIN_CONNECTION_CHARGE: u64 =
    MIN_RECEIVE_WINDOW + MIN_CONNECTION_STREAMS * STREAM_SEND_BUFFER;
/// The largest flow-control window HTTP/2 allows (RFC 9113, section 6.9.1).
const MAX_RECEIVE_WINDOW: u64 = (1 << 31) - 1;

/// Default public listener capacity, sufficient for 40 clients with 100 connections each.
const DEFAULT_MAX_CONNECTIONS: NonZeroUsize = NonZeroUsize::MIN.saturating_add(4095);

/// Default ceiling on unread request bytes held by all HTTP/2 connections (`1 GiB`).
const DEFAULT_TRANSPORT_MEMORY_BUDGET: NonZeroBytes = NonZeroBytes::gib(1);

/// Bytes a client may send on a connection or stream before acknowledgement.
pub type ReceiveWindow = BoundedBytes<1, MIN_RECEIVE_WINDOW, MAX_RECEIVE_WINDOW>;

/// Settings of every connection the controller is handed. Every field has a default.
///
/// A connection holds at most the transport memory its grant charges (see
/// `transport_memory_budget`): its receive window and its streams' send buffers on HTTP/2, its
/// read and write buffers on HTTP/1.1. A gRPC request decodes at most one `max_message_size`
/// message (plus one 16 KiB HTTP/2 frame) at a time, on at most `max_concurrent_streams` requests
/// per connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Http2Config {
    /// Largest gRPC message a connection accepts. Default: `4MiB`.
    pub max_message_size: NonZeroBytes,
    /// Maximum connections on the public listener. Default: 4096.
    pub max_connections: NonZeroUsize,
    /// Ceiling on the transport memory the controller's listeners grant to their connections
    /// together: receive windows and send buffers, summed over both listeners. Every connection is
    /// charged at least 131071 bytes, so it must cover that for every connection the listeners can
    /// serve. Default: `1GiB`.
    pub transport_memory_budget: NonZeroBytes,
    /// Shortest interval between a listener's refused-connection logs. Default: `60s`.
    pub refusal_log_interval: NonZeroDuration,
    /// How long an unproven public connection may stay idle. Default: `30s`.
    pub unproven_idle_timeout: NonZeroDuration,
    /// Maximum concurrent requests on one HTTP/2 connection; a connection with a small grant runs
    /// fewer. Default: 100.
    pub max_concurrent_streams: NonZeroU32,
    /// Cap on the window granted to one connection and to each of its streams, from 65535 to
    /// 2147483647 bytes. A connection's grant shrinks below the cap as the budget fills and returns
    /// when connections close. Default: `16MiB`.
    pub receive_window: ReceiveWindow,
    /// How long a `ByteStream` write survives a client disconnect. Default: `10s`.
    pub stream_idle_timeout: WholeSeconds,
    /// Interval of HTTP/2 keepalive pings sent to clients. Default: `30s`.
    pub keepalive_interval: NonZeroDuration,
    /// Time allowed to send an HTTP/1.1 request head. Default: `30s`.
    pub header_read_timeout: NonZeroDuration,
}

impl Default for Http2Config {
    fn default() -> Self {
        Self {
            max_message_size: NonZeroBytes::mib(4),
            max_connections: DEFAULT_MAX_CONNECTIONS,
            transport_memory_budget: DEFAULT_TRANSPORT_MEMORY_BUDGET,
            refusal_log_interval: NonZeroDuration::from_secs(60),
            unproven_idle_timeout: NonZeroDuration::from_secs(30),
            max_concurrent_streams: NonZeroU32::MIN.saturating_add(99),
            receive_window: ReceiveWindow::from_units(16 * 1024 * 1024),
            stream_idle_timeout: WholeSeconds::from_units(10),
            keepalive_interval: NonZeroDuration::from_secs(30),
            header_read_timeout: NonZeroDuration::from_secs(30),
        }
    }
}

impl Http2Config {
    /// Checks that `transport_memory_budget` funds the minimum charge for each of `connections`
    /// connections.
    ///
    /// # Errors
    ///
    /// Returns [`Http2BudgetError::TooSmall`] if it does not.
    pub fn fits(&self, connections: NonZeroUsize) -> Result<(), Http2BudgetError> {
        let budget = self.transport_memory_budget.as_u64();
        let required = u64::try_from(connections.get())
            .unwrap_or(u64::MAX)
            .saturating_mul(MIN_CONNECTION_CHARGE);
        if budget < required {
            return Err(Http2BudgetError::TooSmall {
                budget,
                connections: connections.get(),
                required,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use gang_types::{Fix as _, NonZeroBytes};

    use super::{Http2Config, MIN_CONNECTION_CHARGE};
    use crate::Http2BudgetError;

    fn connections(count: usize) -> NonZeroUsize {
        NonZeroUsize::new(count).expect("test connection count is nonzero")
    }

    fn with_budget(bytes: u64) -> Http2Config {
        Http2Config {
            transport_memory_budget: NonZeroBytes::new(gang_types::Bytes::new(bytes))
                .expect("test budget is nonzero"),
            ..Http2Config::default()
        }
    }

    #[test]
    fn default_budget_funds_the_default_public_listener() {
        Http2Config::default()
            .fits(connections(4096))
            .expect("default budget funds every default public connection");
    }

    #[test]
    fn budget_boundary_is_exactly_the_minimum_window_times_connections() {
        let required = 8 * MIN_CONNECTION_CHARGE;
        with_budget(required)
            .fits(connections(8))
            .expect("exact budget funds every connection");
        assert!(matches!(
            with_budget(required - 1).fits(connections(8)),
            Err(Http2BudgetError::TooSmall { .. })
        ));
    }

    #[test]
    fn budget_below_the_minimum_window_per_connection_is_rejected() {
        let error = with_budget(1024 * 1024)
            .fits(connections(32))
            .expect_err("1 MiB cannot fund the minimum window for 32 connections");
        assert_eq!(
            error,
            Http2BudgetError::TooSmall {
                budget: 1024 * 1024,
                connections: 32,
                required: 32 * MIN_CONNECTION_CHARGE,
            }
        );
        let hint = error.fix().expect("operator hint");
        assert!(
            hint.contains(&format!("{}B", 32 * MIN_CONNECTION_CHARGE)),
            "hint: {hint}"
        );
        assert!(hint.contains("transport_memory_budget"), "hint: {hint}");
    }

    #[test]
    fn transport_budget_parses_and_rejects_zero() {
        let parsed = toml::from_str::<Http2Config>("transport_memory_budget = '2GiB'")
            .expect("2GiB is a valid budget");
        assert_eq!(parsed.transport_memory_budget, NonZeroBytes::gib(2));
        assert!(toml::from_str::<Http2Config>("transport_memory_budget = '0B'").is_err());
    }

    #[test]
    fn max_connections_defaults_and_explicit_override() {
        assert_eq!(Http2Config::default().max_connections.get(), 4096);
        assert_eq!(
            toml::from_str::<Http2Config>("")
                .expect("empty configuration uses defaults")
                .max_connections
                .get(),
            4096
        );
        assert_eq!(
            toml::from_str::<Http2Config>("max_connections = 128")
                .expect("nonzero explicit connection limit is valid")
                .max_connections
                .get(),
            128
        );
        assert!(toml::from_str::<Http2Config>("max_connections = 0").is_err());
    }

    #[test]
    fn receive_window_bounds_and_unknown_fields() {
        assert!(toml::from_str::<Http2Config>("receive_window = '65535B'").is_ok());
        assert!(toml::from_str::<Http2Config>("receive_window = '2147483647B'").is_ok());
        assert!(toml::from_str::<Http2Config>("receive_window = '65534B'").is_err());
        assert!(toml::from_str::<Http2Config>("receive_window = '2147483648B'").is_err());
        assert!(toml::from_str::<Http2Config>("unknown = 1").is_err());
    }
}
