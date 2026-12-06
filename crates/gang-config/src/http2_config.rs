//! HTTP/2 connection limits and timeouts for the server.

use std::num::{NonZeroU32, NonZeroUsize};

use gang_types::{BoundedBytes, NonZeroBytes, NonZeroDuration};
use serde::{Deserialize, Serialize};

use crate::Http2BudgetError;
use crate::WholeSeconds;

/// The smallest receive window HTTP/2 can honour (RFC 9113, section 6.9.2).
const MIN_RECEIVE_WINDOW: u64 = 65_535;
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
/// An HTTP/2 connection holds at most its fitted receive window of unread bytes (see
/// [`Http2Config::fitted`]), and an HTTP/1.1 connection at most hyper's 408 KiB read buffer.
/// A gRPC request decodes at most one `max_message_size` message (plus one 16 KiB HTTP/2
/// frame) at a time, on at most `max_concurrent_streams` requests per connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Http2Config {
    /// Largest gRPC message a connection accepts. Default: `4MiB`.
    pub max_message_size: NonZeroBytes,
    /// Maximum connections on the public listener. Default: 4096.
    pub max_connections: NonZeroUsize,
    /// Ceiling on unread request bytes the controller's HTTP/2 listeners may hold, summed over
    /// every connection both listeners can serve. Default: `1GiB`.
    pub transport_memory_budget: NonZeroBytes,
    /// Shortest interval between a listener's refused-connection logs. Default: `60s`.
    pub refusal_log_interval: NonZeroDuration,
    /// How long an unproven public connection may stay idle. Default: `30s`.
    pub unproven_idle_timeout: NonZeroDuration,
    /// Maximum concurrent requests on one HTTP/2 connection. Default: 100.
    pub max_concurrent_streams: NonZeroU32,
    /// Per-connection and per-stream cap on the receive window, from 65535 to 2147483647 bytes.
    /// The window in effect is derived from `transport_memory_budget` and never exceeds this.
    /// Default: `16MiB`.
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
    /// Returns these settings with the receive window fitted so that `connections` connections
    /// together hold at most `transport_memory_budget` bytes of receive window.
    ///
    /// The window is the smaller of `receive_window` and the connections' budget share, rounded
    /// down.
    ///
    /// # Errors
    ///
    /// Returns [`Http2BudgetError::TooSmall`] if the share would fall below the minimum window.
    pub fn fitted(&self, connections: NonZeroUsize) -> Result<Self, Http2BudgetError> {
        let budget = self.transport_memory_budget.as_u64();
        let count = u64::try_from(connections.get()).unwrap_or(u64::MAX);
        let share = budget / count;
        if share < MIN_RECEIVE_WINDOW {
            return Err(Http2BudgetError::TooSmall {
                budget,
                connections: connections.get(),
                required: count.saturating_mul(MIN_RECEIVE_WINDOW),
            });
        }
        Ok(Self {
            receive_window: ReceiveWindow::from_units(self.receive_window.as_units().min(share)),
            ..self.clone()
        })
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use gang_types::{Fix as _, NonZeroBytes};

    use super::Http2Config;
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
    fn default_budget_divides_across_the_default_public_listener() {
        let fitted = Http2Config::default()
            .fitted(connections(4096))
            .expect("default budget fits");
        assert_eq!(fitted.receive_window.get().get(), 262_144);
    }

    #[test]
    fn few_connections_keep_the_receive_window_cap() {
        let fitted = Http2Config::default()
            .fitted(connections(1))
            .expect("default budget fits");
        assert_eq!(fitted.receive_window, Http2Config::default().receive_window);
    }

    #[test]
    fn explicit_receive_window_cap_is_not_exceeded() {
        let config = Http2Config {
            receive_window: super::ReceiveWindow::from_units(128 * 1024),
            ..Http2Config::default()
        };
        let fitted = config.fitted(connections(8)).expect("default budget fits");
        assert_eq!(fitted.receive_window.as_units(), 128 * 1024);
    }

    #[test]
    fn budget_below_the_minimum_window_per_connection_is_rejected() {
        let error = with_budget(1024 * 1024)
            .fitted(connections(32))
            .expect_err("1 MiB cannot give 32 connections the minimum window");
        assert_eq!(
            error,
            Http2BudgetError::TooSmall {
                budget: 1024 * 1024,
                connections: 32,
                required: 32 * 65_535,
            }
        );
        let hint = error.fix().expect("operator hint");
        assert!(hint.contains(&format!("{}B", 32 * 65_535)), "hint: {hint}");
    }

    #[test]
    fn budget_boundary_is_exactly_the_minimum_window_times_connections() {
        let required = 8 * 65_535;
        let fitted = with_budget(required)
            .fitted(connections(8))
            .expect("exact budget fits");
        assert_eq!(fitted.receive_window.as_units(), 65_535);
        assert!(matches!(
            with_budget(required - 1).fitted(connections(8)),
            Err(Http2BudgetError::TooSmall { .. })
        ));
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
