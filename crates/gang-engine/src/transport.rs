//! The live ledger of HTTP/2 receive-window bytes that both controller listeners draw on.
//!
//! hyper fixes a connection's windows when it starts, so the ledger decides them at accept time.
//! A connection is granted at least the HTTP/2 minimum window and at most `receive_window`:
//! few connections get the whole cap, and grants shrink as the budget fills. Every grant returns
//! to the ledger when its connection closes, so held bytes never exceed `transport_memory_budget`.

use std::num::NonZeroUsize;
use std::sync::Arc;

use gang_config::{Http2BudgetError, Http2Config, ReceiveWindow};
use gang_types::SaturatingInto;
use opentelemetry::global;
use opentelemetry::metrics::Gauge;
use parking_lot::Mutex;

/// A grant is the floor plus this fraction of the spare budget (spare is what the open
/// connections and the floors of the unopened ones leave). At 1/32, with the default 1 GiB and
/// 4696 connections to hold, the first 14 connections get the 16 MiB cap, the 40th still gets
/// 7 MiB, the 100th 1 MiB and the 200th 0.1 MiB, and the grants sum to the spare budget in the
/// limit. A smaller fraction would shrink windows before real load; a larger one would let the
/// earliest connections hold most of the budget.
const HEADROOM_DIVISOR: u64 = 32;

/// The smallest window HTTP/2 can honour, which every granted connection receives.
const FLOOR: u64 = ReceiveWindow::MIN.as_units();

/// The budget cannot grant even the minimum window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Exhausted;

/// Receive-window bytes granted to open connections, and how many connections hold a grant.
#[derive(Debug, Default)]
struct Accounts {
    granted: u64,
    open: u64,
}

/// The receive-window budget of every connection both listeners can serve.
pub(crate) struct TransportBudget {
    /// `transport_memory_budget` in bytes.
    total: u64,
    /// `receive_window`, the largest grant.
    cap: u64,
    /// Connections the listeners can hold at once; each keeps a floor in reserve until it opens.
    connections: u64,
    accounts: Mutex<Accounts>,
    granted_gauge: Gauge<u64>,
}

impl TransportBudget {
    /// Creates the ledger for listeners that hold `connections` connections together.
    ///
    /// # Errors
    ///
    /// Returns [`Http2BudgetError::TooSmall`] if the budget cannot fund the minimum window for
    /// every one of them.
    pub(crate) fn new(
        tuning: &Http2Config,
        connections: NonZeroUsize,
    ) -> Result<Self, Http2BudgetError> {
        tuning.fits(connections)?;
        let meter = global::meter("gang.http2");
        let total = tuning.transport_memory_budget.as_u64();
        meter
            .u64_gauge("gang.http2.transport.budget")
            .with_unit("By")
            .build()
            .record(total, &[]);
        Ok(Self {
            total,
            cap: tuning.receive_window.as_units(),
            connections: u64::try_from(connections.get()).unwrap_or(u64::MAX),
            accounts: Mutex::new(Accounts::default()),
            granted_gauge: meter
                .u64_gauge("gang.http2.transport.granted")
                .with_unit("By")
                .build(),
        })
    }

    /// Grants one new connection its window, to be returned when the grant is dropped.
    ///
    /// The window is the floor plus `1/HEADROOM_DIVISOR` of the spare budget, capped at
    /// `receive_window`. Every connection the listeners can still open keeps its floor in
    /// reserve, so a flood on one listener cannot starve the other of its minimum windows.
    ///
    /// # Errors
    ///
    /// Returns [`Exhausted`] if less than the minimum window is left, which only happens when
    /// more connections open than the budget was sized for.
    pub(crate) fn grant(self: &Arc<Self>) -> Result<Grant, Exhausted> {
        let mut accounts = self.accounts.lock();
        let unopened = self
            .connections
            .saturating_sub(accounts.open.saturating_add(1));
        let held = accounts
            .granted
            .saturating_add(unopened.saturating_mul(FLOOR));
        let spare = self
            .total
            .saturating_sub(held)
            .checked_sub(FLOOR)
            .ok_or(Exhausted)?;
        let bytes = FLOOR + (spare / HEADROOM_DIVISOR).min(self.cap.saturating_sub(FLOOR));
        accounts.granted += bytes;
        accounts.open += 1;
        self.granted_gauge.record(accounts.granted, &[]);
        Ok(Grant {
            bytes,
            budget: Arc::clone(self),
        })
    }

    /// Bytes currently granted to open connections.
    #[cfg(test)]
    pub(crate) fn granted(&self) -> u64 {
        self.accounts.lock().granted
    }
}

/// The window of one connection; returns its bytes to the budget on drop.
pub(crate) struct Grant {
    bytes: u64,
    budget: Arc<TransportBudget>,
}

impl Grant {
    /// The connection and stream window, in the range HTTP/2 allows.
    pub(crate) fn window(&self) -> u32 {
        self.bytes.saturating_into()
    }
}

impl Drop for Grant {
    fn drop(&mut self) {
        let mut accounts = self.budget.accounts.lock();
        accounts.granted = accounts.granted.saturating_sub(self.bytes);
        accounts.open = accounts.open.saturating_sub(1);
        self.budget.granted_gauge.record(accounts.granted, &[]);
    }
}

#[cfg(test)]
mod tests {
    use gang_types::NonZeroBytes;

    use super::*;

    const FLOOR: u64 = 65_535;
    const MIB: u64 = 1024 * 1024;

    fn tuning(budget: u64, cap: u64) -> Http2Config {
        Http2Config {
            transport_memory_budget: NonZeroBytes::new(gang_types::Bytes::new(budget))
                .expect("test budget is nonzero"),
            receive_window: ReceiveWindow::from_units(cap),
            ..Http2Config::default()
        }
    }

    fn ledger(budget: u64, cap: u64, connections: usize) -> Arc<TransportBudget> {
        let connections = NonZeroUsize::new(connections).expect("test connection count");
        Arc::new(
            TransportBudget::new(&tuning(budget, cap), connections).expect("budget funds floors"),
        )
    }

    #[test]
    fn a_connection_among_few_gets_the_whole_receive_window() {
        let budget = ledger(1024 * MIB, 16 * MIB, 16);
        let grant = budget.grant().expect("first connection");
        assert_eq!(u64::from(grant.window()), 16 * MIB);
    }

    #[test]
    fn forty_live_connections_of_the_default_budget_keep_large_windows() {
        let budget = ledger(1024 * MIB, 16 * MIB, 4096 + 600);
        let grants: Vec<Grant> = (0..40).map(|_| budget.grant().expect("grant")).collect();
        let smallest = grants.iter().map(|grant| u64::from(grant.window())).min();
        assert!(
            smallest.is_some_and(|window| window >= 6 * MIB),
            "smallest of forty grants: {smallest:?}"
        );
    }

    #[test]
    fn grants_shrink_as_connections_fill_the_budget_and_never_overcommit() {
        const CONNECTIONS: usize = 256;
        let total = 512 * MIB;
        let budget = ledger(total, 16 * MIB, CONNECTIONS);
        let grants: Vec<Grant> = (0..CONNECTIONS)
            .map(|_| budget.grant().expect("every connection keeps its floor"))
            .collect();
        let windows: Vec<u64> = grants
            .iter()
            .map(|grant| u64::from(grant.window()))
            .collect();
        assert!(
            windows.windows(2).all(|pair| pair[0] >= pair[1]),
            "{windows:?}"
        );
        assert!(windows[0] > 15 * MIB, "first grant {}", windows[0]);
        assert!(windows[CONNECTIONS - 1] < windows[0] / 10, "{windows:?}");
        assert!(windows.iter().all(|&window| window >= FLOOR));
        let granted = windows.iter().sum::<u64>();
        assert!(granted <= total, "granted {granted} of {total}");
        assert_eq!(budget.granted(), granted);
    }

    #[test]
    fn closing_connections_returns_their_budget() {
        let budget = ledger(512 * MIB, 16 * MIB, 256);
        let held: Vec<Grant> = (0..256).map(|_| budget.grant().expect("grant")).collect();
        let last = held.last().map(|grant| u64::from(grant.window()));
        assert!(
            last.is_some_and(|window| window < MIB),
            "last grant {last:?}"
        );
        drop(held);
        assert_eq!(budget.granted(), 0);
        let grant = budget.grant().expect("budget is free again");
        assert!(
            u64::from(grant.window()) > 15 * MIB,
            "window {}",
            grant.window()
        );
    }

    #[test]
    fn a_connection_beyond_the_budget_is_refused_and_a_closed_one_makes_room() {
        let budget = ledger(2 * FLOOR, 16 * MIB, 2);
        let first = budget.grant().expect("first floor");
        let second = budget.grant().expect("second floor");
        assert_eq!(u64::from(first.window()), FLOOR);
        assert_eq!(u64::from(second.window()), FLOOR);
        assert_eq!(budget.grant().err(), Some(Exhausted));
        drop(first);
        let third = budget.grant().expect("the freed floor");
        assert_eq!(u64::from(third.window()), FLOOR);
    }

    #[test]
    fn a_flood_on_one_listener_leaves_the_floors_of_the_connections_not_yet_open() {
        const CONNECTIONS: usize = 100;
        let budget = ledger(100 * MIB, 16 * MIB, CONNECTIONS);
        let flood: Vec<Grant> = (0..CONNECTIONS - 10)
            .map(|_| budget.grant().expect("grant"))
            .collect();
        let late: Vec<Grant> = (0..10)
            .map(|_| budget.grant().expect("floor kept"))
            .collect();
        assert!(late.iter().all(|grant| u64::from(grant.window()) >= FLOOR));
        drop(flood);
    }
}
