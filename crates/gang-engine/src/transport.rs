//! The live ledger of the receive windows both controller listeners grant to their connections.
//!
//! hyper fixes a connection's windows when it starts, so the ledger decides them at accept time.
//! A connection is charged its receive window, the unread request bytes its peer can make the
//! controller hold. Few connections get the whole cap; grants shrink as the budget fills, down to
//! the minimum window that every connection the listeners can hold keeps in reserve. A grant is
//! fixed for the life of its connection and returned to the ledger when the connection is torn
//! down, so the windows of open connections stay within `transport_memory_budget`; a connection
//! being torn down can hold data until its tasks see the close.
//!
//! What the controller sends is not charged here. A connection's send side is bounded per stream by
//! the application: a send buffer of `STREAM_SEND_BUFFER` plus the body chunks hyper holds.

use std::num::NonZeroUsize;
use std::sync::Arc;

use gang_config::{Http2BudgetError, Http2Config, MIN_RECEIVE_WINDOW};
use gang_types::SaturatingInto;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, Meter};
use parking_lot::Mutex;

use crate::serve::Listener;

/// A grant is the minimum window plus this fraction of the spare budget (spare is what the open
/// grants and the minimum windows of the connections not yet open leave). At 1/32, with the
/// default 1 GiB and 4696 connections to hold, the first 14 connections get the 16 MiB cap and the
/// 100th 1.1 MiB. A smaller fraction would shrink windows before real load; a larger one would let
/// the earliest connections hold most of the budget.
const HEADROOM_DIVISOR: u64 = 32;

/// hyper's default `max_buf_size` for an HTTP/1.1 connection, 8 KiB plus 100 chunks of 4 KiB:
/// the most an HTTP/1.1 connection of a large grant buffers.
const HTTP1_BUFFER: u64 = 8192 + 4096 * 100;

/// Receive-window bytes granted to open connections, and how many hold a grant.
#[derive(Debug, Default)]
struct Accounts {
    granted: u64,
    open: u64,
}

/// The ledger both listeners of a controller draw on.
struct Ledger {
    /// `transport_memory_budget` in bytes.
    total: u64,
    /// `receive_window`, the largest window of one connection.
    window_cap: u64,
    /// Connections the listeners can hold at once; each keeps the minimum window in reserve until
    /// it opens.
    connections: u64,
    accounts: Arc<Mutex<Accounts>>,
}

impl Ledger {
    fn new(
        tuning: &Http2Config,
        connections: NonZeroUsize,
        meter: &Meter,
    ) -> Result<Self, Http2BudgetError> {
        tuning.fits(connections)?;
        let total = tuning.transport_memory_budget.as_u64();
        let accounts = Arc::new(Mutex::new(Accounts::default()));
        meter
            .u64_observable_gauge("gang.http2.transport.budget")
            .with_unit("By")
            .with_callback(move |observer| observer.observe(total, &[]))
            .build();
        let observed = Arc::clone(&accounts);
        meter
            .u64_observable_gauge("gang.http2.transport.granted")
            .with_unit("By")
            .with_callback(move |observer| {
                let granted = observed.lock().granted;
                observer.observe(granted, &[]);
            })
            .build();
        Ok(Self {
            total,
            window_cap: tuning.receive_window.as_units(),
            connections: u64::try_from(connections.get()).unwrap_or(u64::MAX),
            accounts,
        })
    }

    /// Grants one new connection its window, to be returned when the grant is dropped.
    ///
    /// Each listener opens at most its own limit of connections (`ListenerBudget::grant`), and the
    /// ledger reserves the minimum window for every connection the listeners can still open, so
    /// the spare budget is never negative.
    fn grant(self: &Arc<Self>) -> Grant {
        let mut accounts = self.accounts.lock();
        let unopened = self
            .connections
            .saturating_sub(accounts.open.saturating_add(1));
        let reserved = accounts
            .granted
            .saturating_add(unopened.saturating_mul(MIN_RECEIVE_WINDOW));
        let spare = self
            .total
            .saturating_sub(reserved)
            .saturating_sub(MIN_RECEIVE_WINDOW);
        let extra = (spare / HEADROOM_DIVISOR).min(self.window_cap - MIN_RECEIVE_WINDOW);
        let window = MIN_RECEIVE_WINDOW + extra;
        accounts.granted += window;
        accounts.open += 1;
        Grant {
            window,
            ledger: Arc::clone(self),
            open: None,
        }
    }
}

/// The window of one connection; returns its bytes to the ledger, and its place to its listener,
/// on drop.
pub(crate) struct Grant {
    window: u64,
    ledger: Arc<Ledger>,
    open: Option<Arc<Mutex<usize>>>,
}

impl Grant {
    /// The connection and stream receive window, in the range HTTP/2 allows.
    pub(crate) fn window(&self) -> u32 {
        self.window.saturating_into()
    }

    /// The send buffer of each stream, the same for every connection.
    pub(crate) fn send_buffer() -> usize {
        gang_config::STREAM_SEND_BUFFER.saturating_into()
    }

    /// The most an HTTP/1.1 connection buffers for reading and, separately, for writing: half its
    /// window, at most hyper's default. Never below hyper's minimum of 8192.
    pub(crate) fn http1_buffer(&self) -> usize {
        (self.window / 2).min(HTTP1_BUFFER).saturating_into()
    }
}

impl Drop for Grant {
    fn drop(&mut self) {
        let mut accounts = self.ledger.accounts.lock();
        accounts.granted = accounts.granted.saturating_sub(self.window);
        accounts.open = accounts.open.saturating_sub(1);
        drop(accounts);
        if let Some(open) = &self.open {
            let mut open = open.lock();
            *open = open.saturating_sub(1);
        }
    }
}

/// One listener's share of the ledger: it grants connections their windows, and enforces the
/// listener's own connection limit, so that the ledger's reserve cannot be exceeded.
pub(crate) struct ListenerBudget {
    ledger: Arc<Ledger>,
    listener: Listener,
    max_connections: NonZeroUsize,
    open: Arc<Mutex<usize>>,
    refused: Counter<u64>,
    windows: Histogram<u64>,
    attributes: [KeyValue; 1],
}

impl ListenerBudget {
    /// The budgets of a controller's public and worker listeners, drawing on one ledger sized for
    /// both.
    ///
    /// # Errors
    ///
    /// [`Http2BudgetError::TooSmall`] if the budget cannot fund the minimum window of every
    /// connection the two listeners can hold.
    pub(crate) fn controller(
        tuning: &Http2Config,
        public: NonZeroUsize,
        worker: NonZeroUsize,
        meter: &Meter,
    ) -> Result<(Self, Self), Http2BudgetError> {
        let ledger = Arc::new(Ledger::new(
            tuning,
            public.saturating_add(worker.get()),
            meter,
        )?);
        Ok((
            Self::new(&ledger, Listener::Public, public, meter),
            Self::new(&ledger, Listener::Worker, worker, meter),
        ))
    }

    /// The budget of a listener that is alone on its ledger, holding `max_connections`.
    ///
    /// # Errors
    ///
    /// [`Http2BudgetError::TooSmall`] if the budget cannot fund the minimum window of every
    /// connection the listener can hold.
    pub(crate) fn alone(
        tuning: &Http2Config,
        listener: Listener,
        max_connections: NonZeroUsize,
        meter: &Meter,
    ) -> Result<Self, Http2BudgetError> {
        let ledger = Arc::new(Ledger::new(tuning, max_connections, meter)?);
        Ok(Self::new(&ledger, listener, max_connections, meter))
    }

    fn new(
        ledger: &Arc<Ledger>,
        listener: Listener,
        max_connections: NonZeroUsize,
        meter: &Meter,
    ) -> Self {
        Self {
            ledger: Arc::clone(ledger),
            listener,
            max_connections,
            open: Arc::new(Mutex::new(0)),
            refused: meter.u64_counter("gang.http2.connections.refused").build(),
            windows: meter
                .u64_histogram("gang.http2.receive_window")
                .with_unit("By")
                .with_boundaries(window_buckets(ledger.window_cap))
                .build(),
            attributes: [KeyValue::new("listener", listener.name())],
        }
    }

    /// The listener this budget belongs to.
    pub(crate) const fn listener(&self) -> Listener {
        self.listener
    }

    /// The most connections the listener serves at once.
    pub(crate) const fn max_connections(&self) -> NonZeroUsize {
        self.max_connections
    }

    /// Grants one new connection its window, or `None` when the listener already holds its
    /// limit.
    pub(crate) fn grant(&self) -> Option<Grant> {
        {
            let mut open = self.open.lock();
            if *open >= self.max_connections.get() {
                return None;
            }
            *open += 1;
        }
        let mut grant = self.ledger.grant();
        grant.open = Some(Arc::clone(&self.open));
        self.windows.record(grant.window, &self.attributes);
        Some(grant)
    }

    /// Counts a connection refused at the listener's limit.
    pub(crate) fn refused(&self) {
        let attributes = [self.attributes[0].clone(), KeyValue::new("reason", "limit")];
        self.refused.add(1, &attributes);
    }

    /// Bytes granted to open connections.
    #[cfg(test)]
    pub(crate) fn granted(&self) -> u64 {
        self.ledger.accounts.lock().granted
    }
}

/// Histogram boundaries from the minimum window up, doubling while at most half of `cap`, so the
/// last bucket is the one above the final boundary and spans at least half the range up to `cap`.
fn window_buckets(cap: u64) -> Vec<f64> {
    let as_float = |bytes: u64| f64::from(u32::try_from(bytes).unwrap_or(u32::MAX));
    let mut bounds = Vec::new();
    let mut bound = MIN_RECEIVE_WINDOW;
    while bound <= cap / 2 {
        bounds.push(as_float(bound));
        bound = bound.saturating_mul(2);
    }
    bounds
}

#[cfg(test)]
mod tests {
    use gang_types::NonZeroBytes;

    use super::*;
    use crate::probe::Probe;

    const MIB: u64 = 1024 * 1024;

    fn tuning(budget: u64) -> Http2Config {
        Http2Config {
            transport_memory_budget: NonZeroBytes::new(gang_types::Bytes::new(budget))
                .expect("test budget is nonzero"),
            ..Http2Config::default()
        }
    }

    fn alone(budget: u64, connections: usize) -> ListenerBudget {
        let connections = NonZeroUsize::new(connections).expect("test connection count");
        ListenerBudget::alone(
            &tuning(budget),
            Listener::Public,
            connections,
            &Probe::new().meter(),
        )
        .expect("budget funds the minimum windows")
    }

    #[test]
    fn a_connection_among_few_gets_the_receive_window_cap() {
        let budget = alone(1024 * MIB, 16);
        let grant = budget.grant().expect("first connection");
        assert_eq!(
            u64::from(grant.window()),
            Http2Config::default().receive_window.as_units()
        );
    }

    #[test]
    fn grants_shrink_as_connections_fill_the_budget_and_never_overcommit() {
        const CONNECTIONS: usize = 256;
        let total = 512 * MIB;
        let budget = alone(total, CONNECTIONS);
        let grants: Vec<Grant> = (0..CONNECTIONS)
            .map(|_| budget.grant().expect("every connection keeps its minimum"))
            .collect();
        let windows: Vec<u64> = grants.iter().map(|grant| grant.window).collect();
        assert!(
            windows.windows(2).all(|pair| pair[0] >= pair[1]),
            "{windows:?}"
        );
        assert!(windows[0] > 15 * MIB, "first window {}", windows[0]);
        assert!(
            windows[CONNECTIONS - 1] < windows[0] / 10,
            "last window {}",
            windows[CONNECTIONS - 1]
        );
        let sum = windows.iter().sum::<u64>();
        assert!(sum <= total, "granted {sum} of {total}");
        assert_eq!(budget.granted(), sum);
    }

    #[test]
    fn the_default_budget_gives_live_connections_large_windows() {
        let (public, _worker) = ListenerBudget::controller(
            &Http2Config::default(),
            NonZeroUsize::new(4096).expect("nonzero"),
            NonZeroUsize::new(600).expect("nonzero"),
            &Probe::new().meter(),
        )
        .expect("the defaults fit");
        let grants: Vec<Grant> = (0..100).map(|_| public.grant().expect("grant")).collect();
        let window = |index: usize| grants[index].window;
        assert_eq!(window(0), 16 * MIB);
        assert!(window(39) > 7 * MIB, "40th window {}", window(39));
        assert!(window(99) > MIB, "100th window {}", window(99));
    }

    #[test]
    fn closing_connections_returns_their_budget() {
        let budget = alone(512 * MIB, 256);
        let held: Vec<Grant> = (0..256).map(|_| budget.grant().expect("grant")).collect();
        let last = held.last().map(|grant| grant.window);
        assert!(last.is_some_and(|window| window < MIB), "last {last:?}");
        drop(held);
        assert_eq!(budget.granted(), 0);
        let grant = budget.grant().expect("budget is free again");
        assert!(grant.window > 15 * MIB, "window {}", grant.window);
    }

    #[test]
    fn a_listener_grants_no_more_connections_than_its_limit_and_a_closed_one_makes_room() {
        let budget = alone(2 * MIN_RECEIVE_WINDOW, 2);
        let first = budget.grant().expect("first minimum");
        let second = budget.grant().expect("second minimum");
        assert_eq!(first.window, MIN_RECEIVE_WINDOW);
        assert_eq!(second.window, MIN_RECEIVE_WINDOW);
        assert!(
            budget.grant().is_none(),
            "a third connection exceeds the limit"
        );
        drop(first);
        let third = budget.grant().expect("the freed place");
        assert_eq!(third.window, MIN_RECEIVE_WINDOW);
    }

    #[test]
    fn every_connection_the_listener_can_hold_keeps_its_minimum_window() {
        const CONNECTIONS: usize = 400;
        let budget = alone(CONNECTIONS as u64 * MIN_RECEIVE_WINDOW, CONNECTIONS);
        let grants: Vec<Grant> = (0..CONNECTIONS)
            .map(|_| budget.grant().expect("every connection keeps its minimum"))
            .collect();
        assert!(
            grants
                .iter()
                .all(|grant| grant.window == MIN_RECEIVE_WINDOW),
            "a connection took the minimum window of one not yet open"
        );
    }

    #[test]
    fn one_listener_cannot_take_the_other_listeners_minimum_windows() {
        let tight = 100 * MIN_RECEIVE_WINDOW + MIB;
        let (public, worker) = ListenerBudget::controller(
            &tuning(tight),
            NonZeroUsize::new(60).expect("nonzero"),
            NonZeroUsize::new(40).expect("nonzero"),
            &Probe::new().meter(),
        )
        .expect("fits");
        let public_grants: Vec<Grant> = (0..60).map(|_| public.grant().expect("public")).collect();
        let worker_grants: Vec<Grant> = (0..40).map(|_| worker.grant().expect("worker")).collect();
        assert_eq!(public.granted(), worker.granted());
        let granted: u64 = public_grants
            .iter()
            .chain(&worker_grants)
            .map(|grant| grant.window)
            .sum();
        assert!(granted <= tight, "granted {granted} of {tight}");
        assert!(
            worker_grants
                .iter()
                .all(|grant| grant.window >= MIN_RECEIVE_WINDOW)
        );
    }

    #[test]
    fn a_budget_that_cannot_fund_every_connection_is_rejected_at_construction() {
        let rejected = ListenerBudget::alone(
            &tuning(MIN_RECEIVE_WINDOW * 4 - 1),
            Listener::Worker,
            NonZeroUsize::new(4).expect("nonzero"),
            &Probe::new().meter(),
        );
        assert!(matches!(rejected, Err(Http2BudgetError::TooSmall { .. })));
    }

    #[test]
    fn http1_buffers_are_half_the_window_up_to_hypers_default() {
        let budget = alone(1024 * MIB, 16);
        let large = budget.grant().expect("grant");
        assert_eq!(large.http1_buffer(), 417_792);
        let tight = alone(MIN_RECEIVE_WINDOW, 1);
        let minimum = tight.grant().expect("grant");
        assert_eq!(minimum.http1_buffer(), 32_767);
    }

    #[test]
    fn gauges_are_exported_in_every_delta_interval_not_only_when_they_change() {
        let probe = Probe::new();
        let budget = ListenerBudget::alone(
            &Http2Config::default(),
            Listener::Public,
            NonZeroUsize::new(8).expect("nonzero"),
            &probe.meter(),
        )
        .expect("fits");
        let grant = budget.grant().expect("grant");
        for _ in 0..3 {
            probe.collect();
            assert_eq!(
                probe.gauge("gang.http2.transport.budget"),
                Some(Http2Config::default().transport_memory_budget.as_u64())
            );
            assert_eq!(
                probe.gauge("gang.http2.transport.granted"),
                Some(grant.window)
            );
        }
        drop(grant);
        probe.collect();
        assert_eq!(probe.gauge("gang.http2.transport.granted"), Some(0));
    }

    #[test]
    fn refusals_carry_the_listener_and_the_reason() {
        let probe = Probe::new();
        let budget = ListenerBudget::alone(
            &Http2Config::default(),
            Listener::Worker,
            NonZeroUsize::new(8).expect("nonzero"),
            &probe.meter(),
        )
        .expect("fits");
        budget.refused();
        budget.refused();
        probe.collect();
        let labels = [("listener", "worker"), ("reason", "limit")];
        assert_eq!(probe.counter("gang.http2.connections.refused", &labels), 2);
    }

    #[test]
    fn granted_windows_are_recorded_per_listener() {
        let probe = Probe::new();
        let budget = ListenerBudget::alone(
            &Http2Config::default(),
            Listener::Public,
            NonZeroUsize::new(8).expect("nonzero"),
            &probe.meter(),
        )
        .expect("fits");
        let _grants: Vec<Grant> = (0..3).map(|_| budget.grant().expect("grant")).collect();
        probe.collect();
        assert_eq!(
            probe.histogram_count("gang.http2.receive_window", &[("listener", "public")]),
            3
        );
    }

    #[test]
    fn window_buckets_double_from_the_minimum_window_and_leave_the_top_half_to_the_last_bucket() {
        let buckets = window_buckets(16 * MIB);
        assert_eq!(buckets.first(), Some(&65_535.0));
        assert_eq!(buckets.last(), Some(&8_388_480.0));
        assert!(
            buckets
                .windows(2)
                .all(|pair| (pair[1] / pair[0] - 2.0).abs() < 1e-9)
        );
        assert!(window_buckets(MIN_RECEIVE_WINDOW).is_empty());
    }
}
