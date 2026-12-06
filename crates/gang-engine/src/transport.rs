//! The live ledger of the transport memory both controller listeners charge to their connections.
//!
//! hyper fixes a connection's buffers when it starts, so the ledger decides them at accept time.
//! A connection is charged for the bytes its peer can make the controller hold: the receive window
//! of unread request data, and the send buffers of its concurrent streams. Few connections get
//! the whole cap; grants shrink as the budget fills, down to a minimum charge that every
//! connection the listeners can hold keeps in reserve. A grant is fixed for the life of its
//! connection and returned to the ledger when the connection is torn down, so the held bytes of
//! open connections stay within `transport_memory_budget`; a connection being torn down can hold
//! data until its tasks see the close.

use std::num::NonZeroUsize;
use std::sync::Arc;

use gang_config::{
    Http2BudgetError, Http2Config, MIN_CONNECTION_CHARGE, MIN_CONNECTION_STREAMS,
    MIN_RECEIVE_WINDOW, STREAM_SEND_BUFFER,
};
use gang_types::SaturatingInto;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, Meter};
use parking_lot::Mutex;

use crate::refusals::Cause;
use crate::serve::Listener;

/// A grant is the minimum charge plus this fraction of the spare budget (spare is what the open
/// grants and the minimum charges of the connections not yet open leave). At 1/32, with the
/// default 1 GiB and 4696 connections to hold, the first connection is charged 13.8 MiB (a 12.2
/// MiB window and 100 streams), the 40th 4.1 MiB and the 200th 0.15 MiB. A smaller fraction would
/// shrink windows before real load; a larger one would let the earliest connections hold most of
/// the budget.
const HEADROOM_DIVISOR: u64 = 32;

/// hyper's default `max_buf_size` for an HTTP/1.1 connection, 8 KiB plus 100 chunks of 4 KiB:
/// the most an HTTP/1.1 connection of a large grant buffers.
const HTTP1_BUFFER: u64 = 8192 + 4096 * 100;

/// Receive-window and send-buffer bytes charged to open connections, and how many hold a grant.
#[derive(Debug, Default)]
struct Accounts {
    charged: u64,
    open: u64,
}

/// The budget cannot grant even the minimum charge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the transport budget cannot fund another connection")]
pub(crate) struct Exhausted;

/// The ledger both listeners of a controller draw on.
struct Ledger {
    /// `transport_memory_budget` in bytes.
    total: u64,
    /// `receive_window`, the largest window of one connection.
    window_cap: u64,
    /// `max_concurrent_streams`, the most streams of one connection.
    streams_cap: u64,
    /// Connections the listeners can hold at once; each keeps the minimum charge in reserve until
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
            .with_callback(move |observer| observer.observe(observed.lock().charged, &[]))
            .build();
        Ok(Self {
            total,
            window_cap: tuning.receive_window.as_units(),
            streams_cap: u64::from(tuning.max_concurrent_streams.get()),
            connections: u64::try_from(connections.get()).unwrap_or(u64::MAX),
            accounts,
        })
    }

    /// The most a connection is ever charged: the window cap and the streams cap's send buffers,
    /// above the minimum charge.
    fn largest_extra(&self) -> u64 {
        let streams = self.streams_cap.saturating_sub(self.minimum_streams());
        (self.window_cap - MIN_RECEIVE_WINDOW) + streams * STREAM_SEND_BUFFER
    }

    fn minimum_streams(&self) -> u64 {
        MIN_CONNECTION_STREAMS.min(self.streams_cap)
    }

    /// Charges one new connection, to be returned when the grant is dropped.
    fn grant(self: &Arc<Self>) -> Result<Grant, Exhausted> {
        let mut accounts = self.accounts.lock();
        let unopened = self
            .connections
            .saturating_sub(accounts.open.saturating_add(1));
        let reserved = accounts
            .charged
            .saturating_add(unopened.saturating_mul(MIN_CONNECTION_CHARGE));
        let spare = self
            .total
            .saturating_sub(reserved)
            .checked_sub(MIN_CONNECTION_CHARGE)
            .ok_or(Exhausted)?;
        let extra = (spare / HEADROOM_DIVISOR).min(self.largest_extra());
        let split = Split::of(
            extra,
            self.window_cap,
            self.streams_cap,
            self.minimum_streams(),
        );
        accounts.charged += split.charge();
        accounts.open += 1;
        Ok(Grant {
            split,
            ledger: Arc::clone(self),
        })
    }
}

/// How the extra bytes above the minimum charge are divided: half buy streams until the cap, and
/// the rest widens the receive window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Split {
    window: u64,
    streams: u64,
}

impl Split {
    fn of(extra: u64, window_cap: u64, streams_cap: u64, minimum_streams: u64) -> Self {
        let more_streams = (streams_cap - minimum_streams).min(extra / (2 * STREAM_SEND_BUFFER));
        let window =
            (MIN_RECEIVE_WINDOW + extra - more_streams * STREAM_SEND_BUFFER).min(window_cap);
        Self {
            window,
            streams: minimum_streams + more_streams,
        }
    }

    fn charge(self) -> u64 {
        self.window + self.streams * STREAM_SEND_BUFFER
    }
}

/// The charge of one connection; returns its bytes to the ledger on drop.
pub(crate) struct Grant {
    split: Split,
    ledger: Arc<Ledger>,
}

impl Grant {
    /// The connection and stream receive window, in the range HTTP/2 allows.
    pub(crate) fn window(&self) -> u32 {
        self.split.window.saturating_into()
    }

    /// The most concurrent streams the connection runs.
    pub(crate) fn streams(&self) -> u32 {
        self.split.streams.saturating_into()
    }

    /// The send buffer of each stream, the same for every connection.
    pub(crate) fn send_buffer() -> usize {
        STREAM_SEND_BUFFER.saturating_into()
    }

    /// The most an HTTP/1.1 connection buffers for reading and, separately, for writing: half its
    /// charge, at most hyper's default. Never below hyper's minimum of 8192.
    pub(crate) fn http1_buffer(&self) -> usize {
        (self.split.charge() / 2)
            .min(HTTP1_BUFFER)
            .saturating_into()
    }

    /// The bytes this connection is charged.
    #[cfg(test)]
    pub(crate) fn charge(&self) -> u64 {
        self.split.charge()
    }
}

impl Drop for Grant {
    fn drop(&mut self) {
        let mut accounts = self.ledger.accounts.lock();
        accounts.charged = accounts.charged.saturating_sub(self.split.charge());
        accounts.open = accounts.open.saturating_sub(1);
    }
}

/// One listener's share of the ledger: it grants connections their charge, and carries the
/// listener's connection limit, so that the ledger and the listener cannot disagree on it.
pub(crate) struct ListenerBudget {
    ledger: Arc<Ledger>,
    listener: Listener,
    max_connections: NonZeroUsize,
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
    /// [`Http2BudgetError::TooSmall`] if the budget cannot fund the minimum charge of every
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
    /// [`Http2BudgetError::TooSmall`] if the budget cannot fund the minimum charge of every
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

    /// Charges one new connection.
    ///
    /// The unopened connections' minimum charges are in reserve, so this fails only if more
    /// connections open than the listeners' limits allow.
    ///
    /// # Errors
    ///
    /// [`Exhausted`] if less than the minimum charge is left.
    pub(crate) fn grant(&self) -> Result<Grant, Exhausted> {
        let grant = self.ledger.grant()?;
        self.windows
            .record(u64::from(grant.window()), &self.attributes);
        Ok(grant)
    }

    /// Counts a refused connection.
    pub(crate) fn refused(&self, cause: Cause) {
        let attributes = [
            self.attributes[0].clone(),
            KeyValue::new("reason", cause.label()),
        ];
        self.refused.add(1, &attributes);
    }

    /// Bytes charged to open connections.
    #[cfg(test)]
    pub(crate) fn charged(&self) -> u64 {
        self.ledger.accounts.lock().charged
    }
}

/// Histogram boundaries from the minimum window to `cap`, doubling.
fn window_buckets(cap: u64) -> Vec<f64> {
    let as_float = |bytes: u64| f64::from(u32::try_from(bytes).unwrap_or(u32::MAX));
    let mut bounds = Vec::new();
    let mut bound = MIN_RECEIVE_WINDOW;
    while bound < cap {
        bounds.push(as_float(bound));
        bound = bound.saturating_mul(2);
    }
    bounds.push(as_float(cap));
    bounds
}

#[cfg(test)]
mod tests {
    use gang_types::NonZeroBytes;

    use super::*;
    use crate::probe::Probe;

    const MIB: u64 = 1024 * 1024;
    const STREAM_BUFFER: u64 = STREAM_SEND_BUFFER;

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
        .expect("budget funds the minimum charges")
    }

    #[test]
    fn a_connection_among_few_gets_the_largest_useful_charge() {
        let budget = alone(1024 * MIB, 16);
        let grant = budget.grant().expect("first connection");
        let defaults = Http2Config::default();
        assert_eq!(
            u64::from(grant.window()),
            defaults.receive_window.as_units()
        );
        assert_eq!(grant.streams(), defaults.max_concurrent_streams.get());
    }

    #[test]
    fn the_minimum_charge_runs_the_minimum_streams_with_the_minimum_window() {
        let split = Split::of(0, 16 * MIB, 100, MIN_CONNECTION_STREAMS);
        assert_eq!(split.window, MIN_RECEIVE_WINDOW);
        assert_eq!(split.streams, MIN_CONNECTION_STREAMS);
        assert_eq!(split.charge(), MIN_CONNECTION_CHARGE);
    }

    #[test]
    fn extra_bytes_buy_streams_until_the_cap_and_then_widen_the_window() {
        let cap = 16 * MIB;
        let more = Split::of(100 * STREAM_BUFFER, cap, 100, MIN_CONNECTION_STREAMS);
        assert_eq!(more.streams, MIN_CONNECTION_STREAMS + 50);
        assert_eq!(
            more.window,
            MIN_RECEIVE_WINDOW + 100 * STREAM_BUFFER - 50 * STREAM_BUFFER
        );
        let most = Split::of(u64::MAX / 4, cap, 100, MIN_CONNECTION_STREAMS);
        assert_eq!(most.streams, 100);
        assert_eq!(most.window, cap);
    }

    #[test]
    fn a_stream_cap_below_the_minimum_runs_that_many_streams() {
        let split = Split::of(10 * MIB, 16 * MIB, 2, 2);
        assert_eq!(split.streams, 2);
    }

    #[test]
    fn grants_shrink_as_connections_fill_the_budget_and_never_overcommit() {
        const CONNECTIONS: usize = 256;
        let total = 512 * MIB;
        let budget = alone(total, CONNECTIONS);
        let grants: Vec<Grant> = (0..CONNECTIONS)
            .map(|_| budget.grant().expect("every connection keeps its minimum"))
            .collect();
        let charges: Vec<u64> = grants.iter().map(Grant::charge).collect();
        assert!(
            charges.windows(2).all(|pair| pair[0] >= pair[1]),
            "{charges:?}"
        );
        assert!(charges[0] > 15 * MIB, "first charge {}", charges[0]);
        assert!(charges[CONNECTIONS - 1] < charges[0] / 10, "{charges:?}");
        let sum = charges.iter().sum::<u64>();
        assert!(sum <= total, "charged {sum} of {total}");
        assert_eq!(budget.charged(), sum);
    }

    #[test]
    fn forty_live_connections_of_the_default_budget_keep_large_windows() {
        let (public, _worker) = ListenerBudget::controller(
            &Http2Config::default(),
            NonZeroUsize::new(4096).expect("nonzero"),
            NonZeroUsize::new(600).expect("nonzero"),
            &Probe::new().meter(),
        )
        .expect("the defaults fit");
        let grants: Vec<Grant> = (0..40).map(|_| public.grant().expect("grant")).collect();
        let smallest = grants.iter().map(|grant| u64::from(grant.window())).min();
        assert!(
            smallest.is_some_and(|window| window >= 2 * MIB),
            "smallest of forty windows: {smallest:?}"
        );
    }

    #[test]
    fn closing_connections_returns_their_budget() {
        let budget = alone(512 * MIB, 256);
        let held: Vec<Grant> = (0..256).map(|_| budget.grant().expect("grant")).collect();
        let last = held.last().map(|grant| u64::from(grant.window()));
        assert!(
            last.is_some_and(|window| window < MIB),
            "last window {last:?}"
        );
        drop(held);
        assert_eq!(budget.charged(), 0);
        let grant = budget.grant().expect("budget is free again");
        assert!(grant.charge() > 15 * MIB, "charge {}", grant.charge());
    }

    #[test]
    fn a_connection_beyond_the_listeners_limit_is_exhausted_and_a_closed_one_makes_room() {
        let budget = alone(2 * MIN_CONNECTION_CHARGE, 2);
        let first = budget.grant().expect("first minimum");
        let second = budget.grant().expect("second minimum");
        assert_eq!(first.charge(), MIN_CONNECTION_CHARGE);
        assert_eq!(second.charge(), MIN_CONNECTION_CHARGE);
        assert_eq!(budget.grant().err(), Some(Exhausted));
        drop(first);
        let third = budget.grant().expect("the freed minimum");
        assert_eq!(third.charge(), MIN_CONNECTION_CHARGE);
    }

    #[test]
    fn every_connection_the_listener_can_hold_keeps_its_minimum_charge() {
        const CONNECTIONS: usize = 400;
        let budget = alone(CONNECTIONS as u64 * MIN_CONNECTION_CHARGE, CONNECTIONS);
        let grants: Vec<Grant> = (0..CONNECTIONS)
            .map(|_| budget.grant().expect("every connection keeps its minimum"))
            .collect();
        assert!(
            grants
                .iter()
                .all(|grant| grant.charge() == MIN_CONNECTION_CHARGE),
            "a connection took the minimum charge of one not yet open"
        );
    }

    #[test]
    fn a_budget_that_cannot_fund_every_connection_is_rejected_at_construction() {
        let tuning = tuning(MIN_CONNECTION_CHARGE * 4 - 1);
        let rejected = ListenerBudget::alone(
            &tuning,
            Listener::Worker,
            NonZeroUsize::new(4).expect("nonzero"),
            &Probe::new().meter(),
        );
        assert!(matches!(rejected, Err(Http2BudgetError::TooSmall { .. })));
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
                Some(grant.charge())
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
        budget.refused(Cause::Memory);
        budget.refused(Cause::Limit(budget.max_connections()));
        budget.refused(Cause::Limit(budget.max_connections()));
        probe.collect();
        let memory = [("listener", "worker"), ("reason", "memory")];
        let limit = [("listener", "worker"), ("reason", "limit")];
        assert_eq!(probe.counter("gang.http2.connections.refused", &memory), 1);
        assert_eq!(probe.counter("gang.http2.connections.refused", &limit), 2);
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
    fn window_buckets_run_from_the_minimum_window_to_the_cap() {
        let buckets = window_buckets(16 * MIB);
        assert_eq!(buckets.first(), Some(&65_535.0));
        assert_eq!(buckets.last(), Some(&16_777_216.0));
        assert!(buckets.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(window_buckets(MIN_RECEIVE_WINDOW), vec![65_535.0]);
    }
}
