//! Observable gauges of the queued actions.
//!
//! The actor publishes how many actions are queued per tier and reason, and when the oldest of
//! each was queued. A collection computes the age from the clock at that moment. An age is
//! exact or absent: a cell whose oldest action left the queue reports no age until the queue
//! has been walked again, instead of an age that stopped being true. Clearing the published
//! state, when dispatch freezes for a handoff or the actor stops, removes the series instead of
//! leaving the last value to be exported again.

use std::sync::Arc;

use gang_clock::Clock;
use gang_scheduler::{OldestQueued, PENDING_CELLS, PriorityTier};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Meter, ObservableGauge};
use parking_lot::Mutex;

/// One tier and reason: how many actions are queued and when the oldest of them was queued.
#[derive(Clone, Copy)]
struct Cell {
    tier: &'static str,
    reason: &'static str,
    count: u64,
    oldest: OldestQueued,
}

const EMPTY: Cell = Cell {
    tier: "",
    reason: "",
    count: 0,
    oldest: OldestQueued::Empty,
};

type Cells = [Cell; PENDING_CELLS];

/// The published queue state shared with the metric callbacks.
#[derive(Clone, Default)]
struct Published(Arc<Mutex<Option<Cells>>>);

/// The `gang.scheduler.pending.*` observable gauges and the state they report.
pub(crate) struct PendingGauges {
    published: Published,
    _actions: ObservableGauge<u64>,
    _oldest_age: ObservableGauge<f64>,
}

impl PendingGauges {
    /// Registers both gauges on `meter`. Ages are measured with `clock`.
    pub(crate) fn register(meter: &Meter, clock: Arc<dyn Clock>) -> Self {
        let published = Published::default();
        let counts = published.clone();
        let actions = meter
            .u64_observable_gauge("gang.scheduler.pending.actions")
            .with_description("Queued actions by last placement reason and priority tier")
            .with_callback(move |observer| {
                for cell in counts.0.lock().iter().flatten() {
                    observer.observe(cell.count, &labels(cell));
                }
            })
            .build();
        let ages = published.clone();
        let oldest_age = meter
            .f64_observable_gauge("gang.scheduler.pending.oldest_age")
            .with_unit("s")
            .with_description(
                "Longest wait of a queued action by last placement reason and priority tier. \
                 Absent while the oldest is not known exactly",
            )
            .with_callback(move |observer| {
                let now = clock.monotonic();
                for cell in ages.0.lock().iter().flatten() {
                    let age = match cell.oldest {
                        OldestQueued::Empty => 0.0,
                        OldestQueued::Since(since) => {
                            now.saturating_duration_since(since).as_secs_f64()
                        }
                        OldestQueued::Unknown => continue,
                    };
                    observer.observe(age, &labels(cell));
                }
            })
            .build();
        Self {
            published,
            _actions: actions,
            _oldest_age: oldest_age,
        }
    }

    /// Reports every tier and reason, in place.
    pub(crate) fn publish(
        &self,
        cells: impl Iterator<Item = (PriorityTier, &'static str, u64, OldestQueued)>,
    ) {
        let mut published = self.published.0.lock();
        let slots = published.get_or_insert([EMPTY; PENDING_CELLS]);
        for (slot, (tier, reason, count, oldest)) in slots.iter_mut().zip(cells) {
            *slot = Cell {
                tier: tier.as_str(),
                reason,
                count,
                oldest,
            };
        }
    }

    /// Stops reporting: the series disappear rather than keep their last value.
    pub(crate) fn clear(&self) {
        *self.published.0.lock() = None;
    }
}

impl Drop for PendingGauges {
    fn drop(&mut self) {
        self.clear();
    }
}

fn labels(cell: &Cell) -> [KeyValue; 2] {
    [
        KeyValue::new("tier", cell.tier),
        KeyValue::new("reason", cell.reason),
    ]
}
