//! Observable gauges of the queued actions, computed when metrics are collected.
//!
//! The actor publishes how many actions are queued per tier and reason, and when the oldest of
//! each was queued. A collection computes the age from the clock at that moment, so a gauge never
//! reports a stale age. Clearing the snapshot, when dispatch freezes for a handoff or the actor
//! stops, removes the series instead of leaving the last value to be exported again.

use std::sync::Arc;

use gang_clock::Clock;
use gang_scheduler::PendingSnapshot;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Meter, ObservableGauge};
use parking_lot::Mutex;

/// The published queue state shared with the metric callbacks.
#[derive(Clone, Default)]
struct Published(Arc<Mutex<Option<PendingSnapshot>>>);

/// The `gang.scheduler.pending.*` observable gauges and the snapshot they report.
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
                let Some(snapshot) = *counts.0.lock() else {
                    return;
                };
                for (tier, reason, count, _) in snapshot.iter() {
                    observer.observe(count, &labels(tier.as_str(), reason));
                }
            })
            .build();
        let ages = published.clone();
        let oldest_age = meter
            .f64_observable_gauge("gang.scheduler.pending.oldest_age")
            .with_unit("s")
            .with_description(
                "Longest wait of a queued action by last placement reason and priority tier",
            )
            .with_callback(move |observer| {
                let Some(snapshot) = *ages.0.lock() else {
                    return;
                };
                let now = clock.monotonic();
                for (tier, reason, _, oldest) in snapshot.iter() {
                    let age = oldest.map_or(0.0, |since| {
                        now.saturating_duration_since(since).as_secs_f64()
                    });
                    observer.observe(age, &labels(tier.as_str(), reason));
                }
            })
            .build();
        Self {
            published,
            _actions: actions,
            _oldest_age: oldest_age,
        }
    }

    /// Reports `snapshot` until it is replaced or cleared.
    pub(crate) fn publish(&self, snapshot: &PendingSnapshot) {
        *self.published.0.lock() = Some(*snapshot);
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

fn labels(tier: &'static str, reason: &'static str) -> [KeyValue; 2] {
    [KeyValue::new("tier", tier), KeyValue::new("reason", reason)]
}
