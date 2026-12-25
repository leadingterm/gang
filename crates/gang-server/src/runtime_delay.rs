//! How late a runtime runs a timer, which bounds how long one task held its threads.
//!
//! A task that works for 200 ms without awaiting keeps every other task of its runtime waiting
//! for 200 ms, and nothing else records it. A probe asks the runtime to wake it every
//! [`PROBE_INTERVAL`] and records how late the wake-up came. Lateness counts from the due time,
//! and a stall may begin up to one interval before it, so a reading is at most one interval
//! short of the stall (never over it), and a stall shorter than one interval can go unseen.
//! The maximum of a collection is therefore the longest stall of that interval, to within
//! [`PROBE_INTERVAL`].

use std::convert::Infallible;
use std::time::Duration;

use gang_clock::Clock;
use opentelemetry::KeyValue;

/// How often the probe's timer is due, and so how far a reading can fall short of its stall. A
/// stall shorter than this is seen only when it covers a due time, which a stall of a tenth of
/// this does one time in ten.
const PROBE_INTERVAL: Duration = Duration::from_millis(10);

/// Histogram bounds, in seconds: from the timer's own resolution up to a stall long enough to
/// lose a lease.
const DELAY_BOUNDS_SECONDS: [f64; 11] = [
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
];

/// The runtime a probe watches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeRole {
    /// The runtime of the scheduler, control loop, leadership and worker listener.
    Control,
    /// The runtime of the data plane.
    Data,
}

impl RuntimeRole {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Control => "control",
            Self::Data => "data",
        }
    }
}

/// Records, until it is dropped, how late `clock` wakes a timer on the runtime this runs on,
/// as `gang.runtime.delay` for the `role` runtime.
///
/// It runs on one thread at a time: on a runtime of several threads it reports a stall only
/// while no other thread takes the probe's timer, that is while all of them are busy or the
/// probe's own thread is.
pub async fn watch_runtime_delay<C: Clock>(clock: C, role: RuntimeRole) -> Infallible {
    let delay = opentelemetry::global::meter("gang.runtime")
        .f64_histogram("gang.runtime.delay")
        .with_unit("s")
        .with_description(
            "How late the runtime woke a timer due every 10 ms; at most 10 ms short of the longest stall",
        )
        .with_boundaries(DELAY_BOUNDS_SECONDS.to_vec())
        .build();
    let labels = [KeyValue::new("kind", role.as_str())];
    probe(&clock, PROBE_INTERVAL, |late| {
        delay.record(late.as_secs_f64(), &labels);
    })
    .await
}

/// Calls `record` with how late each wake-up of a timer due every `interval` came.
///
/// After a late wake-up the next one is due an `interval` from then, so one stall is one
/// sample, not a backlog of them.
async fn probe<C: Clock>(
    clock: &C,
    interval: Duration,
    mut record: impl FnMut(Duration),
) -> Infallible {
    let mut due = clock.monotonic() + interval;
    loop {
        clock.sleep_until(due).await;
        let now = clock.monotonic();
        record(now.saturating_duration_since(due));
        due = now + interval;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use gang_clock::{TestClock, Timestamp};
    use parking_lot::Mutex;

    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn a_reading_is_less_than_one_interval_short_of_the_stall() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let task = tokio::spawn({
            let (clock, seen) = (Arc::clone(&clock), Arc::clone(&seen));
            async move {
                probe(&*clock, Duration::from_millis(10), |late| {
                    seen.lock().push(late);
                })
                .await
            }
        });
        tokio::task::yield_now().await;
        // The wake-up due at 10 ms is on time. Then a task holds the thread for 30 ms, starting 4 ms
        // later: the next wake-up was due 6 ms after the stall began.
        clock.advance(Duration::from_millis(10));
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        clock.advance(Duration::from_millis(4 + 30));
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        task.abort();

        let stall = Duration::from_millis(30);
        let reading = seen.lock()[1];
        assert_eq!(reading, Duration::from_millis(24));
        let short_by = stall.saturating_sub(reading);
        assert!(
            reading <= stall && short_by <= Duration::from_millis(10),
            "{reading:?} reads a {stall:?} stall to within one interval"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_stall_is_one_sample_as_long_as_it_was_late() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let task = tokio::spawn({
            let (clock, seen) = (Arc::clone(&clock), Arc::clone(&seen));
            async move {
                probe(&*clock, Duration::from_millis(100), |late| {
                    seen.lock().push(late);
                })
                .await
            }
        });
        let step = async |by: Duration| {
            tokio::task::yield_now().await;
            clock.advance(by);
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }
        };

        step(Duration::from_millis(100)).await;
        step(Duration::from_millis(100)).await;
        // The runtime was busy for 350 ms past the due time of 100 ms.
        step(Duration::from_millis(450)).await;
        step(Duration::from_millis(100)).await;
        task.abort();

        assert_eq!(
            *seen.lock(),
            [
                Duration::ZERO,
                Duration::ZERO,
                Duration::from_millis(350),
                Duration::ZERO
            ],
            "the stall is one sample, and the next wake-up is due a full interval later"
        );
    }
}
