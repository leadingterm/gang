use std::time::Duration;

use crate::{Clock, Timestamp};

/// How long an effort that nobody waits for may go on, and how it spaces its tries.
///
/// The end is a wall-clock instant, the time at which the effort stops being of use (the end of
/// the time a token can still be served), not a duration cut from it once: the time left is
/// read from the clock whenever it is asked. A machine that slept, or whose clock was set,
/// finds nothing left, and the short limits apply, instead of a window that the monotonic clock
/// went on counting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Patience {
    deadline: Timestamp,
    retry_initial: Duration,
    retry_max: Duration,
}

impl Patience {
    /// Patience until `deadline`, with retries spaced `retry_initial` apart at first, doubling up
    /// to `retry_max`.
    #[must_use]
    pub const fn until(deadline: Timestamp, retry_initial: Duration, retry_max: Duration) -> Self {
        Self {
            deadline,
            retry_initial,
            retry_max,
        }
    }

    /// The instant the effort is given up.
    #[must_use]
    pub const fn deadline(&self) -> Timestamp {
        self.deadline
    }

    /// The time left on `clock`: zero once the deadline has passed.
    #[must_use]
    pub fn left(&self, clock: &impl Clock) -> Duration {
        self.deadline.saturating_duration_since(clock.wall())
    }

    /// The wait before the retry that follows `failures` failures in a row (none: the first).
    #[must_use]
    pub fn retry_delay(&self, failures: u32) -> Duration {
        let doubled = self
            .retry_initial
            .saturating_mul(2_u32.saturating_pow(failures));
        doubled.min(self.retry_max)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::Patience;
    use crate::{Clock, TestClock, Timestamp};

    fn patience() -> Patience {
        Patience::until(
            Timestamp::from_unix_millis(10_000),
            Duration::from_millis(100),
            Duration::from_secs(5),
        )
    }

    #[test]
    fn the_time_left_is_read_from_the_clock_each_time() {
        let clock = TestClock::new(Timestamp::from_unix_millis(4_000));
        assert_eq!(patience().left(&clock), Duration::from_secs(6));

        clock.advance(Duration::from_secs(5));
        assert_eq!(patience().left(&clock), Duration::from_secs(1));

        clock.advance(Duration::from_mins(1));
        assert_eq!(patience().left(&clock), Duration::ZERO);
        assert_eq!(clock.wall(), Timestamp::from_unix_millis(69_000));
    }

    #[test]
    fn retries_double_from_the_first_wait_up_to_the_largest() {
        let delays: Vec<Duration> = (0..8)
            .map(|failures| patience().retry_delay(failures))
            .collect();

        assert_eq!(
            delays,
            [
                Duration::from_millis(100),
                Duration::from_millis(200),
                Duration::from_millis(400),
                Duration::from_millis(800),
                Duration::from_millis(1_600),
                Duration::from_millis(3_200),
                Duration::from_secs(5),
                Duration::from_secs(5),
            ]
        );
        assert_eq!(patience().retry_delay(u32::MAX), Duration::from_secs(5));
    }
}
