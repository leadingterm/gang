use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

/// A shared, manually advanced clock starting at zero.
#[derive(Clone, Debug, Default)]
pub struct ManualClock {
    now: Arc<Mutex<Duration>>,
}

impl ManualClock {
    /// Creates a clock at zero.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the current logical time.
    #[must_use]
    pub fn now(&self) -> Duration {
        *self.now.lock()
    }

    /// Advances logical time, saturating at [`Duration::MAX`] on overflow.
    #[must_use]
    pub fn advance(&self, elapsed: Duration) -> Duration {
        let mut now = self.now.lock();
        *now = now.saturating_add(elapsed);
        *now
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::ManualClock;

    #[test]
    fn clones_share_time_and_saturate() {
        let clock = ManualClock::new();
        let other = clock.clone();
        assert_eq!(clock.now(), Duration::ZERO);
        assert_eq!(
            other.advance(Duration::from_secs(2)),
            Duration::from_secs(2)
        );
        assert_eq!(clock.now(), Duration::from_secs(2));
        assert_eq!(clock.advance(Duration::MAX), Duration::MAX);
        assert_eq!(other.advance(Duration::from_secs(1)), Duration::MAX);
    }
}
