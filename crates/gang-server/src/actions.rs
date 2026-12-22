//! The scheduler's actions, sampled on an interval so that a state request never waits on the
//! scheduler.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use gang_clock::{Clock, Interval, Timestamp};
use gang_spi::{ActionsView, ListingLimits, PortError, SchedulerPort};
use gang_state::{ActionsSample, Counting};
use gang_types::NonZeroDuration;
use parking_lot::Mutex;

use crate::builds::BuildsCell;
use crate::leadership::Leading;

/// The latest actions sample the refresher took. Clones share one sample.
#[derive(Clone, Default)]
pub(crate) struct ActionsCache(Arc<Mutex<Option<ActionsSample>>>);

impl ActionsCache {
    /// Calls `f` with the latest sample, or `None` before the first successful refresh. The
    /// sample stays locked while `f` runs, so `f` should not block.
    #[must_use]
    pub(crate) fn read<R>(&self, f: impl FnOnce(Option<&ActionsSample>) -> R) -> R {
        f(self.0.lock().as_ref())
    }

    /// Makes `scratch` the latest sample, taken at `at` with the builds' counts standing as far
    /// as `counting` says, and leaves the previous sample in `scratch` as the buffer for the
    /// next refresh. Allocates nothing.
    pub(crate) fn install(&self, scratch: &mut ActionsSample, at: Timestamp, counting: Counting) {
        scratch.at = at;
        scratch.counting = counting;
        let mut slot = self.0.lock();
        let current = slot.get_or_insert_with(|| ActionsSample {
            at,
            view: ActionsView::default(),
            counting,
        });
        std::mem::swap(current, scratch);
    }

    /// Withdraws the counts of the latest sample after a read that failed: the sample keeps its
    /// listing, which carries its own time, but no build is said to wait on what it counted.
    pub(crate) fn withdraw_counts(&self) {
        if let Some(sample) = self.0.lock().as_mut() {
            sample.counting = Counting::Withdrawn;
        }
    }
}

/// When a sample can say that a build waits on nothing.
///
/// Two things keep a stream out of a sample: it is attached to the controller this one
/// replaced, or it dropped and its client has yet to come back. The first ends `period` after
/// this controller began leading: the one it replaced drains for at most that long once it
/// learns that it lost the lease, which can be later than this controller's start when it is cut
/// off from the lease store, so the bound is not proved. The second ends `client_return` after
/// the build's last activity, the time the scheduler keeps an action without a client.
#[derive(Clone)]
pub(crate) struct Settling {
    pub(crate) leading: Leading,
    pub(crate) period: Duration,
    pub(crate) client_return: Duration,
}

impl Settling {
    /// The rule of a controller that leads once `leading` says so, whose replaced controller
    /// drains for at most `period` and whose clients have `client_return` to come back.
    pub(crate) fn new(
        leading: &Leading,
        period: NonZeroDuration,
        client_return: NonZeroDuration,
    ) -> Self {
        Self {
            leading: leading.clone(),
            period: period.get(),
            client_return: client_return.get(),
        }
    }

    /// The counting of a sample taken at `at`.
    fn counting_at(&self, at: Timestamp) -> Counting {
        let settled = self
            .leading
            .start()
            .is_some_and(|start| at.saturating_duration_since(start) >= self.period);
        let idle_before = settled.then(|| {
            Timestamp::from_unix_millis(
                at.as_unix_millis()
                    .saturating_sub(gang_clock::millis_of(self.client_return)),
            )
        });
        Counting::Standing { idle_before }
    }
}

/// Refreshes an [`ActionsCache`] from the scheduler once per interval, whether or not anyone is
/// viewing the state.
pub(crate) struct ActionsRefresher<'a, S, C> {
    scheduler: &'a S,
    clock: &'a C,
    cache: ActionsCache,
    limits: ListingLimits,
    interval: NonZeroDuration,
    settling: Settling,
    /// Told which builds wait after each successful refresh.
    builds: BuildsCell,
    /// The buffers of the next refresh; after a swap they hold the previous sample.
    scratch: ActionsSample,
}

impl<'a, S: SchedulerPort, C: Clock> ActionsRefresher<'a, S, C> {
    /// A refresher that asks `scheduler` for the actions within `limits` every `interval`, and
    /// stores each answer in `cache`, counting the builds' streams as `settling` allows.
    #[must_use]
    pub(crate) fn new(
        scheduler: &'a S,
        clock: &'a C,
        cache: ActionsCache,
        limits: ListingLimits,
        interval: NonZeroDuration,
        settling: Settling,
        builds: BuildsCell,
    ) -> Self {
        Self {
            scheduler,
            clock,
            cache,
            limits,
            interval,
            settling,
            builds,
            scratch: ActionsSample {
                at: clock.wall(),
                view: ActionsView::default(),
                counting: Counting::Withdrawn,
            },
        }
    }

    /// Refreshes the cache at every tick, starting at once. A failed refresh keeps the previous
    /// sample without its counts. Runs until dropped.
    pub(crate) async fn run(mut self) -> Infallible {
        let mut ticks = Interval::new(self.clock, self.clock.monotonic(), self.interval);
        loop {
            ticks.tick().await;
            self.refresh().await;
        }
    }

    async fn refresh(&mut self) {
        match self
            .scheduler
            .actions(self.limits, &mut self.scratch.view)
            .await
        {
            Ok(()) => {
                let at = self.clock.wall();
                self.builds.keep_active(at, &self.scratch.view.waiting);
                self.cache
                    .install(&mut self.scratch, at, self.settling.counting_at(at));
            }
            Err(error) => {
                self.cache.withdraw_counts();
                if matches!(error, PortError::Unavailable(_)) {
                    tracing::debug!(%error, "actions refresh skipped: scheduler not serving");
                } else {
                    tracing::warn!(%error, "actions refresh failed");
                }
            }
        }
    }
}
