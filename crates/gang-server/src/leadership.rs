//! Leadership: the leader lease taken, held and released on the injected clock, and the
//! validity of the fence that controls what the leader may still change.

use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use gang_clock::{Clock, Tick, Timestamp};
use gang_config::LeadershipConfig;
use gang_spi::{
    Acquisition, ControllerHostIdentity, ControllerId, Fence, Keeper, LeaderLeasePort, Lease,
    LeaseCandidate, PortError, Renewal, Takeover,
};

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Gauge};

/// The `stale_before` under which no lease counts as stale, so only a released lease is free.
const ONLY_RELEASED: Timestamp = Timestamp::from_unix_millis(0);
const RENEWAL_RETRIES: u32 = 3;

/// Whether this controller leads, and since when: set once when its term starts after its cache
/// baseline, and never cleared, since a leader that loses the lease hands off and exits.
#[derive(Debug, Clone, Default)]
pub(crate) struct Leading(Arc<LeadingState>);

#[derive(Debug, Default)]
struct LeadingState {
    start: OnceLock<Timestamp>,
    changed: tokio::sync::Notify,
}

impl Leading {
    /// Whether this controller leads.
    pub(crate) fn get(&self) -> bool {
        self.0.start.get().is_some()
    }

    /// The wall time this controller began leading, once it leads.
    #[cfg(test)]
    pub(crate) fn start(&self) -> Option<Timestamp> {
        self.0.start.get().copied()
    }

    /// Records that this controller leads since `at`. Only the first call sets the start.
    pub(crate) fn set(&self, at: Timestamp) {
        let _ = self.0.start.set(at);
        self.0.changed.notify_waiters();
    }

    /// Waits until this controller leads.
    pub(crate) async fn wait(&self) {
        let notified = self.0.changed.notified();
        tokio::pin!(notified);
        // Register before checking the flag so a concurrent set cannot be missed.
        notified.as_mut().enable();
        if !self.get() {
            notified.await;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaseEnd {
    Lost,
    YieldRequested,
}

/// One controller's hold on the leader lease.
pub(crate) struct Leadership<'a, L, C> {
    lease: &'a L,
    clock: &'a Arc<C>,
    controller: &'a ControllerId,
    config: LeadershipConfig,
    keeper: Keeper,
    fence: Fence,
    jitter: RandomState,
    renewal_misses: Counter<u64>,
    renewal_miss_streak: Gauge<u64>,
    /// Whether this term's yield request has been reported; the request is seen on every renewal.
    yield_reported: AtomicBool,
}

impl<'a, L: LeaderLeasePort, C: Clock + 'static> Leadership<'a, L, C> {
    /// The leadership of `controller` over the lease in `lease`, timed by `config`.
    pub(crate) fn new(
        lease: &'a L,
        clock: &'a Arc<C>,
        controller: &'a ControllerId,
        config: LeadershipConfig,
    ) -> Self {
        let meter = opentelemetry::global::meter("gang.leadership");
        let (fence, keeper) =
            Fence::lease(Arc::clone(clock) as Arc<dyn Clock>, config.call_timeout);
        Self {
            lease,
            clock,
            controller,
            config,
            keeper,
            fence,
            jitter: RandomState::new(),
            renewal_misses: meter.u64_counter("gang.leadership.renewal_misses").build(),
            renewal_miss_streak: meter
                .u64_gauge("gang.leadership.renewal_miss_streak")
                .build(),
            yield_reported: AtomicBool::new(false),
        }
    }

    /// The fence this leadership keeps: it holds while the lease is valid.
    pub(crate) fn fence(&self) -> &Fence {
        &self.fence
    }

    /// The existing retry interval for lease-related database operations.
    pub(crate) fn renew_interval(&self) -> std::time::Duration {
        self.config.renew_interval.get()
    }

    pub(crate) fn call_timeout(&self) -> Duration {
        self.config.call_timeout.get()
    }

    pub(crate) fn incarnation_timeout(&self) -> Duration {
        self.config.incarnation_timeout.get()
    }

    pub(crate) fn protection_ttl(&self) -> Duration {
        self.config.ttl.get()
    }

    /// Registers this host's durable priority, retrying transient failures until cancelled.
    pub(crate) async fn register_candidate(
        &self,
        host: &ControllerHostIdentity,
    ) -> Result<LeaseCandidate, PortError> {
        loop {
            let started = self.clock.monotonic();
            match self
                .clock
                .timeout(
                    self.config.renew_interval.get(),
                    self.lease.register_candidate(self.controller, host),
                )
                .await
            {
                Ok(Ok(candidate)) => return Ok(candidate),
                Ok(Err(error @ PortError::Unavailable(_))) => {
                    tracing::warn!(%error, "cannot register leader candidate");
                }
                Ok(Err(error)) => return Err(error),
                Err(error) => tracing::warn!(%error, "timed out registering leader candidate"),
            }
            self.clock
                .sleep_until(started + self.config.renew_interval.get())
                .await;
        }
    }

    /// Resolves with the lease once this controller takes it. It tries at once, then every
    /// `renew_interval`; a lease counts as free once it was released, or once it expired more than
    /// `clock_skew` ago by this controller's clock. A failed attempt is logged and retried.
    ///
    /// An expired lease is taken only after this controller has reached the database for a whole
    /// `ttl`: a leader that could not renew while the database was down renews within
    /// `renew_interval` of it answering again, so it keeps its lease instead of losing it to
    /// whichever controller reaches the database first. Until then only a released lease is free.
    pub(crate) async fn acquire(&self, candidate: &LeaseCandidate) -> Result<Lease, PortError> {
        let mut reachable_since = None;
        loop {
            let started = self.clock.monotonic();
            let wall = self.clock.wall();
            let stale_before = if reachable_since.is_some_and(|since| {
                started.saturating_duration_since(since) >= self.config.ttl.get()
            }) {
                wall - self.config.clock_skew
            } else {
                ONLY_RELEASED
            };
            let attempt = self
                .clock
                .timeout(
                    self.call_timeout(),
                    self.lease.acquire(
                        candidate,
                        wall,
                        stale_before,
                        wall + self.config.ttl.get(),
                        Takeover::Request,
                    ),
                )
                .await;
            match attempt {
                Ok(Ok(Acquisition::Acquired(lease))) => {
                    self.keeper.bind_epoch(lease.epoch);
                    self.confirm(started);
                    self.yield_reported.store(false, Ordering::Release);
                    tracing::info!(epoch = lease.epoch.get(), "leader lease acquired");
                    return Ok(lease);
                }
                Ok(Ok(
                    Acquisition::Contending(_) | Acquisition::Held(_) | Acquisition::Reserved,
                )) => {
                    reachable_since.get_or_insert_with(|| self.clock.monotonic());
                }
                Ok(Err(error)) => {
                    reachable_since = None;
                    tracing::warn!(%error, "cannot acquire the leader lease");
                }
                Err(error) => {
                    reachable_since = None;
                    tracing::warn!(%error, "timed out acquiring the leader lease");
                }
            }
            self.clock
                .sleep_until(started + self.config.renew_interval.get())
                .await;
        }
    }

    /// Renews `lease` every `renew_interval` and returns once it is lost. Failed renewals
    /// are retried; fleet mutations are fenced once validity lapses until renewal succeeds.
    /// Promoted admission remains enabled until confirmed handoff.
    pub(crate) async fn hold(&self, lease: &mut Lease) -> LeaseEnd {
        let interval = self.renew_interval();
        let mut due = self.clock.monotonic() + interval;
        let mut streak = 0_u64;
        self.renewal_miss_streak.record(streak, &[]);
        let mut warned = false;
        loop {
            self.clock.sleep_until(due).await;
            let started = self.clock.monotonic();
            due = started + interval;
            let miss = match self.renew(lease, started).await {
                Ok((at, Renewal::Renewed(renewed))) => {
                    *lease = renewed;
                    self.confirm(at);
                    if streak != 0 {
                        self.renewal_miss_streak.record(0, &[]);
                        tracing::info!("leader lease renewal recovered");
                    }
                    streak = 0;
                    warned = false;
                    continue;
                }
                Ok((at, Renewal::YieldRequested(renewed))) => {
                    *lease = renewed;
                    self.confirm(at);
                    self.report_yield(lease);
                    if streak != 0 {
                        self.renewal_miss_streak.record(0, &[]);
                        tracing::info!("leader lease renewal recovered");
                    }
                    return LeaseEnd::YieldRequested;
                }
                Ok((_, Renewal::Lost)) => {
                    self.keeper.revoke();
                    return LeaseEnd::Lost;
                }
                Ok((_, Renewal::Contended)) => "transaction_conflict",
                Err(error) => {
                    tracing::debug!(%error, "leader lease renewal failed");
                    "backend_failure"
                }
            };
            streak = streak.saturating_add(1);
            self.renewal_misses.add(1, &[KeyValue::new("reason", miss)]);
            self.renewal_miss_streak.record(streak, &[]);
            let remaining = self.keeper.valid_until().map_or(Duration::ZERO, |until| {
                until.saturating_duration_since(self.clock.monotonic())
            });
            if !warned && remaining <= interval.saturating_add(self.renewal_budget()) {
                tracing::warn!(
                    renewal_miss_streak = streak,
                    ?remaining,
                    reason = miss,
                    "leader lease validity nearly exhausted"
                );
                warned = true;
            }
        }
    }

    /// Revokes authority and drains registered work before freeing `lease`, so another controller
    /// cannot take it while local mutations are still running. A release failure is logged: the
    /// lease then expires by itself.
    pub(crate) async fn release(&self, lease: &Lease) {
        self.keeper.revoke();
        match self
            .clock
            .timeout(self.call_timeout(), async {
                self.keeper.quiesced().await;
                self.lease.release(lease).await
            })
            .await
        {
            Ok(Ok(())) => tracing::info!(epoch = lease.epoch.get(), "leader lease released"),
            Ok(Err(error)) => tracing::warn!(%error, "cannot release the leader lease"),
            Err(error) => tracing::warn!(%error, "timed out releasing the leader lease"),
        }
    }

    /// Reports a successor's yield request once per term: every later renewal sees it again.
    fn report_yield(&self, lease: &Lease) {
        if !self.yield_reported.swap(true, Ordering::AcqRel) {
            tracing::info!(epoch = lease.epoch.get(), "leader lease yield requested");
        }
    }

    fn renewal_budget(&self) -> Duration {
        self.renew_interval().min(self.call_timeout())
    }

    async fn renew(&self, lease: &Lease, started: Tick) -> Result<(Tick, Renewal), PortError> {
        let budget = self.renewal_budget();
        let slot_end = started + budget;
        let result = self.renew_attempt(lease, slot_end).await?;
        if result.1 != Renewal::Contended {
            return Ok(result);
        }
        let Some(valid_until) = self.keeper.valid_until() else {
            return Ok(result);
        };
        let retry_end = slot_end.min(valid_until);
        for retry in 0..RENEWAL_RETRIES {
            let window = budget / (32 >> retry);
            let fraction = u32::from(self.jitter.hash_one((started, retry)).to_le_bytes()[0] % 32);
            let delay = window + (window / 32) * fraction;
            let wake = self.clock.monotonic() + delay;
            if wake >= retry_end {
                break;
            }
            self.clock.sleep_until(wake).await;
            let retried = self.renew_attempt(lease, retry_end).await?;
            if retried.1 != Renewal::Contended {
                return Ok(retried);
            }
        }
        Ok(result)
    }

    async fn renew_attempt(
        &self,
        lease: &Lease,
        deadline: Tick,
    ) -> Result<(Tick, Renewal), PortError> {
        let started = self.clock.monotonic();
        let now = self.clock.wall();
        let expires_at = now + self.config.ttl.get();
        tokio::select! {
            biased;
            () = self.clock.sleep_until(deadline) => Err(PortError::unavailable(gang_clock::Elapsed)),
            result = self.lease.renew(lease, now, expires_at) => result.map(|renewal| (started, renewal)),
        }
    }

    /// Extends the validity for a lease confirmed by a call that started at `started`.
    fn confirm(&self, started: Tick) {
        let valid_for = self.config.ttl.get().saturating_sub(self.config.clock_skew);
        self.keeper.extend_to(started + valid_for);
    }
}
