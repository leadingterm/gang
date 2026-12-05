use std::future::Future;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::Ordering;
use std::time::Duration;

use gang_clock::Clock;
use parking_lot::Mutex;
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::vfs_capacity::LeaseSlice;

/// Helper type that prevented a lazy admission from retiring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StuckHelper {
    /// The worker could not reap the mount supervisor.
    Supervisor,
    /// The wrapper or its launch group did not exit.
    Wrapper,
}

impl std::fmt::Display for StuckHelper {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Supervisor => "supervisor",
            Self::Wrapper => "action wrapper",
        })
    }
}

pub(crate) struct Retirements {
    clock: Arc<dyn Clock>,
    runtime: Handle,
    timeout: Duration,
    slots: Mutex<watch::Sender<u32>>,
    stuck: OnceLock<StuckHelper>,
    cordon: CancellationToken,
}

impl Retirements {
    pub(crate) fn new(clock: Arc<dyn Clock>, timeout: Duration, capacity: u32) -> Self {
        let (slots, _) = watch::channel(capacity);
        Self {
            clock,
            runtime: Handle::current(),
            timeout,
            slots: Mutex::new(slots),
            stuck: OnceLock::new(),
            cordon: CancellationToken::new(),
        }
    }

    pub(crate) fn detach(
        self: &Arc<Self>,
        slice: Arc<LeaseSlice>,
        helper: StuckHelper,
        wait: impl Future<Output = ()> + Send + 'static,
    ) -> JoinHandle<()> {
        let guard = RetiringSlot::new(Arc::clone(self), slice);
        let deadline = self.clock.monotonic() + self.timeout;
        self.runtime.spawn(async move {
            let state = &guard.state;
            tokio::pin!(wait);
            if Clock::timeout_at(&state.clock.as_ref(), deadline, &mut wait)
                .await
                .is_err()
            {
                opentelemetry::global::meter("gang.worker.vfs")
                    .u64_counter("gang.worker.vfs.helper_reap_timeouts")
                    .build()
                    .add(
                        1,
                        &[opentelemetry::KeyValue::new("helper", helper.to_string())],
                    );
                if state.stuck.set(helper).is_ok() {
                    state.cordon.cancel();
                }
                wait.await;
            }
            drop(guard);
        })
    }

    pub(crate) fn slot_capacity(&self) -> watch::Receiver<u32> {
        self.slots.lock().subscribe()
    }

    pub(crate) fn stuck(&self) -> Option<StuckHelper> {
        self.stuck.get().copied()
    }

    pub(crate) async fn cordon_requested(&self) {
        self.cordon.cancelled().await;
    }

    pub(crate) async fn settle(&self, capacity: u32) -> Result<(), StuckHelper> {
        let mut slots = self.slot_capacity();
        tokio::select! {
            () = self.cordon_requested() => {},
            _ = slots.wait_for(|slots| *slots == capacity) => {},
        }
        self.stuck().map_or(Ok(()), Err)
    }

    pub(crate) fn clock(&self) -> Arc<dyn Clock> {
        Arc::clone(&self.clock)
    }
}

pub(crate) async fn reap_child(
    child: &mut tokio::process::Child,
    clock: &dyn Clock,
    poll: Duration,
) {
    while let Err(error) = wait_child_exit(child).await {
        tracing::debug!(%error, "retrying wait for retired VFS helper");
        clock.sleep(poll).await;
    }
}

pub(crate) async fn wait_child_exit(child: &mut tokio::process::Child) -> std::io::Result<()> {
    match child.wait().await {
        Err(error) if error.raw_os_error() == Some(rustix::io::Errno::CHILD.raw_os_error()) => {
            Ok(())
        }
        result => result.map(|_| ()),
    }
}

struct RetiringSlot {
    state: Arc<Retirements>,
    slice: Option<Arc<LeaseSlice>>,
}

impl RetiringSlot {
    fn new(state: Arc<Retirements>, slice: Arc<LeaseSlice>) -> Self {
        {
            let slots = state.slots.lock();
            if slice.retiring_helpers.fetch_add(1, Ordering::Relaxed) == 0 {
                slots.send_modify(|slots| *slots -= 1);
            }
        }
        Self {
            state,
            slice: Some(slice),
        }
    }
}

impl Drop for RetiringSlot {
    fn drop(&mut self) {
        if let Some(slice) = self.slice.take() {
            let slots = self.state.slots.lock();
            let last = slice.retiring_helpers.fetch_sub(1, Ordering::Relaxed) == 1;
            drop(slice);
            if last {
                slots.send_modify(|slots| *slots += 1);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use gang_clock::TestClock;
    use gang_config::WorkerVfsConfig;
    use gang_types::WorkerLifetime;
    use tokio::sync::oneshot;

    use super::*;
    use crate::vfs_capacity::LeaseSlots;

    fn two_slots() -> LeaseSlots {
        LeaseSlots::new(
            None,
            &WorkerVfsConfig::default(),
            2_000,
            WorkerLifetime::LongLived,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn deferred_group_holds_exactly_one_slot_until_its_actual_exit() {
        let clock = Arc::new(TestClock::default());
        let slots = two_slots();
        let state = Arc::new(Retirements::new(
            clock.clone(),
            Duration::from_secs(30),
            slots.max_inflight(),
        ));
        let mut capacity = state.slot_capacity();
        let attempt = Arc::new(slots.admit().unwrap());
        let (group_exited, group_exit) = oneshot::channel();
        let group = state.detach(Arc::clone(&attempt), StuckHelper::Wrapper, async move {
            group_exit.await.unwrap();
        });
        let (supervisor_exited, supervisor_exit) = oneshot::channel();
        let supervisor = state.detach(attempt, StuckHelper::Supervisor, async move {
            supervisor_exit.await.unwrap();
        });
        let sibling = slots.admit().unwrap();
        clock.advance(Duration::from_secs(15));
        assert!(capacity.has_changed().unwrap());
        assert_eq!(*capacity.borrow_and_update(), 1);
        assert!(slots.admit().is_none());
        assert_eq!(state.stuck(), None);
        supervisor_exited.send(()).unwrap();
        supervisor.await.unwrap();
        assert!(!capacity.has_changed().unwrap());
        group_exited.send(()).unwrap();
        group.await.unwrap();
        assert!(capacity.has_changed().unwrap());
        assert_eq!(*capacity.borrow_and_update(), 2);
        assert!(slots.admit().is_some());
        drop(sibling);
    }

    #[tokio::test]
    async fn unreaped_group_requests_cordon_without_returning_its_slot() {
        let clock = Arc::new(TestClock::default());
        let threshold = Duration::from_secs(30);
        let slots = two_slots();
        let state = Arc::new(Retirements::new(
            clock.clone(),
            threshold,
            slots.max_inflight(),
        ));
        let capacity = state.slot_capacity();
        let (exited, exit) = oneshot::channel();
        let waiter = state.detach(
            Arc::new(slots.admit().unwrap()),
            StuckHelper::Wrapper,
            async move {
                exit.await.unwrap();
            },
        );
        clock.advance(threshold);
        tokio::time::timeout(Duration::from_secs(5), state.cordon_requested())
            .await
            .unwrap();
        assert_eq!(state.stuck(), Some(StuckHelper::Wrapper));
        assert_eq!(*capacity.borrow(), 1);
        let _sibling = slots.admit().unwrap();
        assert!(slots.admit().is_none());
        exited.send(()).unwrap();
        waiter.await.unwrap();
        assert_eq!(*capacity.borrow(), 2);
        assert_eq!(state.stuck(), Some(StuckHelper::Wrapper));
    }
}
