use std::collections::HashMap;
use std::future::Future;
use std::hash::{BuildHasher as _, Hash, RandomState};
use std::sync::{Arc, Weak};

use futures::FutureExt as _;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;

use crate::jobs::{BlockingJobs, BlockingScope, WorkScope};

const SHARDS: usize = 64;

type Work<Value> = Shared<BoxFuture<'static, Arc<Value>>>;
type Index<Key, Value> = Mutex<HashMap<Key, Weak<Flight<Key, Value>>>>;

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum FlightStatus {
    #[default]
    Open,
    Closed,
    Poisoned {
        generation: u64,
    },
}

#[derive(Default)]
struct State {
    waiters: usize,
    status: FlightStatus,
    completed: bool,
    delivered: bool,
}

pub(crate) struct Flight<Key: Eq + Hash, Value> {
    key: Key,
    index: Weak<Index<Key, Value>>,
    state: Arc<Mutex<State>>,
    jobs: Arc<BlockingJobs>,
    work: Work<Value>,
}

/// Drops the flight before registering any cleanup that releasing it started.
pub(crate) struct Waiter<Key: Eq + Hash, Value> {
    flight: Arc<Flight<Key, Value>>,
    released: TrackReleasedFlight,
}

struct TrackReleasedFlight {
    scope: WorkScope,
    jobs: Option<Arc<BlockingJobs>>,
}

impl Drop for TrackReleasedFlight {
    fn drop(&mut self) {
        if let Some(jobs) = self.jobs.take() {
            self.scope.track(jobs);
        }
    }
}

impl<Key: Eq + Hash, Value> Waiter<Key, Value> {
    fn new(flight: Arc<Flight<Key, Value>>, scope: WorkScope) -> Self {
        Self {
            flight,
            released: TrackReleasedFlight { scope, jobs: None },
        }
    }

    pub(crate) async fn result(&self) -> Arc<Value> {
        self.flight.work.clone().await
    }

    /// Claims the first delivery of a completed result.
    pub(crate) fn claim_delivery(&self) -> bool {
        let mut state = self.flight.state.lock();
        if !state.completed || state.delivered {
            return false;
        }
        state.delivered = true;
        true
    }

    pub(crate) fn close_completed(&self) {
        let mut state = self.flight.state.lock();
        if state.completed && state.status == FlightStatus::Open {
            state.status = FlightStatus::Closed;
        }
    }

    /// Returns the purge generation if this flight was poisoned by a purge.
    pub(crate) fn poisoned_generation(&self) -> Option<u64> {
        match self.flight.state.lock().status {
            FlightStatus::Poisoned { generation } => Some(generation),
            FlightStatus::Open | FlightStatus::Closed => None,
        }
    }
}

impl<Key: Eq + Hash, Value> Drop for Waiter<Key, Value> {
    fn drop(&mut self) {
        let mut state = self.flight.state.lock();
        state.waiters -= 1;
        if !state.completed {
            if state.waiters != 0 {
                return;
            }
            if state.status == FlightStatus::Open {
                state.status = FlightStatus::Closed;
            }
            self.flight.jobs.cancel();
        }
        self.released.jobs = Some(Arc::clone(&self.flight.jobs));
    }
}

/// Shares keyed asynchronous work among concurrent callers.
pub struct Flights<Key: Eq + Hash, Value> {
    table: FlightTable<Key, Value>,
    jobs: Arc<BlockingJobs>,
}

impl<Key, Value> Flights<Key, Value>
where
    Key: Clone + Eq + Hash,
    Value: Send + Sync + 'static,
{
    /// Creates an empty flight table.
    #[must_use]
    pub fn new() -> Self {
        Self {
            table: FlightTable::new(),
            jobs: Arc::new(BlockingJobs::default()),
        }
    }

    /// Joins existing work for a key or starts a new flight.
    pub async fn run<Fut>(
        &self,
        key: Key,
        scope: &WorkScope,
        work: impl FnOnce(BlockingScope) -> Fut + Send + 'static,
    ) -> Arc<Value>
    where
        Fut: Future<Output = Value> + Send + 'static,
    {
        let (waiter, _) = self.table.join(key, &self.jobs, scope.clone(), |jobs| {
            work(BlockingScope::from_jobs(jobs))
        });
        waiter.result().await
    }

    /// Waits for all blocking work started by flights in this table.
    pub async fn drain(&self) {
        self.jobs.drain().await;
    }
}

impl<Key, Value> Default for Flights<Key, Value>
where
    Key: Clone + Eq + Hash,
    Value: Send + Sync + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<Key: Eq + Hash, Value> Drop for Flight<Key, Value> {
    fn drop(&mut self) {
        if let Some(index) = self.index.upgrade() {
            let mut index = index.lock();
            if index
                .get(&self.key)
                .is_some_and(|entry| std::ptr::eq(entry.as_ptr(), self))
            {
                index.remove(&self.key);
            }
        }
    }
}

pub(crate) struct FlightTable<Key: Eq + Hash, Value> {
    hash: RandomState,
    shards: [Arc<Index<Key, Value>>; SHARDS],
}

impl<Key, Value> FlightTable<Key, Value>
where
    Key: Clone + Eq + Hash,
    Value: Send + Sync + 'static,
{
    pub(crate) fn new() -> Self {
        Self {
            hash: RandomState::new(),
            shards: std::array::from_fn(|_| Arc::new(Mutex::new(HashMap::new()))),
        }
    }

    #[cfg(test)]
    pub(crate) fn join_existing(&self, key: &Key, scope: WorkScope) -> Option<Waiter<Key, Value>> {
        let flight = self.shard(key).lock().get(key).and_then(Weak::upgrade)?;
        let mut state = flight.state.lock();
        if state.status != FlightStatus::Open {
            return None;
        }
        state.waiters += 1;
        drop(state);
        Some(Waiter::new(flight, scope))
    }

    /// Removes any active or retained flight for `key`, marks it closed and poisoned at
    /// `generation`, and cancels its blocking jobs if it has not yet completed.
    pub(crate) fn poison(&self, key: &Key, generation: u64) -> bool {
        let shard = self.shard(key);
        let active = shard.lock().remove(key).and_then(|weak| weak.upgrade());
        let Some(active) = active else {
            return false;
        };
        let mut state = active.state.lock();
        state.status = FlightStatus::Poisoned { generation };
        if !state.completed {
            active.jobs.cancel();
        }
        drop(state);
        drop(active);
        true
    }

    fn shard(&self, key: &Key) -> &Arc<Index<Key, Value>> {
        let hash = self.hash.hash_one(key);
        &self.shards[usize::try_from(hash % 64).unwrap_or(0)]
    }

    pub(crate) fn join<Run>(
        &self,
        key: Key,
        all_jobs: &Arc<BlockingJobs>,
        scope: WorkScope,
        run: impl FnOnce(Arc<BlockingJobs>) -> Run + Send + 'static,
    ) -> (Waiter<Key, Value>, bool)
    where
        Run: Future<Output = Value> + Send + 'static,
    {
        match self.join_if(
            key,
            all_jobs,
            scope,
            || true,
            |jobs| async move { run(jobs).await },
        ) {
            Some(joined) => joined,
            None => unreachable!("unconditional predicate always allows flight creation"),
        }
    }

    /// Joins an existing open flight for `key`, or creates a new one if `allow_create()` returns
    /// `true` under the shard lock. Only the future constructor runs under that lock.
    pub(crate) fn join_if<Run>(
        &self,
        key: Key,
        all_jobs: &Arc<BlockingJobs>,
        scope: WorkScope,
        allow_create: impl FnOnce() -> bool,
        make_work: impl FnOnce(Arc<BlockingJobs>) -> Run,
    ) -> Option<(Waiter<Key, Value>, bool)>
    where
        Run: Future<Output = Value> + Send + 'static,
    {
        let shard = self.shard(&key);
        let mut index = loop {
            let mut index = shard.lock();
            let Some(active) = index.get(&key).and_then(Weak::upgrade) else {
                break index;
            };
            let mut state = active.state.lock();
            if state.status == FlightStatus::Open {
                state.waiters += 1;
                drop(state);
                return Some((Waiter::new(active, scope), false));
            }
            drop(state);
            index.remove(&key);
            drop(index);
            drop(active);
        };
        if !allow_create() {
            return None;
        }
        let state = Arc::new(Mutex::new(State {
            waiters: 1,
            ..State::default()
        }));
        let jobs = all_jobs.child();
        let work_state = Arc::clone(&state);
        let work = make_work(Arc::clone(&jobs));
        let active = Arc::new(Flight {
            key: key.clone(),
            index: Arc::downgrade(shard),
            state,
            jobs,
            work: async move {
                let value = work.await;
                work_state.lock().completed = true;
                Arc::new(value)
            }
            .boxed()
            .shared(),
        });
        index.insert(key, Arc::downgrade(&active));
        Some((Waiter::new(active, scope), true))
    }
}

#[cfg(test)]
mod tests {
    use std::future::{Future as _, poll_fn};
    use std::sync::Arc;
    use std::task::Poll;

    use tokio::sync::oneshot;

    use super::{FlightTable, Flights};
    use crate::jobs::{BlockingJobs, WorkScope};

    #[tokio::test]
    async fn waiters_share_completed_flight_while_retained() {
        let table = FlightTable::new();
        let jobs = Arc::new(BlockingJobs::default());
        let (send, receive) = oneshot::channel();
        let (leader, created) = table.join(1, &jobs, WorkScope::default(), |_| async {
            receive.await.unwrap()
        });
        assert!(created);
        let (follower, created) = table.join(1, &jobs, WorkScope::default(), |_| async {
            panic!("duplicate load")
        });
        assert!(!created);
        let mut waiting = Box::pin(leader.result());
        poll_fn(|cx| {
            assert!(waiting.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(waiting);
        drop(leader);
        send.send(19).unwrap();
        assert_eq!(*follower.result().await, 19);
        assert!(follower.claim_delivery());
        assert!(!follower.claim_delivery());
        let retained = Arc::new(follower);
        let (again, created) = table.join(1, &jobs, WorkScope::default(), |_| async { 20 });
        assert!(!created);
        assert_eq!(*again.result().await, 19);
        assert!(!again.claim_delivery());
        drop(again);
        drop(retained);
        let (next, created) = table.join(1, &jobs, WorkScope::default(), |_| async { 20 });
        assert!(created);
        assert_eq!(*next.result().await, 20);
    }

    #[tokio::test]
    async fn cancellation_belongs_to_the_last_waiter_and_its_flight() {
        let flights = Flights::new();
        let first_scope = WorkScope::default();
        let second_scope = WorkScope::default();
        let (first_send, first_receive) = oneshot::channel();
        let (other_send, other_receive) = oneshot::channel();
        let mut first = Box::pin(flights.run(1, &first_scope, |scope| async move {
            first_send.send(scope.clone()).unwrap();
            std::future::pending::<()>().await;
        }));
        let mut follower =
            Box::pin(flights.run(1, &second_scope, |_| async { panic!("duplicate flight") }));
        let mut other = Box::pin(flights.run(2, &second_scope, |scope| async move {
            other_send.send(scope).unwrap();
            std::future::pending::<()>().await;
        }));
        poll_fn(|cx| {
            assert!(first.as_mut().poll(cx).is_pending());
            assert!(follower.as_mut().poll(cx).is_pending());
            assert!(other.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let first_jobs = first_receive.await.unwrap();
        let other_jobs = other_receive.await.unwrap();
        drop(first);
        assert!(!first_jobs.is_cancelled());
        drop(follower);
        first_jobs.cancelled().await;
        assert!(!other_jobs.is_cancelled());
        drop(other);
        other_jobs.cancelled().await;
    }

    #[tokio::test]
    async fn last_waiter_tracks_only_its_abandoned_blocking_work() {
        let table = FlightTable::new();
        let all = Arc::new(BlockingJobs::default());
        let first_scope = WorkScope::default();
        let last_scope = WorkScope::default();
        let (started, ready) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let (first, _) = table.join(1, &all, first_scope.clone(), move |jobs| async move {
            jobs.spawn(move || {
                started.send(()).unwrap();
                blocked.recv().unwrap();
            });
            std::future::pending::<()>().await;
        });
        let (last, _) = table.join(1, &all, last_scope.clone(), |_| async {
            panic!("duplicate")
        });
        let mut future = Box::pin(first.result());
        poll_fn(|cx| {
            assert!(future.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(future);
        ready.await.unwrap();
        drop(first);
        first_scope.drain().await;
        drop(last);
        let mut drain = Box::pin(last_scope.drain());
        poll_fn(|cx| {
            assert!(drain.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(drain);
        let mut parent_drain = Box::pin(all.drain());
        poll_fn(|cx| {
            assert!(parent_drain.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(parent_drain);
        let (replacement, created) = table.join(1, &all, WorkScope::default(), |_| async {});
        assert!(created);
        replacement.result().await;
        release.send(()).unwrap();
        last_scope.drain().await;
        all.drain().await;
    }

    #[tokio::test]
    async fn poison_evicts_active_and_retained_flights_and_cancels_jobs() {
        let table = FlightTable::new();
        let all = Arc::new(BlockingJobs::default());
        let (send, receive) = oneshot::channel();
        let (active, created) = table.join(1, &all, WorkScope::default(), move |jobs| async move {
            let _ = receive.await;
            jobs.is_cancelled()
        });
        assert!(created);
        assert_eq!(active.poisoned_generation(), None);
        assert!(table.poison(&1, 7));
        assert_eq!(active.poisoned_generation(), Some(7));
        assert!(!table.poison(&1, 8));
        assert!(table.join_existing(&1, WorkScope::default()).is_none());

        let (replacement, created) = table.join(1, &all, WorkScope::default(), |_| async { false });
        assert!(created);
        assert_eq!(replacement.poisoned_generation(), None);
        assert!(!*replacement.result().await);

        let retained = Arc::new(replacement);
        assert!(table.join_existing(&1, WorkScope::default()).is_some());
        assert!(table.poison(&1, 9));
        assert_eq!(retained.poisoned_generation(), Some(9));
        assert!(table.join_existing(&1, WorkScope::default()).is_none());

        let _ = send.send(());
        assert!(*active.result().await);
        drop(active);
        drop(retained);
    }

    #[tokio::test]
    async fn flights_run_does_not_invoke_constructor_under_shard_lock() {
        let flights = Arc::new(Flights::<u32, u32>::new());
        let nested = Arc::clone(&flights);
        let scope = WorkScope::default();
        let result = flights
            .run(1, &scope, move |_| {
                // Re-entering the same key inside the closure must not deadlock the shard lock.
                let inner = Arc::clone(&nested);
                async move {
                    let _ = inner.run(2, &WorkScope::default(), |_| async { 2 }).await;
                    1
                }
            })
            .await;
        assert_eq!(*result, 1);
    }
}
