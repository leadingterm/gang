use std::collections::HashMap;
use std::future::Future;
use std::hash::{BuildHasher as _, Hash, RandomState};
use std::sync::{Arc, Weak};

use futures::FutureExt as _;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;

use crate::jobs::{BlockingJobs, WorkScope};

const SHARDS: usize = 64;

type Work<Value> = Shared<BoxFuture<'static, Arc<Value>>>;
type Index<Key, Value> = Mutex<HashMap<Key, Weak<Flight<Key, Value>>>>;

#[derive(Default)]
struct State {
    waiters: usize,
    closed: bool,
    completed: bool,
}

pub(crate) struct Flight<Key: Eq + Hash, Value> {
    key: Key,
    index: Weak<Index<Key, Value>>,
    state: Arc<Mutex<State>>,
    jobs: Arc<BlockingJobs>,
    work: Work<Value>,
}

pub(crate) struct Waiter<Key: Eq + Hash, Value> {
    flight: Arc<Flight<Key, Value>>,
    scope: WorkScope,
}

impl<Key: Eq + Hash, Value> Waiter<Key, Value> {
    pub(crate) async fn result(&self) -> Arc<Value> {
        self.flight.work.clone().await
    }

    /// Retains a completed flight while its transient result is live.
    pub(crate) fn retain(&self) -> Arc<Flight<Key, Value>> {
        Arc::clone(&self.flight)
    }
}

impl<Key: Eq + Hash, Value> Drop for Waiter<Key, Value> {
    fn drop(&mut self) {
        let mut state = self.flight.state.lock();
        state.waiters -= 1;
        if state.waiters == 0 && !state.completed {
            state.closed = true;
            self.scope.track(Arc::clone(&self.flight.jobs));
        }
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

    pub(crate) fn join_existing(&self, key: &Key, scope: WorkScope) -> Option<Waiter<Key, Value>> {
        let shard = self.shard(key);
        let flight = shard.lock().get(key).and_then(Weak::upgrade)?;
        let mut state = flight.state.lock();
        if state.closed {
            return None;
        }
        state.waiters += 1;
        drop(state);
        Some(Waiter { flight, scope })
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
        let shard = self.shard(&key);
        let mut index = loop {
            let mut index = shard.lock();
            let Some(active) = index.get(&key).and_then(Weak::upgrade) else {
                break index;
            };
            let mut state = active.state.lock();
            if !state.closed {
                state.waiters += 1;
                drop(state);
                return (
                    Waiter {
                        flight: active,
                        scope,
                    },
                    false,
                );
            }
            drop(state);
            index.remove(&key);
            drop(index);
            drop(active);
        };
        let state = Arc::new(Mutex::new(State {
            waiters: 1,
            ..State::default()
        }));
        let jobs = all_jobs.child();
        let work_state = Arc::clone(&state);
        let work_jobs = Arc::clone(&jobs);
        let active = Arc::new(Flight {
            key: key.clone(),
            index: Arc::downgrade(shard),
            state,
            jobs,
            work: async move {
                let value = run(work_jobs).await;
                work_state.lock().completed = true;
                Arc::new(value)
            }
            .boxed()
            .shared(),
        });
        index.insert(key, Arc::downgrade(&active));
        (
            Waiter {
                flight: active,
                scope,
            },
            true,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::future::{Future as _, poll_fn};
    use std::sync::Arc;
    use std::task::Poll;

    use tokio::sync::oneshot;

    use super::FlightTable;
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
        let retained = follower.retain();
        drop(follower);
        let (again, created) = table.join(1, &jobs, WorkScope::default(), |_| async { 20 });
        assert!(!created);
        assert_eq!(*again.result().await, 19);
        drop(again);
        drop(retained);
        let (next, created) = table.join(1, &jobs, WorkScope::default(), |_| async { 20 });
        assert!(created);
        assert_eq!(*next.result().await, 20);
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
}
