use std::collections::HashMap;
use std::future::Future;
use std::hash::{BuildHasher as _, Hash, RandomState};
use std::sync::{Arc, Weak};

use futures::FutureExt as _;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;

const SHARDS: usize = 64;

type Work<Value> = Shared<BoxFuture<'static, Arc<Value>>>;
type Index<Key, Value> = Mutex<HashMap<Key, Weak<Flight<Key, Value>>>>;

pub(crate) struct Flight<Key: Eq + Hash, Value> {
    key: Key,
    index: Weak<Index<Key, Value>>,
    work: Work<Value>,
}

impl<Key: Eq + Hash, Value> Flight<Key, Value> {
    pub(crate) async fn result(&self) -> Arc<Value> {
        self.work.clone().await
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

    pub(crate) fn join<Run>(
        &self,
        key: Key,
        run: impl FnOnce() -> Run + Send + 'static,
    ) -> Arc<Flight<Key, Value>>
    where
        Run: Future<Output = Value> + Send + 'static,
    {
        let hash = self.hash.hash_one(&key);
        let shard = &self.shards[usize::try_from(hash % 64).unwrap_or(0)];
        let mut index = shard.lock();
        if let Some(active) = index.get(&key).and_then(Weak::upgrade) {
            return active;
        }
        let active = Arc::new(Flight {
            key: key.clone(),
            index: Arc::downgrade(shard),
            work: async move { Arc::new(run().await) }.boxed().shared(),
        });
        index.insert(key, Arc::downgrade(&active));
        active
    }
}

#[cfg(test)]
mod tests {
    use std::future::{Future as _, poll_fn};
    use std::sync::Arc;
    use std::task::Poll;

    use tokio::sync::oneshot;

    use super::FlightTable;

    #[tokio::test]
    async fn waiters_and_live_receipts_share_one_work_item() {
        let table = FlightTable::new();
        let (send, receive) = oneshot::channel();
        let leader = table.join(1, move || async { receive.await.unwrap() });
        let follower = table.join(1, || async { panic!("duplicate load") });
        assert!(Arc::ptr_eq(&leader, &follower));
        let mut waiting = Box::pin(leader.result());
        poll_fn(|context| {
            assert!(waiting.as_mut().poll(context).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(waiting);
        drop(leader);
        send.send(19).unwrap();
        assert_eq!(*follower.result().await, 19);
        assert!(Arc::ptr_eq(&follower, &table.join(1, || async { 20 })));
        drop(follower);
        assert_eq!(*table.join(1, || async { 20 }).result().await, 20);
    }

    #[tokio::test]
    async fn last_waiter_drops_the_active_future() {
        let table = FlightTable::<_, ()>::new();
        let (closed, receive) = oneshot::channel();
        let active = table.join(1, move || async { receive.await.unwrap() });
        let mut waiting = Box::pin(active.result());
        poll_fn(|context| {
            assert!(waiting.as_mut().poll(context).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(waiting);
        assert!(!closed.is_closed());
        drop(active);
        assert!(closed.is_closed());
    }
}
