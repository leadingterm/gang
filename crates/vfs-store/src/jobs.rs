use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::Notify;
use tokio::task::JoinHandle;

#[derive(Default)]
pub(crate) struct BlockingJobs {
    count: AtomicUsize,
    idle: Notify,
}

impl BlockingJobs {
    pub(crate) fn spawn<Output: Send + 'static>(
        self: &Arc<Self>,
        run: impl FnOnce() -> Output + Send + 'static,
    ) -> JoinHandle<Output> {
        self.count.fetch_add(1, Ordering::AcqRel);
        let guard = Job(Arc::clone(self));
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            run()
        })
    }

    pub(crate) async fn run<Output: Send + 'static>(
        self: &Arc<Self>,
        run: impl FnOnce() -> Output + Send + 'static,
    ) -> io::Result<Output> {
        self.spawn(run).await.map_err(io::Error::other)
    }

    pub(crate) async fn drain(&self) {
        loop {
            let idle = self.idle.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            if self.count.load(Ordering::Acquire) == 0 {
                return;
            }
            idle.await;
        }
    }
}

struct Job(Arc<BlockingJobs>);

impl Drop for Job {
    fn drop(&mut self) {
        if self.0.count.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}
