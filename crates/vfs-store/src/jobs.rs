use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

#[derive(Default)]
pub(crate) struct BlockingJobs {
    count: AtomicUsize,
    idle: Notify,
    cancelled: AtomicBool,
    cancellation: Notify,
    parent: Option<Arc<Self>>,
}

impl BlockingJobs {
    pub(crate) fn cancel(&self) {
        if !self.cancelled.swap(true, Ordering::AcqRel) {
            self.cancellation.notify_waiters();
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub(crate) async fn cancelled(&self) {
        let notified = self.cancellation.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !self.is_cancelled() {
            notified.await;
        }
    }

    pub(crate) fn child(self: &Arc<Self>) -> Arc<Self> {
        Arc::new(Self {
            parent: Some(Arc::clone(self)),
            ..Self::default()
        })
    }

    fn start(&self) {
        if let Some(parent) = &self.parent {
            parent.start();
        }
        self.count.fetch_add(1, Ordering::AcqRel);
    }

    fn finish(&self) {
        if self.count.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.idle.notify_waiters();
        }
        if let Some(parent) = &self.parent {
            parent.finish();
        }
    }

    pub(crate) fn spawn<Output: Send + 'static>(
        self: &Arc<Self>,
        run: impl FnOnce() -> Output + Send + 'static,
    ) -> JoinHandle<Output> {
        self.start();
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

/// Owns cancellable blocking jobs and work abandoned by its acquisitions.
#[derive(Clone, Default)]
pub struct BlockingScope {
    jobs: Arc<BlockingJobs>,
    work: WorkScope,
}

impl std::fmt::Debug for BlockingScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockingScope").finish_non_exhaustive()
    }
}

impl BlockingScope {
    /// Creates an independent scope.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn from_jobs(jobs: Arc<BlockingJobs>) -> Self {
        Self {
            jobs,
            work: WorkScope::default(),
        }
    }

    /// Signals cooperative cancellation to this scope's blocking jobs.
    pub fn cancel(&self) {
        self.jobs.cancel();
    }

    /// Returns whether cancellation has been signalled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.jobs.is_cancelled()
    }

    /// Waits until cancellation is signalled.
    pub async fn cancelled(&self) {
        self.jobs.cancelled().await;
    }

    /// Runs a blocking closure with access to the cancellation flag.
    ///
    /// # Errors
    /// Returns an error if the blocking task fails to join.
    pub async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&AtomicBool) -> T + Send + 'static,
    ) -> io::Result<T> {
        let jobs = Arc::clone(&self.jobs);
        self.jobs.run(move || f(&jobs.cancelled)).await
    }

    /// Cancels this scope and waits for its blocking and abandoned work.
    pub async fn cancel_and_join(&self) {
        self.cancel();
        self.jobs.drain().await;
        self.work.drain().await;
    }

    /// Returns the scope used to track abandoned acquisitions.
    #[must_use]
    pub fn work(&self) -> &WorkScope {
        &self.work
    }
}

struct Job(Arc<BlockingJobs>);

impl Drop for Job {
    fn drop(&mut self) {
        self.0.finish();
    }
}

/// Tracks abandoned acquisition work and released transient cleanup in this scope.
#[derive(Clone, Default)]
pub struct WorkScope {
    jobs: Arc<Mutex<Vec<Arc<BlockingJobs>>>>,
}

impl std::fmt::Debug for WorkScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkScope").finish_non_exhaustive()
    }
}

impl WorkScope {
    pub(crate) fn track(&self, jobs: Arc<BlockingJobs>) {
        if jobs.count.load(Ordering::Acquire) != 0 {
            let mut tracked = self.jobs.lock();
            tracked.retain(|job| job.count.load(Ordering::Acquire) != 0);
            tracked.push(jobs);
        }
    }

    /// Waits for tracked blocking work after the scope's acquisitions and leases are dropped.
    pub async fn drain(&self) {
        let jobs = self.jobs.lock().clone();
        for job in jobs {
            job.drain().await;
        }
        self.jobs
            .lock()
            .retain(|job| job.count.load(Ordering::Acquire) != 0);
    }
}

#[cfg(test)]
mod tests {
    use std::future::{Future as _, poll_fn};
    use std::sync::atomic::Ordering;
    use std::task::Poll;

    use tokio::sync::oneshot;

    use super::BlockingScope;

    #[tokio::test]
    async fn cancel_and_join_waits_for_running_job() {
        let scope = BlockingScope::new();
        let (started, ready) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let mut job = Box::pin(scope.run(move |cancelled| {
            started.send(()).unwrap();
            blocked.recv().unwrap();
            cancelled.load(Ordering::Acquire)
        }));
        poll_fn(|cx| {
            assert!(job.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        ready.await.unwrap();
        let mut join = Box::pin(scope.cancel_and_join());
        poll_fn(|cx| {
            assert!(join.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        assert!(scope.is_cancelled());
        release.send(()).unwrap();
        join.await;
        assert!(job.await.unwrap());
    }
}
