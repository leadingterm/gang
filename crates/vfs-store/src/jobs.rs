use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

#[derive(Default)]
pub(crate) struct BlockingJobs {
    count: AtomicUsize,
    idle: Notify,
    parent: Option<Arc<Self>>,
}

impl BlockingJobs {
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

struct Job(Arc<BlockingJobs>);

impl Drop for Job {
    fn drop(&mut self) {
        self.0.finish();
    }
}

/// Tracks blocking work abandoned by acquisitions in this scope.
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

    /// Waits for tracked blocking work after the scope's acquisitions are dropped.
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
