//! Asynchronous bounded worker graveyard and disk-credit accounting (`§6.5`).
//!
//! Moves completed, failed, or killed `<work>/<attempt_id>` directories into `<work>/.graveyard/`
//! with a single `rename` syscall off the critical execution/upload path, tracks exact reclaimable
//! bytes (`walk_bytes.saturating_sub(cas_shared_bytes)`) in [`GraveyardPending`], accepts evicted
//! [`TreeCache`](gang_cas::TreeCache) [`EvictedTree`] entries so `DiskCas` `tree_pins` are
//! released **only after** the unlink finishes, repairs read-only/inaccessible permissions via
//! [`gang_os::fs::remove_dir_optional`] (counting failures on macOS `0000` dirs without crediting
//! un-reclaimed bytes), sweeps remnants on startup, and provides [`Graveyard::drain`] for clean
//! shutdown.

use std::collections::VecDeque;
use std::ffi::OsStr;
use std::fs;
use std::io;
use std::mem;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use gang_cas::EvictedTree;
use gang_clock::Clock;
use gang_os::cgroup::{Removal, SampleDetail, kill, remove_empty, scope_tasks};
use gang_os::fs::{PRIVATE_DIR, ensure_private_dir, remove_dir_optional};
use gang_spi::{ActionMemoryPool, CgroupCleanup};
use gang_types::{AttemptId, NonZeroDuration};
use opentelemetry::metrics::Meter;
use opentelemetry::{KeyValue, global};
use parking_lot::{Condvar, Mutex};
use rustix::fs::{Mode, OFlags, fchmod, openat};
use tokio::sync::Notify;

use crate::worker_sampling::{GraveyardPending, SamplingRegistry};

/// Subdirectory under `<work>` holding retired attempt and evicted tree directories awaiting
/// asynchronous removal.
pub const GRAVEYARD_DIR: &str = ".graveyard";

/// Errors returned by [`Graveyard::open`], [`Graveyard::retire_attempt`], or startup/work sweeps.
#[derive(Debug, thiserror::Error)]
pub enum GraveyardError {
    /// Preparing `<work>/.graveyard` failed.
    #[error("failed to prepare graveyard directory `{}`: {source}", path.display())]
    Prepare {
        /// Graveyard directory path.
        path: PathBuf,
        /// Underlying OS or ownership error.
        #[source]
        source: gang_os::PathIo,
    },
    /// Sweeping pre-existing remnants on startup failed.
    #[error("failed to sweep stale graveyard entry `{}`: {source}", path.display())]
    Sweep {
        /// Path of the remnant that could not be removed.
        path: PathBuf,
        /// Underlying OS error.
        #[source]
        source: io::Error,
    },
    /// Spawning a bounded graveyard unlink worker thread failed.
    #[error("failed to spawn graveyard unlink worker thread: {0}")]
    SpawnWorker(#[source] io::Error),
    /// Moving an attempt directory into `<work>/.graveyard` failed.
    #[error("failed to move `{}` into graveyard `{}`: {source}", src.display(), dest.display())]
    Rename {
        /// Source attempt directory path.
        src: PathBuf,
        /// Destination path inside `.graveyard`.
        dest: PathBuf,
        /// Underlying OS error.
        #[source]
        source: io::Error,
    },
    /// Attempt directory had no final path component to name its graveyard entry.
    #[error("attempt path `{}` has no directory name", path.display())]
    InvalidAttemptPath {
        /// Supplied attempt directory path.
        path: PathBuf,
    },
}

enum GraveyardJob {
    Attempt {
        path: PathBuf,
        reclaimable: u64,
        attempt: Option<AttemptId>,
    },
    Tree {
        evicted: EvictedTree,
        reclaimable: u64,
    },
    Scope(ScopeCleanup),
}

struct ScopeCleanup {
    path: PathBuf,
    retries_left: u16,
    kill_submitted: bool,
}

impl ScopeCleanup {
    fn submit_kill(&mut self) -> Result<(), gang_os::PathIo> {
        if !self.kill_submitted {
            match kill(&self.path) {
                Ok(()) => self.kill_submitted = true,
                Err(error) if error.is_not_found() && !self.path.try_exists().unwrap_or(true) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

/// A killed action scope that is removed once its tasks are gone.
trait ActionScope {
    fn path(&self) -> &Path;

    /// Kills the scope once, then removes it if it is empty.
    fn reclaim(&mut self) -> Result<Removal, gang_os::PathIo>;
}

impl ActionScope for ScopeCleanup {
    fn path(&self) -> &Path {
        &self.path
    }

    fn reclaim(&mut self) -> Result<Removal, gang_os::PathIo> {
        self.submit_kill()?;
        if self.kill_submitted {
            remove_empty(&self.path)
        } else {
            Ok(Removal::Absent)
        }
    }
}

#[must_use]
pub(crate) struct ScopeRetirement<'a> {
    graveyard: &'a Graveyard,
    pool: &'a ActionMemoryPool,
    job: Option<ScopeCleanup>,
}

impl ScopeRetirement<'_> {
    /// Waits for the killed scope to empty and removes it, bounded by `removal_timeout`.
    ///
    /// Tasks that outlive the kill are stragglers. They are logged and counted, and never fail
    /// the attempt when they exit within the bound. A scope still populated at the bound is an
    /// infrastructure failure and stays with the graveyard.
    ///
    /// # Errors
    ///
    /// [`ScopeDrainError`] when the scope cannot be killed or removed, or still holds tasks at
    /// the bound.
    pub(crate) async fn finish(mut self, clock: &dyn Clock) -> Result<(), ScopeDrainError> {
        let Some(job) = self.job.as_mut() else {
            return Ok(());
        };
        let timeout = self.pool.removal_timeout;
        let meter = global::meter("gang.worker.action");
        drain_scope(job, &meter, timeout, self.pool.removal_poll, clock).await?;
        self.job = None;
        Ok(())
    }
}

impl Drop for ScopeRetirement<'_> {
    fn drop(&mut self) {
        if let Some(job) = self.job.take() {
            self.graveyard.enqueue(GraveyardJob::Scope(job));
        }
    }
}

/// Why an action scope could not be emptied. Both are infrastructure failures: the attempt is
/// retried and the action's own result is discarded.
#[derive(Debug)]
pub(crate) enum ScopeDrainError {
    /// Killing or removing the scope failed.
    Reclaim(gang_os::PathIo),
    /// The scope still held tasks when the removal bound elapsed.
    Busy {
        /// The scope, now left to the graveyard.
        scope: PathBuf,
        /// The bound that elapsed.
        timeout: Duration,
    },
}

/// Polls `scope` until it is removed or `timeout` elapses. A scope that was still populated after
/// its kill is logged with a bounded task sample and, once it empties in time, counted on `meter`.
async fn drain_scope(
    scope: &mut impl ActionScope,
    meter: &Meter,
    timeout: Duration,
    poll: NonZeroDuration,
    clock: &dyn Clock,
) -> Result<(), ScopeDrainError> {
    let started = clock.monotonic();
    let deadline = started + timeout;
    let mut stragglers = false;
    loop {
        if scope.reclaim().map_err(ScopeDrainError::Reclaim)? != Removal::Busy {
            if stragglers {
                record_straggler_drain(
                    meter,
                    "drained",
                    clock.monotonic().saturating_duration_since(started),
                );
            }
            return Ok(());
        }
        if !mem::replace(&mut stragglers, true) {
            tracing::info!(
                cgroup = %scope.path().display(),
                snapshot = ?scope_tasks(scope.path(), SampleDetail::Tasks),
                "killed action cgroup still has tasks; waiting for them to exit"
            );
        }
        let remaining = deadline.saturating_duration_since(clock.monotonic());
        if remaining.is_zero() {
            tracing::warn!(
                cgroup = %scope.path().display(),
                timeout = ?timeout,
                snapshot = ?scope_tasks(scope.path(), SampleDetail::TasksWithStacks),
                "action cgroup still populated at removal deadline"
            );
            record_straggler_drain(
                meter,
                "timed_out",
                clock.monotonic().saturating_duration_since(started),
            );
            return Err(ScopeDrainError::Busy {
                scope: scope.path().to_path_buf(),
                timeout,
            });
        }
        clock.sleep(remaining.min(poll.get())).await;
    }
}

/// Records a scope that needed more than the immediate check to empty. `drained` scopes also
/// count as stragglers killed, and `timed_out` ones are the retried infrastructure failures.
fn record_straggler_drain(meter: &Meter, outcome: &'static str, waited: Duration) {
    if outcome == "drained" {
        meter
            .u64_counter("gang.worker.action.stragglers_killed")
            .with_description(
                "Action scopes whose tasks outlived cgroup.kill and exited within removal_timeout",
            )
            .build()
            .add(1, &[]);
    }
    meter
        .f64_histogram("gang.worker.action.scope_drain")
        .with_unit("s")
        .with_description("Wait for a killed action scope that was not empty at the first check")
        .with_boundaries(vec![
            0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 3.0, 5.0, 10.0,
        ])
        .build()
        .record(waited.as_secs_f64(), &[KeyValue::new("outcome", outcome)]);
}

#[derive(Default)]
struct QueueState {
    jobs: VecDeque<GraveyardJob>,
    scope_retries: VecDeque<(Instant, ScopeCleanup)>,
    stuck_scopes: Vec<PathBuf>,
    cordoning: bool,
    closed: bool,
}

impl QueueState {
    fn next_job(&mut self, now: Instant) -> Option<GraveyardJob> {
        if self
            .scope_retries
            .front()
            .is_some_and(|(ready, _)| *ready <= now)
        {
            return self
                .scope_retries
                .pop_front()
                .map(|(_, job)| GraveyardJob::Scope(job));
        }
        self.jobs.pop_front()
    }
}

#[derive(Default)]
struct PoolShared {
    pending: Arc<GraveyardPending>,
    sampling: Mutex<Option<SamplingRegistry>>,
    failures: AtomicU64,
    cgroup_cleanup: CgroupCleanup,
    cgroup_deferred: AtomicU64,
    cgroup_exhausted: AtomicU64,
    cgroup_cordon: Notify,
    in_flight: AtomicUsize,
    drained: Notify,
    queue: Mutex<QueueState>,
    wake: Condvar,
}

struct GraveyardInner {
    graveyard_dir: PathBuf,
    collision_seq: AtomicU64,
    shared: Arc<PoolShared>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl Drop for GraveyardInner {
    fn drop(&mut self) {
        {
            let mut queue = self.shared.queue.lock();
            queue.closed = true;
            self.shared.wake.notify_all();
        }
        let mut threads = self.threads.lock();
        for handle in threads.drain(..) {
            let _ = handle.join();
        }
    }
}

/// Asynchronous worker graveyard owning `<work>/.graveyard` and a bounded pool of unlink workers.
#[derive(Clone)]
pub struct Graveyard {
    inner: Arc<GraveyardInner>,
}

impl std::fmt::Debug for Graveyard {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Graveyard")
            .field("graveyard_dir", &self.inner.graveyard_dir)
            .field("pending_bytes", &self.pending_bytes())
            .field("failures", &self.failures())
            .field("in_flight", &self.in_flight())
            .finish_non_exhaustive()
    }
}

impl Graveyard {
    /// Creates `<work_directory>/.graveyard` (mode `0700`), sweeps any pre-existing remnants inside
    /// it, and spawns `workers` bounded unlink worker threads.
    ///
    /// # Errors
    ///
    /// Returns [`GraveyardError::Prepare`] if `.graveyard` cannot be created or tightened,
    /// [`GraveyardError::Sweep`] if a pre-existing remnant fails to remove (failing closed on
    /// macOS `0000`/`0200` directories), or [`GraveyardError::SpawnWorker`] if worker threads
    /// cannot be spawned.
    pub async fn open(
        work_directory: impl AsRef<Path>,
        workers: NonZeroUsize,
        pending: Arc<GraveyardPending>,
        sampling: Option<SamplingRegistry>,
        cgroup_cleanup: CgroupCleanup,
    ) -> Result<Self, GraveyardError> {
        let graveyard_dir = work_directory.as_ref().join(GRAVEYARD_DIR);
        let dir_for_init = graveyard_dir.clone();
        let canonical_dir =
            tokio::task::spawn_blocking(move || -> Result<PathBuf, GraveyardError> {
                let private = ensure_private_dir(&dir_for_init).map_err(|source| {
                    GraveyardError::Prepare {
                        path: dir_for_init.clone(),
                        source,
                    }
                })?;
                drop(private);
                let path =
                    fs::canonicalize(&dir_for_init).map_err(|err| GraveyardError::Prepare {
                        path: dir_for_init.clone(),
                        source: gang_os::PathIo::new(
                            "canonicalize graveyard directory",
                            &dir_for_init,
                            err,
                        ),
                    })?;
                sweep_dir_contents(&path)?;
                Ok(path)
            })
            .await
            .map_err(|err| GraveyardError::SpawnWorker(io::Error::other(err)))??;

        let shared = Arc::new(PoolShared {
            pending,
            sampling: Mutex::new(sampling),
            cgroup_cleanup,
            ..PoolShared::default()
        });

        let mut threads = Vec::with_capacity(workers.get());
        for idx in 0..workers.get() {
            let worker_shared = Arc::clone(&shared);
            let handle = thread::Builder::new()
                .name(format!("gang-graveyard-{idx}"))
                .spawn(move || run_unlink_worker(&worker_shared))
                .map_err(GraveyardError::SpawnWorker)?;
            threads.push(handle);
        }

        Ok(Self {
            inner: Arc::new(GraveyardInner {
                graveyard_dir: canonical_dir,
                collision_seq: AtomicU64::new(1),
                shared,
                threads: Mutex::new(threads),
            }),
        })
    }

    /// Returns the `<work>/.graveyard` directory path.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.inner.graveyard_dir
    }

    /// Returns the shared [`GraveyardPending`] byte counter.
    #[must_use]
    pub fn pending(&self) -> &Arc<GraveyardPending> {
        &self.inner.shared.pending
    }

    /// Returns the current sum of reclaimable bytes awaiting removal in `.graveyard`.
    #[must_use]
    pub fn pending_bytes(&self) -> u64 {
        self.inner.shared.pending.pending_bytes()
    }

    /// Returns the cumulative count of graveyard entries whose unlink failed.
    #[must_use]
    pub fn failures(&self) -> u64 {
        self.inner.shared.failures.load(Ordering::Relaxed)
    }

    /// Returns the number of queued or actively unlinking graveyard entries.
    #[must_use]
    pub fn in_flight(&self) -> usize {
        self.inner.shared.in_flight.load(Ordering::Acquire)
    }

    /// Synchronously retires `attempt_dir` (`<work>/<attempt_id>`) into `.graveyard` with one
    /// `rename` syscall, updates [`GraveyardPending`] with `walk_bytes - cas_shared_bytes`, and
    /// enqueues asynchronous unlink onto the bounded worker pool.
    ///
    /// If `attempt_dir` is already absent (`NotFound`), returns `Ok(())` without queuing work.
    ///
    /// # Errors
    ///
    /// Returns [`GraveyardError::InvalidAttemptPath`] if `attempt_dir` has no file name, or
    /// [`GraveyardError::Rename`] if renaming into `.graveyard` fails.
    pub fn retire_attempt(
        &self,
        attempt_dir: &Path,
        walk_bytes: u64,
        cas_shared_bytes: u64,
    ) -> Result<(), GraveyardError> {
        let name = attempt_dir
            .file_name()
            .ok_or_else(|| GraveyardError::InvalidAttemptPath {
                path: attempt_dir.to_path_buf(),
            })?;
        let attempt = name
            .to_str()
            .and_then(|text| AttemptId::try_from(text).ok());
        let Some(dest) = self.move_into_graveyard(attempt_dir, name)? else {
            attempt_processed(&self.inner.shared, attempt.as_ref(), true);
            return Ok(());
        };

        let reclaimable = self
            .inner
            .shared
            .pending
            .enqueue(walk_bytes, cas_shared_bytes);
        self.enqueue(GraveyardJob::Attempt {
            path: dest,
            reclaimable,
            attempt,
        });
        Ok(())
    }

    /// Enqueues an evicted [`TreeCache`](gang_cas::TreeCache) [`EvictedTree`] onto the bounded
    /// unlink pool.
    ///
    /// Every file in a materialized tree is shared with `DiskCas`, so `reclaimable` is `0` and
    /// `DiskCas` `tree_pins` are dropped only after [`EvictedTree::unlink_and_release`] completes.
    pub fn retire_evicted_tree(&self, evicted: EvictedTree) {
        let reclaimable = self
            .inner
            .shared
            .pending
            .enqueue(evicted.walk_bytes(), evicted.cas_shared_bytes());
        self.enqueue(GraveyardJob::Tree {
            evicted,
            reclaimable,
        });
    }

    pub(crate) fn begin_cgroup_retirement<'a>(
        &'a self,
        pool: &'a ActionMemoryPool,
        scope: PathBuf,
    ) -> ScopeRetirement<'a> {
        let mut job = ScopeCleanup {
            path: scope,
            retries_left: self.inner.shared.cgroup_cleanup.max_retries,
            kill_submitted: false,
        };
        if let Err(error) = job.submit_kill() {
            tracing::warn!(cgroup = %job.path.display(), %error, "cannot kill retiring action scope");
        }
        ScopeRetirement {
            graveyard: self,
            pool,
            job: Some(job),
        }
    }

    pub(crate) fn cgroup_cordon_required(&self) -> bool {
        self.inner.shared.queue.lock().cordoning
    }

    pub(crate) async fn cgroup_cordon_requested(&self) {
        self.inner.shared.cgroup_cordon.notified().await;
    }

    /// Replaces the generation-scoped [`SamplingRegistry`] notified as retired attempt
    /// directories finish unlinking.
    pub(crate) fn set_sampling(&self, sampling: Option<SamplingRegistry>) {
        *self.inner.shared.sampling.lock() = sampling;
    }

    /// Waits until every currently queued or active graveyard unlink finishes (or fails and records
    /// its failure).
    pub async fn drain(&self) {
        loop {
            let notified = self.inner.shared.drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.inner.shared.in_flight.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }

    fn enqueue(&self, job: GraveyardJob) {
        self.inner.shared.in_flight.fetch_add(1, Ordering::AcqRel);
        let mut queue = self.inner.shared.queue.lock();
        queue.jobs.push_back(job);
        self.inner.shared.wake.notify_one();
    }

    fn move_into_graveyard(
        &self,
        attempt_dir: &Path,
        name: &OsStr,
    ) -> Result<Option<PathBuf>, GraveyardError> {
        let mut dest = self.inner.graveyard_dir.join(name);
        match rename_with_perm_repair(attempt_dir, &dest) {
            Ok(()) => Ok(Some(dest)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // Only treat as absent when the source itself vanished, not if `.graveyard` vanished.
                if !attempt_dir.exists() && attempt_dir.symlink_metadata().is_err() {
                    return Ok(None);
                }
                Err(GraveyardError::Rename {
                    src: attempt_dir.to_path_buf(),
                    dest,
                    source: error,
                })
            }
            Err(error)
                if error.kind() == io::ErrorKind::AlreadyExists
                    || is_directory_not_empty(&error) =>
            {
                let seq = self.inner.collision_seq.fetch_add(1, Ordering::Relaxed);
                let mut unique = name.to_os_string();
                unique.push(format!("-{seq}"));
                dest = self.inner.graveyard_dir.join(unique);
                match rename_with_perm_repair(attempt_dir, &dest) {
                    Ok(()) => Ok(Some(dest)),
                    Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
                    Err(err) => Err(GraveyardError::Rename {
                        src: attempt_dir.to_path_buf(),
                        dest,
                        source: err,
                    }),
                }
            }
            Err(error) => Err(GraveyardError::Rename {
                src: attempt_dir.to_path_buf(),
                dest,
                source: error,
            }),
        }
    }
}

/// Empties every entry inside `work_directory` (including `.graveyard`) on worker startup.
///
/// # Errors
///
/// Returns [`GraveyardError::Sweep`] if any entry fails to remove (failing closed on macOS
/// `0000`/`0200` directories).
pub(crate) fn sweep_work_root(work_directory: &Path) -> Result<(), GraveyardError> {
    if !work_directory.exists() && work_directory.symlink_metadata().is_err() {
        return Ok(());
    }
    sweep_dir_contents(work_directory)
}

fn sweep_dir_contents(dir: &Path) -> Result<(), GraveyardError> {
    let entries = fs::read_dir(dir).map_err(|source| GraveyardError::Sweep {
        path: dir.to_path_buf(),
        source,
    })?;
    for entry_res in entries {
        let entry = entry_res.map_err(|source| GraveyardError::Sweep {
            path: dir.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        remove_any_path(&path).map_err(|source| GraveyardError::Sweep { path, source })?;
    }
    Ok(())
}

fn remove_any_path(path: &Path) -> io::Result<()> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    if meta.file_type().is_dir() || meta.file_type().is_symlink() {
        remove_dir_optional(path).map_err(|err| err.source)
    } else {
        fs::remove_file(path)
    }
}

fn rename_with_perm_repair(src: &Path, dest: &Path) -> io::Result<()> {
    match fs::rename(src, dest) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
            // Moving a `0555` directory across parents on macOS requires owner write on `src`.
            let _ = grant_owner_write_dir(src);
            fs::rename(src, dest)
        }
        Err(error) => Err(error),
    }
}

fn grant_owner_write_dir(path: &Path) -> io::Result<()> {
    let fd = openat(
        rustix::fs::CWD,
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    fchmod(&fd, PRIVATE_DIR)?;
    Ok(())
}

fn is_directory_not_empty(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::DirectoryNotEmpty
        || error.raw_os_error() == Some(rustix::io::Errno::NOTEMPTY.raw_os_error())
}

fn run_unlink_worker(shared: &PoolShared) {
    loop {
        let job = {
            let mut queue = shared.queue.lock();
            loop {
                let now = Instant::now();
                if let Some(job) = queue.next_job(now) {
                    break job;
                }
                if queue.closed {
                    return;
                }
                if let Some((ready, _)) = queue.scope_retries.front() {
                    let delay = ready.saturating_duration_since(now);
                    shared.wake.wait_for(&mut queue, delay);
                } else {
                    shared.wake.wait(&mut queue);
                }
            }
        };
        if process_job(shared, job) && shared.in_flight.fetch_sub(1, Ordering::AcqRel) == 1 {
            shared.drained.notify_waiters();
        }
    }
}

fn process_job(shared: &PoolShared, job: GraveyardJob) -> bool {
    match job {
        GraveyardJob::Attempt {
            path,
            reclaimable,
            attempt,
        } => {
            let removal = remove_any_path(&path);
            let removed = removal.is_ok();
            if let Err(error) = removal {
                shared.failures.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    path = %path.display(),
                    error = %gang_types::error_chain(&error),
                    "graveyard unlink failed; remnant left until next worker start"
                );
            }
            shared.pending.complete(reclaimable);
            attempt_processed(shared, attempt.as_ref(), removed);
        }
        GraveyardJob::Tree {
            evicted,
            reclaimable,
        } => {
            let path = evicted.path().to_path_buf();
            if let Err(error) = evicted.unlink_and_release() {
                shared.failures.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    path = %path.display(),
                    error = %gang_types::error_chain(&error),
                    "graveyard evicted-tree unlink failed; remnant left until next worker start"
                );
            }
            shared.pending.complete(reclaimable);
        }
        GraveyardJob::Scope(mut job) => {
            let outcome = job.reclaim();
            return finish_cgroup_attempt(shared, job, outcome, Instant::now);
        }
    }
    true
}

fn attempt_processed(shared: &PoolShared, attempt: Option<&AttemptId>, removed: bool) {
    let Some(attempt) = attempt else { return };
    let sampling = shared.sampling.lock().clone();
    if let Some(sampling) = sampling {
        sampling.on_graveyard_processed(attempt);
    }
    tracing::debug!(target: "gang_engine::graveyard", attempt = attempt.as_str(), removed,
        "attempt directory cleanup completed"
    );
}

fn finish_cgroup_attempt(
    shared: &PoolShared,
    mut job: ScopeCleanup,
    outcome: Result<Removal, gang_os::PathIo>,
    now: impl FnOnce() -> Instant,
) -> bool {
    match outcome {
        Ok(Removal::Removed) => {
            let deferred = shared.cgroup_deferred.fetch_add(1, Ordering::Relaxed) + 1;
            tracing::info!(
                cgroup = %job.path.display(),
                cgroup_cleanup_deferred_total = deferred,
                "graveyard removed a deferred action scope"
            );
            return true;
        }
        Ok(Removal::Absent) => return true,
        Ok(Removal::Busy) | Err(_) => {}
    }
    let mut queue = shared.queue.lock();
    if job.retries_left > 0 {
        job.retries_left -= 1;
        queue
            .scope_retries
            .push_back((now() + shared.cgroup_cleanup.retry_interval.get(), job));
        shared.wake.notify_one();
        return false;
    }
    let exhausted = shared.cgroup_exhausted.fetch_add(1, Ordering::Relaxed) + 1;
    if !queue.cordoning {
        queue
            .stuck_scopes
            .retain(|scope| scope.try_exists().unwrap_or(true));
        if job.path.try_exists().unwrap_or(true) && !queue.stuck_scopes.contains(&job.path) {
            queue.stuck_scopes.push(job.path.clone());
        }
        if queue.stuck_scopes.len() >= usize::from(shared.cgroup_cleanup.cordon_limit.get()) {
            queue.cordoning = true;
            shared.cgroup_cordon.notify_one();
        }
    }
    let stuck_cgroups = queue.stuck_scopes.len();
    drop(queue);
    tracing::warn!(
        cgroup = %job.path.display(),
        error = ?outcome.err(),
        cgroup_cleanup_exhausted_total = exhausted,
        stuck_cgroups,
        "action scope reclamation exhausted its retry budget"
    );
    true
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;
    use std::num::{NonZeroU16, NonZeroUsize};
    use std::os::unix::fs::PermissionsExt;
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use futures::FutureExt as _;
    use gang_cas::{DiskCas, ScratchLedger, TreeCache, TreeCacheConfig};
    use gang_config::{DiskEnforcement, DiskTuning, MemoryTuning};
    use gang_reapi::build::bazel::remote::execution::v2::{Directory, FileNode};
    use gang_reapi::to_proto;
    use gang_spi::{BlobStream, CgroupRetryInterval, ContentStore};
    use gang_testkit::TestResult;
    use gang_types::{AttemptId, Digest, Percent};
    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry_sdk::error::OTelSdkResult;
    use opentelemetry_sdk::metrics::data::{
        AggregatedMetrics, MetricData, ResourceMetrics, ScopeMetrics, SumDataPoint,
    };
    use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
    use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
    use tempfile::TempDir;

    use super::*;
    use crate::worker_sampling::{
        AttemptRegistration, SampleProbe, SamplingConfig, SamplingRegistry, WorkerSampler,
        kill_channel,
    };

    fn nz(value: usize) -> NonZeroUsize {
        NonZeroUsize::new(value).expect("non-zero")
    }

    const POLL: NonZeroDuration = NonZeroDuration::from_millis(10);
    const BOUND: Duration = Duration::from_secs(10);

    /// A killed scope that stays populated for `busy_probes` removal probes.
    struct DyingScope {
        path: PathBuf,
        busy_probes: u32,
        probes: u32,
    }

    impl DyingScope {
        fn new(path: impl Into<PathBuf>, busy_probes: u32) -> Self {
            Self {
                path: path.into(),
                busy_probes,
                probes: 0,
            }
        }
    }

    impl ActionScope for DyingScope {
        fn path(&self) -> &Path {
            &self.path
        }

        fn reclaim(&mut self) -> Result<Removal, gang_os::PathIo> {
            self.probes += 1;
            Ok(if self.probes > self.busy_probes {
                Removal::Removed
            } else {
                Removal::Busy
            })
        }
    }

    /// Every counter value and drain histogram the provider exports.
    #[derive(Clone, Default)]
    struct Counters(Arc<Mutex<Exported>>);

    #[derive(Default)]
    struct Exported {
        counters: HashMap<String, u64>,
        /// `(outcome, observations, seconds)` of `gang.worker.action.scope_drain`.
        drains: Vec<(String, u64, f64)>,
    }

    impl Counters {
        fn meter(&self) -> (SdkMeterProvider, Meter) {
            let provider = SdkMeterProvider::builder()
                .with_reader(
                    PeriodicReader::builder(self.clone())
                        .with_interval(Duration::from_hours(1))
                        .build(),
                )
                .build();
            let meter = provider.meter("gang.worker.action");
            (provider, meter)
        }

        fn value(&self, name: &str) -> u64 {
            self.0.lock().counters.get(name).copied().unwrap_or(0)
        }

        fn drains(&self) -> Vec<(String, u64, f64)> {
            self.0.lock().drains.clone()
        }
    }

    impl PushMetricExporter for Counters {
        fn export(&self, metrics: &ResourceMetrics) -> impl Future<Output = OTelSdkResult> + Send {
            let mut exported = self.0.lock();
            for metric in metrics.scope_metrics().flat_map(ScopeMetrics::metrics) {
                match metric.data() {
                    AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                        let total: u64 = sum.data_points().map(SumDataPoint::value).sum();
                        exported.counters.insert(metric.name().to_owned(), total);
                    }
                    AggregatedMetrics::F64(MetricData::Histogram(histogram))
                        if metric.name() == "gang.worker.action.scope_drain" =>
                    {
                        exported.drains = histogram
                            .data_points()
                            .map(|point| {
                                let outcome = point
                                    .attributes()
                                    .find(|attribute| attribute.key.as_str() == "outcome")
                                    .map(|attribute| attribute.value.to_string())
                                    .unwrap_or_default();
                                (outcome, point.count(), point.sum())
                            })
                            .collect();
                    }
                    _ => {}
                }
            }
            std::future::ready(Ok(()))
        }

        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }

        fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
            Ok(())
        }

        fn temporality(&self) -> Temporality {
            Temporality::Cumulative
        }
    }

    /// Polls `drain` while advancing the virtual clock by one probe interval per poll, up to
    /// `limit` of virtual time. `None` means the drain was still pending at the limit.
    fn drive(
        clock: &gang_clock::TestClock,
        drain: impl Future<Output = Result<(), ScopeDrainError>>,
        limit: Duration,
    ) -> Option<Result<(), ScopeDrainError>> {
        let mut drain = std::pin::pin!(drain);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        let mut elapsed = Duration::ZERO;
        loop {
            if let std::task::Poll::Ready(result) = drain.as_mut().poll(&mut context) {
                return Some(result);
            }
            if elapsed >= limit {
                return None;
            }
            clock.advance(POLL.get());
            elapsed += POLL.get();
        }
    }

    #[test]
    fn stragglers_that_die_within_the_bound_do_not_fail_the_drain() -> TestResult {
        let clock = gang_clock::TestClock::default();
        let counters = Counters::default();
        let (provider, meter) = counters.meter();
        // 150 probes at 10ms: a postmaster tearing down shared memory for about 1.5s, ten times
        // the old 150ms completion drain.
        let mut scope = DyingScope::new("/test/actions/1-2-0", 150);

        let drained = drive(
            &clock,
            drain_scope(&mut scope, &meter, BOUND, POLL, &clock),
            BOUND,
        );

        assert!(matches!(drained, Some(Ok(()))), "drain failed: {drained:?}");
        provider.force_flush()?;
        assert_eq!(counters.value("gang.worker.action.stragglers_killed"), 1);
        let [(outcome, observations, seconds)] = counters
            .drains()
            .try_into()
            .map_err(|drains| format!("expected one drain series, got {drains:?}"))?;
        assert_eq!((outcome.as_str(), observations), ("drained", 1));
        assert!(
            (1.4..=1.6).contains(&seconds),
            "a 1.5s teardown was recorded as {seconds}s"
        );
        Ok(())
    }

    #[test]
    fn a_scope_the_kill_empties_at_once_is_not_a_straggler() -> TestResult {
        let clock = gang_clock::TestClock::default();
        let counters = Counters::default();
        let (provider, meter) = counters.meter();
        let mut scope = DyingScope::new("/test/actions/1-2-0", 0);

        let drained = drive(
            &clock,
            drain_scope(&mut scope, &meter, BOUND, POLL, &clock),
            BOUND,
        );

        assert!(matches!(drained, Some(Ok(()))));
        provider.force_flush()?;
        assert_eq!(counters.value("gang.worker.action.stragglers_killed"), 0);
        assert!(
            counters.drains().is_empty(),
            "a scope the kill emptied at once is not a slow drain"
        );
        Ok(())
    }

    #[test]
    fn a_scope_still_populated_at_the_bound_is_a_typed_busy_failure() -> TestResult {
        let clock = gang_clock::TestClock::default();
        let counters = Counters::default();
        let (provider, meter) = counters.meter();
        let mut scope = DyingScope::new("/test/actions/1-2-0", u32::MAX);

        let drained = drive(
            &clock,
            drain_scope(&mut scope, &meter, BOUND, POLL, &clock),
            BOUND * 2,
        );

        let Some(Err(ScopeDrainError::Busy {
            scope: busy,
            timeout,
        })) = &drained
        else {
            return Err(format!("expected a busy scope, got {drained:?}").into());
        };
        assert_eq!(busy.as_path(), Path::new("/test/actions/1-2-0"));
        assert_eq!(*timeout, BOUND);
        provider.force_flush()?;
        assert_eq!(
            counters.value("gang.worker.action.stragglers_killed"),
            0,
            "a scope that never emptied was not killed in time"
        );
        let [(outcome, observations, seconds)] = counters
            .drains()
            .try_into()
            .map_err(|drains| format!("expected one drain series, got {drains:?}"))?;
        assert_eq!((outcome.as_str(), observations), ("timed_out", 1));
        assert!(
            (BOUND.as_secs_f64()..BOUND.as_secs_f64() + 0.02).contains(&seconds),
            "the timed-out drain waited {seconds}s of a {BOUND:?} bound"
        );
        Ok(())
    }

    #[test]
    fn a_failed_probe_is_a_reclaim_failure_not_a_busy_scope() {
        struct Broken;

        impl ActionScope for Broken {
            fn path(&self) -> &Path {
                Path::new("/test/actions/1-2-0")
            }

            fn reclaim(&mut self) -> Result<Removal, gang_os::PathIo> {
                Err(gang_os::PathIo::new(
                    "remove cgroup",
                    self.path(),
                    io::ErrorKind::PermissionDenied.into(),
                ))
            }
        }

        let clock = gang_clock::TestClock::default();
        let meter = global::meter("gang.worker.action");
        let drained = drive(
            &clock,
            drain_scope(&mut Broken, &meter, BOUND, POLL, &clock),
            BOUND,
        );
        assert!(matches!(drained, Some(Err(ScopeDrainError::Reclaim(_)))));
    }

    #[tokio::test]
    async fn beginning_a_retirement_kills_the_scope_before_any_wait() -> TestResult {
        let work = TempDir::new()?;
        let scope = work.path().join("123-456-0");
        fs::create_dir(&scope)?;
        let control = scope.join("cgroup.kill");
        fs::write(&control, "0")?;
        let pool = ActionMemoryPool {
            cgroup: work.path().to_path_buf(),
            capacity: gang_types::NonZeroBytes::gib(1),
            cleanup: CgroupCleanup::default(),
            removal_timeout: BOUND,
            removal_poll: POLL,
            task_scopes: None,
        };
        let graveyard = Graveyard::open(
            work.path(),
            nz(1),
            Arc::new(GraveyardPending::new()),
            None,
            pool.cleanup,
        )
        .await?;

        let retirement = graveyard.begin_cgroup_retirement(&pool, scope);

        assert_eq!(fs::read_to_string(&control)?, "1");
        drop(retirement);
        Ok(())
    }

    #[derive(Clone, Default)]
    struct DrainWarnings(Arc<Mutex<Vec<DrainFields>>>);

    #[derive(Default)]
    struct DrainFields(HashMap<&'static str, String>);

    impl tracing::field::Visit for DrainFields {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name(), format!("{value:?}"));
        }
    }

    impl tracing::Subscriber for DrainWarnings {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            *metadata.level() == tracing::Level::WARN
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            let mut fields = DrainFields::default();
            event.record(&mut fields);
            self.0.lock().push(fields);
        }

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    #[test]
    fn logs_task_snapshot_only_at_busy_removal_deadline() -> TestResult {
        let scope = TempDir::new()?;
        let pid = std::process::id();
        fs::write(scope.path().join("cgroup.threads"), format!("{pid}\n"))?;
        fs::write(scope.path().join("cgroup.procs"), format!("{pid}\n"))?;
        fs::write(
            scope.path().join("cgroup.events"),
            "populated 1\nfrozen 0\n",
        )?;
        let clock = gang_clock::TestClock::default();
        let meter = global::meter("gang.worker.action");
        let warnings = DrainWarnings::default();

        gang_testkit::with_subscriber(warnings.clone(), || -> TestResult {
            let drain = |busy_probes| {
                let mut dying = DyingScope::new(scope.path(), busy_probes);
                drain_scope(&mut dying, &meter, Duration::ZERO, POLL, &clock)
                    .now_or_never()
                    .expect("zero-budget drain completes immediately")
            };
            assert!(drain(0).is_ok());
            assert!(matches!(drain(1), Err(ScopeDrainError::Busy { .. })));
            Ok(())
        })?;

        let events = warnings.0.lock();
        assert_eq!(events.len(), 1);
        let fields = &events[0].0;
        assert_eq!(
            fields.get("cgroup"),
            Some(&scope.path().display().to_string())
        );
        assert_eq!(
            fields.get("timeout"),
            Some(&format!("{:?}", Duration::ZERO))
        );
        let snapshot = fields
            .get("snapshot")
            .ok_or("busy warning has no task snapshot")?;
        assert!(snapshot.contains("partial:"), "{snapshot}");
        for field in ["procs: Some(1)", "populated: Some(true)"] {
            assert!(snapshot.contains(field), "missing {field} in {snapshot}");
        }
        #[cfg(target_os = "linux")]
        for field in [
            format!("pid: {pid}"),
            format!("tid: {pid}"),
            "comm:".into(),
            "state:".into(),
            "wchan:".into(),
            "stack: Some(".into(),
        ] {
            assert!(snapshot.contains(&field), "missing {field} in {snapshot}");
        }
        Ok(())
    }

    #[test]
    fn deferred_scope_does_not_submit_kill_again_after_success() -> TestResult {
        let pool = TempDir::new()?;
        let scope = pool.path().join("123-456-0");
        fs::create_dir(&scope)?;
        let control = scope.join("cgroup.kill");
        fs::write(&control, "0")?;
        let mut job = ScopeCleanup {
            path: scope.clone(),
            retries_left: 1,
            kill_submitted: false,
        };
        assert_eq!(
            job.reclaim().unwrap_err().kind(),
            io::ErrorKind::DirectoryNotEmpty
        );
        assert_eq!(fs::read_to_string(&control)?, "1");
        fs::remove_file(control)?;
        assert_eq!(job.reclaim()?, Removal::Removed);
        assert_eq!(job.reclaim()?, Removal::Absent);
        Ok(())
    }

    #[test]
    fn deferred_counter_only_counts_roots_removed_by_the_graveyard() -> TestResult {
        let tmp = TempDir::new()?;
        let shared = PoolShared::default();
        let scope = tmp.path().join("123-456-0");
        let cleanup = || {
            GraveyardJob::Scope(ScopeCleanup {
                path: scope.clone(),
                retries_left: 0,
                kill_submitted: true,
            })
        };
        assert!(process_job(&shared, cleanup()));
        assert_eq!(shared.cgroup_deferred.load(Ordering::Relaxed), 0);

        fs::create_dir(&scope)?;
        assert!(process_job(&shared, cleanup()));
        assert!(!scope.exists());
        assert_eq!(shared.cgroup_deferred.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[test]
    fn populated_scope_retries_without_blocking_attempt_unlinks() -> TestResult {
        let tmp = TempDir::new()?;
        let shared = PoolShared {
            cgroup_cleanup: CgroupCleanup {
                retry_interval: CgroupRetryInterval::from_units(31),
                max_retries: 1,
                ..CgroupCleanup::default()
            },
            ..PoolShared::default()
        };
        let now = Instant::now();
        let scope = tmp.path().join("123-456-0");
        fs::create_dir(&scope)?;
        let attempt = tmp.path().join("attempt");
        fs::create_dir(&attempt)?;
        shared.queue.lock().jobs.push_back(GraveyardJob::Attempt {
            path: attempt.clone(),
            reclaimable: 0,
            attempt: None,
        });

        let cleanup = ScopeCleanup {
            path: scope.clone(),
            retries_left: shared.cgroup_cleanup.max_retries,
            kill_submitted: true,
        };
        assert!(!finish_cgroup_attempt(
            &shared,
            cleanup,
            Ok(Removal::Busy),
            || now
        ));
        let unlink = shared
            .queue
            .lock()
            .next_job(now)
            .expect("unlink while cgroup waits");
        assert!(process_job(&shared, unlink));
        assert!(!attempt.exists());
        assert!(scope.exists());
        assert!(shared.queue.lock().next_job(now).is_none());
        assert!(
            shared
                .queue
                .lock()
                .next_job(now + Duration::from_millis(30))
                .is_none()
        );

        let retry = shared
            .queue
            .lock()
            .next_job(now + Duration::from_millis(31))
            .expect("due retry");
        assert!(process_job(&shared, retry));
        assert!(!scope.exists());
        assert!(!shared.queue.lock().cordoning);
        assert_eq!(shared.cgroup_exhausted.load(Ordering::Relaxed), 0);
        Ok(())
    }

    #[test]
    fn only_distinct_still_present_exhausted_scopes_cordon_worker() -> TestResult {
        let tmp = TempDir::new()?;
        let shared = PoolShared {
            cgroup_cleanup: CgroupCleanup {
                cordon_limit: NonZeroU16::new(2).unwrap(),
                ..CgroupCleanup::default()
            },
            ..PoolShared::default()
        };
        let now = Instant::now();
        let exhaust = |path: &Path| {
            let job = ScopeCleanup {
                path: path.to_owned(),
                retries_left: 0,
                kill_submitted: true,
            };
            assert!(finish_cgroup_attempt(
                &shared,
                job,
                Ok(Removal::Busy),
                || now
            ));
        };
        let reaped = tmp.path().join("1-1-0");
        fs::create_dir(&reaped)?;
        exhaust(&reaped);
        fs::remove_dir(&reaped)?;
        for index in 0..2 {
            let scope = tmp.path().join(format!("2-1-{index}"));
            fs::create_dir(&scope)?;
            assert!(!shared.queue.lock().cordoning);
            exhaust(&scope);
            exhaust(&scope);
        }
        assert!(shared.queue.lock().cordoning);
        assert_eq!(shared.queue.lock().stuck_scopes.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn instant_rename_credit_accounting_and_drain() -> TestResult {
        let tmp = TempDir::new()?;
        let work = tmp.path().canonicalize()?;
        let pending = Arc::new(GraveyardPending::new());
        let sampling = SamplingRegistry::new(
            gang_config::CpuTuning::default(),
            MemoryTuning::default(),
            DiskTuning::default(),
        );

        let graveyard = Graveyard::open(
            &work,
            nz(2),
            Arc::clone(&pending),
            Some(sampling),
            CgroupCleanup::default(),
        )
        .await?;
        assert!(graveyard.dir().is_dir());

        let attempt_name = "00000000-0000-4000-8000-000000000001";
        let attempt_dir = work.join(attempt_name);
        fs::create_dir_all(attempt_dir.join("work/sub"))?;
        fs::write(attempt_dir.join("work/sub/file.bin"), b"payload-bytes")?;

        graveyard.retire_attempt(&attempt_dir, 10_000, 3_500)?;
        assert!(!attempt_dir.exists(), "rename must be synchronous");
        assert!(graveyard.pending_bytes() <= 6_500);

        graveyard.drain().await;
        assert_eq!(graveyard.pending_bytes(), 0);
        assert_eq!(graveyard.failures(), 0);
        assert!(!graveyard.dir().join(attempt_name).exists());
        Ok(())
    }

    #[tokio::test]
    async fn read_only_and_zero_mode_directory_handling() -> TestResult {
        let tmp = TempDir::new()?;
        let work = tmp.path().canonicalize()?;
        let pending = Arc::new(GraveyardPending::new());
        let graveyard = Graveyard::open(
            &work,
            nz(2),
            Arc::clone(&pending),
            None,
            CgroupCleanup::default(),
        )
        .await?;

        // Read-only (0555) attempt and nested directories must always be repaired and unlinked.
        let ro_attempt = work.join("00000000-0000-4000-8000-000000000010");
        let ro_nested = ro_attempt.join("work/readonly");
        fs::create_dir_all(&ro_nested)?;
        fs::write(ro_nested.join("data"), b"hello")?;
        fs::set_permissions(&ro_nested, fs::Permissions::from_mode(0o555))?;
        fs::set_permissions(&ro_attempt, fs::Permissions::from_mode(0o555))?;

        graveyard.retire_attempt(&ro_attempt, 4_096, 0)?;
        graveyard.drain().await;
        assert!(!ro_attempt.exists());
        assert!(
            !graveyard
                .dir()
                .join("00000000-0000-4000-8000-000000000010")
                .exists()
        );
        assert_eq!(graveyard.pending_bytes(), 0);
        assert_eq!(graveyard.failures(), 0);

        // Chmod 0000 subdirectory: repaired on Linux via /proc/self/fd; fails closed on macOS
        // incrementing `failures` while still decrementing `pending_bytes` and keeping the pool alive.
        let zero_attempt_name = "00000000-0000-4000-8000-000000000011";
        let zero_attempt = work.join(zero_attempt_name);
        let locked = zero_attempt.join("work/locked");
        fs::create_dir_all(&locked)?;
        fs::write(locked.join("secret"), b"abc")?;
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o000))?;

        graveyard.retire_attempt(&zero_attempt, 8_192, 0)?;
        graveyard.drain().await;
        assert_eq!(graveyard.pending_bytes(), 0);

        #[cfg(target_os = "linux")]
        {
            assert_eq!(graveyard.failures(), 0);
            assert!(!graveyard.dir().join(zero_attempt_name).exists());
        }
        #[cfg(target_os = "macos")]
        {
            assert_eq!(graveyard.failures(), 1);
            assert!(graveyard.dir().join(zero_attempt_name).exists());
            // Restore permissions so TempDir cleanup succeeds cleanly.
            fs::set_permissions(
                graveyard.dir().join(zero_attempt_name).join("work/locked"),
                fs::Permissions::from_mode(0o700),
            )?;
        }

        // Subsequent valid attempts continue to unlink cleanly without jamming.
        let follow_up = work.join("00000000-0000-4000-8000-000000000012");
        fs::create_dir_all(&follow_up)?;
        fs::write(follow_up.join("ok"), b"ok")?;
        graveyard.retire_attempt(&follow_up, 512, 0)?;
        graveyard.drain().await;
        assert!(
            !graveyard
                .dir()
                .join("00000000-0000-4000-8000-000000000012")
                .exists()
        );
        assert_eq!(graveyard.pending_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn startup_remnant_sweep_cleans_stale_graveyard_entries() -> TestResult {
        let tmp = TempDir::new()?;
        let work = tmp.path().canonicalize()?;
        let stale_dir = work.join(GRAVEYARD_DIR).join("stale-attempt/sub");
        fs::create_dir_all(&stale_dir)?;
        fs::write(stale_dir.join("leftover"), b"stale")?;
        fs::set_permissions(&stale_dir, fs::Permissions::from_mode(0o555))?;
        fs::write(work.join(GRAVEYARD_DIR).join("stray-file"), b"x")?;

        let pending = Arc::new(GraveyardPending::new());
        let graveyard =
            Graveyard::open(&work, nz(2), pending, None, CgroupCleanup::default()).await?;
        assert!(!work.join(GRAVEYARD_DIR).join("stale-attempt").exists());
        assert!(!work.join(GRAVEYARD_DIR).join("stray-file").exists());
        assert!(graveyard.dir().is_dir());
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn startup_sweeps_inaccessible_overlay_work() -> TestResult {
        let tmp = TempDir::new()?;
        let locked = tmp.path().join(".side_channels/stale/overlay-work/0/work");
        fs::create_dir_all(&locked)?;
        fs::write(locked.join("residue"), b"stale")?;
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o000))?;
        sweep_work_root(tmp.path())?;
        assert!(!tmp.path().join(".side_channels").exists());
        Ok(())
    }

    #[tokio::test]
    async fn evicted_tree_releases_cas_pins_only_after_unlink() -> TestResult {
        let tmp = TempDir::new()?;
        let root = tmp.path().canonicalize()?;
        let work = root.join("work");
        let cas_dir = root.join("cas");
        let trees_dir = root.join("trees");

        let pending = Arc::new(GraveyardPending::new());
        let graveyard = Graveyard::open(
            &work,
            nz(1),
            Arc::clone(&pending),
            None,
            CgroupCleanup::default(),
        )
        .await?;
        let cas = DiskCas::open(&cas_dir, 1024 * 1024, ScratchLedger::new(root.clone())).await?;

        let blob1 = Bytes::from_static(b"tree-one-blob-content");
        let digest1 = Digest::from_bytes(&blob1);
        cas.write(digest1, BlobStream::from_bytes(blob1)).await?;

        let blob2 = Bytes::from_static(b"tree-two-blob-content");
        let digest2 = Digest::from_bytes(&blob2);
        cas.write(digest2, BlobStream::from_bytes(blob2)).await?;

        let dir1 = Directory {
            files: vec![FileNode {
                name: "f1.txt".to_owned(),
                digest: Some(to_proto(&digest1)?),
                is_executable: false,
                node_properties: None,
            }],
            ..Default::default()
        };
        let tree1_digest = Digest::from_bytes(&prost::Message::encode_to_vec(&dir1));

        let dir2 = Directory {
            files: vec![FileNode {
                name: "f2.txt".to_owned(),
                digest: Some(to_proto(&digest2)?),
                is_executable: false,
                node_properties: None,
            }],
            ..Default::default()
        };
        let tree2_digest = Digest::from_bytes(&prost::Message::encode_to_vec(&dir2));

        let tree_map = HashMap::from([(tree1_digest, dir1), (tree2_digest, dir2)]);

        let graveyard_hook = graveyard.clone();
        let trees = TreeCache::open_with_evict_hook(
            &trees_dir,
            Some(graveyard.dir().to_path_buf()),
            cas.clone(),
            TreeCacheConfig {
                min_files: 1,
                max_trees: 1,
                tree_pin_percent: Percent::from_percent(100),
                ..TreeCacheConfig::default()
            },
            move |evicted| graveyard_hook.retire_evicted_tree(evicted),
        )
        .await?;

        let lease1 = trees
            .get_or_materialize(tree1_digest, &tree_map)
            .await?
            .ok_or("tree1 materialized")?;
        assert_eq!(cas.tree_pinned_bytes(), digest1.size());
        drop(lease1);

        // Materializing tree2 evicts tree1 into graveyard via `retire_evicted_tree`.
        let lease2 = trees
            .get_or_materialize(tree2_digest, &tree_map)
            .await?
            .ok_or("tree2 materialized")?;

        graveyard.drain().await;
        assert_eq!(graveyard.pending_bytes(), 0);
        assert_eq!(graveyard.failures(), 0);
        // Only tree2's blob remains tree-pinned; tree1's pins were released after unlink.
        assert_eq!(cas.tree_pinned_bytes(), digest2.size());
        // No `tree-*` directory should remain in `.graveyard`.
        let remaining: Vec<_> = fs::read_dir(graveyard.dir())?.collect::<Result<_, _>>()?;
        assert!(remaining.is_empty(), "graveyard not empty: {remaining:?}");
        drop(lease2);
        Ok(())
    }

    struct DummyProbe;
    impl SampleProbe for DummyProbe {
        fn read_attempt_cgroup_path(&self, _side_channel_dir: &Path) -> Option<PathBuf> {
            None
        }
        fn read_attempt_cgroup(&self, _cgroup: &Path) -> crate::AttemptCgroupSample {
            crate::AttemptCgroupSample::default()
        }
        fn read_attempt_disk(&self, _attempt_dir: &Path) -> Option<u64> {
            Some(500)
        }
        fn read_memory_pool(&self, _pool_cgroup: &Path) -> crate::MemoryPoolSample {
            crate::MemoryPoolSample::default()
        }
        fn read_disk_space(&self, _work_dir: &Path) -> Option<gang_scheduler::DiskSample> {
            Some(gang_scheduler::DiskSample {
                free_bytes: 1_000,
                total_bytes: 100_000,
                graveyard_pending_bytes: 0,
            })
        }
    }

    #[tokio::test]
    async fn notifies_quiescence_gate_when_retired_attempt_unlinks() -> TestResult {
        let tmp = TempDir::new()?;
        let work = tmp.path().canonicalize()?;
        let pending = Arc::new(GraveyardPending::new());

        let disk_tuning = DiskTuning {
            enforcement: DiskEnforcement::Pressure,
            pressure_kill_after: gang_types::NonZeroDuration::from_millis(1),
            ..DiskTuning::default()
        };
        let mut sampler = WorkerSampler::new(
            SamplingConfig {
                cpu: gang_config::CpuTuning::default(),
                physical_cpu_millicores: 4_000,
                memory: MemoryTuning::default(),
                disk: disk_tuning,
                memory_pool: None,
                work_directory: work.clone(),
                disk_per_instance_bytes: 100_000,
            },
            DummyProbe,
        );
        let registry = sampler.registry();
        let graveyard = Graveyard::open(
            &work,
            nz(2),
            pending,
            Some(registry.clone()),
            CgroupCleanup::default(),
        )
        .await?;

        let attempt = AttemptId::try_new("00000000-0000-4000-8000-000000000099")?;
        let attempt_dir = work.join(attempt.as_str());
        fs::create_dir_all(&attempt_dir)?;

        let (tx, _rx) = kill_channel();
        let guard = registry.register(AttemptRegistration {
            attempt: attempt.clone(),
            attempt_dir: attempt_dir.clone(),
            side_channel_dir: work.join(".side_channels").join(attempt.as_str()),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 0,
            reserved_disk_bytes: 100,
            kill: tx,
        });
        assert_eq!(sampler.sample_disk_attempts().len(), 0);
        // Trigger disk pressure kill so quiescence waits for both victim removal and graveyard.
        let t0 = gang_clock::Tick::ORIGIN;
        assert_eq!(sampler.poll_disk_pressure(t0), None);
        let victim = sampler.poll_disk_pressure(t0 + Duration::from_millis(5));
        assert_eq!(victim, Some(attempt));
        assert!(!registry.is_quiescence_settled());

        drop(guard);
        assert!(!registry.is_quiescence_settled());

        graveyard.retire_attempt(&attempt_dir, 1_000, 0)?;
        graveyard.drain().await;
        assert!(registry.is_quiescence_settled());
        Ok(())
    }
}
