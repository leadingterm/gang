//! A recording action-limits double: it logs every call, fails one chosen step, and reports what it was asked.

use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use gang_spi::{
    ActionLimits, ActionLimitsPort, ActionMemoryPool, ActionScope, ActionUsage, PortError,
};
use gang_types::Bytes;
use parking_lot::Mutex;

use crate::CallLog;

/// The join link a [`RecordingLimits`] launches actions through by default.
const DEFAULT_JOIN_LINK: &str = "/test/bin/gang-join";

/// The scope directory a [`RecordingLimits`] names by default, passed to the join link.
const DEFAULT_SCOPE_DIR: &str = "/test/actions/scope";

/// One step of the action-limits lifecycle, which a [`RecordingLimits`] can be told to fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitsStep {
    /// [`ActionLimitsPort::prepare`].
    Prepare,
    /// [`ActionLimitsPort::enter`].
    Enter,
    /// [`ActionLimitsPort::leave`].
    Leave,
    /// [`ActionLimitsPort::reap_worker`].
    Reap,
}

/// What a [`RecordingLimits`] has been asked, shared by its clones.
#[derive(Debug, Default)]
struct Record {
    entered: Vec<ActionLimits>,
    observed: Vec<usize>,
    reaped: Vec<u32>,
    reserve: Option<Bytes>,
}

/// The scope a [`RecordingLimits`] creates: it holds the launcher the double hands out.
#[derive(Debug, Default)]
pub struct RecordedScope {
    /// The command prefix that starts a process inside the scope.
    launcher: Box<[OsString]>,
}

impl ActionScope for RecordedScope {
    fn launcher(&self) -> &[OsString] {
        &self.launcher
    }

    fn memory_cgroup(&self) -> Option<PathBuf> {
        None
    }
}

/// An action-limits double that logs each call to a [`CallLog`], reports a fixed usage, and can
/// fail one step. Clones share what they were asked. Each scope it creates launches through the
/// join link and the scope directory.
#[derive(Clone)]
pub struct RecordingLimits {
    log: CallLog,
    failing: Option<LimitsStep>,
    observe: Option<Arc<dyn Fn() -> usize + Send + Sync>>,
    record: Arc<Mutex<Record>>,
    launcher: Box<[OsString]>,
    oom_kills: u64,
    memory_pool: Option<ActionMemoryPool>,
}

impl RecordingLimits {
    /// Creates a double that logs into `log` and succeeds at every step. Its `leave` reports a peak
    /// memory of 4096 bytes and a CPU time of 7 milliseconds.
    #[must_use]
    pub fn new(log: &CallLog) -> Self {
        Self {
            log: log.clone(),
            failing: None,
            observe: None,
            record: Arc::default(),
            oom_kills: 0,
            memory_pool: None,
            launcher: [
                OsString::from(DEFAULT_JOIN_LINK),
                OsString::from(DEFAULT_SCOPE_DIR),
            ]
            .into(),
        }
    }

    /// Reports `count` kernel OOM kills when leaving the scope.
    #[must_use]
    pub fn with_oom_kills(mut self, count: u64) -> Self {
        self.oom_kills = count;
        self
    }

    /// Returns the configured pool from preparation.
    #[must_use]
    pub fn with_memory_pool(mut self, pool: ActionMemoryPool) -> Self {
        self.memory_pool = Some(pool);
        self
    }

    /// The reserve passed to the most recent preparation.
    #[must_use]
    pub fn prepared_reserve(&self) -> Option<Bytes> {
        self.record.lock().reserve
    }

    /// Makes `step` return an error after it is logged. Every other step still succeeds.
    #[must_use]
    pub fn failing(mut self, step: LimitsStep) -> Self {
        self.failing = Some(step);
        self
    }

    /// Makes each `prepare` also record `observe()`, the value the test wants to see at that point.
    #[must_use]
    pub fn observing_prepare(
        mut self,
        observe: impl Fn() -> usize + Send + Sync + 'static,
    ) -> Self {
        self.observe = Some(Arc::new(observe));
        self
    }

    /// The limits of every `enter` call, in the order they were made.
    #[must_use]
    pub fn entered(&self) -> Vec<ActionLimits> {
        self.record.lock().entered.clone()
    }

    /// The value `observe` returned at each `prepare`, in the order the calls were made.
    #[must_use]
    pub fn observed_at_prepare(&self) -> Vec<usize> {
        self.record.lock().observed.clone()
    }

    /// The creator pid of each `reap_worker` call, including failed calls.
    #[must_use]
    pub fn reaped(&self) -> Vec<u32> {
        self.record.lock().reaped.clone()
    }

    /// The error `step` returns: an error when it is the failing step, success otherwise.
    fn outcome(&self, step: LimitsStep) -> Result<(), PortError> {
        if self.failing == Some(step) {
            return Err(PortError::backend("limits step failed"));
        }
        Ok(())
    }
}

impl ActionLimitsPort for RecordingLimits {
    type Scope = RecordedScope;

    async fn prepare(&self, reserve: Bytes) -> Result<Option<ActionMemoryPool>, PortError> {
        self.log.record("limits.prepare");
        self.record.lock().reserve = Some(reserve);
        if let Some(observe) = &self.observe {
            let value = observe();
            self.record.lock().observed.push(value);
        }
        self.outcome(LimitsStep::Prepare)?;
        Ok(self.memory_pool.clone())
    }

    async fn enter(
        &self,
        limits: &ActionLimits,
        pool: Option<&Path>,
        publish: impl FnOnce(&Path) -> io::Result<()> + Send,
    ) -> Result<RecordedScope, PortError> {
        self.log.record("limits.enter");
        self.record.lock().entered.push(*limits);
        self.outcome(LimitsStep::Enter)?;
        if pool.is_some() {
            publish(Path::new(DEFAULT_SCOPE_DIR)).map_err(PortError::backend)?;
        }
        Ok(RecordedScope {
            launcher: self.launcher.clone(),
        })
    }

    async fn leave(&self, _scope: RecordedScope) -> Result<ActionUsage, PortError> {
        self.log.record("limits.leave");
        self.outcome(LimitsStep::Leave)?;
        Ok(ActionUsage {
            peak_memory: Some(Bytes::new(4096)),
            cpu_time: Duration::from_millis(7),
            oom_kills: Some(self.oom_kills),
        })
    }

    async fn reap_worker(&self, creator: u32, _pool: &Path) -> Result<(), PortError> {
        self.log.record("limits.reap_worker");
        self.record.lock().reaped.push(creator);
        self.outcome(LimitsStep::Reap)
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::num::NonZeroU32;
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use gang_spi::{ActionLimits, ActionLimitsPort, ActionMemoryPool, ActionScope, ActionUsage};
    use gang_types::{Bytes, NonZeroBytes};

    use super::{DEFAULT_JOIN_LINK, DEFAULT_SCOPE_DIR, LimitsStep, RecordedScope, RecordingLimits};
    use crate::{CallLog, TestResult, must_ready as ready};

    const CALLS: [&str; 3] = ["limits.prepare", "limits.enter", "limits.leave"];

    fn sample_limits(cpus: u32, memory: u64) -> ActionLimits {
        ActionLimits {
            cpu_count: NonZeroU32::new(cpus),
            memory: NonZeroBytes::new(Bytes::new(memory)),
            cpu_weight: None,
        }
    }

    /// Runs the three steps in lifecycle order and reports which of them succeeded.
    async fn run_lifecycle(limits: &RecordingLimits) -> Vec<bool> {
        let mut outcomes = vec![limits.prepare(Bytes::new(12345)).await.is_ok()];
        outcomes.push(
            limits
                .enter(&sample_limits(2, 1024), None, |_| Ok(()))
                .await
                .is_ok(),
        );
        outcomes.push(limits.leave(RecordedScope::default()).await.is_ok());
        outcomes
    }

    #[test]
    fn lifecycle_calls_are_logged_in_order() {
        let log = CallLog::default();
        let limits = RecordingLimits::new(&log);

        let outcomes = ready(run_lifecycle(&limits));

        assert_eq!((outcomes, log.calls()), (vec![true; 3], CALLS.to_vec()));
    }

    #[test]
    fn prepare_records_reserve_and_returns_configured_pool() -> TestResult {
        let pool = ActionMemoryPool {
            cgroup: "/test/actions".into(),
            capacity: NonZeroBytes::new(Bytes::new(7_654_321)).expect("nonzero capacity"),
            cleanup: gang_spi::CgroupCleanup::default(),
            completion_drain: Duration::from_secs(1),
            removal_poll: gang_types::NonZeroDuration::from_millis(10),
            task_scopes: None,
        };
        let limits = RecordingLimits::new(&CallLog::default()).with_memory_pool(pool.clone());
        let prepared = ready(limits.prepare(Bytes::new(12345)))?.ok_or("missing action pool")?;
        assert_eq!(prepared.cgroup, pool.cgroup);
        assert_eq!(prepared.capacity, pool.capacity);
        assert_eq!(limits.prepared_reserve(), Some(Bytes::new(12345)));
        Ok(())
    }

    #[test]
    fn failing_step_fails_only_that_call_after_logging_it() {
        let cases = [
            (LimitsStep::Prepare, [false, true, true]),
            (LimitsStep::Enter, [true, false, true]),
            (LimitsStep::Leave, [true, true, false]),
        ];
        for (step, expected) in cases {
            let log = CallLog::default();
            let limits = RecordingLimits::new(&log).failing(step);

            let outcomes = ready(run_lifecycle(&limits));

            assert_eq!(
                (outcomes, log.calls()),
                (expected.to_vec(), CALLS.to_vec()),
                "failing {step:?}"
            );
        }
    }

    #[test]
    fn entered_reports_the_limits_of_every_enter_in_order() -> TestResult {
        let log = CallLog::default();
        let limits = RecordingLimits::new(&log);
        let first = sample_limits(1, 1024);
        let second = sample_limits(4, 4096);

        ready(limits.enter(&first, None, |_| Ok(())))?;
        ready(limits.enter(&second, None, |_| Ok(())))?;

        assert_eq!(limits.entered(), [first, second]);
        Ok(())
    }

    #[test]
    fn reap_calls_are_logged_and_counted_across_clones_even_on_failure() {
        let log = CallLog::default();
        let limits = RecordingLimits::new(&log).failing(LimitsStep::Reap);
        assert!(ready(limits.clone().reap_worker(10, Path::new("/pool"))).is_err());
        assert!(ready(limits.reap_worker(20, Path::new("/pool"))).is_err());
        assert_eq!(limits.reaped(), [10, 20]);
        assert_eq!(log.calls(), ["limits.reap_worker", "limits.reap_worker"]);
    }

    #[test]
    fn enter_returns_a_scope_launching_through_the_default_join_command() -> TestResult {
        let log = CallLog::default();
        let limits = RecordingLimits::new(&log);

        let scope = ready(limits.enter(&sample_limits(1, 1024), None, |_| Ok(())))?;

        assert_eq!(
            scope.launcher(),
            [
                OsString::from(DEFAULT_JOIN_LINK),
                OsString::from(DEFAULT_SCOPE_DIR)
            ]
        );
        Ok(())
    }

    #[test]
    fn observed_at_prepare_records_the_probe_value_of_each_prepare() -> TestResult {
        let probe = Arc::new(AtomicUsize::new(1));
        let reading = Arc::clone(&probe);
        let log = CallLog::default();
        let limits =
            RecordingLimits::new(&log).observing_prepare(move || reading.load(Ordering::Relaxed));

        ready(limits.prepare(Bytes::new(12345)))?;
        probe.store(2, Ordering::Relaxed);
        ready(limits.prepare(Bytes::new(12345)))?;

        assert_eq!(limits.observed_at_prepare(), [1, 2]);
        Ok(())
    }

    #[test]
    fn leave_reports_the_fixed_usage() -> TestResult {
        let log = CallLog::default();
        let usage = ready(RecordingLimits::new(&log).leave(RecordedScope::default()))?;

        assert_eq!(
            usage,
            ActionUsage {
                peak_memory: Some(Bytes::new(4096)),
                cpu_time: Duration::from_millis(7),
                oom_kills: Some(0),
            }
        );
        Ok(())
    }
}
