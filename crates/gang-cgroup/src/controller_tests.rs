//! Behaviour of the cgroup [`Controller`] against the in-memory [`TestTree`]: preparing the
//! worker's leaf, creating actions' scopes with their limits, and tearing scopes down again.

use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use gang_clock::{Clock, TestClock};
use gang_spi::{ActionLimits, ActionScope};
use gang_types::{Bytes, CpuWeight, NonZeroBytes, NonZeroDuration};

use crate::config::{CgroupConfig, CpuPeriod, Delegation};
use crate::controller::{CgroupScope, Controller};
use crate::errors::CgroupError;
use crate::fs::{CPU_WEIGHT, Cgroupfs, PROCS};
use crate::join::enter_scope;
use crate::test_tree::{OWN_START, TestTree};

/// The type the tests drive: the controller on the in-memory tree with a test clock.
type TestController = Controller<TestTree, Arc<TestClock>>;

/// The subtree the worker process is started in.
const SUBTREE: &str = "system/gang-worker";
/// The controllers the delegated subtree offers in most tests.
const DELEGATED: [&str; 4] = ["cpu", "memory", "pids", "io"];
/// The controllers the actions are given.
const ENABLED: [&str; 3] = ["cpu", "memory", "pids"];
/// The `gang-join` link the controllers are built with.
const JOIN: &str = "/work/bin/gang-join";
/// Non-default memory reserved outside the action pool.
const RESERVE: u64 = 512 * 1024 * 1024;

/// Polls `future` to completion, advancing `clock` by `step` each time it is pending, and returns
/// its output with the number of advances. The wakers are never used: the future is polled again
/// after every advance.
fn settled<T>(clock: &TestClock, step: Duration, future: impl Future<Output = T>) -> (T, u32) {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let mut advances = 0;
    loop {
        if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return (output, advances);
        }
        clock.advance(step);
        advances += 1;
    }
}

fn subtree() -> PathBuf {
    PathBuf::from(SUBTREE)
}

fn worker() -> PathBuf {
    Path::new(SUBTREE).join("worker")
}

fn actions() -> PathBuf {
    Path::new(SUBTREE).join("actions")
}

fn delegated() -> TestTree {
    TestTree::new(SUBTREE, &DELEGATED)
}

/// The removal poll interval of the default configuration.
fn default_poll_interval() -> Duration {
    CgroupConfig::default().removal_poll_interval.get()
}

fn controller(tree: TestTree) -> TestController {
    controller_with(tree, CgroupConfig::default())
}

fn controller_with(tree: TestTree, config: CgroupConfig) -> TestController {
    Controller::new(
        tree,
        Arc::new(TestClock::default()),
        config,
        PathBuf::from(JOIN),
    )
}

fn limits(cpu_count: Option<u32>, memory: Option<u64>) -> ActionLimits {
    ActionLimits {
        cpu_count: cpu_count.map(|count| NonZeroU32::new(count).expect("non-zero cpu count")),
        memory: memory.and_then(|bytes| NonZeroBytes::new(Bytes::new(bytes))),
        cpu_weight: None,
    }
}

/// The trimmed content of an interface file of `cgroup`, `None` when the file does not exist.
fn trimmed(tree: &TestTree, cgroup: &Path, file: &str) -> Option<String> {
    tree.file(cgroup, file).map(|value| value.trim().to_owned())
}

/// The cgroup of `scope`, relative to the cgroup root.
fn scope_path(scope: &CgroupScope) -> PathBuf {
    scope.cgroup.clone()
}

#[tokio::test]
async fn prepare_moves_process_into_worker_leaf_and_enables_controllers() {
    let controller = controller(delegated());

    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    assert_eq!(controller.fs.member(), worker());
    assert!(controller.fs.exists(&actions()));
    assert_eq!(controller.fs.enabled(&subtree()), ENABLED);
    assert_eq!(controller.fs.enabled(&actions()), ENABLED);
    assert_eq!(
        trimmed(&controller.fs, &worker(), "cpu.weight").as_deref(),
        Some("1000")
    );
    assert_eq!(
        trimmed(&controller.fs, &actions(), "cpu.weight").as_deref(),
        Some("1000")
    );
}
#[tokio::test]
async fn prepare_configures_pool_and_returns_page_rounded_capacity() {
    let tree = delegated().with_memtotal_kib(10_000).with_page_size(8_192);
    tree.set_memory_max(&subtree(), "9000000");
    tree.set_memory_max(Path::new("system"), "7000000");
    let config = CgroupConfig {
        swap_max: Bytes::new(234_567),
        ..CgroupConfig::default()
    };
    let controller = controller_with(tree, config);
    let pool = controller
        .prepare(Bytes::new(12_345))
        .await
        .expect("prepare");
    let requested = 7_000_000_u64 - 12_345;
    let rounded = requested.div_ceil(8_192) * 8_192;

    assert_eq!(
        controller.fs.memory_max_writes(),
        vec![(actions(), requested.to_string())]
    );
    assert_eq!(
        trimmed(&controller.fs, &actions(), "memory.max"),
        Some(rounded.to_string())
    );
    assert_eq!(
        trimmed(&controller.fs, &actions(), "memory.swap.max").as_deref(),
        Some("234567")
    );
    assert_eq!(
        trimmed(&controller.fs, &actions(), "memory.oom.group").as_deref(),
        Some("0")
    );
    assert_eq!(pool.cgroup, controller.fs.absolute(&actions()));
    assert_eq!(Some(pool.capacity), NonZeroBytes::new(Bytes::new(rounded)));
}

#[tokio::test]
async fn prepare_uses_smallest_of_physical_memory_and_all_visible_ancestors() {
    for (ram_kib, root, parent, subtree_limit, effective) in [
        (5_000, None, "max", "max", 5_120_000),
        (10_000, None, "6000000", "8000000", 6_000_000),
        (10_000, None, "8000000", "6000000", 6_000_000),
        (10_000, Some("4000000"), "8000000", "6000000", 4_000_000),
    ] {
        let tree = delegated().with_memtotal_kib(ram_kib);
        if let Some(root) = root {
            tree.set_memory_max(Path::new(""), root);
        }
        tree.set_memory_max(Path::new("system"), parent);
        tree.set_memory_max(&subtree(), subtree_limit);
        let controller = controller(tree);
        let pool = controller
            .prepare(Bytes::new(123_456))
            .await
            .expect("prepare");
        assert_eq!(
            controller.fs.memory_max_writes(),
            vec![(actions(), (effective - 123_456_u64).to_string())]
        );
        assert_eq!(
            Some(pool.capacity),
            NonZeroBytes::new(Bytes::new(effective - 123_456))
        );
    }
}

#[tokio::test]
async fn prepare_rejects_reserve_equal_to_or_above_effective_memory() {
    for reserve in [6_000_000, 6_000_001] {
        let tree = delegated().with_memtotal_kib(10_000);
        tree.set_memory_max(Path::new("system"), "6000000");
        let controller = controller(tree);
        let error = controller.prepare(Bytes::new(reserve)).await.unwrap_err();
        assert!(
            matches!(error, CgroupError::ReserveTooLarge { reserve: actual, effective: 6_000_000 } if actual == reserve),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "memory reserve {reserve} bytes must be less than effective memory 6000000 bytes"
            )
        );
    }
}

#[tokio::test]
async fn prepare_is_repeatable_from_worker_leaf() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("first prepare");

    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("second prepare");

    assert_eq!(controller.fs.member(), worker());
    assert_eq!(controller.fs.enabled(&subtree()), ENABLED);
    assert_eq!(controller.fs.enabled(&actions()), ENABLED);
}

#[tokio::test]
async fn prepare_fails_without_moving_when_subtree_lacks_a_controller() {
    let controller = controller(TestTree::new(SUBTREE, &["cpu", "memory", "io"]));

    let error = controller.prepare(Bytes::new(RESERVE)).await.unwrap_err();

    assert!(
        matches!(
            error,
            CgroupError::MissingController {
                controller: "pids",
                ..
            }
        ),
        "{error:?}"
    );
    assert_eq!(controller.fs.member(), subtree());
}

#[tokio::test]
async fn prepare_in_root_cgroup_fails_without_delegated_subtree() {
    let controller = controller(TestTree::new("", &DELEGATED));

    let error = controller.prepare(Bytes::new(RESERVE)).await.unwrap_err();

    assert!(
        matches!(error, CgroupError::NoDelegatedSubtree),
        "{error:?}"
    );
    assert_eq!(controller.fs.member(), Path::new(""));
}

#[tokio::test]
async fn prepare_fails_without_moving_when_subtree_is_not_delegated() {
    let controller = controller(delegated().undelegated());

    let error = controller.prepare(Bytes::new(RESERVE)).await.unwrap_err();

    assert!(
        matches!(error, CgroupError::NotDelegated { .. }),
        "{error:?}"
    );
    assert_eq!(controller.fs.member(), subtree());
    assert!(!controller.fs.exists(&worker()));
    assert!(!controller.fs.exists(&actions()));
}

#[tokio::test]
async fn prepare_trusts_an_undelegated_subtree_when_configured() {
    let config = CgroupConfig {
        delegation: Delegation::Trusted,
        ..CgroupConfig::default()
    };
    let controller = controller_with(delegated().undelegated(), config);

    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    assert_eq!(controller.fs.member(), worker());
    assert!(controller.fs.exists(&actions()));
}

#[tokio::test]
async fn prepare_fails_when_kernel_lacks_cgroup_kill() {
    let controller = controller(delegated().without_kernel_file("cgroup.kill"));

    let error = controller.prepare(Bytes::new(RESERVE)).await.unwrap_err();

    assert!(
        matches!(error, CgroupError::MissingKernelFeature { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn missing_memory_peak_does_not_prevent_prepare_or_usage() {
    let controller = controller(delegated().without_kernel_file("memory.peak"));
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let scope = controller
        .enter(&limits(Some(3), Some(123_456)))
        .expect("enter");

    let usage = controller.leave(scope).await.expect("leave");

    assert_eq!(usage.peak_memory, None);
}

#[test]
fn prepare_removes_scopes_left_by_previous_worker() {
    let previous = controller(delegated());
    let (prepared, _) = settled(
        &previous.clock,
        default_poll_interval(),
        previous.prepare(Bytes::new(RESERVE)),
    );
    prepared.expect("prepare previous worker");
    let stale = scope_path(&previous.enter(&limits(None, None)).expect("enter"));
    previous.fs.populate(&stale, 2);
    previous
        .fs
        .set_process_start(std::process::id(), Some(OWN_START + 1));
    let replacement = controller(previous.fs);
    assert!(replacement.fs.exists(&stale));
    assert!(replacement.fs.killed().is_empty());

    let (result, pauses) = settled(
        &replacement.clock,
        default_poll_interval(),
        replacement.prepare(Bytes::new(RESERVE)),
    );

    result.expect("prepare replacement worker in the same subtree");
    assert!(!replacement.fs.exists(&stale));
    assert_eq!(replacement.fs.killed(), [stale]);
    assert_eq!(pauses, 2);
}

#[test]
fn prepare_fails_when_a_stale_scope_never_empties() {
    let config = CgroupConfig {
        removal_timeout: Duration::from_millis(3),
        removal_poll_interval: NonZeroDuration::from_millis(1),
        ..CgroupConfig::default()
    };
    let step = config.removal_poll_interval.get();
    let tree = delegated();
    let stale = actions().join("99992-1-0");
    tree.mkdir_all(&stale);
    tree.populate(&stale, u32::MAX);
    let controller = controller_with(tree, config);

    let (result, _pauses) = settled(
        &controller.clock,
        step,
        controller.prepare(Bytes::new(RESERVE)),
    );

    let error = result.unwrap_err();
    assert!(
        matches!(error, CgroupError::StillPopulated { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn enter_creates_scope_with_requested_limits() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    let scope = controller
        .enter(&limits(Some(2), Some(1 << 30)))
        .expect("enter");

    let cgroup = scope_path(&scope);
    let tree = &controller.fs;
    assert_eq!(cgroup.parent(), Some(actions().as_path()));
    assert_eq!(trimmed(tree, &cgroup, "memory.max").as_deref(), Some("max"));
    assert_eq!(
        trimmed(tree, &cgroup, "memory.oom.group").as_deref(),
        Some("1")
    );
    assert_eq!(
        trimmed(tree, &cgroup, "cpu.max").as_deref(),
        Some("200000 100000")
    );
    assert_eq!(trimmed(tree, &cgroup, "pids.max").as_deref(), Some("4096"));
}

#[tokio::test]
async fn enter_honours_configured_pids_and_period() {
    let config = CgroupConfig {
        max_pids: NonZeroU32::new(8).expect("non-zero pids"),
        cpu_period: CpuPeriod::try_new(Duration::from_millis(10)).expect("valid cpu period"),
        ..CgroupConfig::default()
    };
    let controller = controller_with(delegated(), config);
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    let scope = controller
        .enter(&limits(Some(2), Some(1 << 30)))
        .expect("enter");

    let cgroup = scope_path(&scope);
    let tree = &controller.fs;
    assert_eq!(trimmed(tree, &cgroup, "memory.max").as_deref(), Some("max"));
    assert_eq!(trimmed(tree, &cgroup, "pids.max").as_deref(), Some("8"));
    assert_eq!(
        trimmed(tree, &cgroup, "cpu.max").as_deref(),
        Some("20000 10000")
    );
}

#[tokio::test]
async fn enter_always_sets_oom_group_for_a_scope() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let scope = controller
        .enter(&limits(Some(3), Some(123_456)))
        .expect("enter");

    assert_eq!(
        trimmed(&controller.fs, &scope_path(&scope), "memory.oom.group").as_deref(),
        Some("1")
    );
}

#[tokio::test]
async fn enter_without_requested_limits_writes_no_memory_or_cpu_maximum() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    let scope = controller.enter(&limits(None, None)).expect("enter");

    let cgroup = scope_path(&scope);
    let tree = &controller.fs;
    assert_eq!(trimmed(tree, &cgroup, "memory.max").as_deref(), Some("max"));
    assert_eq!(trimmed(tree, &cgroup, "cpu.max"), None);
    assert_eq!(
        trimmed(tree, &cgroup, "memory.oom.group").as_deref(),
        Some("1")
    );
    assert_eq!(trimmed(tree, &cgroup, "pids.max").as_deref(), Some("4096"));
}

#[tokio::test]
async fn prepare_applies_swap_to_the_pool_not_the_action_scope() {
    let config = CgroupConfig {
        swap_max: Bytes::new(1 << 20),
        ..CgroupConfig::default()
    };
    let controller = controller_with(delegated(), config);
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    assert_eq!(
        trimmed(&controller.fs, &actions(), "memory.swap.max").as_deref(),
        Some("1048576")
    );
    let scope = controller
        .enter(&limits(Some(2), Some(1 << 30)))
        .expect("enter");
    assert!(
        controller
            .fs
            .memory_max_writes()
            .iter()
            .all(|(path, _)| path != &scope_path(&scope))
    );
}

#[tokio::test]
async fn prepare_without_swap_accounting_still_applies_the_pool_limit() {
    let controller = controller(delegated().without_kernel_file("memory.swap.max"));
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    assert_eq!(trimmed(&controller.fs, &actions(), "memory.swap.max"), None);
    assert_ne!(
        trimmed(&controller.fs, &actions(), "memory.max").as_deref(),
        Some("max")
    );
}

#[tokio::test]
async fn enter_before_prepare_fails_and_creates_nothing() {
    let controller = controller(delegated());

    let error = controller.enter(&limits(None, None)).unwrap_err();

    assert!(
        matches!(error, CgroupError::NotPrepared { .. }),
        "{error:?}"
    );
    assert_eq!(controller.fs.member(), subtree());
    assert!(!controller.fs.exists(&actions()));
}

#[tokio::test]
async fn enter_failing_to_apply_limits_leaves_process_and_no_scope() {
    let controller = controller(delegated().reject_writes_of("pids.max"));
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    let error = controller
        .enter(&limits(Some(2), Some(1 << 30)))
        .unwrap_err();

    assert!(matches!(error, CgroupError::Io { .. }), "{error:?}");
    assert_eq!(controller.fs.member(), worker());
    assert!(
        controller
            .fs
            .children(&actions())
            .expect("children")
            .is_empty()
    );
}

#[tokio::test]
async fn a_scope_name_collision_is_an_error_not_a_takeover() {
    static SERIAL: AtomicU64 = AtomicU64::new(0);
    let controller = controller(delegated()).with_serial(&SERIAL);
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let existing = actions().join(format!("{}-{OWN_START}-0", std::process::id()));
    controller.fs.mkdir_all(&existing);

    let error = controller.enter(&limits(None, None)).unwrap_err();

    assert!(matches!(error, CgroupError::Io { .. }), "{error:?}");
    assert_eq!(controller.fs.member(), worker());
    assert!(controller.fs.exists(&existing));
    assert!(controller.fs.killed().is_empty());
}

#[tokio::test]
async fn enter_sweeps_scopes_of_dead_creators_only() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let dead = actions().join("99999-1-1");
    let populated = actions().join("99998-1-1");
    let live = actions().join("99996-2000-1");
    let foreign = actions().join("not-a-scope");
    controller.fs.mkdir_all(&dead);
    controller.fs.mkdir_all(&populated);
    controller.fs.populate(&populated, 2);
    controller.fs.mkdir_all(&live);
    controller.fs.populate(&live, 1);
    controller.fs.set_process_start(99_996, Some(2_000));
    controller.fs.mkdir_all(&foreign);

    let before = controller.clock.monotonic();
    let scope = controller.enter(&limits(None, None));

    let _scope = scope.expect("enter");
    assert!(!controller.fs.exists(&dead));
    assert!(controller.fs.exists(&populated));
    assert!(controller.fs.killed().contains(&populated));
    assert_eq!(controller.clock.monotonic(), before);
    assert!(controller.fs.exists(&live));
    assert!(controller.fs.exists(&foreign));
}

#[tokio::test]
async fn a_dead_creators_scope_that_never_empties_does_not_block_enter() {
    let config = CgroupConfig {
        removal_timeout: Duration::from_millis(3),
        removal_poll_interval: NonZeroDuration::from_millis(1),
        ..CgroupConfig::default()
    };
    let controller = controller_with(delegated(), config);
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let stale = actions().join("99993-1-0");
    controller.fs.mkdir_all(&stale);
    controller.fs.populate(&stale, u32::MAX);

    let before = controller.clock.monotonic();
    let scope = controller.enter(&limits(None, None));

    let _scope = scope.expect("enter");
    assert_eq!(controller.clock.monotonic(), before);
    assert!(controller.fs.killed().contains(&stale));
    assert!(controller.fs.exists(&stale));
}

#[tokio::test]
async fn a_stale_scope_that_never_empties_does_not_delay_enter_or_leave() {
    let config = CgroupConfig {
        removal_timeout: Duration::from_millis(3),
        removal_poll_interval: NonZeroDuration::from_millis(1),
        ..CgroupConfig::default()
    };
    let controller = controller_with(delegated(), config);
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let stale = actions().join("99992-1-0");
    controller.fs.mkdir_all(&stale);
    controller.fs.populate(&stale, u32::MAX);
    let before = controller.clock.monotonic();

    let scope = controller.enter(&limits(None, None));
    let scope = scope.expect("enter");
    controller.leave(scope).await.expect("leave");
    assert_eq!(controller.clock.monotonic(), before);
    assert!(controller.fs.exists(&stale));
    assert!(controller.fs.killed().contains(&stale));
}

#[tokio::test]
async fn a_stale_scope_that_empties_later_is_removed_by_the_next_sweep() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let stale = actions().join("99991-1-0");
    controller.fs.mkdir_all(&stale);
    controller.fs.populate(&stale, u32::MAX);

    let scope = controller.enter(&limits(None, None)).expect("enter");
    assert!(controller.fs.exists(&stale));
    assert!(controller.fs.killed().contains(&stale));

    controller.fs.populate(&stale, 0);
    controller.leave(scope).await.expect("leave");

    assert!(!controller.fs.exists(&stale));
}

#[tokio::test]
async fn leave_reports_usage_and_removes_the_scope() {
    let controller = controller(
        delegated()
            .with_peak_memory(123_456)
            .with_cpu_micros(2_500_000)
            .with_memory_events("low 0\noom_kill 3\n"),
    );
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let scope = controller.enter(&limits(None, None)).expect("enter");
    let cgroup = scope_path(&scope);

    let usage = controller.leave(scope).await.expect("leave");

    assert_eq!(usage.peak_memory, Some(Bytes::new(123_456)));
    assert_eq!(usage.cpu_time, Duration::from_millis(2500));
    assert_eq!(usage.oom_kills, 3);
    assert_eq!(controller.fs.member(), worker());
    assert!(!controller.fs.exists(&cgroup));
    assert!(controller.fs.killed().contains(&cgroup));
}

#[tokio::test]
async fn leave_handles_missing_and_malformed_oom_counts() {
    for text in ["oom_kill 0\n", "low 1\n"] {
        let controller = controller(delegated().with_memory_events(text));
        controller
            .prepare(Bytes::new(RESERVE))
            .await
            .expect("prepare");
        let scope = controller.enter(&limits(None, None)).expect("enter");
        assert_eq!(controller.leave(scope).await.expect("leave").oom_kills, 0);
    }
    let missing = controller(delegated().without_kernel_file("memory.events"));
    missing.prepare(Bytes::new(RESERVE)).await.expect("prepare");
    let scope = missing.enter(&limits(None, None)).expect("enter");
    assert_eq!(missing.leave(scope).await.expect("leave").oom_kills, 0);

    for text in ["oom_kill invalid\n", "oom_kill\n"] {
        let controller = controller(delegated().with_memory_events(text));
        controller
            .prepare(Bytes::new(RESERVE))
            .await
            .expect("prepare");
        let scope = controller.enter(&limits(None, None)).expect("enter");
        let path = scope_path(&scope);
        assert!(matches!(
            controller.leave(scope).await,
            Err(CgroupError::Malformed {
                what: "memory.events",
                ..
            })
        ));
        assert!(!controller.fs.exists(&path));
    }
}

#[tokio::test]
async fn leave_preserves_usage_when_a_killed_scope_stays_populated() {
    let controller = controller(delegated().with_deaths_after_kill(1_000_000));
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let scope = controller.enter(&limits(None, None)).expect("enter");
    let cgroup = scope_path(&scope);

    controller
        .fs
        .write(&cgroup, "memory.peak", "987654")
        .expect("set accounted usage");
    let (usage, pauses) = settled(
        &controller.clock,
        default_poll_interval(),
        controller.leave(scope),
    );
    assert_eq!(pauses, 15);
    let usage = usage.expect("retain final usage");
    assert_eq!(usage.peak_memory, Some(Bytes::new(987_654)));
    assert_eq!(controller.fs.member(), worker());
    assert!(controller.fs.exists(&cgroup));
    assert!(controller.fs.killed().contains(&cgroup));
    let next = controller.enter(&limits(None, None)).expect("next scope");
    assert_ne!(scope_path(&next), cgroup);
    assert!(controller.fs.exists(&cgroup));
}

#[tokio::test]
async fn leave_removes_a_scope_that_drains_within_the_completion_window() {
    let config = CgroupConfig {
        removal_poll_interval: NonZeroDuration::from_millis(10),
        ..CgroupConfig::default()
    };
    let controller = controller_with(delegated().with_deaths_after_kill(3), config);
    controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    let scope = controller.enter(&limits(None, None)).unwrap();
    let path = scope_path(&scope);
    let (usage, pauses) = settled(
        &controller.clock,
        default_poll_interval(),
        controller.leave(scope),
    );
    usage.unwrap();
    assert_eq!(pauses, 3);
    assert!(!controller.fs.exists(&path));
}

#[tokio::test]
async fn empty_scope_with_busy_removal_defers_at_the_configured_deadline() {
    let controller = controller_with(
        delegated(),
        CgroupConfig {
            removal_timeout: Duration::from_millis(23),
            removal_poll_interval: NonZeroDuration::from_millis(100),
            ..CgroupConfig::default()
        },
    );
    controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    let scope = controller.enter(&limits(None, None)).unwrap();
    let path = scope_path(&scope);
    controller.fs.reject_scope_removal(&path);
    let before = controller.clock.monotonic();
    let (usage, _) = settled(
        &controller.clock,
        Duration::from_millis(1),
        controller.leave(scope),
    );
    assert!(usage.is_ok(), "EBUSY must not discard usage: {usage:?}");
    assert_eq!(
        controller
            .clock
            .monotonic()
            .saturating_duration_since(before),
        Duration::from_millis(23)
    );
    assert!(controller.fs.exists(&path));
}

#[tokio::test]
async fn failed_cpu_boost_does_not_discard_usage() {
    let controller = controller(delegated());
    controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    let scope = controller.enter(&limits(None, None)).unwrap();
    let path = scope_path(&scope);
    controller.fs.reject_write(CPU_WEIGHT);
    controller.leave(scope).await.unwrap();
    assert!(controller.fs.killed().contains(&path));
    assert!(!controller.fs.exists(&path));
}

#[tokio::test]
async fn leave_cannot_defer_when_the_kill_was_not_submitted() {
    let controller = controller(delegated().reject_writes_of("cgroup.kill"));
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let scope = controller.enter(&limits(None, None)).expect("enter");
    let cgroup = scope_path(&scope);

    controller.fs.write(&cgroup, CPU_WEIGHT, "20").unwrap();
    controller.fs.populate(&cgroup, u32::MAX);
    let error = controller.leave(scope).await.unwrap_err();
    assert!(
        matches!(&error, CgroupError::Io { source, .. } if source.kind() == std::io::ErrorKind::PermissionDenied),
        "{error:?}"
    );
    assert_eq!(controller.fs.member(), worker());
    assert!(controller.fs.exists(&cgroup));
    assert_eq!(
        trimmed(&controller.fs, &cgroup, CPU_WEIGHT).as_deref(),
        Some("20")
    );
}

#[tokio::test]
async fn reaper_boosts_to_gate_before_waiting_for_population_to_clear() {
    let controller = controller(delegated());
    controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    let abandoned = actions().join("99992-1-0");
    controller.fs.mkdir_all(&abandoned);
    controller.fs.write(&abandoned, CPU_WEIGHT, "20").unwrap();
    controller
        .fs
        .write(&abandoned, "memory.high", "4096")
        .unwrap();
    controller.fs.populate(&abandoned, 2);

    let mut reap = std::pin::pin!(controller.reap_abandoned(99_992));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(reap.as_mut().poll(&mut context).is_pending());

    assert!(controller.fs.killed().contains(&abandoned));
    assert_eq!(
        trimmed(&controller.fs, &abandoned, CPU_WEIGHT).as_deref(),
        Some("1000")
    );
    assert_eq!(
        trimmed(&controller.fs, &abandoned, "memory.high").as_deref(),
        Some("4096")
    );
    let (result, _) = settled(&controller.clock, Duration::from_millis(10), reap);
    result.unwrap();
    assert!(!controller.fs.exists(&abandoned));
}

#[tokio::test]
async fn leave_removes_cgroups_the_action_created_inside_its_scope() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let scope = controller.enter(&limits(None, None)).expect("enter");
    let cgroup = scope_path(&scope);
    let grandchild = cgroup.join("child").join("grandchild");
    controller.fs.mkdir_all(&grandchild);

    controller.leave(scope).await.expect("leave");

    assert!(!controller.fs.exists(&cgroup.join("child")));
    assert!(!controller.fs.exists(&grandchild));
    assert!(!controller.fs.exists(&cgroup));
}

#[tokio::test]
async fn leave_cleans_up_when_usage_cannot_be_read() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let scope = controller.enter(&limits(None, None)).expect("enter");
    let cgroup = scope_path(&scope);
    controller
        .fs
        .write(&cgroup, "memory.peak", "garbage")
        .expect("overwrite memory.peak");

    let error = controller.leave(scope).await.unwrap_err();

    assert!(error.to_string().contains("memory.peak"), "{error}");
    assert_eq!(controller.fs.member(), worker());
    assert!(!controller.fs.exists(&cgroup));
    assert!(controller.fs.killed().contains(&cgroup));
}

#[tokio::test]
async fn successive_enter_leave_cycles_use_distinct_scope_names() {
    static SERIAL: AtomicU64 = AtomicU64::new(0);
    let controller = controller(delegated()).with_serial(&SERIAL);
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    let first = controller.enter(&limits(None, None)).expect("first enter");
    let first_cgroup = scope_path(&first);
    controller.leave(first).await.expect("first leave");

    let second = controller.enter(&limits(None, None)).expect("second enter");
    let second_cgroup = scope_path(&second);
    controller.leave(second).await.expect("second leave");

    let pid = std::process::id();
    assert_eq!(first_cgroup, actions().join(format!("{pid}-{OWN_START}-0")));
    assert_eq!(
        second_cgroup,
        actions().join(format!("{pid}-{OWN_START}-1"))
    );
}

#[tokio::test]
async fn controllers_on_separate_trees_draw_scope_names_from_one_serial() {
    let first = controller(delegated());
    let second = controller(delegated());
    first
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("first prepare");
    second
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("second prepare");

    let first_scope = first.enter(&limits(None, None)).expect("first enter");
    let first_cgroup = scope_path(&first_scope);
    let second_scope = second.enter(&limits(None, None)).expect("second enter");
    let second_cgroup = scope_path(&second_scope);

    assert_ne!(first_cgroup.file_name(), second_cgroup.file_name());
}

#[tokio::test]
async fn reap_waits_for_abandoned_populated_scope_and_removes_descendants() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let abandoned = actions().join("99997-1-1");
    let descendant = abandoned.join("child").join("grandchild");
    controller.fs.mkdir_all(&descendant);
    controller.fs.populate(&abandoned, 2);

    let (result, pauses) = settled(
        &controller.clock,
        default_poll_interval(),
        controller.reap_abandoned(99_997),
    );

    result.expect("reap abandoned");
    assert_eq!(pauses, 2);
    assert!(controller.fs.killed().contains(&abandoned));
    assert!(!controller.fs.exists(&abandoned));
    assert!(!controller.fs.exists(&descendant));
}

#[tokio::test]
async fn reap_leaves_live_creators_scopes_untouched() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let live = actions().join("99994-7-0");
    controller.fs.mkdir_all(&live);
    controller.fs.set_process_start(99_994, Some(7));
    controller.fs.populate(&live, 2);

    controller
        .reap_abandoned(99_994)
        .await
        .expect("reap abandoned");

    assert!(controller.fs.exists(&live));
    assert!(!controller.fs.killed().contains(&live));
}

#[tokio::test]
async fn reap_counts_a_scope_a_racing_reaper_removed_as_removed() {
    let stale = actions().join("99998-1-0");
    let controller = controller(delegated().removed_by_a_racing_reaper(&stale));
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    controller.fs.mkdir_all(&stale);
    controller.fs.populate(&stale, 2);

    controller
        .reap_abandoned(99_998)
        .await
        .expect("a scope another reaper removed counts as removed");

    assert!(!controller.fs.exists(&stale));
}

#[tokio::test]
async fn reap_fails_after_timeout_when_abandoned_scope_never_empties() {
    let config = CgroupConfig {
        removal_timeout: Duration::from_millis(3),
        removal_poll_interval: NonZeroDuration::from_millis(1),
        ..CgroupConfig::default()
    };
    let step = config.removal_poll_interval.get();
    let controller = controller_with(delegated(), config);
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let abandoned = actions().join("99992-1-0");
    controller.fs.mkdir_all(&abandoned);
    controller.fs.populate(&abandoned, u32::MAX);

    let (result, pauses) = settled(&controller.clock, step, controller.reap_abandoned(99_992));

    assert!(matches!(result, Err(CgroupError::StillPopulated { .. })));
    assert_eq!(pauses, 3);
    assert!(controller.fs.killed().contains(&abandoned));
    assert!(controller.fs.exists(&abandoned));
}

#[tokio::test]
async fn reap_treats_zombie_creator_as_gone() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let abandoned = actions().join("99993-7-0");
    controller.fs.mkdir_all(&abandoned);
    controller.fs.set_process_start(99_993, Some(7));
    controller.fs.set_zombie(99_993);

    controller
        .reap_abandoned(99_993)
        .await
        .expect("reap abandoned");

    assert!(controller.fs.killed().contains(&abandoned));
    assert!(!controller.fs.exists(&abandoned));
}

#[tokio::test]
async fn reap_leaves_other_gone_creators_scopes_untouched() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let target = actions().join("99996-1-0");
    let other = actions().join("99995-1-0");
    controller.fs.mkdir_all(&target);
    controller.fs.mkdir_all(&other);

    controller
        .reap_abandoned(99_996)
        .await
        .expect("reap abandoned");

    assert!(!controller.fs.exists(&target));
    assert!(controller.fs.killed().contains(&target));
    assert!(controller.fs.exists(&other));
    assert!(!controller.fs.killed().contains(&other));
}

#[tokio::test]
async fn reap_removes_scopes_whose_creator_pid_was_reused() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let abandoned = actions().join("99991-7-0");
    controller.fs.mkdir_all(&abandoned);
    controller.fs.set_process_start(99_991, Some(8));

    controller
        .reap_abandoned(99_991)
        .await
        .expect("reap abandoned");

    assert!(controller.fs.killed().contains(&abandoned));
    assert!(!controller.fs.exists(&abandoned));
}

#[tokio::test]
async fn leave_sweeps_scopes_of_dead_creators() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let scope = controller.enter(&limits(None, None)).expect("enter");
    let vanished = actions().join("99997-1-1");
    controller.fs.mkdir_all(&vanished);

    controller.leave(scope).await.expect("leave");

    assert!(!controller.fs.exists(&vanished));
    assert!(controller.fs.killed().contains(&vanished));
}

#[tokio::test]
async fn a_scope_whose_creator_pid_was_reused_by_another_process_is_swept() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let stale = actions().join("99995-1-0");
    controller.fs.mkdir_all(&stale);
    controller.fs.set_process_start(99_995, Some(2));

    let _scope = controller.enter(&limits(None, None)).expect("enter");

    assert!(!controller.fs.exists(&stale));
    assert!(controller.fs.killed().contains(&stale));
}

#[tokio::test]
async fn a_scope_of_a_live_creator_is_never_swept() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let live = actions().join("99994-7-0");
    controller.fs.mkdir_all(&live);
    controller.fs.set_process_start(99_994, Some(7));

    let _scope = controller.enter(&limits(None, None)).expect("enter");

    assert!(controller.fs.exists(&live));
    assert!(controller.fs.killed().is_empty());
}

#[tokio::test]
async fn enter_fails_when_the_process_start_time_is_unknown() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    controller.fs.set_process_start(std::process::id(), None);

    let error = controller.enter(&limits(None, None)).unwrap_err();

    assert!(
        matches!(error, CgroupError::ProcessStart { .. }),
        "{error:?}"
    );
    assert_eq!(controller.fs.member(), worker());
    assert!(
        controller
            .fs
            .children(&actions())
            .expect("children")
            .is_empty()
    );
}

#[tokio::test]
async fn scope_names_carry_the_creator_start_time() {
    static SERIAL: AtomicU64 = AtomicU64::new(0);
    let controller = controller(delegated()).with_serial(&SERIAL);
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    controller
        .fs
        .set_process_start(std::process::id(), Some(4_242));

    let scope = controller.enter(&limits(None, None)).expect("enter");

    let pid = std::process::id();
    assert_eq!(scope_path(&scope), actions().join(format!("{pid}-4242-0")));
}

/// The caller stays in the worker leaf after `enter`: the scope's `cgroup.procs` is never written
/// here, because the sandbox's first process joins the scope through the launcher.
#[tokio::test]
async fn enter_never_moves_the_caller() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    let _scope = controller.enter(&limits(None, None)).expect("enter");

    assert_eq!(controller.fs.member(), worker());
}

/// The trampoline started through the launcher joins the scope `enter` created, wherever the
/// cgroup filesystem is mounted and whatever the trampoline's working directory.
#[tokio::test]
async fn the_launcher_joins_the_scope_enter_created() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let scope = controller.enter(&limits(None, None)).expect("enter");

    let [join, directory] = scope.launcher() else {
        panic!(
            "the launcher is the join link and the scope: {:?}",
            scope.launcher()
        );
    };
    enter_scope(Path::new(directory)).expect("the trampoline joins the scope");

    assert_eq!(join, JOIN);
    assert_eq!(
        trimmed(&controller.fs, &scope_path(&scope), PROCS),
        Some(std::process::id().to_string())
    );
}

#[tokio::test]
async fn leave_right_after_enter_removes_the_scope() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    let scope = controller.enter(&limits(None, None)).expect("enter");
    let cgroup = scope_path(&scope);

    controller.leave(scope).await.expect("leave");

    assert!(!controller.fs.exists(&cgroup));
    assert_eq!(controller.fs.member(), worker());
}

#[tokio::test]
async fn prepare_fails_if_sibling_cpu_weight_cannot_be_written() {
    let controller = controller(delegated().reject_writes_of("cpu.weight"));

    let error = controller.prepare(Bytes::new(RESERVE)).await.unwrap_err();

    assert!(matches!(error, CgroupError::Io { .. }), "{error:?}");
}

#[tokio::test]
async fn enter_writes_cpu_weight_only_when_requested() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    let unconstrained = controller.enter(&limits(None, None)).expect("enter");
    assert_eq!(
        trimmed(&controller.fs, &scope_path(&unconstrained), "cpu.weight"),
        None
    );
    controller.leave(unconstrained).await.expect("leave");

    for (weight, expected) in [
        (CpuWeight::GATE, "1000"),
        (CpuWeight::INTERACTIVE, "100"),
        (CpuWeight::BACKGROUND, "20"),
    ] {
        let scope = controller
            .enter(&ActionLimits {
                cpu_weight: Some(weight),
                ..limits(None, None)
            })
            .expect("enter");
        assert_eq!(
            trimmed(&controller.fs, &scope_path(&scope), "cpu.weight").as_deref(),
            Some(expected)
        );
        controller.leave(scope).await.expect("leave");
    }
}
