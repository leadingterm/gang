//! Behaviour of the cgroup [`Controller`] against the in-memory [`TestTree`]: preparing the
//! worker's leaf, creating actions' scopes with their limits, and reclaiming worker pools.

use std::num::NonZeroU32;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use gang_clock::TestClock;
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
    action_root().join(format!("actions-{}-{OWN_START}-0", std::process::id()))
}

fn action_root() -> PathBuf {
    subtree().join("actions")
}

fn delegated() -> TestTree {
    TestTree::new(SUBTREE, &DELEGATED)
}

/// The removal poll interval of the default configuration.
fn default_poll_interval() -> Duration {
    CgroupConfig::default().removal_poll_interval.get()
}

fn controller(tree: impl Into<Arc<TestTree>>) -> TestController {
    controller_with(tree, CgroupConfig::default())
}

fn controller_with(tree: impl Into<Arc<TestTree>>, config: CgroupConfig) -> TestController {
    Controller::new(
        tree.into(),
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
    assert_eq!(controller.fs.enabled(&action_root()), ENABLED);
    assert_eq!(controller.fs.enabled(&actions()), ENABLED);
    assert_eq!(
        trimmed(&controller.fs, &worker(), "cpu.weight").as_deref(),
        Some("1000")
    );
    assert_eq!(
        trimmed(&controller.fs, &action_root(), "cpu.weight").as_deref(),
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
async fn prepare_bounds_an_attempts_scope_drain_by_the_removal_timeout() {
    let config = CgroupConfig {
        removal_timeout: Duration::from_secs(3),
        ..CgroupConfig::default()
    };
    let pool = controller_with(delegated(), config)
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    assert_eq!(pool.removal_timeout, Duration::from_secs(3));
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

/// A level without `memory.max` imposes no limit, wherever it is: the effective memory falls back
/// to physical memory, as the shared limit walk of `gang-os` reads it.
#[tokio::test]
async fn levels_without_a_memory_limit_leave_physical_memory_effective() {
    let tree = delegated().with_memtotal_kib(10_000);
    let controller = controller(tree);
    let error = controller
        .prepare(Bytes::new(10_240_000))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            CgroupError::ReserveTooLarge {
                effective: 10_240_000,
                ..
            }
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn memory_high_below_memory_max_limits_the_effective_memory() {
    let tree = delegated().with_memtotal_kib(10_000);
    tree.set_memory_max(Path::new("system"), "9000000");
    tree.set_memory_high(Path::new("system"), "5000000");
    let controller = controller(tree);
    let error = controller.prepare(Bytes::new(5_000_000)).await.unwrap_err();
    assert!(
        matches!(
            error,
            CgroupError::ReserveTooLarge {
                effective: 5_000_000,
                ..
            }
        ),
        "{error:?}"
    );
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
async fn prepare_clears_a_previous_workers_swap_limit_from_the_stable_root() {
    let tree = delegated();
    tree.mkdir_all(&action_root());
    let controller = controller(tree);
    controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    assert_eq!(
        trimmed(&controller.fs, &action_root(), "memory.swap.max").as_deref(),
        Some("max")
    );
    controller
        .fs
        .write(&action_root(), "memory.swap.max", "0")
        .unwrap();
    controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    assert_eq!(
        trimmed(&controller.fs, &action_root(), "memory.swap.max").as_deref(),
        Some("max")
    );
    assert_eq!(
        trimmed(&controller.fs, &actions(), "memory.swap.max").as_deref(),
        Some("0")
    );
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
        .enter(
            &limits(Some(3), Some(123_456)),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
        .expect("enter");

    let usage = controller.leave(&scope).expect("leave");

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
    let root = previous.fs.absolute(&action_root());
    let original_root = std::fs::File::open(&root).unwrap();
    let stale = scope_path(
        &previous
            .enter(
                &limits(None, None),
                &previous.fs.absolute(&actions()),
                |_| Ok(()),
            )
            .expect("enter"),
    );
    previous.fs.populate(&actions(), 2);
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
    assert_eq!(
        std::fs::metadata(root).unwrap().ino(),
        original_root.metadata().unwrap().ino()
    );
    assert!(!replacement.fs.exists(&stale));
    assert_eq!(replacement.fs.killed(), [actions()]);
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
    let stale = action_root().join("actions-99992-1-0");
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
async fn prepare_accepts_a_dead_pool_that_the_previous_guardian_already_reaped() {
    let stale = action_root().join("actions-99992-1-0");
    let tree = delegated().removed_by_a_racing_reaper(&stale);
    tree.mkdir_all(&stale.join("scope"));
    let controller = controller(tree);

    controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    assert!(!controller.fs.exists(&stale));
    assert!(controller.fs.exists(&actions()));
}

#[test]
fn prepare_does_not_treat_an_empty_but_busy_stale_pool_as_removed() {
    let config = CgroupConfig {
        removal_timeout: Duration::from_millis(3),
        removal_poll_interval: NonZeroDuration::from_millis(1),
        ..CgroupConfig::default()
    };
    let stale = action_root().join("actions-99992-1-0");
    let tree = delegated();
    tree.mkdir_all(&stale);
    tree.reject_scope_removal(&stale);
    let controller = controller_with(tree, config);

    let (result, pauses) = settled(
        &controller.clock,
        Duration::from_millis(1),
        controller.prepare(Bytes::new(RESERVE)),
    );
    assert!(matches!(result, Err(CgroupError::StillPopulated { cgroup, .. }) if cgroup == stale));
    assert_eq!(pauses, 3);
    assert!(controller.fs.exists(&stale));
}

#[tokio::test]
async fn enter_creates_scope_with_requested_limits() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    let scope = controller
        .enter(
            &limits(Some(2), Some(1 << 30)),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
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
        .enter(
            &limits(Some(2), Some(1 << 30)),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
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
        .enter(
            &limits(Some(3), Some(123_456)),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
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

    let scope = controller
        .enter(
            &limits(None, None),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
        .expect("enter");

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
        .enter(
            &limits(Some(2), Some(1 << 30)),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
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
    let pool = controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    assert_eq!(trimmed(&controller.fs, &actions(), "memory.swap.max"), None);
    assert_ne!(
        trimmed(&controller.fs, &actions(), "memory.max").as_deref(),
        Some("max")
    );
    let scope = controller
        .enter(&limits(Some(2), Some(1 << 30)), &pool.cgroup, |_| Ok(()))
        .expect("an action can start without swap accounting");
    assert!(controller.fs.exists(&scope_path(&scope)));
}

#[tokio::test]
async fn enter_before_prepare_fails_and_creates_nothing() {
    let controller = controller(delegated());

    let error = controller
        .enter(
            &limits(None, None),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
        .unwrap_err();

    assert!(
        matches!(error, CgroupError::NotPrepared { .. }),
        "{error:?}"
    );
    assert_eq!(controller.fs.member(), subtree());
    assert!(!controller.fs.exists(&actions()));
}

#[tokio::test]
async fn prepare_restores_unlimited_worker_tasks_after_a_lazy_run() {
    let controller = controller(delegated());
    let pool = controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    pool.task_scopes
        .unwrap()
        .enforce_worker_tasks(std::num::NonZeroU32::new(700).unwrap())
        .unwrap();
    let pool = controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    assert_eq!(
        trimmed(&controller.fs, &worker(), "pids.max").as_deref(),
        Some("max")
    );
    let scopes = pool.task_scopes.unwrap();
    assert_eq!(scopes.action_tasks.get(), 4096);
}

#[tokio::test]
async fn task_ceiling_rejects_a_write_that_does_not_take_effect() {
    let controller = controller(delegated().discard_writes_of("pids.max"));
    let pool = controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    let scopes = pool.task_scopes.unwrap();
    let error = scopes
        .enforce_worker_tasks(NonZeroU32::new(700).unwrap())
        .unwrap_err();
    let gang_spi::PortError::Backend(source) = error else {
        panic!("{error:?}")
    };
    assert!(matches!(
        source.downcast_ref::<CgroupError>(),
        Some(CgroupError::WorkerTaskReadback { ceiling: 700 })
    ));
}

#[tokio::test]
async fn task_ceiling_rejects_a_tighter_ancestor_or_too_many_live_tasks() {
    let controller = controller(delegated());
    let pool = controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    let scopes = pool.task_scopes.unwrap();
    let limit = std::num::NonZeroU32::new(700).unwrap();
    let ancestor_limit = controller.fs.absolute(&subtree()).join("pids.max");
    let live = controller.fs.absolute(&worker()).join("pids.current");
    std::fs::write(&ancestor_limit, "699").unwrap();
    let error = scopes.enforce_worker_tasks(limit).unwrap_err();
    let gang_spi::PortError::Config(source) = error else {
        panic!("{error:?}")
    };
    assert!(matches!(
        source.downcast_ref::<CgroupError>(),
        Some(CgroupError::AncestorTasks {
            limit: 699,
            required: 700,
            ..
        })
    ));
    std::fs::write(ancestor_limit, "700").unwrap();
    std::fs::write(&live, "701").unwrap();
    let error = scopes.enforce_worker_tasks(limit).unwrap_err();
    let gang_spi::PortError::Config(source) = error else {
        panic!("{error:?}")
    };
    assert!(matches!(
        source.downcast_ref::<CgroupError>(),
        Some(CgroupError::LiveWorkerTasks {
            current: 701,
            ceiling: 700
        })
    ));
    assert_eq!(
        controller.fs.read(&worker(), "pids.max").unwrap().trim(),
        "max"
    );
    std::fs::write(live, "700").unwrap();
    scopes.enforce_worker_tasks(limit).unwrap();
    assert_eq!(
        trimmed(&controller.fs, &worker(), "pids.max").as_deref(),
        Some("700")
    );
}

#[tokio::test]
async fn enter_failing_to_apply_limits_leaves_published_scope_for_reaping() {
    let controller = controller(delegated().reject_writes_of("pids.max"));
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    let error = controller
        .enter(
            &limits(Some(2), Some(1 << 30)),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
        .unwrap_err();

    assert!(matches!(error, CgroupError::Io { .. }), "{error:?}");
    assert_eq!(controller.fs.member(), worker());
    assert_eq!(
        controller.fs.children(&actions()).expect("children").len(),
        1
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
    controller.fs.populate(&existing, u32::MAX);

    let mut published = false;
    let error = controller
        .enter(
            &limits(None, None),
            &controller.fs.absolute(&actions()),
            |_| {
                published = true;
                Ok(())
            },
        )
        .unwrap_err();

    assert!(
        matches!(error, CgroupError::Io { ref source, .. }
        if source.kind() == std::io::ErrorKind::AlreadyExists),
        "{error:?}"
    );
    assert!(
        !published,
        "collision handed an existing scope to the reaper"
    );
    assert_eq!(controller.fs.member(), worker());
    assert!(controller.fs.exists(&existing));
    assert!(controller.fs.killed().is_empty());
}

#[tokio::test]
async fn leave_reports_usage_even_when_descendants_remain() {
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
    let scope = controller
        .enter(
            &limits(None, None),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
        .expect("enter");
    let cgroup = scope_path(&scope);
    controller.fs.populate(&cgroup, u32::MAX);

    let usage = controller.leave(&scope).expect("leave");

    assert_eq!(usage.peak_memory, Some(Bytes::new(123_456)));
    assert_eq!(usage.cpu_time, Duration::from_millis(2500));
    assert_eq!(usage.oom_kills, Some(3));
    assert_eq!(controller.fs.member(), worker());
    assert!(controller.fs.exists(&cgroup));
    assert!(controller.fs.killed().is_empty());
}

#[tokio::test]
async fn leave_handles_missing_and_malformed_oom_counts() {
    for (text, expected) in [("oom_kill 0\n", Some(0)), ("low 1\n", None)] {
        let controller = controller(delegated().with_memory_events(text));
        controller
            .prepare(Bytes::new(RESERVE))
            .await
            .expect("prepare");
        let scope = controller
            .enter(
                &limits(None, None),
                &controller.fs.absolute(&actions()),
                |_| Ok(()),
            )
            .expect("enter");
        assert_eq!(controller.leave(&scope).expect("leave").oom_kills, expected);
    }
    let missing = controller(delegated().without_kernel_file("memory.events"));
    missing.prepare(Bytes::new(RESERVE)).await.expect("prepare");
    let scope = missing
        .enter(
            &limits(None, None),
            &missing.fs.absolute(&actions()),
            |_| Ok(()),
        )
        .expect("enter");
    assert_eq!(missing.leave(&scope).expect("leave").oom_kills, None);

    for text in ["oom_kill invalid\n", "oom_kill\n"] {
        let controller = controller(delegated().with_memory_events(text));
        controller
            .prepare(Bytes::new(RESERVE))
            .await
            .expect("prepare");
        let scope = controller
            .enter(
                &limits(None, None),
                &controller.fs.absolute(&actions()),
                |_| Ok(()),
            )
            .expect("enter");
        let path = scope_path(&scope);
        assert!(matches!(
            controller.leave(&scope),
            Err(CgroupError::Malformed {
                what: "memory.events",
                ..
            })
        ));
        assert!(controller.fs.exists(&path));
    }
}

#[tokio::test]
async fn successive_enter_leave_cycles_use_distinct_scope_names() {
    static SERIAL: AtomicU64 = AtomicU64::new(0);
    let controller = controller(delegated()).with_serial(&SERIAL);
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");

    let first = controller
        .enter(
            &limits(None, None),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
        .expect("first enter");
    let first_cgroup = scope_path(&first);
    controller.leave(&first).expect("first leave");

    let second = controller
        .enter(
            &limits(None, None),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
        .expect("second enter");
    let second_cgroup = scope_path(&second);
    controller.leave(&second).expect("second leave");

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

    let first_scope = first
        .enter(&limits(None, None), &first.fs.absolute(&actions()), |_| {
            Ok(())
        })
        .expect("first enter");
    let first_cgroup = scope_path(&first_scope);
    let second_scope = second
        .enter(&limits(None, None), &second.fs.absolute(&actions()), |_| {
            Ok(())
        })
        .expect("second enter");
    let second_cgroup = scope_path(&second_scope);

    assert_ne!(first_cgroup.file_name(), second_cgroup.file_name());
}

#[tokio::test]
async fn enter_fails_when_the_process_start_time_is_unknown() {
    let controller = controller(delegated());
    controller
        .prepare(Bytes::new(RESERVE))
        .await
        .expect("prepare");
    controller.fs.set_process_start(std::process::id(), None);

    let error = controller
        .enter(
            &limits(None, None),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
        .unwrap_err();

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

    let scope = controller
        .enter(
            &limits(None, None),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
        .expect("enter");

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

    let _scope = controller
        .enter(
            &limits(None, None),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
        .expect("enter");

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
    let scope = controller
        .enter(
            &limits(None, None),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
        .expect("enter");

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

    let unconstrained = controller
        .enter(
            &limits(None, None),
            &controller.fs.absolute(&actions()),
            |_| Ok(()),
        )
        .expect("enter");
    assert_eq!(
        trimmed(&controller.fs, &scope_path(&unconstrained), "cpu.weight"),
        None
    );
    controller.leave(&unconstrained).expect("leave");

    for (weight, expected) in [
        (CpuWeight::GATE, "1000"),
        (CpuWeight::INTERACTIVE, "100"),
        (CpuWeight::BACKGROUND, "20"),
    ] {
        let scope = controller
            .enter(
                &ActionLimits {
                    cpu_weight: Some(weight),
                    ..limits(None, None)
                },
                &controller.fs.absolute(&actions()),
                |_| Ok(()),
            )
            .expect("enter");
        assert_eq!(
            trimmed(&controller.fs, &scope_path(&scope), "cpu.weight").as_deref(),
            Some(expected)
        );
        controller.leave(&scope).expect("leave");
    }
}

#[tokio::test]
async fn publication_failure_does_not_create_a_scope() {
    let controller = controller(delegated());
    controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    let mut published = None;
    let result = controller.enter(
        &limits(None, None),
        &controller.fs.absolute(&actions()),
        |path| {
            published = Some(path.to_owned());
            Err(std::io::ErrorKind::PermissionDenied.into())
        },
    );

    assert!(matches!(result, Err(CgroupError::Io { .. })));
    assert!(published.is_some());
    assert!(!published.unwrap().exists());
    assert!(controller.fs.children(&actions()).unwrap().is_empty());
}

#[tokio::test]
async fn published_but_uncreated_scope_does_not_prevent_worker_reaping() {
    let controller = controller(delegated());
    let pool = controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    controller.fs.remove(&actions()).unwrap();
    let mut published = None;
    let result = controller.enter(&limits(None, None), &pool.cgroup, |path| {
        published = Some(path.to_owned());
        Ok(())
    });
    assert!(matches!(result, Err(CgroupError::Io { .. })));
    assert!(!published.unwrap().exists());
    controller.fs.set_process_start(std::process::id(), None);

    controller
        .reap_worker(std::process::id(), &pool.cgroup)
        .await
        .unwrap();
    assert!(!controller.fs.exists(&actions()));
}

#[tokio::test]
async fn reap_worker_refuses_live_or_wrong_owner_then_removes_dead_pool() {
    let controller = controller(delegated());
    let pool = controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    let scope = controller
        .enter(&limits(None, None), &pool.cgroup, |_| Ok(()))
        .unwrap();
    let path = scope_path(&scope);
    let child = path.join("child");
    controller.fs.mkdir_all(&child);
    assert!(matches!(
        controller
            .reap_worker(std::process::id(), &pool.cgroup)
            .await,
        Err(CgroupError::ForeignPool { .. })
    ));
    controller.fs.set_zombie(std::process::id());
    assert!(matches!(
        controller
            .reap_worker(std::process::id() + 1, &pool.cgroup)
            .await,
        Err(CgroupError::ForeignPool { .. })
    ));
    assert!(controller.fs.exists(&child));
    assert!(controller.fs.killed().is_empty());

    controller
        .reap_worker(std::process::id(), &pool.cgroup)
        .await
        .unwrap();
    assert!(!controller.fs.exists(&actions()));
    assert!(!controller.fs.exists(&child));
    assert!(controller.fs.exists(&action_root()));
    assert!(controller.fs.killed().contains(&actions()));
}

#[tokio::test]
async fn prepare_does_not_kill_a_legacy_scope_with_a_live_creator() {
    let tree = delegated();
    let legacy = action_root().join("99995-1-0");
    tree.mkdir_all(&legacy);
    tree.set_process_start(99_995, Some(1));
    let controller = controller(tree);

    assert!(matches!(
        controller.prepare(Bytes::new(RESERVE)).await,
        Err(CgroupError::ForeignPool { pool }) if pool == legacy
    ));
    assert!(controller.fs.exists(&legacy));
    assert!(!controller.fs.killed().contains(&legacy));

    controller.fs.set_process_start(99_995, Some(2));
    controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    assert!(!controller.fs.exists(&legacy));
}

#[tokio::test]
async fn prepare_recovers_legacy_pool_and_rejects_live_foreign_pool() {
    let tree = delegated();
    let legacy = action_root().join("99995-1-0");
    let live = action_root().join("actions-99994-7-0");
    tree.mkdir_all(&legacy);
    tree.mkdir_all(&live.join("scope"));
    tree.set_memory_max(&action_root(), "1073741824");
    tree.set_process_start(99_994, Some(7));
    let controller = controller(tree);
    let result = controller.prepare(Bytes::new(RESERVE)).await;
    assert!(matches!(result, Err(CgroupError::ForeignPool { .. })));
    assert!(controller.fs.exists(&live));
    assert!(!controller.fs.killed().contains(&live));

    controller.fs.set_process_start(99_994, None);
    controller.prepare(Bytes::new(RESERVE)).await.unwrap();
    assert!(!controller.fs.exists(&legacy));
    assert!(!controller.fs.exists(&live));
    assert!(controller.fs.exists(&actions()));
    assert!(!controller.fs.killed().contains(&action_root()));
    assert_eq!(
        trimmed(&controller.fs, &action_root(), "memory.max").as_deref(),
        Some("max")
    );
}

#[tokio::test]
async fn reaping_preserves_high_cpu_weight_and_tolerates_failed_boost() {
    for (weight, reject) in [("2000", false), ("20", true)] {
        let controller = controller(delegated().with_deaths_after_kill(2));
        let pool = controller.prepare(Bytes::new(RESERVE)).await.unwrap();
        controller.fs.write(&actions(), CPU_WEIGHT, weight).unwrap();
        if reject {
            controller.fs.reject_write(CPU_WEIGHT);
        }
        controller.fs.set_process_start(std::process::id(), None);
        let mut reap = std::pin::pin!(controller.reap_worker(std::process::id(), &pool.cgroup));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(reap.as_mut().poll(&mut context).is_pending());
        assert_eq!(
            trimmed(&controller.fs, &actions(), CPU_WEIGHT).as_deref(),
            Some(weight)
        );
        let (result, _) = settled(&controller.clock, default_poll_interval(), reap);
        result.unwrap();
        assert!(!controller.fs.exists(&actions()));
    }
}
