//! Worker death tears down an in-flight lazy input mount and its action.

use std::error::Error;
use std::io::Write as _;
use std::os::fd::OwnedFd;
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use gang_testkit::TestResult;
use gang_types::InstanceId;
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::process::{Pid, PidfdFlags, pidfd_open};
use tokio::io::{AsyncBufReadExt as _, BufReader};
use tokio::process::{Child, Command as ProcessCommand};
use tokio::sync::oneshot;
use tonic::Code;
use tracing_subscriber::layer::SubscriberExt as _;

use super::resources::{self, Phase, Resources, Snapshot};

use crate::{
    Harness, TestGate, TrackedContentStore, VfsFault, VfsFixture, WORKER_INSTANCE, WorkerPaths,
    assert_vfs_worker_task_ceiling, build_plugin, build_vfs_vm_action, cached_result, config,
    public_channel, run_action, spawn_worker_with_input, upload_blobs, vfs_fleet,
    vfs_worker_config,
};

const WORKER_PORT: &str = "GANG_VFS_TEST_WORKER_PORT";
const WORKER_ROOT: &str = "GANG_VFS_TEST_WORKER_ROOT";
const WORKER_ENTRY: &str = "GANG_VFS_TEST_WORKER_ENTRY";
const ROOTFS_ID: &str = "GANG_VFS_TEST_ROOTFS_ID";
const SNAPSHOT: &str = "GANG_VFS_RESOURCE_BASELINE ";

fn write_snapshot(snapshot: Snapshot) -> std::io::Result<()> {
    let resources = snapshot.resources;
    let mut stdout = std::io::stdout().lock();
    writeln!(
        stdout,
        "\n{SNAPSHOT}{} {} {} {} {} {} {}",
        resources.leases_outstanding,
        resources.resident_pins,
        resources.attempt_promised_bytes,
        resources.attempt_owned_bytes,
        resources.store_promised_bytes,
        resources.store_owned_bytes,
        snapshot.descriptors,
    )?;
    stdout.flush()
}

fn parse_snapshot(line: &str) -> Result<Snapshot, Box<dyn Error>> {
    let values = line
        .strip_prefix(SNAPSHOT)
        .ok_or("missing resource snapshot frame")?;
    let values: Vec<u64> = values
        .split_whitespace()
        .map(|value| {
            if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err("invalid resource counter".into());
            }
            Ok(value.parse()?)
        })
        .collect::<Result<_, Box<dyn Error>>>()?;
    let [
        leases_outstanding,
        resident_pins,
        attempt_promised_bytes,
        attempt_owned_bytes,
        store_promised_bytes,
        store_owned_bytes,
        descriptors,
    ]: [u64; 7] = values
        .try_into()
        .map_err(|_| "resource snapshot must have seven counters")?;
    Ok(Snapshot {
        resources: Resources {
            leases_outstanding,
            resident_pins,
            attempt_promised_bytes,
            attempt_owned_bytes,
            store_promised_bytes,
            store_owned_bytes,
        },
        descriptors: usize::try_from(descriptors)?,
    })
}

async fn startup_snapshot(
    stdout: &mut BufReader<tokio::process::ChildStdout>,
) -> Result<Snapshot, Box<dyn Error>> {
    let mut line = String::new();
    loop {
        line.clear();
        if stdout.read_line(&mut line).await? == 0 {
            return Err("worker exited without a resource snapshot".into());
        }
        if line.starts_with(SNAPSHOT) {
            if !line.ends_with('\n') {
                return Err("unterminated resource snapshot".into());
            }
            return parse_snapshot(&line);
        }
    }
}

fn worker_scope() -> TestResult<PathBuf> {
    let root = gang_os::cgroup::of_process(std::process::id())?.ok_or("missing delegation")?;
    let driver = root.join("driver");
    std::fs::create_dir(&driver)?;
    std::fs::write(driver.join("cgroup.procs"), std::process::id().to_string())?;
    std::fs::write(root.join("cgroup.subtree_control"), "+cpu +memory +pids")?;
    let scope = root.join("worker-launch");
    std::fs::create_dir(&scope)?;
    Ok(scope)
}

fn child(
    port: u16,
    root: &Path,
    entrypoint: &Path,
    rootfs_id: &str,
    scope: &Path,
) -> std::io::Result<Child> {
    ProcessCommand::new(entrypoint.with_file_name(gang_spi::JOIN_LINK_NAME))
        .arg(scope)
        .arg(std::env::current_exe()?)
        .args([
            "--exact",
            "vfs::worker_death::worker_child",
            "--ignored",
            "--nocapture",
        ])
        .env(WORKER_PORT, port.to_string())
        .env(WORKER_ROOT, root)
        .env(WORKER_ENTRY, entrypoint)
        .env(ROOTFS_ID, rootfs_id)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
}

/// Runs only as the exact test-binary subprocess owned by the parent case.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "child of lazy_worker_sigkill"]
async fn worker_child() -> TestResult {
    let (layer, mut snapshots) = resources::capture();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(layer))?;
    let port: u16 = std::env::var(WORKER_PORT)?.parse()?;
    let paths = WorkerPaths::new(Path::new(&std::env::var(WORKER_ROOT)?), "worker");
    let entrypoint =
        PathBuf::from(std::env::var_os(WORKER_ENTRY).ok_or("missing worker entrypoint")?);
    let rootfs_id = std::env::var(ROOTFS_ID)?;
    let fleet = vfs_fleet(&rootfs_id, &paths.work)?;
    let mut runtime = config(port)?;
    runtime.worker = vfs_worker_config();
    let plugin = Arc::new(build_plugin(runtime)?);
    let (stop, receiver) = oneshot::channel();
    let mut worker = spawn_worker_with_input(
        plugin,
        Arc::new(gang_config::ActionsConfig::default()),
        InstanceId::try_new(WORKER_INSTANCE)?,
        paths,
        entrypoint,
        fleet,
        receiver,
        gang_config::InputTrees::Lazy,
    );
    loop {
        tokio::select! {
            record = snapshots.recv() => match record.ok_or("resource capture closed before startup")? {
                (Phase::Start, snapshot) => {
                    assert_vfs_worker_task_ceiling()?;
                    write_snapshot(snapshot?)?;
                    break;
                }
                (Phase::Settled, _) => {}
            },
            result = &mut worker => return Err(format!("worker exited before startup: {result:?}").into()),
        }
    }
    let (eof, stdin_closed) = oneshot::channel();
    tokio::task::spawn_blocking(move || {
        let result = std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink());
        let _ = eof.send(result);
    });
    tokio::select! {
        result = stdin_closed => {
            result??;
            let _ = stop.send(());
            worker.await??;
            Ok(())
        }
        result = &mut worker => Err(format!("worker exited before shutdown: {result:?}").into()),
    }
}

// Children may be attached to any thread, not just the thread-group leader.
fn children(pid: u32) -> Result<Vec<u32>, Box<dyn Error>> {
    let mut result = Vec::new();
    for task in std::fs::read_dir(format!("/proc/{pid}/task"))? {
        let path = task?.path().join("children");
        match std::fs::read_to_string(path) {
            Ok(list) => {
                for child in list.split_whitespace() {
                    result.push(child.parse()?);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    result.sort_unstable();
    result.dedup();
    Ok(result)
}

fn open_pidfd(pid: u32) -> Result<OwnedFd, Box<dyn Error>> {
    let raw = i32::try_from(pid)?;
    let pid = Pid::from_raw(raw).ok_or("invalid child pid")?;
    Ok(pidfd_open(pid, PidfdFlags::empty())?)
}

async fn wait_dead(fd: OwnedFd) -> Result<(), Box<dyn Error>> {
    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        let mut fds = [PollFd::new(&fd, PollFlags::IN)];
        poll(
            &mut fds,
            Some(&Timespec {
                tv_sec: 10,
                tv_nsec: 0,
            }),
        )?;
        if !fds[0].revents().intersects(PollFlags::IN | PollFlags::HUP) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "descendant did not exit",
            ));
        }
        Ok(())
    })
    .await??;
    Ok(())
}

/// SIGKILL of a real worker must remove the supervisor and its active sandbox.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the VFS VM and VFS_GANG, VFS_PROBE, VFS_ROOTFS, VFS_BWRAP"]
async fn lazy_worker_sigkill() -> TestResult {
    tokio::time::timeout(Duration::from_mins(3), async {
        let fixture = VfsFixture::new()?;
        let VfsFixture { scratch, probe, rootfs_id, paths: _, work, fast, entrypoint, fleet } = fixture;
        let rootfs_id = rootfs_id.as_str();
        let fault = Arc::new(VfsFault {
            digest: gang_types::Digest::from_bytes(b"vfs unique fault payload"),
            requested: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            cancelled: tokio::sync::Notify::new(),
        });
        let store = Arc::new(TrackedContentStore {
            fault: Some(Arc::clone(&fault)),
            ..TrackedContentStore::default()
        });
        let harness = Harness::start_with_content(
            vec![fleet], TestGate::allow(), Vec::new(),
            gang_config::ActionsConfig::default(), gang_config::WorkerConfig::default(), store,
        ).await?;
        let mountinfo = std::fs::read("/proc/self/mountinfo")?;
        let scope = worker_scope()?;
        let mut worker = child(harness.worker_port, scratch.path(), &entrypoint, rootfs_id, &scope)?;
        let worker_stdin = worker.stdin.take().ok_or("worker stdin missing")?;
        let mut worker_stdout = BufReader::new(worker.stdout.take().ok_or("worker stdout missing")?);
        let baseline = startup_snapshot(&mut worker_stdout).await?;
        baseline.resources.assert_released(Resources::default());
        let worker_pid = worker.id().ok_or("worker has no pid")?;
        let channel = public_channel(harness.public_port).await?;
        let action = build_vfs_vm_action(&probe, rootfs_id, "fault", &work, &fast, true)?;
        upload_blobs(&channel, action.blobs).await?;
        let execution = run_action(&channel, &action.digest);
        tokio::pin!(execution);
        tokio::select! {
            () = fault.requested.notified() => {},
            result = &mut execution => return Err(format!("fault read was not reached: {result:?}").into()),
            status = worker.wait() => return Err(format!("worker exited before demand read: {status:?}").into()),
        }

        let mut supervisor = None;
        let mut descendants = Vec::new();
        let mut captured_action = false;
        let mut pending = children(worker_pid)?;
        while let Some(pid) = pending.pop() {
            let command = match std::fs::read(format!("/proc/{pid}/cmdline")) {
                Ok(command) => command,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            let fd = match open_pidfd(pid) {
                Ok(fd) => fd,
                Err(error) if error.downcast_ref::<rustix::io::Errno>() == Some(&rustix::io::Errno::SRCH) => continue,
                Err(error) => return Err(error),
            };
            let args: Vec<_> = command.split(|byte| *byte == 0).filter(|arg| !arg.is_empty()).collect();
            if args.first().copied() == Some(b"gang-vfs-supervisor".as_slice()) {
                assert_eq!(args.len(), 3, "unexpected supervisor command: {args:?}");
                assert_eq!(args[1], worker_pid.to_string().as_bytes());
                assert!(supervisor.replace((pid, fd)).is_none(), "multiple supervisors");
            } else {
                captured_action |= args.first().is_some_and(|arg| *arg == b"./probe" || *arg == b"probe");
                descendants.push(fd);
            }
            match children(pid) {
                Ok(children) => pending.extend(children),
                Err(error) if error.downcast_ref::<std::io::Error>().is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) => {},
                Err(error) => return Err(error),
            }
        }
        let (supervisor_pid, supervisor) = supervisor.ok_or("owned supervisor not found")?;
        assert!(resources::descriptor_count(supervisor_pid)? > 0);
        assert!(captured_action, "action process was not captured during demand read");
        worker.start_kill()?;
        let status = worker.wait().await?;
        drop(worker_stdin);
        assert_eq!(status.signal(), Some(9), "worker was not killed by SIGKILL: {status}");
        wait_dead(supervisor).await?;
        for pid in [worker_pid, supervisor_pid] {
            match resources::descriptor_count(pid) {
                Ok(count) => assert_eq!(count, 0, "descriptor table still populated: {pid}"),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        for fd in descendants {
            wait_dead(fd).await?;
        }
        fault.cancelled.notified().await;
        assert!(matches!(cached_result(&channel, &action.digest).await, Err(error) if error.downcast_ref::<tonic::Status>().is_some_and(|status| status.code() == Code::NotFound)));
        assert_eq!(std::fs::read("/proc/self/mountinfo")?, mountinfo);
        let mut restarted = child(harness.worker_port, scratch.path(), &entrypoint, rootfs_id, &scope)?;
        let mut restarted_stdout = BufReader::new(restarted.stdout.take().ok_or("restarted worker stdout missing")?);
        let restarted_baseline = startup_snapshot(&mut restarted_stdout).await?;
        restarted_baseline.resources.assert_released(baseline.resources);
        assert_eq!(restarted_baseline.descriptors, baseline.descriptors);
        assert_eq!(std::fs::read("/proc/self/mountinfo")?, mountinfo);
        drop(restarted.stdin.take().ok_or("restarted worker stdin missing")?);
        let status = restarted.wait().await?;
        assert!(status.success(), "restarted worker did not shut down cleanly: {status}");
        Ok::<(), Box<dyn Error>>(())
    }).await??;
    Ok(())
}

#[test]
fn snapshot_frame_rejects_invalid_counters() {
    let expected = Snapshot {
        resources: Resources {
            leases_outstanding: 1,
            resident_pins: 2,
            attempt_promised_bytes: 3,
            attempt_owned_bytes: 4,
            store_promised_bytes: 5,
            store_owned_bytes: 6,
        },
        descriptors: 7,
    };
    assert_eq!(
        parse_snapshot("GANG_VFS_RESOURCE_BASELINE 1 2 3 4 5 6 7\n").unwrap(),
        expected
    );
    for line in [
        "1 2 3 4 5 6",
        "GANG_VFS_RESOURCE_BASELINE 1 2 3 4 5",
        "GANG_VFS_RESOURCE_BASELINE 1 2 3 4 5 6",
        "GANG_VFS_RESOURCE_BASELINE 1 2 3 4 5 6 7 8",
        "GANG_VFS_RESOURCE_BASELINE 1 2 3 4 5 +6 7",
        "GANG_VFS_RESOURCE_BASELINE 1 2 3 4 5 6 18446744073709551616",
    ] {
        assert!(
            parse_snapshot(line).is_err(),
            "accepted invalid snapshot: {line}"
        );
    }
}
