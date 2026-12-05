//! Lifecycle failures while a lazy input read is in flight.

use std::collections::HashSet;
use std::error::Error;
use std::os::unix::ffi::OsStrExt as _;
use std::path::Path;
use std::time::Duration;

use gang_reapi::google::longrunning::CancelOperationRequest;
use gang_reapi::google::longrunning::operations_client::OperationsClient;
use rustix::process::{self, Pid, PidfdFlags, Signal};
use tokio::sync::mpsc;
use tonic::Code;
use tonic::transport::Channel;

use super::resources::{DescriptorSnapshot, ResourceProof, descriptor_count};
use super::status::Receipt;
use crate::{TestAction, TestResult, VfsFault};

pub(crate) async fn run(
    channel: &Channel,
    work: &Path,
    fault: &VfsFault,
    receipts: &mut mpsc::Receiver<Receipt>,
    resources: &mut ResourceProof<'_>,
    attempts: u32,
    [action, cancelled]: [TestAction; 2],
) -> TestResult {
    let mountinfo = std::fs::read("/proc/self/mountinfo")?;
    let worker_descriptors = DescriptorSnapshot::capture()?;
    kill_supervisor(channel, work, fault, receipts, resources, attempts, action).await?;
    assert_cleanup(work, &mountinfo, &worker_descriptors)?;
    cancel_attempt(channel, work, fault, receipts, resources, cancelled).await?;
    assert_cleanup(work, &mountinfo, &worker_descriptors)
}

async fn kill_supervisor(
    channel: &Channel,
    work: &Path,
    fault: &VfsFault,
    receipts: &mut mpsc::Receiver<Receipt>,
    resources: &mut ResourceProof<'_>,
    attempts: u32,
    action: TestAction,
) -> TestResult {
    crate::upload_blobs(channel, action.blobs).await?;
    let execution = crate::run_action(channel, &action.digest);
    tokio::pin!(execution);
    // The controller retries infrastructure failures up to its configured budget.
    for _ in 0..attempts {
        tokio::select! {
            () = fault.requested.notified() => {},
            result = &mut execution => return Err(format!("supervisor-kill read not reached: {result:?}").into()),
        }
        let pid = supervisor(work)?;
        assert!(descriptor_count(pid.as_raw_nonzero().get().cast_unsigned())? > 0);
        let pidfd = process::pidfd_open(pid, PidfdFlags::empty())?;
        assert_eq!(
            supervisor(work)?,
            pid,
            "supervisor identity changed before signal"
        );
        process::pidfd_send_signal(&pidfd, Signal::KILL)?;
        resources.settled().await?;
        fault.cancelled.notified().await;
        assert_reaped(pid);
    }
    let response = execution.await?;
    assert!(
        response.result.is_none(),
        "killed supervisor published a result: {response:?}"
    );
    assert_eq!(
        response.status.as_ref().map(|s| s.code),
        Some(Code::Unavailable as i32),
        "{response:?}"
    );
    super::status::assert_codes(receipts, Code::Unavailable, attempts, None)?;
    assert_uncached(channel, &action.digest).await
}

async fn cancel_attempt(
    channel: &Channel,
    work: &Path,
    fault: &VfsFault,
    receipts: &mut mpsc::Receiver<Receipt>,
    resources: &mut ResourceProof<'_>,
    action: TestAction,
) -> TestResult {
    crate::upload_blobs(channel, action.blobs).await?;
    let mut operations = crate::ExecutionClient::new(channel.clone())
        .execute(crate::ExecuteRequest {
            skip_cache_lookup: true,
            action_digest: Some(action.digest.clone()),
            ..Default::default()
        })
        .await?
        .into_inner();
    let first = operations
        .message()
        .await?
        .ok_or("missing initial operation")?;
    assert!(!first.done, "action already done: {first:?}");
    tokio::select! {
        () = fault.requested.notified() => {},
        result = async {
            while let Some(operation) = operations.message().await? {
                if operation.done { return Ok::<_, tonic::Status>(Some(operation)); }
            }
            Ok(None)
        } => return Err(format!("cancel read not reached: {result:?}").into()),
    }
    let pid = supervisor(work)?;
    assert!(descriptor_count(pid.as_raw_nonzero().get().cast_unsigned())? > 0);
    tokio::time::timeout(Duration::from_secs(10), async {
    OperationsClient::new(channel.clone())
        .cancel_operation(CancelOperationRequest { name: first.name })
        .await?;
    loop {
        let operation = operations
            .message()
            .await?
            .ok_or("missing cancelled operation")?;
        if operation.done {
            assert!(
                matches!(operation.result, Some(crate::OperationResult::Error(status)) if status.code == Code::Cancelled as i32)
            );
            break;
        }
    }
    assert_eq!(
        receipts.recv().await.and_then(|receipt| receipt.code),
        Some(Code::Cancelled as i32)
    );
    resources.settled().await?;
    fault.cancelled.notified().await;
    Ok::<(), Box<dyn Error>>(())
    }).await??;
    drop(operations);
    assert_reaped(pid);
    assert_uncached(channel, &action.digest).await
}

fn assert_reaped(pid: Pid) {
    let descriptors = descriptor_count(pid.as_raw_nonzero().get().cast_unsigned());
    assert!(
        matches!(&descriptors, Err(error) if error.kind() == std::io::ErrorKind::NotFound),
        "supervisor descriptor table {pid}: {descriptors:?}"
    );
    assert!(
        !Path::new(&format!("/proc/{pid}")).exists(),
        "supervisor was not reaped: {pid}"
    );
}

fn assert_cleanup(
    work: &Path,
    mountinfo: &[u8],
    worker_descriptors: &DescriptorSnapshot,
) -> TestResult {
    assert!(
        supervisors(work)?.is_empty(),
        "worker left a supervisor running"
    );
    assert_eq!(std::fs::read("/proc/self/mountinfo")?, mountinfo);
    DescriptorSnapshot::capture()?.assert_no_new(worker_descriptors);
    Ok(())
}

async fn assert_uncached(channel: &Channel, digest: &crate::Digest) -> TestResult {
    let result = crate::cached_result(channel, digest).await;
    assert!(
        matches!(result, Err(error) if error.downcast_ref::<tonic::Status>().is_some_and(|status| status.code() == Code::NotFound)),
        "action result must not be cached"
    );
    Ok(())
}

pub(crate) fn supervisor(work: &Path) -> Result<Pid, Box<dyn Error>> {
    let found = supervisors(work)?;
    match found.as_slice() {
        [pid] => Ok(*pid),
        _ => Err(format!("expected one owned VFS supervisor, found {found:?}").into()),
    }
}

fn supervisors(work: &Path) -> Result<Vec<Pid>, Box<dyn Error>> {
    let parent = std::process::id();
    let mut children = HashSet::new();
    for task in std::fs::read_dir("/proc/self/task")? {
        let path = task?.path().join("children");
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        for child in text.split_whitespace() {
            children.insert(child.parse::<i32>()?);
        }
    }
    let mut found = Vec::new();
    for child in children {
        let base = format!("/proc/{child}");
        let cmdline = match std::fs::read(format!("{base}/cmdline")) {
            Ok(cmdline) => cmdline,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        let fields: Vec<_> = cmdline.split(|byte| *byte == 0).collect();
        if fields.len() != 4
            || fields[0] != b"gang-vfs-supervisor"
            || fields[1] != parent.to_string().as_bytes()
            || !fields[3].is_empty()
        {
            continue;
        }
        let attempt = Path::new(std::ffi::OsStr::from_bytes(fields[2]));
        if !attempt.starts_with(work) {
            continue;
        }
        let status = std::fs::read_to_string(format!("{base}/status"))?;
        let ppid: u32 = status
            .lines()
            .find_map(|line| line.strip_prefix("PPid:"))
            .ok_or("missing supervisor PPid")?
            .trim()
            .parse()?;
        if ppid == parent {
            found.push(Pid::from_raw(child).ok_or("invalid supervisor pid")?);
        }
    }
    Ok(found)
}
