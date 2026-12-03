//! Startup verification of the real lazy-input execution path.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::num::NonZeroUsize;
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};

use futures::stream::{FuturesUnordered, StreamExt as _};
use gang_clock::{Clock, Tick};
use gang_reapi::build::bazel::remote::execution::v2 as reapi;
use gang_reapi::leadingterm::gang::worker::v1::KillReason;
use gang_spi::ActionMemoryPool;
use gang_types::{AttemptId, Digest, property};
use prost::Message as _;
use rustix::fs::{self as fd_fs, MemfdFlags, Mode, OFlags, SealFlags};
use tokio_util::sync::CancellationToken;

use crate::vfs_attempt::{StartedMount, spawn_supervisor};
use crate::vfs_broker::AttemptLeases;
use crate::vfs_manifest;
use crate::vfs_message::{Message, MountSettings, Phase};
use crate::vfs_socket::PacketSocket;
use crate::worker::WorkerRuntimeSpec;
use crate::worker_graveyard::Graveyard;
use crate::worker_runner::{
    DEFAULT_MAX_OUTPUT_BYTES, MountedLaunch, RunSpec, SideChannelInputs, run_attempt_in_mount,
};
use crate::worker_sampling::kill_channel;

const SCRIPT: &[u8] = b"#!/bin/sh\nprintf 'gang-vfs-probe\\n' > vfs-output\n";
const OUTPUT: &[u8] = b"gang-vfs-probe\n";
const PROBE_TREE_NODES: NonZeroUsize = NonZeroUsize::new(2).expect("probe root and script");

fn phase(name: &'static str, source: impl Into<io::Error>) -> io::Error {
    let source = source.into();
    io::Error::new(source.kind(), PhaseError { name, source })
}

#[derive(Debug)]
struct PhaseError {
    name: &'static str,
    source: io::Error,
}

impl std::fmt::Display for PhaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "VFS probe {}: {}", self.name, self.source)
    }
}

impl std::error::Error for PhaseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

#[derive(Debug)]
struct RemoteFault {
    phase: Phase,
    source: io::Error,
}

impl std::fmt::Display for RemoteFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "supervisor {:?}: {}", self.phase, self.source)
    }
}

impl std::error::Error for RemoteFault {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

fn timed_out(name: &'static str) -> io::Error {
    phase(
        name,
        io::Error::new(io::ErrorKind::TimedOut, "startup deadline exceeded"),
    )
}

struct AttemptDir(PathBuf);

impl Drop for AttemptDir {
    fn drop(&mut self) {
        if let Err(error) = gang_os::fs::remove_dir_optional(&self.0) {
            tracing::warn!(path = %self.0.display(), %error, "failed to remove VFS probe directory");
        }
    }
}

fn prepare(root: &Path) -> io::Result<(AttemptDir, AttemptId)> {
    gang_os::fs::ensure_private_dir(root)
        .map_err(|error| phase("scratch directory", io::Error::other(error)))?;
    let root = fs::canonicalize(root).map_err(|error| phase("scratch directory", error))?;
    let mut random = [0_u8; 16];
    getrandom::fill(&mut random)
        .map_err(|error| phase("random attempt ID", io::Error::other(error)))?;
    let name = format!("vfs-probe-{:032x}", u128::from_ne_bytes(random));
    let attempt =
        AttemptId::try_new(&name).map_err(|error| phase("attempt ID", io::Error::other(error)))?;
    let path = root.join(name);
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&path)
        .map_err(|error| phase("attempt directory", error))?;
    let guard = AttemptDir(path);
    for name in ["work", "tmp", "vfs-lower", "vfs-upper", "vfs-work"] {
        fs::DirBuilder::new()
            .mode(0o700)
            .create(guard.0.join(name))
            .map_err(|error| phase("attempt directories", error))?;
    }
    Ok((guard, attempt))
}

fn manifest(digest: Digest, entries: usize) -> io::Result<OwnedFd> {
    let directory = reapi::Directory {
        files: vec![reapi::FileNode {
            name: "vfs-probe".into(),
            digest: Some(gang_reapi::to_proto(&digest).map_err(io::Error::other)?),
            is_executable: true,
            node_properties: None,
        }],
        ..Default::default()
    };
    let root = Digest::from_bytes(&directory.encode_to_vec());
    vfs_manifest::encode(root, &HashMap::from([(root, directory)]), &[], entries)
}

fn script_fd() -> io::Result<OwnedFd> {
    let fd = fd_fs::memfd_create(
        "gang-vfs-probe",
        MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
    )?;
    let mut file = File::from(fd);
    file.write_all(SCRIPT)?;
    fd_fs::fchmod(&file, Mode::from_raw_mode(0o555))?;
    fd_fs::fcntl_add_seals(
        &file,
        SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL,
    )?;
    let path = format!("/proc/self/fd/{}", file.as_raw_fd());
    Ok(OpenOptions::new()
        .read(true)
        .custom_flags(OFlags::CLOEXEC.bits().cast_signed())
        .open(path)?
        .into())
}

async fn lease(socket: PacketSocket, script: &OwnedFd) -> io::Result<()> {
    Message::Lease.send(&socket, Some(script.as_fd())).await?;
    match socket.recv().await? {
        None => Ok(()),
        Some(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected lease reply",
        )),
    }
}

async fn respond(
    port: &PacketSocket,
    script: &OwnedFd,
    digest: Digest,
    finish: &CancellationToken,
) -> io::Result<()> {
    let mut leases = FuturesUnordered::new();
    let mut finishing = false;
    let mut finished = false;
    loop {
        if finished && leases.is_empty() {
            return Ok(());
        }
        tokio::select! {
            () = finish.cancelled(), if !finishing => {
                Message::Finish.send(port, None).await?;
                finishing = true;
            }
            result = leases.next(), if !leases.is_empty() => {
                if let Some(result) = result { result?; }
            }
            packet = port.recv(), if !finished => {
                let packet = packet?.ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "VFS supervisor closed socket"))?;
                match Message::receive(packet)? {
                    (Message::Acquire { digest: requested, executable }, Some(fd)) => {
                        let reply = PacketSocket::new(fd)?;
                        if requested != digest || !executable {
                            Message::Denied.send(&reply, None).await?;
                            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "unexpected VFS probe content request"));
                        }
                        leases.push(lease(reply, script));
                    }
                    (Message::Finished { shed_requests: 0, .. }, None) if finishing => finished = true,
                    (Message::Finished { shed_requests, .. }, None) if finishing => {
                        return Err(io::Error::other(format!("VFS startup probe shed {shed_requests} requests")));
                    }
                    (Message::Fault { phase: fault, errno }, None) => {
                        let cause = if errno == 0 { io::Error::other("unspecified supervisor error") } else { io::Error::from_raw_os_error(errno) };
                        return Err(io::Error::new(cause.kind(), RemoteFault { phase: fault, source: cause }));
                    }
                    _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected VFS supervisor message")),
                }
            }
        }
    }
}

fn check_output(root: &OwnedFd) -> io::Result<()> {
    let fd = fd_fs::openat(
        root,
        "vfs-output",
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )?;
    let mut bytes = Vec::new();
    File::from(fd)
        .take((OUTPUT.len() + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes != OUTPUT {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "probe output did not match",
        ));
    }
    Ok(())
}

async fn execute<K: Clock>(
    started: StartedMount,
    admission: AttemptLeases,
    spec: &RunSpec,
    script: &OwnedFd,
    clock: &K,
    deadline: Tick,
    cleanup: (&Graveyard, &ActionMemoryPool),
) -> io::Result<()> {
    let StartedMount {
        mut child,
        pidfd,
        root,
        port,
    } = started;
    let finish = CancellationToken::new();
    let (kill, waiter) = kill_channel();
    let result = {
        let responder = respond(&port, script, Digest::from_bytes(SCRIPT), &finish);
        tokio::pin!(responder);
        let execution = {
            let runner = run_attempt_in_mount(
                spec,
                clock,
                None,
                waiter,
                kill.clone(),
                MountedLaunch {
                    supervisor: pidfd.as_fd(),
                    admission,
                },
                Some(cleanup),
            );
            tokio::pin!(runner);
            tokio::select! {
                result = &mut runner => result.map_err(|error| phase("bwrap/execute", io::Error::other(error))),
                result = &mut responder => {
                    let _ = kill.kill(KillReason::Cancelled);
                    let _ = runner.await;
                    Err(phase("content responder", result.err().unwrap_or_else(|| io::Error::other("supervisor finished early"))))
                }
                () = clock.sleep_until(deadline) => {
                    let _ = kill.kill(KillReason::DeadlineExceeded);
                    let _ = runner.await;
                    Err(timed_out("bwrap/execute"))
                }
            }
        };
        let result = match execution {
            Ok(outcome) if outcome.exit_code == 0 && outcome.kill.is_none() => {
                check_output(&root).map_err(|error| phase("output", error))
            }
            Ok(outcome) => Err(phase(
                "bwrap/execute",
                io::Error::other(format!(
                    "action exited {} (kill: {:?}, stderr: {:?})",
                    outcome.exit_code, outcome.kill, outcome.stderr
                )),
            )),
            Err(error) => Err(error),
        };
        drop(root);
        drop(pidfd);
        match result {
            Ok(()) => {
                finish.cancel();
                match clock.timeout_at(deadline, &mut responder).await {
                    Ok(result) => result.map_err(|error| phase("finish", error)),
                    Err(_) => Err(timed_out("finish")),
                }
            }
            Err(error) => Err(error),
        }
    };
    drop(port);
    if result.is_err() {
        let _ = child.start_kill();
    }
    let status = if result.is_ok() {
        if let Ok(status) = clock.timeout_at(deadline, child.wait()).await {
            status.map_err(|error| phase("supervisor reap", error))?
        } else {
            let _ = child.start_kill();
            child
                .wait()
                .await
                .map_err(|error| phase("supervisor reap", error))?;
            return Err(timed_out("supervisor reap"));
        }
    } else {
        child
            .wait()
            .await
            .map_err(|error| phase("supervisor reap", error))?
    };
    result?;
    if !status.success() {
        return Err(phase(
            "supervisor",
            io::Error::other(format!("exited {status}")),
        ));
    }
    Ok(())
}

pub(crate) async fn probe_worker<K: Clock>(
    spec: &WorkerRuntimeSpec,
    clock: &K,
    cleanup: (&Graveyard, &ActionMemoryPool),
    admission: AttemptLeases,
) -> io::Result<()> {
    if rustix::process::geteuid().is_root() || rustix::process::getuid().is_root() {
        return Err(phase(
            "isolation",
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "worker must run as non-root",
            ),
        ));
    }
    let deadline = clock.monotonic() + spec.worker.vfs.probe_timeout.get();
    let (attempt_dir, attempt) = prepare(&spec.work_directory)?;
    let root = attempt_dir
        .0
        .parent()
        .ok_or_else(|| io::Error::other("missing scratch root"))?
        .to_path_buf();
    let settings = MountSettings::new(&spec.worker.vfs, PROBE_TREE_NODES, admission.caller_tasks());
    let manifest = manifest(Digest::from_bytes(SCRIPT), settings.manifest_entries())
        .map_err(|error| phase("manifest", error))?;
    let script = script_fd().map_err(|error| phase("sealed executable", error))?;
    let starting = spawn_supervisor(&spec.entrypoint, &attempt_dir.0, admission.clone())
        .map_err(|error| phase("mount namespace supervisor", error))?;
    let startup = clock
        .timeout_at(deadline, starting.ready(manifest, settings))
        .await;
    let ready = match startup {
        Ok(Ok(ready)) => ready,
        Ok(Err(error)) => {
            starting.cancel().await;
            return Err(phase("mount namespace, /dev/fuse or overlay", error));
        }
        Err(_) => {
            starting.cancel().await;
            return Err(timed_out("mount namespace, /dev/fuse or overlay"));
        }
    };
    let started = starting.into_started(ready);
    let run = RunSpec {
        attempt,
        entrypoint: spec.entrypoint.clone(),
        argv: vec!["./vfs-probe".into()],
        work_directory: root,
        working_directory: PathBuf::new(),
        environment: Vec::new(),
        output_paths: vec!["vfs-output".into()],
        platform: HashMap::from([
            (property::CPU_COUNT.into(), "1".into()),
            (property::MEMORY_KB.into(), "65536".into()),
            (property::NETWORK.into(), "not-requested".into()),
        ]),
        side_channel: SideChannelInputs::default(),
        reserved_memory_bytes: 64 * 1024 * 1024,
        reserved_cpu_millicores: 1000,
        guaranteed: false,
        priority: None,
        reserved_disk_bytes: 0,
        timeout: None,
        attempt_deadline: None,
        kill_grace: spec.actions.kill_grace,
        max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
    };
    let result = execute(started, admission, &run, &script, clock, deadline, cleanup).await;
    let cleanup = gang_os::fs::remove_dir_optional(&attempt_dir.0)
        .map_err(|error| phase("attempt cleanup", io::Error::other(error)));
    match (result, cleanup) {
        (Err(error), Err(cleanup)) => {
            tracing::warn!(%cleanup, "failed to clean up VFS probe");
            Err(error)
        }
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(())) => Ok(()),
    }
}
