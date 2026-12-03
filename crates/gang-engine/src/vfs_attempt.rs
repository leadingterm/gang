//! Worker-side lifetime of an isolated VFS mount.

use std::borrow::Borrow;
use std::collections::HashSet;
use std::fmt;
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::process::CommandExt as _;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, OnceLock};

use gang_cas::{DiskCas, Tiered};
use gang_clock::{Clock, Timestamp};
use gang_spi::ContentStore;
use gang_types::Digest;
use rustix::fs::{self, FileType};
use rustix::process::{self, Pid, PidfdFlags};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::vfs_broker::{self, AttemptLeases, DemandStats, LeaseFailure};
use crate::vfs_message::{Message, MountSettings, Phase};
use crate::vfs_socket::PacketSocket;

pub(crate) struct StartedMount {
    pub(crate) child: Child,
    pub(crate) pidfd: OwnedFd,
    pub(crate) root: OwnedFd,
    pub(crate) port: PacketSocket,
}

pub(crate) struct StartingMount {
    child: Child,
    port: PacketSocket,
}

pub(crate) struct ReadyMount {
    pidfd: OwnedFd,
    root: OwnedFd,
}

#[derive(Debug)]
struct SupervisorFault {
    phase: Phase,
    cause: io::Error,
}

impl fmt::Display for SupervisorFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "VFS supervisor failed in {:?}: {}",
            self.phase, self.cause
        )
    }
}

impl std::error::Error for SupervisorFault {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

pub(crate) fn spawn_supervisor(entrypoint: &Path, attempt_dir: &Path) -> io::Result<StartingMount> {
    if !entrypoint.is_absolute() || !attempt_dir.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "VFS paths must be absolute",
        ));
    }
    let (local, peer) = PacketSocket::pair()?;
    let port = PacketSocket::new(local)?;
    let mut command = Command::new(entrypoint);
    gang_os::restrict_inherited_fds(command.as_std_mut());
    command.as_std_mut().arg0("gang-vfs-supervisor");
    command
        .arg(std::process::id().to_string())
        .arg(attempt_dir)
        .env_clear()
        .stdin(Stdio::from(peer))
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    let child = command.spawn()?;
    drop(command);
    Ok(StartingMount { child, port })
}

impl StartingMount {
    pub(crate) async fn ready(
        &self,
        manifest: OwnedFd,
        settings: MountSettings,
    ) -> io::Result<ReadyMount> {
        let pid = self
            .child
            .id()
            .and_then(|id| i32::try_from(id).ok())
            .and_then(Pid::from_raw)
            .ok_or_else(|| io::Error::other("invalid VFS supervisor pid"))?;
        let pidfd = process::pidfd_open(pid, PidfdFlags::empty())?;
        Message::Manifest(settings)
            .send(&self.port, Some(manifest.as_fd()))
            .await?;
        let packet = self.port.recv().await?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "VFS supervisor closed during startup",
            )
        })?;
        match Message::receive(packet)? {
            (Message::Ready, Some(root)) => {
                if FileType::from_raw_mode(fs::fstat(&root)?.st_mode) != FileType::Directory {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "VFS root is not a directory",
                    ));
                }
                Ok(ReadyMount { pidfd, root })
            }
            (Message::Fault { phase, errno }, None) => {
                let cause = if errno == 0 {
                    io::Error::other("unspecified supervisor error")
                } else {
                    io::Error::from_raw_os_error(errno)
                };
                Err(io::Error::new(
                    cause.kind(),
                    SupervisorFault { phase, cause },
                ))
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected VFS startup message",
            )),
        }
    }

    pub(crate) fn into_started(self, ready: ReadyMount) -> StartedMount {
        StartedMount {
            child: self.child,
            port: self.port,
            pidfd: ready.pidfd,
            root: ready.root,
        }
    }

    pub(crate) async fn cancel(mut self) {
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }
}

struct SupervisorGuard {
    child: Option<Child>,
    broker: Option<JoinHandle<io::Result<DemandStats>>>,
    stop: CancellationToken,
}

impl Drop for SupervisorGuard {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

pub(crate) struct MountAttempt {
    root: Option<OwnedFd>,
    pidfd: Option<OwnedFd>,
    guard: SupervisorGuard,
    broker_result: Option<io::Result<DemandStats>>,
    finish: CancellationToken,
    failure: Arc<OnceLock<LeaseFailure>>,
    crashed: CancellationToken,
}

impl MountAttempt {
    pub(crate) fn new<F, S, K>(
        started: StartedMount,
        tiered: Tiered<F, S>,
        authorized: HashSet<(Digest, bool)>,
        attempt: AttemptLeases,
        clock: K,
        deadline: Timestamp,
    ) -> Self
    where
        F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
        S: ContentStore,
        K: Clock + 'static,
    {
        let StartedMount {
            child,
            pidfd,
            root,
            port,
        } = started;
        let finish = CancellationToken::new();
        let stop = CancellationToken::new();
        let crashed = CancellationToken::new();
        let failure = Arc::new(OnceLock::new());
        let broker_finish = finish.clone();
        let broker_stop = stop.clone();
        let broker_crashed = crashed.clone();
        let broker_failure = Arc::clone(&failure);
        let broker = tokio::spawn(async move {
            let result = vfs_broker::serve_leases(
                port,
                tiered,
                authorized,
                broker_finish,
                broker_stop.clone(),
                vfs_broker::TransferControls {
                    attempt,
                    clock,
                    deadline,
                    failure: broker_failure,
                },
            )
            .await;
            if result.is_err() && !broker_stop.is_cancelled() {
                broker_crashed.cancel();
            }
            result
        });
        Self {
            root: Some(root),
            pidfd: Some(pidfd),
            guard: SupervisorGuard {
                child: Some(child),
                broker: Some(broker),
                stop,
            },
            broker_result: None,
            finish,
            failure,
            crashed,
        }
    }

    pub(crate) fn root(&self) -> Option<BorrowedFd<'_>> {
        self.root.as_ref().map(AsFd::as_fd)
    }
    pub(crate) fn pidfd(&self) -> Option<BorrowedFd<'_>> {
        self.pidfd.as_ref().map(AsFd::as_fd)
    }
    pub(crate) fn failure(&self) -> Option<&LeaseFailure> {
        self.failure.get()
    }
    pub(crate) fn crashed(&self) -> &CancellationToken {
        &self.crashed
    }

    pub(crate) fn abort(&self) {
        if let Some(pidfd) = &self.pidfd
            && let Err(error) = process::pidfd_send_signal(pidfd, process::Signal::KILL)
            && error != rustix::io::Errno::SRCH
        {
            tracing::error!(%error, "failed to abort VFS supervisor");
        }
        self.guard.stop.cancel();
    }

    pub(crate) async fn finish(&mut self) -> io::Result<DemandStats> {
        drop(self.root.take());
        drop(self.pidfd.take());
        self.finish.cancel();
        if self.broker_result.is_none() {
            let broker = self
                .guard
                .broker
                .as_mut()
                .ok_or_else(|| io::Error::other("missing VFS broker"))?;
            let result = broker
                .await
                .map_err(io::Error::other)
                .and_then(|result| result);
            drop(self.guard.broker.take());
            self.broker_result = Some(result);
        }
        if matches!(&self.broker_result, Some(Err(_)))
            && let Some(child) = self.guard.child.as_mut()
        {
            let _ = child.start_kill();
        }
        let child = self
            .guard
            .child
            .as_mut()
            .ok_or_else(|| io::Error::other("missing VFS supervisor"))?;
        let exit_status = child.wait().await?;
        drop(self.guard.child.take());
        let stats = self
            .broker_result
            .take()
            .ok_or_else(|| io::Error::other("missing VFS broker result"))??;
        if !exit_status.success() {
            return Err(io::Error::other(format!(
                "VFS supervisor exited with {exit_status}"
            )));
        }
        Ok(stats)
    }

    pub(crate) async fn cancel(self) {
        let Self {
            root,
            pidfd,
            mut guard,
            ..
        } = self;
        drop(root);
        drop(pidfd);
        guard.stop.cancel();
        if let Some(child) = guard.child.as_mut() {
            let _ = child.start_kill();
        }
        if let Some(broker) = guard.broker.as_mut() {
            let _ = broker.await;
        }
        drop(guard.broker.take());
        if let Some(child) = guard.child.as_mut() {
            let _ = child.wait().await;
        }
        drop(guard.child.take());
    }
}
