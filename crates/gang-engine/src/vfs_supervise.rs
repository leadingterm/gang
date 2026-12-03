//! Isolated per-attempt FUSE and overlay supervisor.

use std::io;
use std::num::NonZeroUsize;
use std::os::fd::{AsFd, OwnedFd};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, mpsc};

use rustix::fs::{self, Mode, OFlags};
use rustix::io::Errno;
use rustix::net::{self, SendFlags};
use rustix::process::{self, Pid};
use rustix::thread::{self, CapabilitySet, CapabilitySets};
use tokio::sync::oneshot;
use vfs_fuse::{HandleBudget, Limits, Owner, Session};
use vfs_view::MountGeneration;

use crate::vfs_manifest;
use crate::vfs_message::{Message, MountSettings, Phase};
use crate::vfs_mounts::AttemptMounts;
use crate::vfs_remote::{Demand, RemoteView};
use crate::vfs_socket::PacketSocket;

const VFS_BLOCKING_THREADS: usize = 4;

/// Maximum threads in the VFS supervisor itself: setup, service, and the blocking pool.
pub const VFS_SUPERVISOR_TASKS: usize = 2 + VFS_BLOCKING_THREADS;

struct Fault {
    phase: Phase,
    error: io::Error,
}

impl Fault {
    fn new(phase: Phase, error: impl Into<io::Error>) -> Self {
        Self {
            phase,
            error: error.into(),
        }
    }

    fn message(&self) -> Message {
        Message::Fault {
            phase: self.phase,
            errno: self.error.raw_os_error().unwrap_or(0).max(0),
        }
    }
}

type Result<T> = std::result::Result<T, Fault>;

/// Enters an attempt's namespaces before executing the sandbox command.
///
/// Standard input must contain the supervisor's pidfd. The process must exit
/// after an error because it may have entered only part of its confinement.
///
/// # Errors
/// Returns an error if the parent has died, namespace entry or confinement fails,
/// or the requested working directory is inaccessible.
pub fn enter_vfs_mounts(parent: Pid, cwd: &Path) -> io::Result<()> {
    gang_os::arm_parent_death(parent)?;
    gang_os::enter_attempt_mounts(rustix::stdio::stdin())?;
    gang_os::arm_parent_death(parent)?;
    let null = fs::open("/dev/null", OFlags::RDONLY | OFlags::CLOEXEC, Mode::empty())?;
    rustix::stdio::dup2_stdin(&null)?;
    drop(null);
    drop_privileges()?;
    std::env::set_current_dir(cwd)
}

/// Runs the per-attempt supervisor in a fresh single-threaded process.
///
/// The connected private sequenced-packet socket must be supplied as standard input.
/// The process must exit after this function returns.
///
/// # Errors
/// Returns an error if isolation, mounting, confinement, or serving fails.
pub fn run_vfs_supervisor(parent: Pid, attempt_dir: &Path) -> io::Result<()> {
    let socket = rustix::io::fcntl_dupfd_cloexec(rustix::stdio::stdin(), 3)?;
    let replace_stdin = || -> io::Result<OwnedFd> {
        let null = fs::open("/dev/null", OFlags::RDONLY | OFlags::CLOEXEC, Mode::empty())?;
        rustix::stdio::dup2_stdin(&null)?;
        Ok(null)
    };
    let null = match replace_stdin() {
        Ok(null) => null,
        Err(error) => {
            let fault = Fault::new(Phase::Isolation, error);
            send_fault(&socket, &fault);
            return Err(fault.error);
        }
    };
    drop(null);
    match supervise(parent, attempt_dir, socket) {
        Ok(()) => Ok(()),
        Err(fault) => Err(fault.error),
    }
}

fn supervise(parent: Pid, attempt_dir: &Path, socket: OwnedFd) -> Result<()> {
    let setup = || -> Result<_> {
        gang_os::arm_parent_death(parent).map_err(|e| Fault::new(Phase::Isolation, e))?;
        gang_os::isolate_mount_supervisor().map_err(|e| Fault::new(Phase::Isolation, e))?;
        gang_os::arm_parent_death(parent).map_err(|e| Fault::new(Phase::Isolation, e))?;
        let mounts = AttemptMounts::new(attempt_dir).map_err(|e| Fault::new(Phase::Fuse, e))?;
        let fuse = mounts
            .mount_lower()
            .map_err(|e| Fault::new(Phase::Fuse, e))?;
        Ok((mounts, fuse))
    };
    let (mounts, fuse) = match setup() {
        Ok(value) => value,
        Err(fault) => {
            send_fault(&socket, &fault);
            return Err(fault);
        }
    };
    std::thread::scope(|scope| {
        let (startup_tx, startup_rx) = mpsc::sync_channel(1);
        let (merged_tx, merged_rx) = oneshot::channel();
        let service = scope.spawn(move || service(socket, fuse, startup_tx, merged_rx));
        if let Ok(paths) = startup_rx.recv() {
            let merged = prepare(&mounts, &paths);
            let _ = merged_tx.send(merged);
        }
        service.join().unwrap_or_else(|_| {
            Err(Fault::new(
                Phase::Serve,
                io::Error::other("VFS service thread failed"),
            ))
        })
    })
}

fn prepare(mounts: &AttemptMounts, paths: &[PathBuf]) -> Result<OwnedFd> {
    let merged = mounts
        .mount_merged()
        .map_err(|e| Fault::new(Phase::Overlay, e))?;
    for path in paths {
        prepare_directory(&merged, path).map_err(|e| Fault::new(Phase::PrepareDirectories, e))?;
    }
    process::fchdir(&merged).map_err(|e| Fault::new(Phase::Confinement, e))?;
    process::chroot(".").map_err(|e| Fault::new(Phase::Confinement, e))?;
    process::chdir("/").map_err(|e| Fault::new(Phase::Confinement, e))?;
    drop_privileges().map_err(|e| Fault::new(Phase::Confinement, e))?;
    Ok(merged)
}

fn prepare_directory(root: &OwnedFd, path: &Path) -> io::Result<()> {
    let mut current = root.try_clone()?;
    for component in path.components() {
        let Component::Normal(name) = component else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid work directory",
            ));
        };
        match fs::mkdirat(&current, name, Mode::from_raw_mode(0o755)) {
            Ok(()) | Err(Errno::EXIST) => {}
            Err(error) => return Err(error.into()),
        }
        current = fs::openat(
            &current,
            name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
    }
    Ok(())
}

fn drop_privileges() -> io::Result<()> {
    thread::clear_ambient_capability_set()?;
    thread::set_capabilities(
        None,
        CapabilitySets {
            effective: CapabilitySet::empty(),
            permitted: CapabilitySet::empty(),
            inheritable: CapabilitySet::empty(),
        },
    )?;
    thread::set_no_new_privs(true)?;
    Ok(())
}

fn send_fault(socket: &OwnedFd, fault: &Fault) {
    let _ = net::send(
        socket,
        &fault.message().encode(),
        SendFlags::NOSIGNAL | SendFlags::DONTWAIT,
    );
}

fn service(
    socket: OwnedFd,
    fuse: OwnedFd,
    startup: mpsc::SyncSender<Vec<PathBuf>>,
    merged: oneshot::Receiver<Result<OwnedFd>>,
) -> Result<()> {
    if let Err(error) = drop_privileges() {
        let fault = Fault::new(Phase::Confinement, error);
        send_fault(&socket, &fault);
        return Err(fault);
    }
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(VFS_BLOCKING_THREADS)
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            let fault = Fault::new(Phase::Serve, error);
            send_fault(&socket, &fault);
            return Err(fault);
        }
    };
    runtime.block_on(async {
        let report_socket = socket
            .try_clone()
            .map_err(|e| Fault::new(Phase::Manifest, e))?;
        let socket = match PacketSocket::new(socket) {
            Ok(socket) => socket,
            Err(error) => {
                let fault = Fault::new(Phase::Manifest, error);
                send_fault(&report_socket, &fault);
                return Err(fault);
            }
        };
        drop(report_socket);
        let socket = Arc::new(socket);
        let result = serve(&socket, fuse, startup, merged).await;
        if let Err(fault) = &result {
            let _ = fault.message().send(&socket, None).await;
        }
        result
    })
}

fn fuse_limits(settings: MountSettings) -> Result<Limits> {
    Ok(Limits {
        requests: settings.requests,
        caller_tasks: settings.caller_tasks,
        inodes: settings.input_tree_nodes,
        handles: usize::try_from(settings.handle_memory.as_u64())
            .ok()
            .and_then(NonZeroUsize::new)
            .and_then(|bytes| HandleBudget::new(bytes).capacity_for::<RemoteView>())
            .ok_or_else(|| Fault::new(Phase::Fuse, io::ErrorKind::InvalidInput))?,
    })
}

async fn serve(
    socket: &Arc<PacketSocket>,
    fuse: OwnedFd,
    startup: mpsc::SyncSender<Vec<PathBuf>>,
    merged: oneshot::Receiver<Result<OwnedFd>>,
) -> Result<()> {
    let packet = socket
        .recv()
        .await
        .map_err(|e| Fault::new(Phase::Manifest, e))?
        .ok_or_else(|| Fault::new(Phase::Manifest, io::ErrorKind::UnexpectedEof))?;
    let (message, fd) = Message::receive(packet).map_err(|e| Fault::new(Phase::Manifest, e))?;
    let (Message::Manifest(settings), Some(fd)) = (message, fd) else {
        return Err(Fault::new(Phase::Manifest, io::ErrorKind::InvalidData));
    };
    let manifest = vfs_manifest::decode(fd, settings.manifest_entries())
        .map_err(|e| Fault::new(Phase::Manifest, e))?;
    let mut random = [0; 16];
    getrandom::fill(&mut random).map_err(|e| Fault::new(Phase::Fuse, io::Error::other(e)))?;
    let mut first = [0; 8];
    let mut second = [0; 8];
    first.copy_from_slice(&random[..8]);
    second.copy_from_slice(&random[8..]);
    let demand = Arc::new(Demand::new(settings.manifest_entries()));
    let view = RemoteView::new(
        manifest.root,
        manifest.directories,
        Arc::clone(socket),
        MountGeneration::new(u64::from_ne_bytes(first), u64::from_ne_bytes(second)),
        Arc::clone(&demand),
    );
    let limits = fuse_limits(settings)?;
    let owner = Owner {
        uid: process::getuid().as_raw(),
        gid: process::getgid().as_raw(),
    };
    let session = tokio::select! {
        result = Session::start(fuse, view, limits, owner) => result.map_err(|e| Fault::new(Phase::Fuse, e))?,
        result = socket.recv() => {
            result.map_err(|e| Fault::new(Phase::Manifest, e))?;
            return Err(Fault::new(Phase::Manifest, io::ErrorKind::UnexpectedEof));
        }
    };
    if startup.send(manifest.work_dirs).is_err() {
        let _ = session.shutdown().await;
        return Err(Fault::new(Phase::Serve, io::ErrorKind::BrokenPipe));
    }
    let merged = match merged.await {
        Ok(Ok(fd)) => fd,
        Ok(Err(fault)) => {
            let _ = session.shutdown().await;
            return Err(fault);
        }
        Err(_) => {
            let _ = session.shutdown().await;
            return Err(Fault::new(Phase::Confinement, io::ErrorKind::BrokenPipe));
        }
    };
    if let Err(error) = Message::Ready.send(socket, Some(merged.as_fd())).await {
        let _ = session.shutdown().await;
        return Err(Fault::new(Phase::Serve, error));
    }
    let received = socket.recv().await.map_err(|e| Fault::new(Phase::Serve, e));
    let finish = match received {
        Ok(None) => false,
        Ok(Some(packet)) => match Message::receive(packet) {
            Ok((Message::Finish, None)) => true,
            Ok(_) => {
                let _ = session.shutdown().await;
                return Err(Fault::new(Phase::Serve, io::ErrorKind::InvalidData));
            }
            Err(error) => {
                let _ = session.shutdown().await;
                return Err(Fault::new(Phase::Serve, error));
            }
        },
        Err(fault) => {
            let _ = session.shutdown().await;
            return Err(fault);
        }
    };
    let read_bytes = session.read_bytes();
    let shed_requests = session.shed_requests();
    if session.shutdown().await.is_some() {
        return Err(Fault::new(
            Phase::Serve,
            io::Error::other("VFS session failed"),
        ));
    }
    if finish {
        send_finished(socket, &demand, read_bytes, shed_requests).await?;
    }
    Ok(())
}

async fn send_finished(
    socket: &PacketSocket,
    demand: &Demand,
    read_bytes: u64,
    shed_requests: u64,
) -> Result<()> {
    let (demand_nodes, executable_acquisitions) = demand.counts();
    Message::Finished {
        read_bytes,
        demand_nodes,
        executable_acquisitions,
        shed_requests,
    }
    .send(socket, None)
    .await
    .map_err(|e| Fault::new(Phase::Serve, e))
}

#[cfg(test)]
mod tests {
    use gang_config::WorkerVfsConfig;

    use super::*;

    #[test]
    fn fuse_inode_limit_matches_shared_root_inclusive_setting() {
        let config = WorkerVfsConfig::default();
        for nodes in [1, 23] {
            let settings = MountSettings::new(
                &config,
                NonZeroUsize::new(nodes).unwrap(),
                NonZeroUsize::MIN,
            );
            let limits = fuse_limits(settings).map_err(|fault| fault.error).unwrap();
            assert_eq!(limits.inodes.get(), nodes);
            assert_eq!(settings.manifest_entries(), nodes - 1);
        }
    }
}
