//! Unix-only kernel-ring OS layer: cgroup v2 trees, private files and directories, atomic writes,
//! filesystem space, advisory file locks, bounded child runs, process groups, parent exits, logged
//! spawning and shutdown signals.
//!
//! ```
//! use gang_os::fs::{PRIVATE_FILE, ensure_private_dir, read_optional};
//!
//! let dir = tempfile::tempdir()?;
//! let state = dir.path().join("state");
//! let private = ensure_private_dir(&state)?;
//! let file = state.join("token");
//! assert_eq!(read_optional(&file)?, None);
//! private.write_atomic("token", b"secret", PRIVATE_FILE)?;
//! assert_eq!(read_optional(&file)?.as_deref(), Some(&b"secret"[..]));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

pub mod cgroup;
mod descendants;
mod errors;
pub mod fs;
mod lock;
mod process;
mod scope_tasks;
mod signal;
mod sys;

pub use descendants::DescendantTracker;
pub use errors::{CounterError, PathIo, RunError, SpawnError};
pub use lock::{DirectoryLock, FileLock};
pub use process::{
    ParentExit, ProcessGroup, RunOutput, join_parent_group, parent_process_group, run_bounded,
    spawn_logged, spawn_logged_piped, terminate_process,
};
pub use signal::{TerminationsBlocked, block_terminations, clear_mask, shutdown_signal};
pub use sys::PipeReader;
#[cfg(target_os = "macos")]
pub use sys::ProcessExitQueue;
#[cfg(target_os = "linux")]
pub use sys::{
    arm_parent_death, enter_attempt_mounts, isolate_mount_supervisor, restrict_inherited_fds,
};
pub use sys::{physical_memory, probe_instruction_counter, set_tcp_user_timeout};
