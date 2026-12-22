#![expect(
    unsafe_code,
    reason = "signal masks, namespaces, mkfifo, kqueue and physical memory queries require unsafe calls"
)]

use std::ffi::CStr;
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::OwnedFd;
use std::ptr;

use tokio::io::Interest;
use unix_ready::AsyncDescriptor;

use crate::errors::CounterError;

/// Arms parent-death SIGKILL and checks that the expected parent survived setup.
///
/// # Errors
/// Returns the kernel error, or `ESRCH` if the parent changed before the check.
#[cfg(target_os = "linux")]
pub fn arm_parent_death(expected: rustix::process::Pid) -> io::Result<()> {
    rustix::process::set_parent_process_death_signal(Some(rustix::process::Signal::KILL))?;
    if rustix::process::getppid() != Some(expected) {
        return Err(io::Error::from_raw_os_error(libc::ESRCH));
    }
    Ok(())
}

/// Prevents a child command from inheriting descriptors other than standard streams.
/// If the kernel cannot set the close-on-exec flags, spawning the command fails.
#[cfg(target_os = "linux")]
pub fn restrict_inherited_fds(command: &mut std::process::Command) {
    use std::os::unix::process::CommandExt as _;

    // SAFETY: The child hook uses only raw syscalls; its descriptors remain open until exec.
    unsafe {
        command.pre_exec(|| {
            if libc::syscall(
                libc::SYS_close_range,
                3_u32,
                u32::MAX,
                libc::CLOSE_RANGE_CLOEXEC,
            ) != 0
            {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

/// Creates private user, mount and network namespaces for a mount supervisor.
///
/// Call before creating runtime threads. The caller must terminate on error: failure
/// after unsharing can leave the process in partially configured namespaces.
///
/// # Errors
/// Rejects root or mismatched real and effective IDs, and returns errors from
/// namespace creation, ID mapping, or making the mount tree private.
#[cfg(target_os = "linux")]
pub fn isolate_mount_supervisor() -> io::Result<()> {
    use rustix::process::{getegid, geteuid, getgid, getuid};

    let uid = getuid();
    let gid = getgid();
    if uid.is_root() || uid != geteuid() || gid != getegid() {
        return Err(io::Error::from_raw_os_error(libc::EPERM));
    }
    // SAFETY: These flags do not unshare memory, file descriptors, or signal
    // handlers; the kernel rejects user namespace unshare in a multithreaded process.
    if unsafe { libc::unshare(libc::CLONE_NEWUSER | libc::CLONE_NEWNS | libc::CLONE_NEWNET) } != 0 {
        return Err(io::Error::last_os_error());
    }
    std::fs::write(
        "/proc/self/uid_map",
        format!("{} {} 1\n", uid.as_raw(), uid.as_raw()),
    )?;
    std::fs::write("/proc/self/setgroups", "deny")?;
    std::fs::write(
        "/proc/self/gid_map",
        format!("{} {} 1\n", gid.as_raw(), gid.as_raw()),
    )?;
    // SAFETY: The target is a valid NUL-terminated path, and null source,
    // filesystem, and data pointers are valid for a propagation change.
    if unsafe {
        libc::mount(
            ptr::null(),
            c"/".as_ptr(),
            ptr::null(),
            libc::MS_REC | libc::MS_PRIVATE,
            ptr::null(),
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Atomically joins a supervisor's user and mount namespaces through its pidfd.
///
/// The network namespace is not joined. Call before creating runtime threads.
///
/// # Errors
/// Returns the kernel error if the descriptor is not a usable pidfd, the target
/// has exited, permissions are insufficient, or namespace joining is disallowed.
#[cfg(target_os = "linux")]
pub fn enter_attempt_mounts(supervisor: std::os::fd::BorrowedFd<'_>) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    // SAFETY: supervisor remains open for the call; the flags select only the
    // target process's user and mount namespaces in one pidfd setns operation.
    if unsafe {
        libc::setns(
            supervisor.as_raw_fd(),
            libc::CLONE_NEWUSER | libc::CLONE_NEWNS,
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// The `perf_event_attr` prefix up to `PERF_ATTR_SIZE_VER0`, the oldest layout the kernel accepts.
#[cfg(target_os = "linux")]
#[repr(C)]
struct PerfEventAttr {
    kind: u32,
    size: u32,
    config: u64,
    sample_period: u64,
    sample_type: u64,
    read_format: u64,
    flags: u64,
    wakeup_events: u32,
    bp_type: u32,
    config1: u64,
}

/// Opens an enabled hardware instruction counter that counts user space only, for the calling
/// process on any CPU, runs a short loop and requires the counter to have counted it: the counter
/// unprivileged instruction-budget gates read.
///
/// # Errors
/// [`CounterError::Open`] with the kernel's error: `ENOENT` when the host exposes no hardware
/// counters (a virtual machine without a virtual PMU), `EACCES` or `EPERM` when
/// `perf_event_paranoid` forbids it, or `ENOSYS` when the kernel lacks `perf_event_open`;
/// [`CounterError::Read`] when the counter cannot be read; [`CounterError::CountsNothing`] when it
/// opens and reads but counted no instructions.
#[cfg(target_os = "linux")]
pub fn probe_instruction_counter() -> Result<(), CounterError> {
    use std::os::fd::{FromRawFd as _, OwnedFd};

    const PERF_TYPE_HARDWARE: u32 = 0;
    const PERF_COUNT_HW_INSTRUCTIONS: u64 = 1;
    const PERF_ATTR_SIZE_VER0: u32 = 64;
    const EXCLUDE_KERNEL: u64 = 1 << 5;
    const EXCLUDE_HV: u64 = 1 << 6;
    const PERF_FLAG_FD_CLOEXEC: libc::c_ulong = 1 << 3;
    const WORK: u64 = 100_000;

    let attr = PerfEventAttr {
        kind: PERF_TYPE_HARDWARE,
        size: PERF_ATTR_SIZE_VER0,
        config: PERF_COUNT_HW_INSTRUCTIONS,
        sample_period: 0,
        sample_type: 0,
        read_format: 0,
        flags: EXCLUDE_KERNEL | EXCLUDE_HV,
        wakeup_events: 0,
        bp_type: 0,
        config1: 0,
    };
    // SAFETY: attr is a valid perf_event_attr prefix of the size it declares and outlives the
    // call; the remaining arguments select this process on any CPU with no group leader.
    let descriptor = unsafe {
        libc::syscall(
            libc::SYS_perf_event_open,
            &raw const attr,
            0 as libc::pid_t,
            -1 as libc::c_int,
            -1 as libc::c_int,
            PERF_FLAG_FD_CLOEXEC,
        )
    };
    let Ok(descriptor) = i32::try_from(descriptor) else {
        return Err(CounterError::Open(io::Error::from_raw_os_error(
            libc::EOVERFLOW,
        )));
    };
    if descriptor < 0 {
        return Err(CounterError::Open(io::Error::last_os_error()));
    }
    // SAFETY: a successful perf_event_open returned a descriptor this call owns.
    let counter = unsafe { OwnedFd::from_raw_fd(descriptor) };
    let mut sink = 0_u64;
    for step in 0..WORK {
        sink = std::hint::black_box(sink.wrapping_add(step));
    }
    std::hint::black_box(sink);
    let mut count = [0_u8; 8];
    let read = rustix::io::read(&counter, &mut count)
        .map_err(|errno| CounterError::Read(io::Error::from(errno)))?;
    if read != count.len() {
        return Err(CounterError::Read(io::Error::from(
            io::ErrorKind::UnexpectedEof,
        )));
    }
    if u64::from_ne_bytes(count) == 0 {
        return Err(CounterError::CountsNothing);
    }
    Ok(())
}

/// Hardware counters are probed on Linux only.
///
/// # Errors
/// Always [`CounterError::Open`] with [`io::ErrorKind::Unsupported`].
#[cfg(not(target_os = "linux"))]
pub fn probe_instruction_counter() -> Result<(), CounterError> {
    Err(CounterError::Open(io::Error::from(
        io::ErrorKind::Unsupported,
    )))
}

/// Returns the operating system's reported physical memory in bytes.
///
/// # Errors
/// Returns an I/O error if the operating system query fails or its result is invalid.
#[cfg(target_os = "linux")]
pub fn physical_memory() -> io::Result<gang_types::Bytes> {
    let mut info = MaybeUninit::<libc::sysinfo>::uninit();
    // SAFETY: info points to writable storage for a sysinfo struct, initialized on success.
    if unsafe { libc::sysinfo(info.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: a successful sysinfo call initialized the entire struct.
    let info = unsafe { info.assume_init() };
    let total = u64::try_from(u128::from(info.totalram))
        .ok()
        .and_then(|ram| ram.checked_mul(u64::from(info.mem_unit)))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "physical memory overflow"))?;
    Ok(gang_types::Bytes::new(total))
}

/// Returns the operating system's reported physical memory in bytes.
///
/// # Errors
/// Returns an I/O error if the operating system query fails or its result is invalid.
#[cfg(target_os = "macos")]
pub fn physical_memory() -> io::Result<gang_types::Bytes> {
    let mut total = 0_u64;
    let mut len = std::mem::size_of_val(&total);
    // SAFETY: the name is NUL-terminated, and total and len are valid writable buffers.
    if unsafe {
        libc::sysctlbyname(
            c"hw.memsize".as_ptr(),
            (&raw mut total).cast(),
            &raw mut len,
            ptr::null_mut(),
            0,
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    if len != std::mem::size_of_val(&total) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid physical memory size",
        ));
    }
    Ok(gang_types::Bytes::new(total))
}

/// An asynchronously readable owned pipe. Dropping the reader closes its descriptor.
pub struct PipeReader(AsyncDescriptor);

impl PipeReader {
    /// Configures and registers an owned pipe for asynchronous reads.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if configuring or registering the descriptor fails.
    pub fn new(fd: OwnedFd) -> io::Result<Self> {
        AsyncDescriptor::new(fd).map(Self)
    }

    /// Reads into `buffer` without blocking an executor thread.
    ///
    /// Returns the number of bytes read, or zero for an empty buffer or at EOF.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if waiting for readiness or reading the descriptor fails.
    pub async fn read(&self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        self.0
            .io(Interest::READABLE, |fd| {
                rustix::io::read(fd, &mut *buffer).map_err(Into::into)
            })
            .await
    }
}

pub(crate) fn thread_mask(
    how: libc::c_int,
    set: Option<&libc::sigset_t>,
) -> io::Result<libc::sigset_t> {
    let mut previous = MaybeUninit::<libc::sigset_t>::uninit();
    let set = set.map_or(ptr::null(), ptr::from_ref);
    // SAFETY: set is null or points to a live signal set, and previous is writable storage.
    let error = unsafe { libc::pthread_sigmask(how, set, previous.as_mut_ptr()) };
    if error != 0 {
        return Err(io::Error::from_raw_os_error(error));
    }
    // SAFETY: pthread_sigmask initialized the previous mask on success.
    Ok(unsafe { previous.assume_init() })
}

pub(crate) fn signal_set(signals: &[libc::c_int]) -> libc::sigset_t {
    let mut set = MaybeUninit::<libc::sigset_t>::uninit();
    // SAFETY: set points to writable storage for a signal set; sigemptyset initializes it.
    unsafe { libc::sigemptyset(set.as_mut_ptr()) };
    // SAFETY: sigemptyset initialized the signal set.
    let mut set = unsafe { set.assume_init() };
    for &signal in signals {
        // SAFETY: set is initialized and uniquely borrowed; signal is passed by value.
        unsafe { libc::sigaddset(&raw mut set, signal) };
    }
    set
}

pub(crate) fn mkfifo(path: &CStr, mode: rustix::fs::Mode) -> io::Result<()> {
    // SAFETY: path is a valid NUL-terminated C string and mode is passed by value.
    if unsafe { libc::mkfifo(path.as_ptr(), mode.bits()) } == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

/// An event queue watching one process for exit.
#[cfg(target_os = "macos")]
pub struct ProcessExitQueue(std::os::fd::OwnedFd);

#[cfg(target_os = "macos")]
impl ProcessExitQueue {
    /// Registers an exit filter before the process is signalled.
    ///
    /// # Errors
    ///
    /// Returns the kernel error if creating or registering the queue fails.
    pub fn new(pid: rustix::process::Pid) -> rustix::io::Result<Self> {
        use rustix::event::kqueue::{
            Event, EventFilter, EventFlags, ProcessEvents, kevent, kqueue,
        };

        let fd = kqueue()?;
        let change = Event::new(
            EventFilter::Proc {
                pid,
                flags: ProcessEvents::EXIT,
            },
            EventFlags::ADD,
            ptr::null_mut(),
        );
        // SAFETY: The process filter refers to a PID, not a file descriptor.
        unsafe {
            kevent(
                &fd,
                &[change],
                &mut [change; 0],
                Some(std::time::Duration::ZERO),
            )?
        };
        Ok(Self(fd))
    }

    /// Waits up to `timeout` for the registered process to exit.
    ///
    /// # Errors
    ///
    /// Returns the kernel error if waiting fails.
    pub fn wait(&self, timeout: std::time::Duration) -> rustix::io::Result<bool> {
        use rustix::event::kqueue::{Event, EventFlags, kevent_timespec};

        let deadline = std::time::Instant::now()
            .checked_add(timeout)
            .ok_or(rustix::io::Errno::INVAL)?;
        let mut events = [MaybeUninit::<Event>::uninit(); 1];
        loop {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            let timeout = rustix::event::Timespec {
                tv_sec: i64::try_from(remaining.as_secs()).map_err(|_| rustix::io::Errno::INVAL)?,
                tv_nsec: remaining.subsec_nanos().into(),
            };
            // SAFETY: The queue contains only a process filter and no referenced file descriptors.
            let result = unsafe { kevent_timespec(&self.0, &[], &mut events, Some(&timeout)) };
            let events = match result {
                Err(rustix::io::Errno::INTR) => continue,
                Err(error) => return Err(error),
                Ok((events, _)) => events,
            };
            if let Some(event) = events.first() {
                if event.flags().contains(EventFlags::ERROR) {
                    return Err(rustix::io::Errno::from_raw_os_error(
                        i32::try_from(event.data()).unwrap_or(rustix::io::Errno::IO.raw_os_error()),
                    ));
                }
                return Ok(true);
            }
            return Ok(false);
        }
    }
}

#[cfg(test)]
#[cfg(target_os = "macos")]
pub(crate) fn wait_for_zombie(pid: rustix::process::Pid) -> io::Result<()> {
    let id = pid.as_raw_pid().unsigned_abs();
    let mut info = MaybeUninit::uninit();
    let options = libc::WEXITED | libc::WNOWAIT;
    loop {
        // SAFETY: P_PID selects our child, and info can hold the returned siginfo_t.
        if unsafe { libc::waitid(libc::P_PID, id, info.as_mut_ptr(), options) } == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

#[cfg(test)]
pub(crate) fn contains_signal(set: &libc::sigset_t, signal: libc::c_int) -> bool {
    // SAFETY: set points to a live initialized signal set; signal is passed by value.
    unsafe { libc::sigismember(ptr::from_ref(set), signal) == 1 }
}

/// Bounds how long `socket` may leave transmitted data unacknowledged, or buffered data
/// untransmitted behind a zero window, before the kernel aborts the connection
/// (`TCP_USER_TIMEOUT`). This is what ends a connection whose peer stopped reading.
///
/// # Errors
///
/// Returns an error if the kernel rejects the option, or if `timeout` is not a whole number of
/// milliseconds between 1 and `i32::MAX` (about 24.8 days): the kernel reads 0 as "the system
/// default" and rejects a value that is negative as a signed `int`.
#[cfg(target_os = "linux")]
pub fn set_tcp_user_timeout(
    socket: &impl std::os::fd::AsFd,
    timeout: std::time::Duration,
) -> io::Result<()> {
    let millis = u32::try_from(timeout.as_millis())
        .ok()
        .filter(|millis| (1..=i32::MAX.unsigned_abs()).contains(millis))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "a TCP user timeout must be between 1 ms and i32::MAX ms",
            )
        })?;
    rustix::net::sockopt::set_tcp_user_timeout(socket, millis).map_err(io::Error::from)
}

/// Other platforms have no `TCP_USER_TIMEOUT`: a connection whose peer stopped reading stays open
/// until the peer's TCP connection ends.
///
/// # Errors
///
/// Never fails.
#[cfg(not(target_os = "linux"))]
pub fn set_tcp_user_timeout(
    _socket: &impl std::os::fd::AsFd,
    _timeout: std::time::Duration,
) -> io::Result<()> {
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod user_timeout_tests {
    use std::net::{TcpListener, TcpStream};
    use std::time::Duration;

    use gang_testkit::TestResult;

    use super::set_tcp_user_timeout;

    fn socket() -> TestResult<TcpStream> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        Ok(TcpStream::connect(listener.local_addr()?)?)
    }

    #[test]
    fn the_kernel_receives_the_timeout_in_milliseconds() -> TestResult {
        let socket = socket()?;
        set_tcp_user_timeout(&socket, Duration::from_millis(1))?;
        assert_eq!(rustix::net::sockopt::tcp_user_timeout(&socket)?, 1);
        let largest = Duration::from_millis(i32::MAX.unsigned_abs().into());
        set_tcp_user_timeout(&socket, largest)?;
        assert_eq!(
            rustix::net::sockopt::tcp_user_timeout(&socket)?,
            i32::MAX.unsigned_abs()
        );
        Ok(())
    }

    #[test]
    fn a_timeout_the_kernel_would_read_as_default_or_reject_is_refused() -> TestResult {
        let socket = socket()?;
        for timeout in [
            Duration::ZERO,
            Duration::from_micros(999),
            Duration::from_millis(u64::from(i32::MAX.unsigned_abs()) + 1),
        ] {
            let error = set_tcp_user_timeout(&socket, timeout).expect_err("out of range");
            assert_eq!(
                error.kind(),
                std::io::ErrorKind::InvalidInput,
                "{timeout:?}"
            );
        }
        Ok(())
    }
}
