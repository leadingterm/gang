use std::collections::{BTreeMap, HashMap};
use std::error::Error;
use std::io;
use std::num::NonZeroUsize;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use bytes::Bytes;
use futures::StreamExt as _;
use futures::stream::FuturesUnordered;
use polyfuse_kernel::fuse_opcode::{
    FUSE_BATCH_FORGET, FUSE_DESTROY, FUSE_FORGET, FUSE_INIT, FUSE_INTERRUPT, FUSE_READ,
};
use polyfuse_kernel::{fuse_forget_in, fuse_interrupt_in};
use rustix::io::{Errno, FdFlags, fcntl_getfd};
use tokio::io::Interest;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use unix_ready::AsyncDescriptor;
use vfs_mount::ReadOnlyView;
use zerocopy::IntoBytes as _;

use crate::dispatch::Dispatch;
use crate::wire::{self, Request};

/// Hard bounds for one mounted lower tree.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Simultaneous kernel lookup references to distinct inodes, including root.
    pub inodes: NonZeroUsize,
    /// Simultaneously open file and directory handles.
    pub handles: NonZeroUsize,
    /// Simultaneous ordinary FUSE requests executing in userspace.
    pub requests: NonZeroUsize,
    /// Sum of enforced task ceilings for all scopes that can access the mount.
    pub caller_tasks: NonZeroUsize,
}

impl Limits {
    fn outstanding(self) -> io::Result<usize> {
        self.caller_tasks
            .get()
            .checked_add(usize::from(wire::MAX_BACKGROUND))
            .filter(|&count| count.checked_mul(wire::REQUEST_CAPACITY).is_some())
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "FUSE request bound overflow")
            })
    }
}

/// Stable inode ownership in the user namespace that mounted the lower.
#[derive(Debug, Clone, Copy)]
pub struct Owner {
    /// User ID as seen from the mount's user namespace.
    pub uid: u32,
    /// Group ID as seen from the mount's user namespace.
    pub gid: u32,
}

/// First infrastructure failure seen by one session, independent of the action exit code.
#[derive(Debug, thiserror::Error)]
pub enum Failure<Backing: Error + 'static> {
    /// The authorized view could not deliver verified data.
    #[error("virtual filesystem backing failed")]
    Backing(#[source] Backing),
    /// A read from a verified lease did not succeed.
    #[error("could not read the verified file lease")]
    LeaseIo(#[source] io::Error),
    /// The kernel connection failed outside of an orderly teardown.
    #[error("virtual filesystem kernel connection failed")]
    Transport(#[source] io::Error),
    /// The session ran out of inode state or exhausted an identifier space.
    #[error("virtual filesystem session capacity exhausted")]
    Capacity,
}

#[derive(Debug)]
pub(crate) enum RequestError<Backing: Error + 'static> {
    Errno(Errno),
    Failure(Failure<Backing>),
}

type Latch<Backing> = Arc<OnceLock<Arc<Failure<Backing>>>>;

#[derive(Default)]
struct Counters {
    read_bytes: AtomicU64,
    shed_requests: AtomicU64,
}

/// A supervised FUSE connection. The caller owns mounting and unmounting the lower.
pub struct Session<Backing: Error + Send + Sync + 'static> {
    connection: Weak<AsyncDescriptor>,
    failure: Latch<Backing>,
    counters: Arc<Counters>,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl<Backing: Error + Send + Sync + 'static> Session<Backing> {
    /// Starts servicing an already mounted read-only Linux `/dev/fuse` connection.
    ///
    /// The mount owner must install the descriptor atomically close-on-exec, restrict
    /// the mount to the authorized peer, and use a maximum read size of 128 KiB.
    ///
    /// # Errors
    ///
    /// Returns an error if the connection cannot negotiate the FUSE protocol.
    pub async fn start<View>(
        fd: OwnedFd,
        view: View,
        limits: Limits,
        owner: Owner,
    ) -> io::Result<Self>
    where
        View: ReadOnlyView<Failure = Backing> + Send + 'static,
        View::Lease: 'static,
    {
        if !fcntl_getfd(&fd)?.contains(FdFlags::CLOEXEC) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "FUSE descriptor is missing close-on-exec",
            ));
        }
        let fd = Arc::new(AsyncDescriptor::new(fd)?);
        let connection = Arc::downgrade(&fd);
        Self::start_on(fd, connection, view, limits, owner).await
    }

    async fn start_on<View>(
        transport: Arc<impl Connection + 'static>,
        connection: Weak<AsyncDescriptor>,
        view: View,
        limits: Limits,
        owner: Owner,
    ) -> io::Result<Self>
    where
        View: ReadOnlyView<Failure = Backing> + Send + 'static,
        View::Lease: 'static,
    {
        let cancel = CancellationToken::new();
        let failure = Latch::default();
        let counters = Arc::<Counters>::default();
        let (ready_tx, ready_rx) = oneshot::channel();
        let session_cancel = cancel.clone();
        let session_failure = Arc::clone(&failure);
        let session_counters = Arc::clone(&counters);
        let task = tokio::spawn(async move {
            if let Err(error) = run(
                transport.as_ref(),
                Dispatch::new(view, limits, owner),
                limits,
                &session_cancel,
                &session_failure,
                &session_counters,
                ready_tx,
            )
            .await
            {
                latch(&session_failure, Failure::Transport(error));
            }
        });
        let session = Self {
            connection,
            failure,
            counters,
            cancel,
            task,
        };
        match ready_rx.await {
            Ok(Ok(())) => Ok(session),
            Ok(Err(error)) => {
                let _ = session.shutdown().await;
                Err(error)
            }
            Err(_) => {
                let _ = session.shutdown().await;
                Err(io::Error::other(
                    "FUSE connection closed during initialization",
                ))
            }
        }
    }

    /// Returns the first terminal failure, if any, without clearing it.
    #[must_use]
    pub fn failure(&self) -> Option<Arc<Failure<Backing>>> {
        self.failure.get().cloned()
    }

    /// Returns regular file bytes returned to the kernel, excluding cache hits in the VFS layer.
    #[must_use]
    pub fn read_bytes(&self) -> u64 {
        self.counters.read_bytes.load(Ordering::Relaxed)
    }

    /// Returns ordinary requests rejected because the declared mount workload was exceeded.
    #[must_use]
    pub fn shed_requests(&self) -> u64 {
        self.counters.shed_requests.load(Ordering::Relaxed)
    }

    /// Invalidates cached attributes and pages for a kernel inode in this mount.
    ///
    /// # Errors
    ///
    /// Returns a kernel error if the connection has ended or the notification fails.
    pub fn invalidate_inode(&self, ino: u64) -> io::Result<()> {
        let fd = self.connection.upgrade().ok_or(Errno::NODEV)?;
        wire::invalidate_inode(fd.as_fd(), ino)
    }

    /// Cancels live requests and joins the connection after the merged root is drained.
    pub async fn shutdown(mut self) -> Option<Arc<Failure<Backing>>> {
        self.cancel.cancel();
        if let Err(error) = (&mut self.task).await {
            latch(&self.failure, Failure::Transport(io::Error::other(error)));
        }
        self.failure()
    }
}

impl<Backing: Error + Send + Sync + 'static> Drop for Session<Backing> {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn latch<Backing: Error + 'static>(failure: &Latch<Backing>, cause: Failure<Backing>) {
    let _ = failure.set(Arc::new(cause));
}

async fn receive(fd: &AsyncDescriptor, buffer: &mut [u8]) -> io::Result<usize> {
    fd.io(Interest::READABLE, |fd| {
        rustix::io::read(fd, &mut *buffer).map_err(Into::into)
    })
    .await
}

trait Connection: Send + Sync {
    fn receive<'a>(
        &'a self,
        buffer: &'a mut [u8],
    ) -> impl Future<Output = io::Result<usize>> + Send + 'a;
    fn send(&self, unique: u64, error: Option<Errno>, body: &[u8]) -> io::Result<bool>;
}

impl Connection for AsyncDescriptor {
    async fn receive(&self, buffer: &mut [u8]) -> io::Result<usize> {
        receive(self, buffer).await
    }

    fn send(&self, unique: u64, error: Option<Errno>, body: &[u8]) -> io::Result<bool> {
        send(self.as_fd(), unique, error, body)
    }
}

fn send(fd: BorrowedFd<'_>, unique: u64, error: Option<Errno>, body: &[u8]) -> io::Result<bool> {
    loop {
        match wire::reply(fd, unique, error, body) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.raw_os_error() == Some(Errno::NOENT.raw_os_error()) => {
                return Ok(false);
            }
            result => return result.map(|()| true),
        }
    }
}

async fn initialize(
    connection: &impl Connection,
    buffer: &mut [u8],
    stop: &CancellationToken,
) -> io::Result<()> {
    let initial = tokio::select! {
        () = stop.cancelled() => return Err(Errno::INTR.into()),
        read = connection.receive(buffer) => read?,
    };
    let init = Request::parse(&buffer[..initial])?;
    if init.opcode() != Some(FUSE_INIT) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected FUSE INIT",
        ));
    }
    let response = wire::init_reply(&init)?;
    if !connection.send(init.header.unique, None, response.as_bytes())? {
        return Err(Errno::NODEV.into());
    }
    Ok(())
}

async fn run<View: ReadOnlyView>(
    connection: &impl Connection,
    dispatch: Dispatch<View>,
    limits: Limits,
    stop: &CancellationToken,
    failure: &Latch<View::Failure>,
    counters: &Counters,
    ready: oneshot::Sender<io::Result<()>>,
) -> io::Result<()>
where
    View::Lease: 'static,
{
    let mut buffer = vec![0; wire::REQUEST_CAPACITY];
    let capacity = match limits.outstanding() {
        Ok(capacity) => capacity,
        Err(error) => {
            let _ = ready.send(Err(error));
            return Ok(());
        }
    };
    let initialized = initialize(connection, &mut buffer, stop).await;
    let success = initialized.is_ok();
    if ready.send(initialized).is_err() || !success {
        return Ok(());
    }

    let dispatch = &dispatch;
    let mut pending = FuturesUnordered::new();
    let mut interrupts = HashMap::<u64, CancellationToken>::new();
    let mut queued = RequestQueue::default();
    let outcome = loop {
        while pending.len() < limits.requests.get() {
            let Some((unique, frame)) = queued.frames.pop_first() else {
                break;
            };
            let cancel = stop.child_token();
            interrupts.insert(unique, cancel.clone());
            pending.push(async move {
                let (opcode, result) = match Request::parse(&frame) {
                    Ok(request) => (request.opcode(), dispatch.run(&request, &cancel).await),
                    Err(error) => (None, Err(RequestError::Failure(Failure::Transport(error)))),
                };
                (unique, opcode, result, frame)
            });
        }
        let incoming = tokio::select! {
            () = stop.cancelled() => break Ok(()),
            Some((unique, opcode, result, frame)) = pending.next() => {
                queued.recycle(frame);
                interrupts.remove(&unique);
                if let Err(error) = complete(connection, dispatch, (unique, opcode, result), failure, counters) {
                    break Err(error);
                }
                continue;
            }
            incoming = connection.receive(&mut buffer) => incoming,
        };

        let (count, request) = match incoming
            .and_then(|count| Request::parse(&buffer[..count]).map(|request| (count, request)))
        {
            Ok(parsed) => parsed,
            Err(error) => break Err(error),
        };
        let unique = request.header.unique;
        match control(connection, dispatch, &request, &interrupts, &mut queued) {
            Ok(Control::Continue) => continue,
            Ok(Control::Stop) => break Ok(()),
            Ok(Control::Dispatch) => {}
            Err(error) => break Err(error),
        }
        if pending.len() + queued.frames.len() >= capacity {
            match connection.send(unique, Some(Errno::IO), &[]) {
                Ok(true) => {
                    counters.shed_requests.fetch_add(1, Ordering::Relaxed);
                }
                Ok(false) => {}
                Err(error) => break Err(error),
            }
        } else {
            queued.push(unique, &buffer[..count]);
        }
    };

    for cancel in interrupts.values() {
        cancel.cancel();
    }
    for unique in queued.frames.into_keys() {
        let _ = connection.send(unique, Some(Errno::INTR), &[]);
    }
    while let Some((unique, _, result, _)) = pending.next().await {
        if let Err(RequestError::Failure(cause)) = result {
            latch(failure, cause);
        }
        let _ = connection.send(unique, Some(Errno::INTR), &[]);
    }
    outcome
}

#[derive(Default)]
struct RequestQueue {
    frames: BTreeMap<u64, Vec<u8>>,
    spare: Vec<Vec<u8>>,
}

impl RequestQueue {
    fn push(&mut self, unique: u64, bytes: &[u8]) {
        let mut frame = self.spare.pop().unwrap_or_default();
        frame.reserve_exact(bytes.len());
        frame.extend_from_slice(bytes);
        self.frames.insert(unique, frame);
    }

    fn recycle(&mut self, mut frame: Vec<u8>) {
        frame.clear();
        self.spare.push(frame);
    }

    fn remove(&mut self, unique: u64) -> bool {
        let Some(frame) = self.frames.remove(&unique) else {
            return false;
        };
        self.recycle(frame);
        true
    }
}

type Completed<Backing> = (
    u64,
    Option<polyfuse_kernel::fuse_opcode>,
    Result<Bytes, RequestError<Backing>>,
);

fn complete<View: ReadOnlyView>(
    connection: &impl Connection,
    dispatch: &Dispatch<View>,
    (unique, opcode, result): Completed<View::Failure>,
    failure: &Latch<View::Failure>,
    counters: &Counters,
) -> io::Result<()> {
    match result {
        Ok(body) => {
            if !connection.send(unique, None, &body)? {
                dispatch.retract(opcode, &body);
            } else if opcode == Some(FUSE_READ) {
                counters
                    .read_bytes
                    .fetch_add(body.len() as u64, Ordering::Relaxed);
            }
            Ok(())
        }
        Err(RequestError::Errno(errno)) => connection.send(unique, Some(errno), &[]).map(drop),
        Err(RequestError::Failure(cause)) => {
            latch(failure, cause);
            connection.send(unique, Some(Errno::IO), &[]).map(drop)
        }
    }
}

enum Control {
    Continue,
    Dispatch,
    Stop,
}

fn control<View: ReadOnlyView>(
    connection: &impl Connection,
    dispatch: &Dispatch<View>,
    request: &Request<'_>,
    pending: &HashMap<u64, CancellationToken>,
    queued: &mut RequestQueue,
) -> io::Result<Control> {
    let unique = request.header.unique;
    match request.opcode() {
        Some(FUSE_INTERRUPT) => {
            let interrupt: fuse_interrupt_in = request.arg()?;
            if let Some(cancel) = pending.get(&interrupt.unique) {
                cancel.cancel();
            } else if queued.remove(interrupt.unique) {
                connection.send(interrupt.unique, Some(Errno::INTR), &[])?;
            } else {
                connection.send(unique, Some(Errno::AGAIN), &[])?;
            }
        }
        Some(FUSE_FORGET) => {
            let forget: fuse_forget_in = request.arg()?;
            dispatch.forget(request.header.nodeid, forget.nlookup);
        }
        Some(FUSE_BATCH_FORGET) => {
            for forget in request.forget_batch()? {
                dispatch.forget(forget.nodeid, forget.nlookup);
            }
        }
        Some(FUSE_DESTROY) => {
            connection.send(unique, None, &[])?;
            return Ok(Control::Stop);
        }
        _ => return Ok(Control::Dispatch),
    }
    Ok(Control::Continue)
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::mem::size_of;
    use std::time::Duration;

    use polyfuse_kernel::fuse_opcode::{
        FUSE_GETATTR, FUSE_LOOKUP, FUSE_OPEN, FUSE_READ, FUSE_RELEASE,
    };
    use polyfuse_kernel::{
        FOPEN_KEEP_CACHE, fuse_batch_forget_in, fuse_entry_out, fuse_forget_one, fuse_in_header,
        fuse_init_in, fuse_init_out, fuse_open_in, fuse_open_out, fuse_read_in, fuse_release_in,
    };
    use vfs_mount::{ContentLease, ContentLeases, DirectoryResolution, ViewError};
    use vfs_testkit::{Reply, RequestReply, ScriptedKernel, ScriptedSource};
    use vfs_view::{Directory, Entry, EntryKind, MountGeneration, NodeId};
    use zerocopy::FromBytes as _;

    use super::*;

    struct Lower {
        source: Arc<ScriptedSource<()>>,
        directory: Arc<Directory<(), (), ()>>,
        metadata_gate: Option<CancellationToken>,
        content: Option<Arc<File>>,
    }

    struct Lease(Arc<File>);

    impl ContentLease for Lease {
        fn fd(&self) -> BorrowedFd<'_> {
            self.0.as_fd()
        }
    }

    impl ContentLeases for Lower {
        type ContentId = ();
        type Lease = Lease;
        type Failure = io::Error;

        async fn acquire(&self, key: &(), _: bool) -> Result<Lease, ViewError<io::Error>> {
            self.source.get(key).await.map_err(ViewError::Backing)?;
            self.content
                .clone()
                .map(Lease)
                .ok_or_else(|| ViewError::Backing(io::ErrorKind::InvalidData.into()))
        }
    }

    impl ReadOnlyView for Lower {
        type DirectoryId = ();
        type Link = ();

        fn root(&self) -> &() {
            &()
        }

        fn generation(&self) -> MountGeneration {
            MountGeneration::new(1, 1)
        }

        async fn resolve_directory(&self, (): &()) -> DirectoryResolution<Self> {
            if let Some(gate) = &self.metadata_gate {
                gate.cancelled().await;
            }
            Ok(Arc::clone(&self.directory))
        }

        async fn readlink(&self, (): &()) -> Result<Box<[u8]>, ViewError<io::Error>> {
            Err(ViewError::Absent)
        }

        fn observe_demand(&self, _: NodeId) {}
    }

    impl Connection for ScriptedKernel {
        async fn receive(&self, buffer: &mut [u8]) -> io::Result<usize> {
            Self::receive(self, buffer).await
        }

        fn send(&self, unique: u64, error: Option<Errno>, body: &[u8]) -> io::Result<bool> {
            Ok(self.reply(unique, error.map(Errno::raw_os_error), body))
        }
    }

    fn send_request(
        kernel: &ScriptedKernel,
        opcode: polyfuse_kernel::fuse_opcode,
        unique: u64,
        node: u64,
        body: &[u8],
    ) {
        let header = fuse_in_header {
            opcode: opcode as u32,
            unique,
            nodeid: node,
            uid: 12,
            gid: 13,
            len: u32::try_from(size_of::<fuse_in_header>() + body.len()).unwrap(),
            ..fuse_in_header::default()
        };
        let reply = match opcode {
            FUSE_FORGET | FUSE_BATCH_FORGET => RequestReply::None,
            FUSE_INTERRUPT => {
                RequestReply::Interrupt(fuse_interrupt_in::read_from_bytes(body).unwrap().unique)
            }
            _ => RequestReply::Required,
        };
        kernel.submit(unique, [header.as_bytes(), body].concat().into(), reply);
    }

    async fn response(kernel: &ScriptedKernel, unique: u64, errno: Option<Errno>) -> Bytes {
        let reply = kernel.response().await;
        assert!(reply.accepted, "unexpected stale reply {reply:?}");
        assert_eq!(reply.unique, unique);
        assert_eq!(reply.errno, errno.map(Errno::raw_os_error));
        reply.body
    }

    async fn start_test_session(view: Lower) -> (Arc<ScriptedKernel>, Session<io::Error>, usize) {
        let kernel = Arc::<ScriptedKernel>::default();
        let init = fuse_init_in {
            major: 7,
            minor: 31,
            ..fuse_init_in::default()
        };
        send_request(&kernel, FUSE_INIT, 2, 0, init.as_bytes());
        let session = Session::start_on(
            Arc::clone(&kernel),
            Weak::new(),
            view,
            Limits {
                inodes: NonZeroUsize::new(3).unwrap(),
                handles: NonZeroUsize::MIN,
                requests: NonZeroUsize::MIN,
                caller_tasks: NonZeroUsize::MIN,
            },
            Owner { uid: 42, gid: 43 },
        )
        .await
        .unwrap();
        let init = fuse_init_out::read_from_bytes(&response(&kernel, 2, None).await).unwrap();
        (kernel, session, usize::from(init.max_background))
    }

    fn test_file(name: &[u8]) -> Entry<(), (), ()> {
        Entry::new(
            name.into(),
            EntryKind::File {
                content: (),
                length: 1,
                executable: false,
            },
        )
        .unwrap()
    }

    async fn lookup_node(kernel: &ScriptedKernel, unique: u64, name: &[u8]) -> u64 {
        send_request(kernel, FUSE_LOOKUP, unique, 1, name);
        fuse_entry_out::read_from_bytes(&response(kernel, unique, None).await)
            .unwrap()
            .nodeid
    }

    async fn open_read(kernel: &ScriptedKernel, unique: u64, node: u64) -> fuse_read_in {
        send_request(
            kernel,
            FUSE_OPEN,
            unique,
            node,
            fuse_open_in::default().as_bytes(),
        );
        let open = fuse_open_out::read_from_bytes(&response(kernel, unique, None).await).unwrap();
        fuse_read_in {
            fh: open.fh,
            size: 1,
            ..fuse_read_in::default()
        }
    }

    #[tokio::test]
    async fn early_interrupt_is_requeued_and_cancels_the_registered_read() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let source = Arc::new(ScriptedSource::new([(
                (),
                Reply::Fault(io::ErrorKind::ConnectionReset),
            )]));
            let _held = source.gate_next(());
            let view = Lower {
                source,
                directory: Arc::new(Directory::new([test_file(b"file")].into()).unwrap()),
                metadata_gate: None,
                content: None,
            };
            let (kernel, session, _) = start_test_session(view).await;
            let node = lookup_node(&kernel, 4, b"file\0").await;
            let read = open_read(&kernel, 6, node).await;
            let interrupt = fuse_interrupt_in { unique: 8 };
            send_request(&kernel, FUSE_INTERRUPT, 9, 0, interrupt.as_bytes());
            response(&kernel, 9, Some(Errno::AGAIN)).await;
            send_request(&kernel, FUSE_READ, 8, node, read.as_bytes());
            response(&kernel, 8, Some(Errno::INTR)).await;
            assert!(session.shutdown().await.is_none());
            kernel.assert_drained();
        })
        .await
        .expect("early interrupt did not cancel the read on retry");
    }

    #[tokio::test]
    async fn forget_and_batch_forget_release_inodes_while_the_worker_is_stalled() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let source = Arc::new(ScriptedSource::new([(
                (),
                Reply::Fault(io::ErrorKind::ConnectionReset),
            )]));
            let held = source.gate_next(());
            let view = Lower {
                source,
                directory: Arc::new(
                    Directory::new([test_file(b"first"), test_file(b"second")].into()).unwrap(),
                ),
                metadata_gate: None,
                content: None,
            };
            let (kernel, session, _) = start_test_session(view).await;
            let first = lookup_node(&kernel, 4, b"first\0").await;
            let second = lookup_node(&kernel, 6, b"second\0").await;
            let read = open_read(&kernel, 8, first).await;
            send_request(&kernel, FUSE_READ, 10, first, read.as_bytes());
            held.entered().await;

            let forget = fuse_forget_in { nlookup: 1 };
            send_request(&kernel, FUSE_FORGET, 12, first, forget.as_bytes());
            let batch = fuse_batch_forget_in { count: 1, dummy: 0 };
            let item = fuse_forget_one {
                nodeid: second,
                nlookup: 1,
            };
            let batch = [batch.as_bytes(), item.as_bytes()].concat();
            send_request(&kernel, FUSE_BATCH_FORGET, 14, 0, &batch);

            send_request(&kernel, FUSE_GETATTR, 16, first, &[]);
            send_request(&kernel, FUSE_GETATTR, 18, second, &[]);
            send_request(
                &kernel,
                FUSE_INTERRUPT,
                11,
                0,
                fuse_interrupt_in { unique: 10 }.as_bytes(),
            );
            response(&kernel, 10, Some(Errno::INTR)).await;
            response(&kernel, 16, Some(Errno::STALE)).await;
            response(&kernel, 18, Some(Errno::STALE)).await;
            assert!(session.shutdown().await.is_none());
            kernel.assert_drained();
        })
        .await
        .expect("forget controls were blocked by a stalled read");
    }

    #[tokio::test]
    async fn overflow_sheds_one_request_without_stalling_control_frames() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let source = Arc::new(ScriptedSource::new([(
                (),
                Reply::Fault(io::ErrorKind::ConnectionReset),
            )]));
            let held = source.gate_next(());
            let view = Lower {
                source,
                directory: Arc::new(Directory::new([test_file(b"file")].into()).unwrap()),
                metadata_gate: None,
                content: None,
            };
            let (kernel, session, background) = start_test_session(view).await;
            let node = lookup_node(&kernel, 4, b"file\0").await;
            let read = open_read(&kernel, 6, node).await;
            send_request(&kernel, FUSE_READ, 8, node, read.as_bytes());
            held.entered().await;

            let overflow = 10 + 2 * background as u64;
            for unique in (10..=overflow).step_by(2) {
                send_request(&kernel, FUSE_LOOKUP, unique, 1, b"missing\0");
            }
            response(&kernel, overflow, Some(Errno::IO)).await;
            assert_eq!(session.shed_requests(), 1);
            send_request(
                &kernel,
                FUSE_INTERRUPT,
                11,
                0,
                fuse_interrupt_in { unique: 10 }.as_bytes(),
            );
            response(&kernel, 10, Some(Errno::INTR)).await;
            send_request(
                &kernel,
                FUSE_INTERRUPT,
                9,
                0,
                fuse_interrupt_in { unique: 8 }.as_bytes(),
            );
            response(&kernel, 8, Some(Errno::INTR)).await;
            for unique in (12..overflow).step_by(2) {
                response(&kernel, unique, Some(Errno::NOENT)).await;
            }
            assert!(session.shutdown().await.is_none());
            kernel.assert_drained();
        })
        .await
        .expect("the overflowing queue blocked control traffic");
    }

    #[tokio::test]
    async fn demand_interrupt_and_backing_failure_have_distinct_outcomes() {
        let source = Arc::new(ScriptedSource::new([
            ((), Reply::Fault(io::ErrorKind::ConnectionReset)),
            ((), Reply::Fault(io::ErrorKind::InvalidData)),
        ]));
        let held = source.gate_next(());
        let file = Entry::new(
            b"file".as_slice().into(),
            EntryKind::File {
                content: (),
                length: 1,
                executable: true,
            },
        )
        .unwrap();
        let view = Lower {
            source: Arc::clone(&source),
            directory: Arc::new(Directory::new([file].into()).unwrap()),
            metadata_gate: None,
            content: None,
        };
        let kernel = Arc::<ScriptedKernel>::default();
        let limits = Limits {
            inodes: NonZeroUsize::MAX,
            handles: NonZeroUsize::MAX,
            requests: NonZeroUsize::MIN,
            caller_tasks: NonZeroUsize::MIN,
        };
        let init = fuse_init_in {
            major: 7,
            minor: 31,
            ..fuse_init_in::default()
        };
        send_request(&kernel, FUSE_INIT, 1, 0, init.as_bytes());
        let session = Session::start_on(
            Arc::clone(&kernel),
            Weak::new(),
            view,
            limits,
            Owner { uid: 42, gid: 43 },
        )
        .await
        .unwrap();
        response(&kernel, 1, None).await;

        send_request(&kernel, FUSE_LOOKUP, 2, 1, b"file\0");
        let entry = fuse_entry_out::read_from_bytes(&response(&kernel, 2, None).await).unwrap();
        assert_eq!((entry.attr.uid, entry.attr.gid), (42, 43));
        assert!(entry.entry_valid >= 3600 && entry.attr_valid >= 3600);
        let node = entry.nodeid;
        send_request(
            &kernel,
            FUSE_OPEN,
            3,
            node,
            fuse_open_in::default().as_bytes(),
        );
        let open = fuse_open_out::read_from_bytes(&response(&kernel, 3, None).await).unwrap();
        assert_eq!(open.open_flags & FOPEN_KEEP_CACHE, FOPEN_KEEP_CACHE);
        assert_eq!(source.gets(&()), 0);

        let read = fuse_read_in {
            fh: open.fh,
            size: 1,
            ..fuse_read_in::default()
        };
        send_request(&kernel, FUSE_READ, 4, node, read.as_bytes());
        held.entered().await;
        let interrupt = fuse_interrupt_in { unique: 4 };
        send_request(&kernel, FUSE_INTERRUPT, 5, 0, interrupt.as_bytes());
        tokio::time::timeout(
            Duration::from_secs(5),
            response(&kernel, 4, Some(Errno::INTR)),
        )
        .await
        .expect("interrupt did not cancel the stalled read at the request limit");
        assert!(session.failure().is_none());
        drop(held);

        send_request(&kernel, FUSE_READ, 6, node, read.as_bytes());
        response(&kernel, 6, Some(Errno::IO)).await;
        assert!(
            matches!(session.failure().as_deref(), Some(Failure::Backing(error)) if error.kind() == io::ErrorKind::InvalidData)
        );
        assert_eq!(source.gets(&()), 2);
        assert!(session.shutdown().await.is_some());
        kernel.assert_drained();
    }

    #[tokio::test]
    async fn interrupt_after_another_ordinary_request_reaches_the_saturated_session() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let source = Arc::new(ScriptedSource::new([(
                (),
                Reply::Fault(io::ErrorKind::ConnectionReset),
            )]));
            let held = source.gate_next(());
            let file = Entry::new(
                b"file".as_slice().into(),
                EntryKind::File {
                    content: (),
                    length: 1,
                    executable: false,
                },
            )
            .unwrap();
            let view = Lower {
                source,
                directory: Arc::new(Directory::new([file].into()).unwrap()),
                metadata_gate: None,
                content: None,
            };
            let kernel = Arc::<ScriptedKernel>::default();
            let limits = Limits {
                inodes: NonZeroUsize::MAX,
                handles: NonZeroUsize::MAX,
                requests: NonZeroUsize::MIN,
                caller_tasks: NonZeroUsize::new(2).unwrap(),
            };
            let stop = CancellationToken::new();
            let failure = Latch::default();
            let counters = Counters::default();
            let (ready, initialized) = oneshot::channel();
            let session = run(
                kernel.as_ref(),
                Dispatch::new(view, limits, Owner { uid: 42, gid: 43 }),
                limits,
                &stop,
                &failure,
                &counters,
                ready,
            );
            tokio::pin!(session);

            let init = fuse_init_in {
                major: 7,
                minor: 31,
                ..fuse_init_in::default()
            };
            send_request(&kernel, FUSE_INIT, 1, 0, init.as_bytes());
            assert!(futures::poll!(&mut session).is_pending());
            initialized.await.unwrap().unwrap();
            response(&kernel, 1, None).await;

            send_request(&kernel, FUSE_LOOKUP, 2, 1, b"file\0");
            assert!(futures::poll!(&mut session).is_pending());
            let node = fuse_entry_out::read_from_bytes(&response(&kernel, 2, None).await)
                .unwrap()
                .nodeid;
            send_request(
                &kernel,
                FUSE_OPEN,
                3,
                node,
                fuse_open_in::default().as_bytes(),
            );
            assert!(futures::poll!(&mut session).is_pending());
            let fh = fuse_open_out::read_from_bytes(&response(&kernel, 3, None).await)
                .unwrap()
                .fh;

            let read = fuse_read_in {
                fh,
                size: 1,
                ..fuse_read_in::default()
            };
            send_request(&kernel, FUSE_READ, 4, node, read.as_bytes());
            assert!(futures::poll!(&mut session).is_pending());
            held.entered().await;

            send_request(&kernel, FUSE_LOOKUP, 5, 1, b"missing\0");
            assert!(futures::poll!(&mut session).is_pending());
            let interrupt = fuse_interrupt_in { unique: 4 };
            send_request(&kernel, FUSE_INTERRUPT, 6, 0, interrupt.as_bytes());

            let client = async {
                response(&kernel, 4, Some(Errno::INTR)).await;
                response(&kernel, 5, Some(Errno::NOENT)).await;
                stop.cancel();
            };
            let (result, ()) = tokio::join!(session, client);
            result.unwrap();
            assert!(failure.get().is_none());
            kernel.assert_drained();
        })
        .await
        .expect("ordinary requests hid a late interrupt at the request limit");
    }

    #[tokio::test]
    async fn full_request_queue_waits_for_dispatch_capacity() {
        const REQUESTS: usize = 257;
        tokio::time::timeout(Duration::from_secs(5), async {
            let kernel = Arc::<ScriptedKernel>::default();
            let gate = CancellationToken::new();
            let view = Lower {
                source: Arc::new(ScriptedSource::new([])),
                directory: Arc::new(Directory::new([].into()).unwrap()),
                metadata_gate: Some(gate.clone()),
                content: None,
            };
            let limits = Limits {
                inodes: NonZeroUsize::MIN,
                handles: NonZeroUsize::MIN,
                requests: NonZeroUsize::new(REQUESTS - 1).unwrap(),
                caller_tasks: NonZeroUsize::new(REQUESTS).unwrap(),
            };
            let stop = CancellationToken::new();
            let failure = Latch::default();
            let counters = Counters::default();
            let (ready, initialized) = oneshot::channel();
            let init = fuse_init_in {
                major: 7,
                minor: 31,
                ..fuse_init_in::default()
            };
            send_request(&kernel, FUSE_INIT, 1, 0, init.as_bytes());
            let session = run(
                kernel.as_ref(),
                Dispatch::new(view, limits, Owner { uid: 42, gid: 43 }),
                limits,
                &stop,
                &failure,
                &counters,
                ready,
            );
            tokio::pin!(session);
            assert!(futures::poll!(&mut session).is_pending());
            initialized.await.unwrap().unwrap();
            response(&kernel, 1, None).await;

            for unique in 2..2 + REQUESTS as u64 {
                send_request(&kernel, FUSE_LOOKUP, unique, 1, b"missing\0");
                assert!(futures::poll!(&mut session).is_pending());
            }
            assert!(failure.get().is_none(), "a full queue is not a failure");
            assert!(kernel.try_response().is_none());

            gate.cancel();
            let client = async {
                let mut got = [false; REQUESTS];
                for _ in 0..REQUESTS {
                    let reply = kernel.response().await;
                    assert!(reply.accepted);
                    assert_eq!(reply.errno, Some(Errno::NOENT.raw_os_error()));
                    let index = usize::try_from(reply.unique - 2).unwrap();
                    assert!(!std::mem::replace(&mut got[index], true));
                }
                assert!(got.into_iter().all(|seen| seen));
                stop.cancel();
            };
            let (result, ()) = tokio::join!(session, client);
            result.unwrap();
            assert!(failure.get().is_none());
            kernel.assert_drained();
        })
        .await
        .expect("FUSE queue test timed out");
    }

    #[tokio::test]
    async fn rejected_lookup_reply_retracts_the_inode_reference() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let view = Lower {
                source: Arc::new(ScriptedSource::new([])),
                directory: Arc::new(
                    Directory::new(
                        [
                            test_file(b"first"),
                            test_file(b"second"),
                            test_file(b"third"),
                        ]
                        .into(),
                    )
                    .unwrap(),
                ),
                metadata_gate: None,
                content: None,
            };
            let (kernel, session, _) = start_test_session(view).await;
            send_request(&kernel, FUSE_LOOKUP, 3, 1, b"first\0");
            kernel.abandon_on_dispatch(3);
            let stale = kernel.response().await;
            assert_eq!(stale.unique, 3);
            assert!(!stale.accepted);
            assert!(
                stale.errno.is_none(),
                "the lookup mutated state before its reply was rejected"
            );
            let second = lookup_node(&kernel, 4, b"second\0").await;
            let third = lookup_node(&kernel, 5, b"third\0").await;
            assert_ne!(second, third);
            assert!(session.shutdown().await.is_none());
            kernel.assert_drained();
        })
        .await
        .expect("stale FUSE reply did not retract its lookup");
    }

    #[tokio::test]
    async fn live_handles_share_one_lease_and_last_release_drops_it() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let source = Arc::new(ScriptedSource::new((0..2).map(|_| {
                (
                    (),
                    Reply::Present {
                        declared_size: 1,
                        chunks: Vec::new(),
                    },
                )
            })));
            let file = tempfile::tempfile().unwrap();
            assert_eq!(rustix::io::write(&file, b"x").unwrap(), 1);
            let file = Arc::new(file);
            let entry = Entry::new(
                b"file".as_slice().into(),
                EntryKind::File {
                    content: (),
                    length: 1,
                    executable: false,
                },
            )
            .unwrap();
            let view = Lower {
                source: Arc::clone(&source),
                directory: Arc::new(Directory::new([entry].into()).unwrap()),
                metadata_gate: None,
                content: Some(Arc::clone(&file)),
            };
            let kernel = Arc::<ScriptedKernel>::default();
            let limits = Limits {
                inodes: NonZeroUsize::MAX,
                handles: NonZeroUsize::MAX,
                requests: NonZeroUsize::MAX,
                caller_tasks: NonZeroUsize::MIN,
            };
            let init = fuse_init_in {
                major: 7,
                minor: 31,
                ..fuse_init_in::default()
            };
            send_request(&kernel, FUSE_INIT, 1, 0, init.as_bytes());
            let session = Session::start_on(
                Arc::clone(&kernel),
                Weak::new(),
                view,
                limits,
                Owner { uid: 42, gid: 43 },
            )
            .await
            .unwrap();
            response(&kernel, 1, None).await;
            send_request(&kernel, FUSE_LOOKUP, 2, 1, b"file\0");
            let node = fuse_entry_out::read_from_bytes(&response(&kernel, 2, None).await)
                .unwrap()
                .nodeid;

            let mut handles = Vec::new();
            for unique in 3..=4 {
                send_request(
                    &kernel,
                    FUSE_OPEN,
                    unique,
                    node,
                    fuse_open_in::default().as_bytes(),
                );
                let reply = response(&kernel, unique, None).await;
                handles.push(fuse_open_out::read_from_bytes(&reply).unwrap().fh);
            }
            assert_eq!(source.gets(&()), 0);
            for (index, &fh) in handles.iter().enumerate() {
                let read = fuse_read_in {
                    fh,
                    size: 1,
                    ..fuse_read_in::default()
                };
                let unique = 5 + index as u64;
                send_request(&kernel, FUSE_READ, unique, node, read.as_bytes());
                assert_eq!(response(&kernel, unique, None).await.as_ref(), b"x");
            }
            assert_eq!(source.gets(&()), 1);
            assert_eq!(Arc::strong_count(&file), 3);
            for (index, fh) in handles.into_iter().enumerate() {
                let release = fuse_release_in {
                    fh,
                    ..fuse_release_in::default()
                };
                let unique = 7 + index as u64;
                send_request(&kernel, FUSE_RELEASE, unique, node, release.as_bytes());
                response(&kernel, unique, None).await;
                assert_eq!(Arc::strong_count(&file), if index == 0 { 3 } else { 2 });
            }
            assert!(session.shutdown().await.is_none());
            kernel.assert_drained();
        })
        .await
        .expect("FUSE inode lease test timed out");
    }
}
