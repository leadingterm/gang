use std::collections::HashMap;
use std::mem::size_of;
use std::num::NonZeroUsize;
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::Mutex;
use polyfuse_kernel::{
    FOPEN_KEEP_CACHE, fuse_access_in, fuse_attr, fuse_attr_out, fuse_entry_out, fuse_flush_in,
    fuse_fsync_in, fuse_getxattr_in, fuse_getxattr_out, fuse_kstatfs, fuse_opcode, fuse_open_in,
    fuse_open_out, fuse_read_in, fuse_release_in, fuse_statfs_out,
};
use rustix::io::Errno;
use tokio_util::sync::CancellationToken;
use vfs_mount::{ContentLease, OpenFile, ReadOnlyView, ResolvedDirectory, ViewError};
use vfs_view::{Attributes, Entry, EntryKind};
use zerocopy::{FromBytes, Immutable, IntoBytes};

use crate::inodes::{Inode, Inodes, OpenInode};
use crate::session::{Failure, Limits, Owner, RequestError};
use crate::wire::{self, Request};

type Directory<View> = ResolvedDirectory<
    <View as ReadOnlyView>::DirectoryId,
    <View as vfs_mount::ContentLeases>::ContentId,
    <View as ReadOnlyView>::Link,
>;
type ResultFor<View, T> = Result<T, RequestError<<View as vfs_mount::ContentLeases>::Failure>>;

const IMMUTABLE_TTL_SECS: u64 = 3600;

struct Dir<View: ReadOnlyView> {
    inode: Arc<Inode<View>>,
    directory: Directory<View>,
    offset_base: u64,
    issued: u64,
}

enum Handle<View: ReadOnlyView> {
    File(Arc<OpenInode<View>>),
    Dir(Dir<View>),
}

/// Byte budget for the mount's handle table, excluding shared inodes and backing data.
#[derive(Debug, Clone, Copy)]
pub struct HandleBudget(NonZeroUsize);

impl HandleBudget {
    /// Sets the number of bytes available for handle accounting.
    #[must_use]
    pub const fn new(bytes: NonZeroUsize) -> Self {
        Self(bytes)
    }

    /// Derives the handle limit, allowing for control bytes, load, growth, and allocator overhead.
    /// Returns `None` if the budget cannot accommodate one slot.
    #[must_use]
    pub fn capacity_for<View: ReadOnlyView>(self) -> Option<NonZeroUsize> {
        let bytes_per_slot = 4 * (size_of::<(u64, Handle<View>)>() + 1);
        NonZeroUsize::new(self.0.get() / bytes_per_slot)
    }
}

struct State<View: ReadOnlyView> {
    inodes: Inodes<View>,
    handles: HashMap<u64, Handle<View>>,
    next_handle: u64,
    last_offset: u64,
    max_handles: NonZeroUsize,
}

pub(crate) struct Dispatch<View: ReadOnlyView> {
    view: View,
    owner: Owner,
    state: Mutex<State<View>>,
}

fn errno<Failure: std::error::Error + 'static>(error: Errno) -> RequestError<Failure> {
    RequestError::Errno(error)
}
fn view_error<Backing: std::error::Error + 'static>(
    error: ViewError<Backing>,
) -> RequestError<Backing> {
    match error {
        ViewError::Absent => errno(Errno::NOENT),
        ViewError::Denied => errno(Errno::ACCESS),
        ViewError::Interrupted => errno(Errno::INTR),
        ViewError::Backing(error) => RequestError::Failure(Failure::Backing(error)),
    }
}
fn encoded(value: &(impl IntoBytes + Immutable)) -> Bytes {
    Bytes::copy_from_slice(value.as_bytes())
}
fn attr<View: ReadOnlyView>(inode: &Inode<View>, uid: u32, gid: u32) -> fuse_attr {
    let attributes = inode
        .entry()
        .map_or(Attributes::Directory, Entry::attributes);
    let (mode, size) = match attributes {
        Attributes::Directory => (0o040_755, 0),
        Attributes::File { length, executable } => {
            (if executable { 0o100_755 } else { 0o100_644 }, length)
        }
        Attributes::Symlink { length } => (0o120_777, length),
    };
    fuse_attr {
        ino: inode.number(),
        size,
        blocks: size.div_ceil(512),
        mode,
        nlink: 1,
        uid,
        gid,
        blksize: 4096,
        ..fuse_attr::default()
    }
}

impl<View: ReadOnlyView> Dispatch<View> {
    pub(crate) fn new(view: View, limits: Limits, owner: Owner) -> Self {
        let inodes = Inodes::new(view.generation(), limits.inodes);
        Self {
            view,
            owner,
            state: Mutex::new(State {
                inodes,
                handles: HashMap::new(),
                next_handle: 0,
                last_offset: 0,
                max_handles: limits.handles,
            }),
        }
    }

    pub(crate) fn forget(&self, ino: u64, nlookup: u64) {
        self.state.lock().inodes.forget(ino, nlookup);
    }

    pub(crate) fn retract(&self, opcode: Option<fuse_opcode>, data: &[u8]) {
        match opcode {
            Some(fuse_opcode::FUSE_LOOKUP) => {
                if let Ok(entry) = fuse_entry_out::read_from_bytes(data) {
                    self.forget(entry.nodeid, 1);
                }
            }
            Some(fuse_opcode::FUSE_OPEN | fuse_opcode::FUSE_OPENDIR) => {
                if let Ok(open) = fuse_open_out::read_from_bytes(data) {
                    self.state.lock().handles.remove(&open.fh);
                }
            }
            _ => {}
        }
    }

    fn inode(&self, ino: u64) -> ResultFor<View, Arc<Inode<View>>> {
        self.state
            .lock()
            .inodes
            .get(ino)
            .ok_or_else(|| errno(Errno::STALE))
    }

    async fn directory(
        &self,
        inode: &Inode<View>,
        cancel: &CancellationToken,
    ) -> ResultFor<View, Directory<View>> {
        let id = match inode.entry().map(Entry::kind) {
            None => self.view.root(),
            Some(EntryKind::Directory(id)) => id,
            Some(_) => return Err(errno(Errno::NOTDIR)),
        };
        tokio::select! { biased; () = cancel.cancelled() => Err(errno(Errno::INTR)), result = self.view.resolve_directory(id) => result.map_err(view_error) }
    }

    fn insert(
        &self,
        open: impl FnOnce(&mut u64) -> ResultFor<View, Handle<View>>,
    ) -> ResultFor<View, u64> {
        let mut state = self.state.lock();
        if state.handles.len() >= state.max_handles.get() {
            return Err(errno(Errno::MFILE));
        }
        let id = state
            .next_handle
            .checked_add(1)
            .ok_or(RequestError::Failure(Failure::Capacity))?;
        let handle = open(&mut state.last_offset)?;
        state.next_handle = id;
        state.handles.insert(id, handle);
        Ok(id)
    }

    pub(crate) async fn run(
        &self,
        request: &Request<'_>,
        cancel: &CancellationToken,
    ) -> ResultFor<View, Bytes>
    where
        View::Lease: 'static,
    {
        use fuse_opcode::{
            FUSE_ACCESS, FUSE_COPY_FILE_RANGE, FUSE_CREATE, FUSE_FALLOCATE, FUSE_FLUSH, FUSE_FSYNC,
            FUSE_FSYNCDIR, FUSE_GETATTR, FUSE_GETXATTR, FUSE_LINK, FUSE_LISTXATTR, FUSE_LOOKUP,
            FUSE_MKDIR, FUSE_MKNOD, FUSE_OPEN, FUSE_OPENDIR, FUSE_READ, FUSE_READDIR,
            FUSE_READLINK, FUSE_RELEASE, FUSE_RELEASEDIR, FUSE_REMOVEXATTR, FUSE_RENAME,
            FUSE_RENAME2, FUSE_RMDIR, FUSE_SETATTR, FUSE_SETXATTR, FUSE_STATFS, FUSE_SYMLINK,
            FUSE_UNLINK, FUSE_WRITE,
        };
        if cancel.is_cancelled() {
            return Err(errno(Errno::INTR));
        }
        let ino = request.header.nodeid;
        let invalid = || errno(Errno::INVAL);
        match request.opcode() {
            Some(FUSE_LOOKUP) => self.lookup(request, cancel).await,
            Some(FUSE_GETATTR) => {
                let node = self.inode(ino)?;
                Ok(encoded(&fuse_attr_out {
                    attr_valid: IMMUTABLE_TTL_SECS,
                    attr: attr(&node, self.owner.uid, self.owner.gid),
                    ..fuse_attr_out::default()
                }))
            }
            Some(FUSE_READLINK) => self.readlink(request, cancel).await,
            Some(FUSE_OPEN) => self.open_file(request),
            Some(FUSE_OPENDIR) => self.open_directory(request, cancel).await,
            Some(FUSE_READDIR) => self.read_directory(request),
            Some(FUSE_READ) => self.read(request, cancel).await,
            Some(FUSE_RELEASE | FUSE_RELEASEDIR) => self.release(request),
            Some(FUSE_STATFS) => {
                self.inode(ino)?;
                Ok(encoded(&fuse_statfs_out {
                    st: fuse_kstatfs {
                        bsize: 4096,
                        frsize: 4096,
                        namelen: 255,
                        ..fuse_kstatfs::default()
                    },
                }))
            }
            Some(FUSE_FLUSH | FUSE_FSYNC | FUSE_FSYNCDIR) => self.flush(request),
            Some(FUSE_ACCESS) => self.access(request),
            Some(FUSE_GETXATTR) => {
                let _: fuse_getxattr_in = request.arg().map_err(|_| invalid())?;
                self.inode(ino)?;
                Err(errno(Errno::NODATA))
            }
            Some(FUSE_LISTXATTR) => {
                let input: fuse_getxattr_in = request.arg().map_err(|_| invalid())?;
                self.inode(ino)?;
                if input.size == 0 {
                    Ok(encoded(&fuse_getxattr_out::default()))
                } else {
                    Ok(Bytes::new())
                }
            }
            Some(
                FUSE_SETATTR | FUSE_SYMLINK | FUSE_MKNOD | FUSE_MKDIR | FUSE_UNLINK | FUSE_RMDIR
                | FUSE_RENAME | FUSE_LINK | FUSE_WRITE | FUSE_SETXATTR | FUSE_REMOVEXATTR
                | FUSE_CREATE | FUSE_FALLOCATE | FUSE_RENAME2 | FUSE_COPY_FILE_RANGE,
            ) => Err(errno(Errno::ROFS)),
            _ => Err(errno(Errno::NOSYS)),
        }
    }

    async fn lookup(
        &self,
        request: &Request<'_>,
        cancel: &CancellationToken,
    ) -> ResultFor<View, Bytes> {
        let ino = request.header.nodeid;
        let invalid = || errno(Errno::INVAL);
        let name = request.name().map_err(|_| invalid())?;
        let parent = self.inode(ino)?;
        let directory = self.directory(&parent, cancel).await?;
        let node = self
            .state
            .lock()
            .inodes
            .lookup(&parent, directory, name)
            .map_err(|_| RequestError::Failure(Failure::Capacity))?
            .ok_or_else(|| errno(Errno::NOENT))?;
        Ok(encoded(&fuse_entry_out {
            nodeid: node.number(),
            generation: 1,
            entry_valid: IMMUTABLE_TTL_SECS,
            attr_valid: IMMUTABLE_TTL_SECS,
            attr: attr(&node, self.owner.uid, self.owner.gid),
            ..fuse_entry_out::default()
        }))
    }

    async fn readlink(
        &self,
        request: &Request<'_>,
        cancel: &CancellationToken,
    ) -> ResultFor<View, Bytes> {
        let ino = request.header.nodeid;
        let invalid = || errno(Errno::INVAL);
        let node = self.inode(ino)?;
        let Some(EntryKind::Symlink { target, .. }) = node.entry().map(Entry::kind) else {
            return Err(invalid());
        };
        let target = tokio::select! { biased; () = cancel.cancelled() => return Err(errno(Errno::INTR)), result = self.view.readlink(target) => result.map_err(view_error)? };
        Ok(Bytes::from(target))
    }

    fn open_file(&self, request: &Request<'_>) -> ResultFor<View, Bytes> {
        let ino = request.header.nodeid;
        let invalid = || errno(Errno::INVAL);
        let input: fuse_open_in = request.arg().map_err(|_| invalid())?;
        if input.flags & (3 | 0o1000 | 0o2000) != 0 {
            return Err(errno(Errno::ROFS));
        }
        let inode = self.inode(ino)?;
        if inode
            .entry()
            .and_then(|entry| OpenFile::open(inode.id(), entry))
            .is_none()
        {
            return Err(errno(Errno::ISDIR));
        }
        let fh = self.insert(|_| Ok(Handle::File(inode.open())))?;
        Ok(encoded(&fuse_open_out {
            fh,
            open_flags: FOPEN_KEEP_CACHE,
            ..fuse_open_out::default()
        }))
    }

    async fn open_directory(
        &self,
        request: &Request<'_>,
        cancel: &CancellationToken,
    ) -> ResultFor<View, Bytes> {
        let ino = request.header.nodeid;
        let invalid = || errno(Errno::INVAL);
        let _: fuse_open_in = request.arg().map_err(|_| invalid())?;
        let inode = self.inode(ino)?;
        let directory = self.directory(&inode, cancel).await?;
        let fh = self.insert(|last_offset| {
            let offset_base = *last_offset;
            *last_offset = offset_base
                .checked_add(2)
                .and_then(|offset| offset.checked_add(directory.entries().len() as u64))
                .ok_or(RequestError::Failure(Failure::Capacity))?;
            Ok(Handle::Dir(Dir {
                inode,
                directory,
                offset_base,
                issued: 0,
            }))
        })?;
        Ok(encoded(&fuse_open_out {
            fh,
            ..fuse_open_out::default()
        }))
    }

    fn read_directory(&self, request: &Request<'_>) -> ResultFor<View, Bytes> {
        let ino = request.header.nodeid;
        let invalid = || errno(Errno::INVAL);
        let input: fuse_read_in = request.arg().map_err(|_| invalid())?;
        if input.size > wire::MAX_READ {
            return Err(invalid());
        }
        let mut state = self.state.lock();
        let Some(Handle::Dir(dir)) = state.handles.get_mut(&input.fh) else {
            return Err(errno(Errno::BADF));
        };
        if dir.inode.number() != ino {
            return Err(errno(Errno::BADF));
        }
        let mut position = if input.offset == 0 {
            0
        } else {
            input
                .offset
                .checked_sub(dir.offset_base)
                .filter(|position| (1..=dir.issued).contains(position))
                .ok_or_else(invalid)?
        };
        let mut output = Vec::new();
        loop {
            let (number, kind, name) = match position {
                0 => (ino, 4, b".".as_slice()),
                1 => (dir.inode.parent(), 4, b"..".as_slice()),
                _ => {
                    let index = usize::try_from(position - 2).map_err(|_| invalid())?;
                    let Some(entry) = dir.directory.entries().get(index) else {
                        break;
                    };
                    let kind = match entry.attributes() {
                        Attributes::Directory => 4,
                        Attributes::File { .. } => 8,
                        Attributes::Symlink { .. } => 10,
                    };
                    (u64::from(u32::MAX), kind, entry.name())
                }
            };
            let next = position + 1;
            let token = dir.offset_base + next;
            if !wire::push_dirent(&mut output, input.size as usize, number, token, kind, name) {
                break;
            }
            position = next;
        }
        dir.issued = dir.issued.max(position);
        Ok(Bytes::from(output))
    }

    fn release(&self, request: &Request<'_>) -> ResultFor<View, Bytes> {
        use fuse_opcode::{FUSE_RELEASE, FUSE_RELEASEDIR};
        let ino = request.header.nodeid;
        let invalid = || errno(Errno::INVAL);
        let input: fuse_release_in = request.arg().map_err(|_| invalid())?;
        let mut state = self.state.lock();
        let valid = match (request.opcode(), state.handles.get(&input.fh)) {
            (Some(FUSE_RELEASE), Some(Handle::File(file))) => file.inode.number() == ino,
            (Some(FUSE_RELEASEDIR), Some(Handle::Dir(dir))) => dir.inode.number() == ino,
            _ => false,
        };
        if !valid {
            return Err(errno(Errno::BADF));
        }
        state.handles.remove(&input.fh);
        Ok(Bytes::new())
    }

    fn flush(&self, request: &Request<'_>) -> ResultFor<View, Bytes> {
        use fuse_opcode::{FUSE_FLUSH, FUSE_FSYNC, FUSE_FSYNCDIR};
        let ino = request.header.nodeid;
        let invalid = || errno(Errno::INVAL);
        let fh = if request.opcode() == Some(FUSE_FLUSH) {
            let input: fuse_flush_in = request.arg().map_err(|_| invalid())?;
            input.fh
        } else {
            let input: fuse_fsync_in = request.arg().map_err(|_| invalid())?;
            input.fh
        };
        let state = self.state.lock();
        let valid = match (request.opcode(), state.handles.get(&fh)) {
            (Some(FUSE_FLUSH | FUSE_FSYNC), Some(Handle::File(file))) => file.inode.number() == ino,
            (Some(FUSE_FSYNCDIR), Some(Handle::Dir(dir))) => dir.inode.number() == ino,
            _ => false,
        };
        if !valid {
            return Err(errno(Errno::BADF));
        }
        Ok(Bytes::new())
    }

    fn access(&self, request: &Request<'_>) -> ResultFor<View, Bytes> {
        let ino = request.header.nodeid;
        let invalid = || errno(Errno::INVAL);
        let input: fuse_access_in = request.arg().map_err(|_| invalid())?;
        let inode = self.inode(ino)?;
        if input.mask & !7 != 0 {
            return Err(invalid());
        }
        if input.mask & 2 != 0 {
            return Err(errno(Errno::ROFS));
        }
        if input.mask & 1 != 0
            && matches!(
                inode.entry().map(Entry::attributes),
                Some(Attributes::File {
                    executable: false,
                    ..
                })
            )
        {
            return Err(errno(Errno::ACCESS));
        }
        Ok(Bytes::new())
    }

    async fn read(
        &self,
        request: &Request<'_>,
        cancel: &CancellationToken,
    ) -> ResultFor<View, Bytes>
    where
        View::Lease: 'static,
    {
        let input: fuse_read_in = request.arg().map_err(|_| errno(Errno::INVAL))?;
        if input.size > wire::MAX_READ {
            return Err(errno(Errno::INVAL));
        }
        let file = {
            let state = self.state.lock();
            match state.handles.get(&input.fh) {
                Some(Handle::File(file)) if file.inode.number() == request.header.nodeid => {
                    Arc::clone(file)
                }
                _ => return Err(errno(Errno::BADF)),
            }
        };
        let entry = file.inode.entry().ok_or_else(|| errno(Errno::BADF))?;
        let open = OpenFile::open(file.inode.id(), entry).ok_or_else(|| errno(Errno::BADF))?;
        let Attributes::File { length, .. } = entry.attributes() else {
            return Err(errno(Errno::BADF));
        };
        if input.size == 0 || input.offset >= length {
            return Ok(Bytes::new());
        }
        let size = usize::try_from((length - input.offset).min(u64::from(input.size)))
            .map_err(|_| errno(Errno::INVAL))?;
        let lease = tokio::select! { biased; () = cancel.cancelled() => return Err(errno(Errno::INTR)), result = file.lease.get_or_try_init(|| async {
            let lease = open.lease_for_read(&self.view, input.offset, size).await.map_err(view_error)?.ok_or_else(|| errno(Errno::INVAL))?;
            Ok::<_, RequestError<View::Failure>>(Arc::new(lease))
        }) => Arc::clone(result?) };
        if cancel.is_cancelled() {
            return Err(errno(Errno::INTR));
        }
        let offset = input.offset;
        let result = tokio::task::spawn_blocking(move || {
            let mut data = vec![0; size];
            let mut filled = 0;
            while filled < size {
                match rustix::io::pread(lease.fd(), &mut data[filled..], offset + filled as u64) {
                    Ok(0) => return Err(std::io::ErrorKind::UnexpectedEof.into()),
                    Ok(count) => filled += count,
                    Err(Errno::INTR) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            Ok::<_, std::io::Error>(data)
        })
        .await
        .map_err(|error| RequestError::Failure(Failure::LeaseIo(std::io::Error::other(error))))?;
        if cancel.is_cancelled() {
            return Err(errno(Errno::INTR));
        }
        result
            .map(Bytes::from)
            .map_err(|error| RequestError::Failure(Failure::LeaseIo(error)))
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::os::fd::BorrowedFd;
    use std::sync::Arc;

    use polyfuse_kernel::{
        FUSE_OPENDIR, FUSE_READDIR, FUSE_RELEASEDIR, fuse_dirent, fuse_in_header, fuse_open_in,
        fuse_open_out, fuse_read_in, fuse_release_in,
    };
    use vfs_mount::{ContentLease, ContentLeases, ReadOnlyView, ResolvedDirectory, ViewError};
    use vfs_view::{Directory, Entry, EntryKind, MountGeneration, NodeId};
    use zerocopy::{FromBytes, IntoBytes};

    use super::{CancellationToken, Dispatch, HandleBudget, Limits, Owner, Request, RequestError};

    struct View(ResolvedDirectory<(), (), ()>);
    enum Lease {}

    impl Default for View {
        fn default() -> Self {
            let entry = Entry::new(
                b"child".as_slice().into(),
                EntryKind::File {
                    content: (),
                    length: 1,
                    executable: false,
                },
            )
            .unwrap();
            Self(Arc::new(Directory::new([entry].into()).unwrap()))
        }
    }

    impl ContentLease for Lease {
        fn fd(&self) -> BorrowedFd<'_> {
            match *self {}
        }
    }
    impl ContentLeases for View {
        type ContentId = ();
        type Lease = Lease;
        type Failure = std::io::Error;
        async fn acquire(&self, (): &(), _: bool) -> Result<Lease, ViewError<Self::Failure>> {
            Err(ViewError::Interrupted)
        }
    }
    impl ReadOnlyView for View {
        type DirectoryId = ();
        type Link = ();
        fn root(&self) -> &() {
            &()
        }
        fn generation(&self) -> MountGeneration {
            MountGeneration::new(1, 1)
        }
        async fn resolve_directory(
            &self,
            (): &(),
        ) -> Result<ResolvedDirectory<(), (), ()>, ViewError<Self::Failure>> {
            Ok(Arc::clone(&self.0))
        }
        async fn readlink(&self, (): &()) -> Result<Box<[u8]>, ViewError<Self::Failure>> {
            Err(ViewError::Interrupted)
        }
        fn observe_demand(&self, _: NodeId) {}
    }
    fn limits() -> Limits {
        Limits {
            inodes: NonZeroUsize::new(8).unwrap(),
            handles: NonZeroUsize::new(8).unwrap(),
            requests: NonZeroUsize::new(8).unwrap(),
            caller_tasks: NonZeroUsize::MIN,
        }
    }
    fn request(opcode: u32, body: &[u8]) -> Request<'_> {
        Request {
            header: fuse_in_header {
                opcode,
                nodeid: 1,
                ..fuse_in_header::default()
            },
            body,
        }
    }

    async fn open_root_dir(dispatch: &Dispatch<View>, cancel: &CancellationToken) -> u64 {
        let open = fuse_open_in::default();
        let reply = dispatch
            .run(&request(FUSE_OPENDIR, open.as_bytes()), cancel)
            .await
            .unwrap();
        fuse_open_out::read_from_bytes(&reply).unwrap().fh
    }

    #[tokio::test]
    async fn handle_limit_returns_emfile_and_recovers_after_release() {
        assert!(
            HandleBudget::new(NonZeroUsize::MIN)
                .capacity_for::<View>()
                .is_none()
        );
        let budget = HandleBudget::new(NonZeroUsize::new(4 * 1024 * 1024).unwrap());
        let handles = budget.capacity_for::<View>().unwrap();
        assert!(
            handles.get() > 16_384,
            "test must open more than 16K handles"
        );
        let dispatch = Dispatch::new(
            View::default(),
            Limits {
                handles,
                inodes: NonZeroUsize::MIN,
                ..limits()
            },
            Owner { uid: 42, gid: 43 },
        );
        let cancel = CancellationToken::new();
        let open = fuse_open_in::default();
        let mut fh = 0;
        for _ in 0..handles.get() {
            let reply = dispatch
                .run(&request(FUSE_OPENDIR, open.as_bytes()), &cancel)
                .await
                .unwrap();
            fh = fuse_open_out::read_from_bytes(&reply).unwrap().fh;
            let read = fuse_read_in {
                fh,
                size: 96,
                ..fuse_read_in::default()
            };
            assert!(
                !dispatch
                    .run(&request(FUSE_READDIR, read.as_bytes()), &cancel)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        assert!(matches!(
            dispatch
                .run(&request(FUSE_OPENDIR, open.as_bytes()), &cancel)
                .await,
            Err(RequestError::Errno(rustix::io::Errno::MFILE))
        ));
        let release = fuse_release_in {
            fh,
            ..fuse_release_in::default()
        };
        dispatch
            .run(&request(FUSE_RELEASEDIR, release.as_bytes()), &cancel)
            .await
            .unwrap();
        assert!(
            dispatch
                .run(&request(FUSE_OPENDIR, open.as_bytes()), &cancel)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn directory_offsets_are_bounded_reusable_and_handle_scoped() {
        let dispatch = Dispatch::new(View::default(), limits(), Owner { uid: 42, gid: 43 });
        let cancel = CancellationToken::new();
        let fh = open_root_dir(&dispatch, &cancel).await;
        let mut read = fuse_read_in {
            fh,
            size: 32,
            ..fuse_read_in::default()
        };
        let first = dispatch
            .run(&request(FUSE_READDIR, read.as_bytes()), &cancel)
            .await
            .ok()
            .unwrap();
        let (dot, _) = fuse_dirent::read_from_prefix(&first).unwrap();
        read.offset = dot.off + 1;
        assert!(matches!(
            dispatch
                .run(&request(FUSE_READDIR, read.as_bytes()), &cancel)
                .await,
            Err(RequestError::Errno(rustix::io::Errno::INVAL))
        ));
        read.offset = dot.off;
        let second = dispatch
            .run(&request(FUSE_READDIR, read.as_bytes()), &cancel)
            .await
            .ok()
            .unwrap();
        let (dotdot, _) = fuse_dirent::read_from_prefix(&second).unwrap();
        read.offset = dotdot.off;
        let child = dispatch
            .run(&request(FUSE_READDIR, read.as_bytes()), &cancel)
            .await
            .ok()
            .unwrap();
        let (entry, rest) = fuse_dirent::read_from_prefix(&child).unwrap();
        assert_eq!(entry.ino, u64::from(u32::MAX));
        assert_eq!(&rest[..entry.namelen as usize], b"child");
        let repeated = dispatch
            .run(&request(FUSE_READDIR, read.as_bytes()), &cancel)
            .await
            .ok()
            .unwrap();
        assert_eq!(child, repeated);
        read.offset = 0;
        let restarted = dispatch
            .run(&request(FUSE_READDIR, read.as_bytes()), &cancel)
            .await
            .unwrap();
        assert_eq!(first, restarted);
        read.offset = entry.off;
        assert!(
            dispatch
                .run(&request(FUSE_READDIR, read.as_bytes()), &cancel)
                .await
                .unwrap()
                .is_empty()
        );

        read.fh = open_root_dir(&dispatch, &cancel).await;
        read.offset = entry.off;
        assert!(matches!(
            dispatch
                .run(&request(FUSE_READDIR, read.as_bytes()), &cancel)
                .await,
            Err(RequestError::Errno(rustix::io::Errno::INVAL))
        ));
        let release = fuse_release_in {
            fh,
            ..fuse_release_in::default()
        };
        dispatch
            .run(&request(FUSE_RELEASEDIR, release.as_bytes()), &cancel)
            .await
            .unwrap();
        read.fh = open_root_dir(&dispatch, &cancel).await;
        read.offset = 0;
        read.size = 96;
        dispatch
            .run(&request(FUSE_READDIR, read.as_bytes()), &cancel)
            .await
            .unwrap();
        read.offset = dotdot.off;
        assert!(matches!(
            dispatch
                .run(&request(FUSE_READDIR, read.as_bytes()), &cancel)
                .await,
            Err(RequestError::Errno(rustix::io::Errno::INVAL))
        ));
    }
}
