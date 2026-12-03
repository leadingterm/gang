use std::future::Future;
use std::sync::Arc;

use vfs_view::{Directory, Entry, EntryKind, MountGeneration, NodeId};

use crate::content::ContentLeases;
use crate::errors::ViewError;

/// Shared handle to immutable directory metadata.
pub type ResolvedDirectory<DirectoryId, ContentId, Link> =
    Arc<Directory<DirectoryId, ContentId, Link>>;

/// Result of resolving the metadata for one directory in a view.
pub type DirectoryResolution<View> = Result<
    ResolvedDirectory<
        <View as ReadOnlyView>::DirectoryId,
        <View as ContentLeases>::ContentId,
        <View as ReadOnlyView>::Link,
    >,
    ViewError<<View as ContentLeases>::Failure>,
>;

/// One authorized immutable root. The adapter owns authorization and verifies source metadata.
pub trait ReadOnlyView: ContentLeases {
    /// Opaque identity for directory objects, in a different key space from file contents.
    type DirectoryId: Send + Sync;
    /// Opaque symlink target or adapter-owned target reference.
    type Link: Send + Sync;

    /// Returns the directory identity of the root this capability authorizes.
    fn root(&self) -> &Self::DirectoryId;

    /// Returns the logical namespace of this immutable root capability.
    fn generation(&self) -> MountGeneration;

    /// Resolves precisely one authorized directory. No regular content is fetched.
    fn resolve_directory(
        &self,
        directory: &Self::DirectoryId,
    ) -> impl Future<Output = DirectoryResolution<Self>> + Send;

    /// Reads the target of an authorized symlink without resolving it on the host.
    fn readlink(
        &self,
        target: &Self::Link,
    ) -> impl Future<Output = Result<Box<[u8]>, ViewError<Self::Failure>>> + Send;

    /// Observes a nonempty content demand for this logical path entry, not a lookup or open.
    /// The consumer may deduplicate repeated events per node.
    fn observe_demand(&self, node: NodeId);
}

/// An open regular file that holds only metadata until an actual read needs bytes.
#[derive(Debug)]
pub struct OpenFile<'entry, ContentId> {
    node: NodeId,
    content: &'entry ContentId,
    length: u64,
    executable: bool,
}

impl<'entry, ContentId> OpenFile<'entry, ContentId> {
    /// Opens an already authorized regular-file entry without acquiring its contents.
    #[must_use]
    pub const fn open<DirectoryId, Link>(
        node: NodeId,
        entry: &'entry Entry<DirectoryId, ContentId, Link>,
    ) -> Option<Self> {
        let EntryKind::File {
            content,
            length,
            executable,
        } = entry.kind()
        else {
            return None;
        };
        Some(Self {
            node,
            content,
            length: *length,
            executable: *executable,
        })
    }

    /// Observes demand and gets a lease only if this read intersects nonempty file contents.
    ///
    /// # Errors
    ///
    /// Returns the view's authorization, cancellation, or backing failure.
    pub async fn lease_for_read<View: ReadOnlyView<ContentId = ContentId>>(
        &self,
        view: &View,
        offset: u64,
        length: usize,
    ) -> Result<Option<View::Lease>, ViewError<View::Failure>> {
        if self.node.generation() != view.generation() {
            return Err(ViewError::Interrupted);
        }
        if length == 0 || offset >= self.length {
            return Ok(None);
        }
        view.observe_demand(self.node);
        view.acquire(self.content, self.executable).await.map(Some)
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::os::fd::BorrowedFd;
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Waker};

    use vfs_view::{Attributes, Directory, Entry, EntryKind, MountGeneration, NodeId, NodeIds};

    use crate::{ContentLease, ContentLeases, ViewError};

    use super::{OpenFile, ReadOnlyView, ResolvedDirectory};

    struct DirectoryId;

    struct ContentId;

    type FileEntry = Entry<DirectoryId, ContentId, ()>;
    type Metadata = ResolvedDirectory<DirectoryId, ContentId, ()>;

    enum UnavailableLease {}

    impl ContentLease for UnavailableLease {
        fn fd(&self) -> BorrowedFd<'_> {
            match *self {}
        }
    }

    struct View {
        directory: Metadata,
        generation: MountGeneration,
        gets: AtomicUsize,
        demand: AtomicUsize,
    }

    impl ContentLeases for View {
        type ContentId = ContentId;
        type Lease = UnavailableLease;
        type Failure = std::io::Error;

        async fn acquire(
            &self,
            _: &ContentId,
            executable: bool,
        ) -> Result<Self::Lease, ViewError<Self::Failure>> {
            assert!(executable);
            self.gets.fetch_add(1, Ordering::Relaxed);
            Err(ViewError::Backing(std::io::ErrorKind::NotFound.into()))
        }
    }

    impl ReadOnlyView for View {
        type DirectoryId = DirectoryId;
        type Link = ();

        fn root(&self) -> &DirectoryId {
            &DirectoryId
        }

        fn generation(&self) -> MountGeneration {
            self.generation
        }

        async fn resolve_directory(
            &self,
            _: &DirectoryId,
        ) -> Result<Metadata, ViewError<Self::Failure>> {
            Ok(Arc::clone(&self.directory))
        }

        async fn readlink(&self, (): &()) -> Result<Box<[u8]>, ViewError<Self::Failure>> {
            Ok(b"target".as_slice().into())
        }

        fn observe_demand(&self, _: NodeId) {
            self.demand.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn file(name: &[u8], length: u64) -> FileEntry {
        Entry::new(
            name.into(),
            EntryKind::File {
                content: ContentId,
                length,
                executable: true,
            },
        )
        .unwrap()
    }

    fn run_ready<Output>(future: impl Future<Output = Output>) -> Output {
        match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("metadata-only fake unexpectedly waited for I/O"),
        }
    }

    #[test]
    fn stat_open_eof_and_empty_files_do_not_acquire_contents() {
        let view = View {
            directory: Arc::new(
                Directory::new([file(b"empty", 0), file(b"run", 10)].into()).unwrap(),
            ),
            generation: MountGeneration::new(1, 1),
            gets: AtomicUsize::new(0),
            demand: AtomicUsize::new(0),
        };
        let mut nodes = NodeIds::new(view.generation());
        let directory = run_ready(view.resolve_directory(view.root())).unwrap();
        let run = directory.lookup(b"run").unwrap();
        assert_eq!(
            run.attributes(),
            Attributes::File {
                length: 10,
                executable: true
            }
        );
        let open = OpenFile::open(nodes.allocate().unwrap(), run).unwrap();
        let empty = OpenFile::open(
            nodes.allocate().unwrap(),
            directory.lookup(b"empty").unwrap(),
        )
        .unwrap();
        assert!(
            run_ready(open.lease_for_read(&view, 0, 0))
                .unwrap()
                .is_none()
        );
        assert!(
            run_ready(open.lease_for_read(&view, 10, 1))
                .unwrap()
                .is_none()
        );
        assert!(
            run_ready(empty.lease_for_read(&view, 0, 1))
                .unwrap()
                .is_none()
        );
        assert_eq!(view.gets.load(Ordering::Relaxed), 0);
        assert_eq!(view.demand.load(Ordering::Relaxed), 0);
        assert!(matches!(
            run_ready(open.lease_for_read(&view, 0, 1)),
            Err(ViewError::Backing(_))
        ));
        assert_eq!(view.gets.load(Ordering::Relaxed), 1);
        assert_eq!(view.demand.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn an_open_from_another_generation_does_not_probe_content() {
        let view = View {
            directory: Arc::new(Directory::new([file(b"run", 10)].into()).unwrap()),
            generation: MountGeneration::new(1, 2),
            gets: AtomicUsize::new(0),
            demand: AtomicUsize::new(0),
        };
        let directory = run_ready(view.resolve_directory(view.root())).unwrap();
        let mut old = NodeIds::new(MountGeneration::new(1, 1));
        let open =
            OpenFile::open(old.allocate().unwrap(), directory.lookup(b"run").unwrap()).unwrap();
        assert!(matches!(
            run_ready(open.lease_for_read(&view, 0, 1)),
            Err(ViewError::Interrupted)
        ));
        assert_eq!(view.gets.load(Ordering::Relaxed), 0);
        assert_eq!(view.demand.load(Ordering::Relaxed), 0);
    }
}
