use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use tokio::sync::OnceCell;
use vfs_mount::{ReadOnlyView, ResolvedDirectory};
use vfs_view::{Entry, MountGeneration, NodeId, NodeIds};

type Directory<View> = ResolvedDirectory<
    <View as ReadOnlyView>::DirectoryId,
    <View as vfs_mount::ContentLeases>::ContentId,
    <View as ReadOnlyView>::Link,
>;

struct Located<View: ReadOnlyView> {
    directory: Directory<View>,
    index: usize,
}

pub(crate) struct Inode<View: ReadOnlyView> {
    number: u64,
    id: NodeId,
    parent: u64,
    located: Option<Located<View>>,
    open: Mutex<Weak<OpenInode<View>>>,
}

pub(crate) struct OpenInode<View: ReadOnlyView> {
    pub(crate) inode: Arc<Inode<View>>,
    pub(crate) lease: OnceCell<Arc<View::Lease>>,
}

impl<View: ReadOnlyView> Inode<View> {
    pub(crate) fn open(self: &Arc<Self>) -> Arc<OpenInode<View>> {
        let mut current = self.open.lock();
        if let Some(open) = current.upgrade() {
            return open;
        }
        let open = Arc::new(OpenInode {
            inode: Arc::clone(self),
            lease: OnceCell::new(),
        });
        *current = Arc::downgrade(&open);
        open
    }

    pub(crate) fn number(&self) -> u64 {
        self.number
    }

    pub(crate) fn id(&self) -> NodeId {
        self.id
    }

    pub(crate) fn parent(&self) -> u64 {
        self.parent
    }

    pub(crate) fn entry(&self) -> Option<&Entry<View::DirectoryId, View::ContentId, View::Link>> {
        let located = self.located.as_ref()?;
        let page = located
            .directory
            .page(self.id, None, NonZeroUsize::MAX)
            .ok()?;
        page.entries.get(located.index)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InodeLimit;

struct Retained<View: ReadOnlyView> {
    inode: Arc<Inode<View>>,
    references: u64,
}

pub(crate) struct Inodes<View: ReadOnlyView> {
    ids: NodeIds,
    last: u64,
    max_nodes: NonZeroUsize,
    nodes: HashMap<u64, Retained<View>>,
    children: HashMap<(u64, usize), u64>,
}

impl<View: ReadOnlyView> Inodes<View> {
    pub(crate) fn new(generation: MountGeneration, max_nodes: NonZeroUsize) -> Self {
        let ids = NodeIds::new(generation);
        let root = Arc::new(Inode {
            number: 1,
            id: ids.root(),
            parent: 1,
            located: None,
            open: Mutex::default(),
        });
        let mut nodes = HashMap::new();
        nodes.insert(
            1,
            Retained {
                inode: root,
                references: 0,
            },
        );
        Self {
            ids,
            last: 1,
            max_nodes,
            nodes,
            children: HashMap::new(),
        }
    }

    pub(crate) fn get(&self, ino: u64) -> Option<Arc<Inode<View>>> {
        self.nodes.get(&ino).map(|node| Arc::clone(&node.inode))
    }

    pub(crate) fn lookup(
        &mut self,
        parent: &Arc<Inode<View>>,
        directory: Directory<View>,
        name: &[u8],
    ) -> Result<Option<Arc<Inode<View>>>, InodeLimit> {
        let page = directory
            .page(parent.id, None, NonZeroUsize::MAX)
            .map_err(|_| InodeLimit)?;
        let Ok(index) = page
            .entries
            .binary_search_by(|entry| entry.name().cmp(name))
        else {
            return Ok(None);
        };
        let key = (parent.number, index);
        if let Some(number) = self.children.get(&key) {
            let retained = self.nodes.get_mut(number).ok_or(InodeLimit)?;
            retained.references = retained.references.checked_add(1).ok_or(InodeLimit)?;
            return Ok(Some(Arc::clone(&retained.inode)));
        }
        if self.nodes.len() >= self.max_nodes.get() {
            return Err(InodeLimit);
        }
        let number = self.last.checked_add(1).ok_or(InodeLimit)?;
        let id = self.ids.allocate().map_err(|_| InodeLimit)?;
        self.last = number;
        let inode = Arc::new(Inode {
            number,
            id,
            parent: parent.number,
            located: Some(Located { directory, index }),
            open: Mutex::default(),
        });
        self.nodes.insert(
            number,
            Retained {
                inode: Arc::clone(&inode),
                references: 1,
            },
        );
        self.children.insert(key, number);
        Ok(Some(inode))
    }

    pub(crate) fn forget(&mut self, ino: u64, count: u64) {
        if ino == 1 {
            return;
        }
        let Some(retained) = self.nodes.get_mut(&ino) else {
            return;
        };
        retained.references = retained.references.saturating_sub(count);
        if retained.references != 0 {
            return;
        }
        if let Some(located) = &retained.inode.located {
            self.children
                .remove(&(retained.inode.parent, located.index));
        }
        self.nodes.remove(&ino);
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::os::fd::BorrowedFd;
    use std::sync::Arc;

    use vfs_mount::{ContentLease, ContentLeases, ReadOnlyView, ResolvedDirectory, ViewError};
    use vfs_view::{Directory, Entry, EntryKind, MountGeneration, NodeId};

    use super::{InodeLimit, Inodes};

    struct View;
    struct Id;
    enum Lease {}

    impl ContentLease for Lease {
        fn fd(&self) -> BorrowedFd<'_> {
            match *self {}
        }
    }

    impl ContentLeases for View {
        type ContentId = Id;
        type Lease = Lease;
        type Failure = std::io::Error;

        async fn acquire(&self, _: &Id, _: bool) -> Result<Lease, ViewError<Self::Failure>> {
            Err(ViewError::Interrupted)
        }
    }

    impl ReadOnlyView for View {
        type DirectoryId = Id;
        type Link = Id;

        fn root(&self) -> &Id {
            &Id
        }
        fn generation(&self) -> MountGeneration {
            MountGeneration::new(1, 1)
        }
        async fn resolve_directory(
            &self,
            _: &Id,
        ) -> Result<ResolvedDirectory<Id, Id, Id>, ViewError<Self::Failure>> {
            Err(ViewError::Interrupted)
        }
        async fn readlink(&self, _: &Id) -> Result<Box<[u8]>, ViewError<Self::Failure>> {
            Err(ViewError::Interrupted)
        }
        fn observe_demand(&self, _: NodeId) {}
    }

    fn directory() -> ResolvedDirectory<Id, Id, Id> {
        let file = |name: &[u8]| {
            Entry::new(
                name.into(),
                EntryKind::File {
                    content: Id,
                    length: 7,
                    executable: false,
                },
            )
            .unwrap()
        };
        Arc::new(Directory::new([file(b"a"), file(b"b")].into()).unwrap())
    }

    #[test]
    fn root_is_permanent_and_generation_bound() {
        let generation = MountGeneration::new(4, 2);
        let mut nodes = Inodes::<View>::new(generation, NonZeroUsize::MIN);
        let root = nodes.get(1).unwrap();
        assert_eq!(root.number(), 1);
        assert_eq!(root.parent(), 1);
        assert_eq!(root.id().generation(), generation);
        assert!(root.entry().is_none());
        nodes.forget(1, u64::MAX);
        assert!(nodes.get(1).is_some());
    }

    #[test]
    fn lookup_refs_forget_and_open_arc_lifetime() {
        let mut nodes =
            Inodes::<View>::new(MountGeneration::new(1, 1), NonZeroUsize::new(2).unwrap());
        let root = nodes.get(1).unwrap();
        let directory = directory();
        let first = nodes
            .lookup(&root, Arc::clone(&directory), b"a")
            .unwrap()
            .unwrap();
        let again = nodes
            .lookup(&root, Arc::clone(&directory), b"a")
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&first, &again));
        assert_eq!(first.parent(), 1);
        nodes.forget(first.number(), 1);
        assert!(nodes.get(first.number()).is_some());
        nodes.forget(first.number(), u64::MAX);
        assert!(nodes.get(first.number()).is_none());
        assert_eq!(first.entry().unwrap().name(), b"a");
        let replacement = nodes.lookup(&root, directory, b"a").unwrap().unwrap();
        assert_ne!(first.number(), replacement.number());
        assert_ne!(first.id(), replacement.id());
    }

    #[test]
    fn capacity_counts_root_and_distinct_entries_not_content() {
        let mut nodes =
            Inodes::<View>::new(MountGeneration::new(1, 1), NonZeroUsize::new(3).unwrap());
        let root = nodes.get(1).unwrap();
        let directory = directory();
        assert!(
            nodes
                .lookup(&root, Arc::clone(&directory), b"missing")
                .unwrap()
                .is_none()
        );
        let a = nodes
            .lookup(&root, Arc::clone(&directory), b"a")
            .unwrap()
            .unwrap();
        let b = nodes
            .lookup(&root, Arc::clone(&directory), b"b")
            .unwrap()
            .unwrap();
        assert_ne!(a.number(), b.number());
        assert_ne!(a.id(), b.id());
        assert!(matches!(nodes.lookup(&root, directory, b"a"), Ok(Some(_))));
        nodes.forget(a.number(), u64::MAX);
        nodes.forget(b.number(), u64::MAX);
        let mut limited = Inodes::<View>::new(MountGeneration::new(1, 1), NonZeroUsize::MIN);
        let root = limited.get(1).unwrap();
        assert!(matches!(
            limited.lookup(&root, self::directory(), b"a"),
            Err(InodeLimit)
        ));
    }
}
