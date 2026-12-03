use std::num::NonZeroUsize;

use crate::errors::{InvalidCookie, InvalidDirectory, InvalidName};
use crate::node::NodeId;

/// Namespace data in one entry. The adapter supplies distinct directory and content ID types.
#[derive(Debug)]
pub enum EntryKind<DirectoryId, ContentId, Link> {
    /// Directory identified in the directory key space.
    Directory(DirectoryId),
    /// Regular file with a declared length, without acquiring its content.
    File {
        /// Verified content identity expected when reading.
        content: ContentId,
        /// Logical byte length, including zero.
        length: u64,
        /// Whether this entry is executable.
        executable: bool,
    },
    /// A symlink with its length available without reading the target.
    Symlink {
        /// Inline bytes or an adapter-supplied reference to a verified target.
        target: Link,
        /// Logical byte length of the target.
        length: u64,
    },
}

/// Attributes available without accessing regular-file contents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attributes {
    /// A traversable directory.
    Directory,
    /// Regular-file metadata.
    File {
        /// Logical byte length.
        length: u64,
        /// Whether the file is executable.
        executable: bool,
    },
    /// Symlink metadata.
    Symlink {
        /// Logical byte length of the target.
        length: u64,
    },
}

/// An immutable, named child of a directory.
#[derive(Debug)]
pub struct Entry<DirectoryId, ContentId, Link> {
    name: Box<[u8]>,
    kind: EntryKind<DirectoryId, ContentId, Link>,
}

impl<DirectoryId, ContentId, Link> Entry<DirectoryId, ContentId, Link> {
    /// Accepts one nonempty filesystem component without interpreting its encoding.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidName`] for dot entries, slash, NUL, or an empty name. Adapters must
    /// apply their own encoding, reserved-name and path limits before exposing an entry.
    pub fn new(
        name: Box<[u8]>,
        kind: EntryKind<DirectoryId, ContentId, Link>,
    ) -> Result<Self, InvalidName> {
        if matches!(name.as_ref(), b"" | b"." | b"..")
            || name.iter().any(|&byte| matches!(byte, b'/' | 0))
        {
            return Err(InvalidName);
        }
        Ok(Self { name, kind })
    }

    /// Returns the validated name in byte-order form.
    #[must_use]
    pub fn name(&self) -> &[u8] {
        &self.name
    }

    /// Borrows the entry description without copying its identity or symlink target.
    #[must_use]
    pub const fn kind(&self) -> &EntryKind<DirectoryId, ContentId, Link> {
        &self.kind
    }

    /// Returns metadata without resolving the object this entry identifies.
    #[must_use]
    pub const fn attributes(&self) -> Attributes {
        match self.kind {
            EntryKind::Directory(_) => Attributes::Directory,
            EntryKind::File {
                length, executable, ..
            } => Attributes::File { length, executable },
            EntryKind::Symlink { length, .. } => Attributes::Symlink { length },
        }
    }
}

/// An immutable, strictly byte-sorted directory.
#[derive(Debug)]
pub struct Directory<DirectoryId, ContentId, Link> {
    entries: Box<[Entry<DirectoryId, ContentId, Link>]>,
}

/// Nonportable continuation marker bound to one logical directory and generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirectoryCookie {
    node: NodeId,
    next: usize,
}

/// Borrowed directory entries and their continuation cursor, if more remain.
#[derive(Debug)]
pub struct DirectoryPage<'directory, DirectoryId, ContentId, Link> {
    /// Entries in byte order.
    pub entries: &'directory [Entry<DirectoryId, ContentId, Link>],
    /// Resume after the last entry, or `None` at the end of the directory.
    pub next: Option<DirectoryCookie>,
}

impl<DirectoryId, ContentId, Link> Directory<DirectoryId, ContentId, Link> {
    /// Accepts entries already in byte order without silently reordering or deduplicating them.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidDirectory`] for duplicates or non-increasing order.
    pub fn new(
        entries: Box<[Entry<DirectoryId, ContentId, Link>]>,
    ) -> Result<Self, InvalidDirectory> {
        if entries
            .windows(2)
            .any(|pair| pair[0].name() >= pair[1].name())
        {
            return Err(InvalidDirectory);
        }
        Ok(Self { entries })
    }

    /// Borrows all verified entries in byte order.
    #[must_use]
    pub fn entries(&self) -> &[Entry<DirectoryId, ContentId, Link>] {
        &self.entries
    }

    /// Looks up one name in this verified directory, without following symlinks.
    #[must_use]
    pub fn lookup(&self, name: &[u8]) -> Option<&Entry<DirectoryId, ContentId, Link>> {
        self.entries
            .binary_search_by(|entry| entry.name().cmp(name))
            .ok()
            .map(|index| &self.entries[index])
    }

    /// Returns a bounded, allocation-free page. The caller supplies this directory's logical node.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidCookie`] if the cursor belongs to a different node or generation.
    pub fn page(
        &self,
        node: NodeId,
        after: Option<DirectoryCookie>,
        limit: NonZeroUsize,
    ) -> Result<DirectoryPage<'_, DirectoryId, ContentId, Link>, InvalidCookie> {
        let start = match after {
            None => 0,
            Some(cookie) if cookie.node == node && cookie.next < self.entries.len() => cookie.next,
            Some(_) => return Err(InvalidCookie),
        };
        let end = start.saturating_add(limit.get()).min(self.entries.len());
        Ok(DirectoryPage {
            entries: &self.entries[start..end],
            next: (end < self.entries.len()).then_some(DirectoryCookie { node, next: end }),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use crate::node::{MountGeneration, NodeIds};

    use super::{Directory, Entry, EntryKind};

    fn directory_entry(name: &[u8]) -> Entry<u32, u64, ()> {
        Entry::new(name.into(), EntryKind::Directory(1)).unwrap()
    }

    #[test]
    fn validates_names_order_and_duplicates() {
        for name in [b"".as_slice(), b".", b"..", b"a/b", b"a\0"] {
            assert!(Entry::<u32, u64, ()>::new(name.into(), EntryKind::Directory(1)).is_err());
        }
        for names in [[b"b", b"a"], [b"a", b"a"]] {
            assert!(Directory::new(names.map(|name| directory_entry(name)).into()).is_err());
        }
        let directory =
            Directory::new([directory_entry(b"a"), directory_entry(b"\xff")].into()).unwrap();
        assert_eq!(directory.lookup(b"\xff").unwrap().name(), b"\xff");
        assert!(directory.lookup(b"missing").is_none());
    }

    #[test]
    fn page_resumes_only_for_the_original_node_and_generation() {
        let directory =
            Directory::new([directory_entry(b"a"), directory_entry(b"b")].into()).unwrap();
        let mut nodes = NodeIds::new(MountGeneration::new(1, 1));
        let node = nodes.root();
        let first = directory.page(node, None, NonZeroUsize::MIN).unwrap();
        assert_eq!(first.entries[0].name(), b"a");
        let second = directory.page(node, first.next, NonZeroUsize::MIN).unwrap();
        assert_eq!(second.entries[0].name(), b"b");
        assert!(second.next.is_none());
        for other in [
            nodes.allocate().unwrap(),
            NodeIds::new(MountGeneration::new(1, 2)).root(),
        ] {
            assert!(
                directory
                    .page(other, first.next, NonZeroUsize::MIN)
                    .is_err()
            );
        }
    }

    #[test]
    fn empty_directory_has_no_continuation() {
        let directory = Directory::<u32, u64, ()>::new(Box::new([])).unwrap();
        let node = NodeIds::new(MountGeneration::new(1, 1)).root();
        let page = directory.page(node, None, NonZeroUsize::MIN).unwrap();
        assert!(page.entries.is_empty());
        assert!(page.next.is_none());
    }
}
