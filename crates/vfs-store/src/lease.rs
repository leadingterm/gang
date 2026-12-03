use std::fmt;
use std::fs::File;
use std::io;
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::fs::FileExt as _;
use std::sync::Arc;

use vfs_mount::ContentLease;

/// Read-only handle to a verified cached or transient file.
pub struct FileLease {
    file: Arc<File>,
    held: Arc<dyn Send + Sync>,
    resident: bool,
    fetched: bool,
}

/// Keeps a resident object pinned without retaining its file descriptor.
pub struct FilePin {
    _held: Arc<dyn Send + Sync>,
}

impl fmt::Debug for FilePin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("FilePin").finish_non_exhaustive()
    }
}

impl FileLease {
    pub(crate) fn new(
        file: Arc<File>,
        held: Arc<dyn Send + Sync>,
        resident: bool,
        fetched: bool,
    ) -> Self {
        Self {
            file,
            held,
            resident,
            fetched,
        }
    }

    /// Reports whether the file is in the resident store, rather than transient storage.
    #[must_use]
    pub const fn is_resident(&self) -> bool {
        self.resident
    }

    /// Reports whether this waiter supplied the source used to fetch the object.
    #[must_use]
    pub const fn supplied_source(&self) -> bool {
        self.fetched
    }

    /// Retains a resident pin while releasing this lease and its file descriptor.
    #[must_use]
    pub fn into_resident_pin(self) -> Option<FilePin> {
        self.resident.then_some(FilePin { _held: self.held })
    }

    /// Reads the verified backing without changing a shared file offset.
    ///
    /// # Errors
    ///
    /// Returns local filesystem read errors.
    pub fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<()> {
        self.file.read_exact_at(buffer, offset)
    }
}

impl FilePin {
    pub(crate) fn new(held: Arc<dyn Send + Sync>) -> Self {
        Self { _held: held }
    }
}

impl ContentLease for FileLease {
    fn fd(&self) -> BorrowedFd<'_> {
        self.file.as_fd()
    }
}

impl fmt::Debug for FileLease {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FileLease")
            .field("resident", &self.resident)
            .finish_non_exhaustive()
    }
}
