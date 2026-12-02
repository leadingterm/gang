use std::fmt;
use std::fs::File;
use std::os::fd::{AsFd, BorrowedFd};
use std::sync::Arc;

use vfs_mount::ContentLease;

/// Read-only handle to a verified cached or transient file.
pub struct FileLease {
    file: Arc<File>,
    _held: Arc<dyn Send + Sync>,
    resident: bool,
}

impl FileLease {
    pub(crate) fn new(file: Arc<File>, held: Arc<dyn Send + Sync>, resident: bool) -> Self {
        Self {
            file,
            _held: held,
            resident,
        }
    }

    /// Reports whether the file is in the resident store, rather than transient storage.
    #[must_use]
    pub const fn is_resident(&self) -> bool {
        self.resident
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
