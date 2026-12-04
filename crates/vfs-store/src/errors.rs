use std::io;
use std::sync::Arc;

use vfs_mount::ViewError;

/// The physical space owner could not charge the requested bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Capacity {
    /// The volume cannot accommodate this allocation.
    #[error("insufficient storage for {requested} bytes")]
    Volume {
        /// Bytes the operation tried to reserve.
        requested: u64,
    },
    /// The allocation needed to grow a private reservation and growth was denied.
    #[error("private scratch reservation needs {required} bytes")]
    Reservation {
        /// Total live bytes the reservation would need to cover.
        required: u64,
    },
}

/// Why a verified backing object could not be acquired.
#[derive(Debug, thiserror::Error)]
pub enum StoreError<Upstream> {
    /// The requested, already referenced object is not present upstream.
    #[error("referenced backing object is missing")]
    Missing,
    /// The stream did not match its requested identity and byte length.
    #[error("backing object failed verification")]
    Corrupt,
    /// The requested object was purged while this operation was in flight.
    #[error("backing object purged at generation {generation}")]
    Purged {
        /// Monotonic purge generation that fenced this operation.
        generation: u64,
    },
    /// The last waiter cancelled or the caller scope stopped the operation.
    #[error("backing acquisition interrupted")]
    Interrupted,
    /// No charge could be made for the file, verified or temporary.
    #[error(transparent)]
    Capacity(#[from] Capacity),
    /// The source failed with a product-provided typed cause.
    #[error("upstream object read failed")]
    Upstream(#[source] Arc<Upstream>),
    /// A backing filesystem operation failed.
    #[error("backing storage I/O failed")]
    Io(#[source] Arc<io::Error>),
}

impl<Upstream> From<io::Error> for StoreError<Upstream> {
    fn from(error: io::Error) -> Self {
        Self::Io(Arc::new(error))
    }
}

impl<Upstream> Clone for StoreError<Upstream> {
    fn clone(&self) -> Self {
        match self {
            Self::Missing => Self::Missing,
            Self::Corrupt => Self::Corrupt,
            Self::Purged { generation } => Self::Purged {
                generation: *generation,
            },
            Self::Interrupted => Self::Interrupted,
            Self::Capacity(capacity) => Self::Capacity(*capacity),
            Self::Upstream(error) => Self::Upstream(Arc::clone(error)),
            Self::Io(error) => Self::Io(Arc::clone(error)),
        }
    }
}

impl<Upstream> StoreError<Upstream> {
    /// Maps a store failure to a mount-facing [`ViewError`].
    ///
    /// Purged acquisitions map to [`ViewError::Denied`] (non-retryable `EACCES` in the sandbox)
    /// and cancellations map to [`ViewError::Interrupted`].
    #[must_use]
    pub fn into_view_error(self) -> ViewError<Self> {
        match self {
            Self::Purged { .. } => ViewError::Denied,
            Self::Interrupted => ViewError::Interrupted,
            _ => ViewError::Backing(self),
        }
    }
}
