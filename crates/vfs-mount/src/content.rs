use std::error::Error;
use std::future::Future;
use std::os::fd::BorrowedFd;

use crate::errors::ViewError;

/// An immutable verified file and the ownership that keeps its bytes resident.
pub trait ContentLease: Send + Sync {
    /// Borrows the read-only descriptor. Consumers must keep the lease alive for the entire
    /// lifetime of any mapping or kernel reference derived from this descriptor.
    fn fd(&self) -> BorrowedFd<'_>;
}

/// Content capability behind a lower view. Callers must authorize the object before invoking it.
pub trait ContentLeases: Sync {
    /// Opaque content identity in the backing store's security partition.
    type ContentId: Send + Sync;
    /// RAII lease for a successful acquisition.
    type Lease: ContentLease;
    /// Typed backing failure, including details needed by the attempt supervisor.
    type Failure: Error + Send + Sync + 'static;

    /// Acquires a whole, verified file for actual demand. This operation is not an existence probe.
    ///
    /// Backends coalesce overlapping acquisitions, and a cancelled waiter cannot cancel other
    /// waiters. Once the final waiter cancels, teardown must join any abandoned work. Dropping the
    /// final lease releases its pin or transient reservation.
    fn acquire(
        &self,
        content: &Self::ContentId,
        executable: bool,
    ) -> impl Future<Output = Result<Self::Lease, ViewError<Self::Failure>>> + Send;
}
