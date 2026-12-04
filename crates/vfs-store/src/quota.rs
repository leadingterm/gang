use futures::future::BoxFuture;
use tokio::sync::Notify;

use crate::errors::Capacity;

/// Lifetime charge, initially a promise against available storage.
pub trait QuotaCharge: Send + Sync + 'static {
    /// Converts the reserved promise to bytes already allocated at verified publication.
    fn mark_allocated(&mut self);
}

impl<Charge: QuotaCharge + ?Sized> QuotaCharge for Box<Charge> {
    fn mark_allocated(&mut self) {
        (**self).mark_allocated();
    }
}

impl QuotaCharge for () {
    fn mark_allocated(&mut self) {}
}

/// The physical storage owner charges bytes before the store starts a transfer.
pub trait Quota: Sync {
    /// Exact charge released by drop. A charge can outlive the request that paid for it.
    type Charge: QuotaCharge;

    /// Charges `bytes` against the backing volume before allocating a file or streaming a body.
    ///
    /// The caller keeps the charge through interruption and cleanup, or attaches it to the
    /// transient backing until final release. This operation must not oversubscribe the quota.
    ///
    /// # Errors
    ///
    /// Returns [`Capacity`] if the requested space is unavailable.
    fn reserve(&self, bytes: u64) -> Result<Self::Charge, Capacity>;

    /// Notification shared by the volume's charge owners. Without one, refusal is immediate.
    fn space_changed(&self) -> Option<&Notify> {
        None
    }

    /// Starts the deadline for one fetch's wait after an initial space refusal.
    fn scratch_deadline(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }
}
