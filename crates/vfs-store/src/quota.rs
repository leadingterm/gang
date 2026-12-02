use crate::errors::Capacity;

/// The physical storage owner charges bytes before the store starts a transfer.
pub trait Quota: Sync {
    /// Exact charge released by drop. A charge can outlive the request that paid for it.
    type Charge: Send + Sync + 'static;

    /// Charges `bytes` against the backing volume before allocating a file or streaming a body.
    ///
    /// The caller keeps the charge through interruption and cleanup, or attaches it to the
    /// transient backing until final release. This operation must not oversubscribe the quota.
    ///
    /// # Errors
    ///
    /// Returns [`Capacity`] if the requested space is unavailable.
    fn reserve(&self, bytes: u64) -> Result<Self::Charge, Capacity>;
}
