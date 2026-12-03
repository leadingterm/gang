use std::io;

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
    /// The last waiter cancelled, or the storage owner stopped or purged the operation.
    #[error("backing acquisition interrupted")]
    Interrupted,
    /// No charge could be made for the file, verified or temporary.
    #[error(transparent)]
    Capacity(#[from] Capacity),
    /// The source failed with a product-provided typed cause.
    #[error("upstream object read failed")]
    Upstream(#[source] Upstream),
    /// A backing filesystem operation failed.
    #[error("backing storage I/O failed")]
    Io(#[from] io::Error),
}
