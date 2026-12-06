//! Verified filesystem storage scoped to one authorized backing partition.

mod admission;
mod directory;
mod errors;
mod files;
mod flight;
mod jobs;
mod lease;
mod lru;
mod object;
mod purge;
mod quota;
mod store;

pub use admission::{Refusal, ResidentAdmissionMetrics, ResidentAdmissionStats};
pub use directory::{DirectoryCache, DirectoryError};
pub use errors::{Capacity, StoreError};
pub use files::{
    FilePolicy, GroupId, ObjectPath, OwnedCharge, OwnedFile, PartitionLayout, UnixMode,
};
pub use flight::Flights;
pub use jobs::{BlockingScope, WorkScope};
pub use lease::{FileLease, FilePin};
pub use lru::{
    EvictedEntry, IndexKey, InsertOutcome, PinKind, ResidencyPin, SHARD_COUNT, ShardedLru,
};
pub use object::{ObjectKey, ObjectSource, ObjectStream, ObjectVerifier};
pub use quota::{Quota, QuotaCharge};
pub use store::Store;
