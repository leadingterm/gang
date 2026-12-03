//! Verified filesystem storage scoped to one authorized backing partition.

mod directory;
mod errors;
mod files;
mod flight;
mod jobs;
mod lease;
mod lru;
mod object;
mod quota;
mod store;

pub use directory::DirectoryCache;
pub use errors::{Capacity, StoreError};
pub use files::{FilePolicy, ObjectPath, OwnedFile, PartitionLayout};
pub use flight::Flights;
pub use jobs::{BlockingScope, WorkScope};
pub use lease::{FileLease, FilePin};
pub use lru::{
    EvictedEntry, IndexKey, InsertOutcome, PinKind, ResidencyPin, SHARD_COUNT, ShardedLru,
};
pub use object::{ObjectKey, ObjectSource, ObjectStream, ObjectVerifier};
pub use quota::{Quota, QuotaCharge};
pub use store::Store;
