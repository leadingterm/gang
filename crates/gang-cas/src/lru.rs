//! Gang's mode-qualified REAPI identity in the shared verified store.

use gang_types::Digest;
use sha2::{Digest as _, Sha256};
use vfs_store::{IndexKey, ObjectKey, ObjectVerifier};

pub use vfs_store::{InsertOutcome, PinKind, SHARD_COUNT};

/// Gang's index over the shared resident store.
pub type ShardedLru = vfs_store::ShardedLru<CacheKey>;
/// A removed Gang resident object.
pub type EvictedEntry = vfs_store::EvictedEntry<CacheKey>;
pub(crate) type ResidencyPin = vfs_store::ResidencyPin<CacheKey>;

/// On-disk permission variant of an immutable REAPI object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum BlobMode {
    /// Non-executable regular blob (`0444`).
    Plain,
    /// Executable regular blob (`0555`).
    Executable,
}

impl BlobMode {
    /// Converts an executable flag into the corresponding immutable variant.
    #[must_use]
    pub const fn from_executable(executable: bool) -> Self {
        if executable {
            Self::Executable
        } else {
            Self::Plain
        }
    }

    /// Returns whether this variant has executable permissions.
    #[must_use]
    pub const fn is_executable(self) -> bool {
        matches!(self, Self::Executable)
    }
}

/// A physical CAS key within one partition, including immutable file mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CacheKey {
    /// SHA-256 identity and byte length.
    pub digest: Digest,
    /// Permission mode variant.
    pub mode: BlobMode,
}

impl CacheKey {
    /// Creates a mode-qualified key for a REAPI digest.
    #[must_use]
    pub const fn new(digest: Digest, mode: BlobMode) -> Self {
        Self { digest, mode }
    }
}

impl IndexKey for CacheKey {
    fn shard_byte(&self) -> u8 {
        self.digest.hash()[0]
    }
}

impl ObjectKey for CacheKey {
    type Verifier = Sha256Verifier;

    fn byte_len(&self) -> u64 {
        self.digest.size()
    }

    fn verifier(&self) -> Self::Verifier {
        Sha256Verifier {
            hash: Sha256::new(),
            expected: *self.digest.hash(),
        }
    }
}

/// Incremental verifier for Gang's original REAPI object bytes.
pub struct Sha256Verifier {
    hash: Sha256,
    expected: [u8; 32],
}

impl ObjectVerifier for Sha256Verifier {
    fn update(&mut self, bytes: &[u8]) {
        self.hash.update(bytes);
    }

    fn matches(self) -> bool {
        let actual: [u8; 32] = self.hash.finalize().into();
        actual == self.expected
    }
}
