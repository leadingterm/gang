//! Durable canonical byte prefixes for resumable blob uploads.

use std::fmt;
use std::num::NonZeroUsize;
use std::time::Duration;

use gang_types::Digest;

use crate::{BlobStream, PortError, port};

/// An upload expires one day after creation, before bucket lifecycle can remove its oldest chunk.
pub const UPLOAD_SESSION_TTL: Duration = Duration::from_hours(24);

/// The outcome of an atomic append to a resumable upload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UploadAppend {
    /// The prefix now includes these bytes.
    Appended,
    /// Another writer advanced the prefix, or the requested starting offset is wrong.
    Conflict,
}

/// Shared staging storage, separate from the verified, immutable content store.
///
/// Keys hash the complete canonical upload resource, including instance, upload ID, compression
/// and target digest. Prefixes contain decoded bytes; each resumed compressed RPC starts a fresh
/// decoder at that decoded offset. Implementations serialize appends across
/// independently opened handles and publish a new offset only after its bytes are durable.
#[port]
pub trait UploadSessionStore: fmt::Debug + Send + Sync + 'static {
    /// Loads an immutable snapshot of the committed prefix, or `None` for an unknown or expired
    /// session. Every prefix read and emitted chunk allocation must be at most `max_chunk` bytes.
    /// Dropping the stream without polling it must not read the prefix's bytes.
    ///
    /// # Errors
    /// Returns a backend error if the session cannot be read.
    async fn load(
        &self,
        session: Digest,
        max_chunk: NonZeroUsize,
    ) -> Result<Option<BlobStream>, PortError>;

    /// Atomically appends at exactly `offset`. An unknown session can only start at zero;
    /// an empty append at zero creates a known empty prefix. Conflicts never change the prefix.
    /// Appending does not extend the session's original expiration deadline.
    ///
    /// # Errors
    /// Returns a backend error if the bytes or new offset cannot be durably stored. A failed
    /// response may follow a successful commit; callers recover through `load`.
    async fn append(
        &self,
        session: Digest,
        offset: u64,
        bytes: bytes::Bytes,
    ) -> Result<UploadAppend, PortError>;

    /// Removes temporary state after final CAS commit or a terminal rejection. Connection loss
    /// and controller shutdown retain prefixes for resumption. Removing an unknown key succeeds.
    ///
    /// # Errors
    /// Returns a backend error if cleanup fails.
    async fn remove(&self, session: Digest) -> Result<(), PortError>;

    /// Removes a rejected prefix only if its committed offset still equals `offset`.
    /// The comparison and deletion are atomic; a stale writer cannot remove later progress.
    /// Missing or advanced sessions are left alone.
    ///
    /// # Errors
    /// Returns a backend error if the conditional cleanup cannot be completed.
    async fn remove_if_unchanged(&self, session: Digest, offset: u64) -> Result<(), PortError>;
}
