use std::error::Error;
use std::future::Future;
use std::hash::Hash;

use bytes::Bytes;
use futures::Stream;
use futures::stream::BoxStream;

/// Identity of an immutable physical object within one partition, including layout variants.
pub trait ObjectKey: Clone + Eq + Hash + Send + Sync + 'static {
    /// Consumer-supplied incremental digest implementation for this representation.
    type Verifier: ObjectVerifier;

    /// Returns the verified representation's expected byte length.
    fn byte_len(&self) -> u64;

    /// Starts a new verifier for this exact identity.
    fn verifier(&self) -> Self::Verifier;
}

/// Incremental verifier for one expected, consumer-defined identity.
pub trait ObjectVerifier: Send + 'static {
    /// Extends the digest with bytes in source order.
    fn update(&mut self, bytes: &[u8]);

    /// Returns whether the complete stream matches the expected identity.
    fn matches(self) -> bool;
}

/// A full upstream response with an independent byte-length declaration.
pub struct ObjectStream<Failure> {
    pub(crate) size: u64,
    pub(crate) chunks: BoxStream<'static, Result<Bytes, Failure>>,
    local_cache: bool,
}

impl<Failure> ObjectStream<Failure> {
    /// Wraps a source stream without reading it or copying its chunks.
    pub fn new(
        size: u64,
        chunks: impl Stream<Item = Result<Bytes, Failure>> + Send + 'static,
    ) -> Self {
        Self {
            size,
            chunks: Box::pin(chunks),
            local_cache: false,
        }
    }

    /// Identifies a stream served from an existing local cache representation.
    #[must_use]
    pub const fn from_local_cache(mut self) -> Self {
        self.local_cache = true;
        self
    }

    pub(crate) const fn is_local_cache(&self) -> bool {
        self.local_cache
    }
}

/// A source already bound to the store's backing partition and representation.
pub trait ObjectSource<Key: ObjectKey>: Send + Sync + 'static {
    /// Typed upstream error, kept separate from local I/O and integrity failures.
    type Failure: Error + Send + Sync + 'static;

    /// Gets a whole object's stream, or `None` for a missing object. Dropping the request or
    /// unconsumed stream must release its upstream I/O; it must not launch untracked work.
    fn read(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Option<ObjectStream<Self::Failure>>, Self::Failure>> + Send;
}
