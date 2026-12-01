//! Cache: where the content-addressable and action stores live.

use gang_clock::Timestamp;

use crate::{
    ActionStore, ContentStore, Fence, PortError, RunError, StoreAccess, UploadSessionStore, port,
};

/// The outcome of publishing optional controller cache state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum CacheFlush {
    /// The current state is persisted, or persistence is disabled.
    Complete,
    /// The publication precondition changed; reconcile before trying again under authority.
    Conflict,
}

/// Reconciles and publishes controller cache state under one fenced call budget.
///
/// Publication conflicts retry within that budget, rechecking authority before reconciliation
/// and publication. Other backend errors return immediately. Callers may apply a shorter timeout.
///
/// # Errors
/// Returns the backend's error, or the fence's error when authority or its call budget expires.
pub async fn checkpoint_cache<C: CacheStorePort>(
    fence: &Fence,
    cache: &C,
) -> Result<(), RunError<PortError>> {
    fence
        .run(async |held| {
            loop {
                held.check().map_err(PortError::backend)?;
                cache.reconcile_cache().await?;
                held.check().map_err(PortError::backend)?;
                if cache.flush_cache().await? == CacheFlush::Complete {
                    return Ok(());
                }
            }
        })
        .await
}

/// The cache stores: content-addressed blobs and action results.
#[port]
pub trait CacheStorePort: Send + Sync {
    /// The content-addressed blob store type.
    type Content: ContentStore;
    /// The action-result store type.
    type Actions: ActionStore;
    /// Shared durable staging for resumable uploads.
    type Uploads: UploadSessionStore;

    /// Opens upload staging in the same backend namespace as the content store.
    ///
    /// # Errors
    /// Returns the backend's error if staging cannot be opened.
    fn upload_session_store(&self) -> Result<Self::Uploads, PortError>;

    /// Opens the store that holds content-addressable blobs.
    ///
    /// # Errors
    ///
    /// The cache's own error when the store cannot be opened.
    fn content_store(&self) -> Result<Self::Content, PortError>;

    /// Opens the controller's content store.
    ///
    /// # Errors
    /// Returns the cache's error when the store cannot be opened.
    fn controller_content_store(&self) -> Result<Self::Content, PortError> {
        self.content_store()
    }

    /// Loads optional controller cache state.
    ///
    /// # Errors
    /// Returns the cache's error when loading fails.
    async fn warm_cache(&self) -> Result<(), PortError> {
        Ok(())
    }

    /// Refreshes publication preconditions while the controller holds leadership.
    ///
    /// # Errors
    /// Returns the cache's error if the preconditions cannot be refreshed.
    async fn reconcile_cache(&self) -> Result<(), PortError> {
        Ok(())
    }

    /// Persists optional controller cache state.
    /// Returns [`CacheFlush::Conflict`] when publication raced with another write. Only a
    /// controller retaining authority may reconcile and retry; [`checkpoint_cache`] owns that loop.
    ///
    /// # Errors
    /// Returns the cache's error when persistence fails.
    async fn flush_cache(&self) -> Result<CacheFlush, PortError> {
        Ok(CacheFlush::Complete)
    }

    /// Opens the action-result store for the server-owned environment version.
    ///
    /// # Errors
    ///
    /// The cache's own error when the store cannot be opened.
    fn action_store(
        &self,
        environment: &gang_types::EnvironmentName,
    ) -> Result<Self::Actions, PortError>;

    /// How workers reach the two stores: opened directly, or through the controller when only the controller can open them.
    fn worker_access(&self) -> StoreAccess;

    /// The provider's latest measurement for stores not bounded by the engine.
    ///
    /// Returns `None` when the backend has no measurement.
    ///
    /// # Errors
    ///
    /// The cache's own error when the measurement cannot be fetched.
    async fn measured_usage(&self) -> Result<Option<MeasuredUsage>, PortError>;
}

/// A provider's measurement of the storage it holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MeasuredUsage {
    /// Bytes held by the provider.
    pub bytes: u64,
    /// Objects held by the provider.
    pub objects: u64,
    /// When the provider measured the usage.
    pub measured: Timestamp,
}
