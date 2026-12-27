//! S3-backed [`ContentStore`] and [`ActionStore`] implementations via `aws-sdk-s3` and
//! `gang-aws-sdk`.

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use aws_sdk_s3::operation::get_object::GetObjectError;
use aws_sdk_s3::operation::head_object::{HeadObjectError, HeadObjectOutput};
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart, MetadataDirective};
use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_types::DateTime;
use aws_smithy_types::byte_stream::{AggregatedBytes, ByteStream};
use bytes::{Bytes, BytesMut};
use futures::stream::{self, BoxStream, FuturesUnordered};
use futures::{StreamExt as _, TryStreamExt as _};
use gang_aws_sdk::call_error;
use gang_cas::{
    CHUNK_THRESHOLD, DEFAULT_ZSTD_LEVEL, FastCdcChunker, SharedPortError, SingleFlight,
    SmallBlobCache, ZstdCompressor, compress_zstd, decompress_zstd_stream, verify_identity_stream,
};
use gang_clock::{Clock, Timestamp};
use gang_spi::{
    ActionRead, ActionStore, BlobStream, ByteRange, CacheFlush, ContentStore, EngineStore,
    PortError, Rejection,
};
use gang_types::Digest;
use lru::LruCache;
use parking_lot::Mutex;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use sha2::{Digest as _, Sha256};
use tokio::sync::{Mutex as AsyncMutex, OnceCell, Semaphore};
use tokio::task::JoinSet;

use crate::config::{S3CacheConfig, S3Chunking, S3Compression};
use crate::errors::AwsError;
use crate::s3_chunks;
use crate::s3_existence::{Fence, S3ExistenceCache};
use crate::s3_parts::{Finished, PartBuffer, PartPlan, PartSink};
use crate::upload_budget::{Reservation, UploadBudget, UploadSizes, next_driving};

/// Key prefix of the content-addressed store, appended to the configured `key_prefix`.
const CONTENT_PREFIX: &str = "cas/";

/// Key prefix of the action cache, appended to the configured `key_prefix`.
const ACTION_PREFIX: &str = "ac/";

/// Maximum number of parts in one S3 multipart upload.
pub(crate) const MAX_MULTIPART_PARTS: u64 = 10_000;

/// Maximum size of one S3 multipart part (5 GiB).
pub(crate) const MAX_MULTIPART_PART_BYTES: u64 = 5 * 1024 * 1024 * 1024;

const HTTP_NOT_FOUND: u16 = 404;
const COPY_KEY: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'/')
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

#[derive(Debug)]
enum SnapshotVersion {
    Unknown,
    Missing,
    Present(String),
}

fn snapshot_version(
    etag: Option<&str>,
    operation: &'static str,
) -> Result<SnapshotVersion, PortError> {
    let etag = etag.ok_or_else(|| AwsError::malformed(operation, "etag"))?;
    Ok(SnapshotVersion::Present(etag.to_owned()))
}

struct CorruptChunks {
    generation: u64,
    entries: LruCache<Digest, u64>,
}

impl CorruptChunks {
    fn new(capacity: NonZeroUsize) -> Self {
        Self {
            generation: 0,
            entries: LruCache::new(capacity),
        }
    }

    fn contains(&self, digest: &Digest) -> bool {
        self.entries.contains(digest)
    }

    fn generation(&self) -> u64 {
        self.generation
    }

    fn peek(&self, digest: &Digest) -> Option<u64> {
        self.entries.peek(digest).copied()
    }

    fn mark(&mut self, digest: Digest) {
        self.generation = self.generation.wrapping_add(1);
        self.entries.put(digest, self.generation);
    }

    fn clear_if(&mut self, digest: &Digest, observed: u64) {
        if self.entries.peek(digest).copied() == Some(observed) {
            let _ = self.entries.pop(digest);
        }
    }
}

/// Shared state for [`S3ContentStore`] and [`S3ActionStore`].
pub(crate) struct S3Backend {
    config: S3CacheConfig,
    clock: Arc<dyn Clock>,
    client: OnceCell<aws_sdk_s3::Client>,
    transport: Option<aws_smithy_runtime_api::client::http::SharedHttpClient>,
    existence: Arc<S3ExistenceCache>,
    multipart_aborts: Mutex<JoinSet<()>>,
    snapshot_etag: AsyncMutex<SnapshotVersion>,
    head_permits: Semaphore,
    refresh_permits: Semaphore,
    /// Every buffer an upload allocates, across all uploads and upload paths.
    uploads: UploadBudget,
    sizes: UploadSizes,
    refreshes: SingleFlight<Arc<str>, Option<RefreshedObject>>,
    corrupt_chunks: Mutex<CorruptChunks>,
}

impl std::fmt::Debug for S3Backend {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("S3Backend")
            .field("region", &self.config.region)
            .field("bucket", &self.config.bucket)
            .field("key_prefix", &self.config.key_prefix)
            .finish_non_exhaustive()
    }
}

impl S3Backend {
    /// Builds a lazy S3 backend that opens its `aws-sdk-s3` client on first use.
    pub(crate) fn new(
        config: S3CacheConfig,
        clock: Arc<dyn Clock>,
        client: OnceCell<aws_sdk_s3::Client>,
        transport: Option<aws_smithy_runtime_api::client::http::SharedHttpClient>,
    ) -> Self {
        let existence = Arc::new(S3ExistenceCache::new(&config.tuning));
        let uploads = UploadBudget::new(config.tuning.upload_buffer_bytes);
        let sizes = UploadSizes::new(&config.tuning, config.compression == S3Compression::Zstd);
        let head_permits = Semaphore::new(config.tuning.head_concurrency.get());
        let refresh_permits = Semaphore::new(usize::from(config.tuning.refresh_concurrency.get()));
        Self {
            config,
            clock,
            client,
            transport,
            existence,
            multipart_aborts: Mutex::new(JoinSet::new()),
            snapshot_etag: AsyncMutex::new(SnapshotVersion::Unknown),
            head_permits,
            refresh_permits,
            uploads,
            sizes,
            refreshes: SingleFlight::new(),
            corrupt_chunks: Mutex::new(CorruptChunks::new(
                NonZeroUsize::new(4096).unwrap_or(NonZeroUsize::MIN),
            )),
        }
    }

    pub(crate) async fn client(&self) -> &aws_sdk_s3::Client {
        self.client
            .get_or_init(|| async {
                let mut loader = gang_aws_sdk::loader(&self.config.region, &self.config.client);
                if let Some(transport) = &self.transport {
                    loader = loader.http_client(transport.clone());
                }
                let sdk = loader.load().await;
                let mut builder = aws_sdk_s3::config::Builder::from(&sdk)
                    .force_path_style(self.config.force_path_style);
                if let Some(endpoint) = &self.config.endpoint {
                    builder = builder.endpoint_url(endpoint.as_str());
                }
                aws_sdk_s3::Client::from_conf(builder.build())
            })
            .await
    }

    pub(crate) async fn warm_cache(&self) -> Result<(), PortError> {
        if !self.config.tuning.existence_snapshot {
            return Ok(());
        }
        let mut version = self.snapshot_etag.lock().await;
        *version = SnapshotVersion::Unknown;
        let epoch = self.existence.restore_epoch();
        let key = format!(
            "{}meta/existence-cache-v1.zst",
            self.config.key_prefix.as_str()
        );
        let result = self
            .client()
            .await
            .get_object()
            .bucket(self.bucket())
            .key(key)
            .send()
            .await;
        let mut body = match result {
            Ok(output) => {
                *version = snapshot_version(output.e_tag(), "GetObject")?;
                output.body
            }
            Err(error) if is_get_not_found(&error) => {
                *version = SnapshotVersion::Missing;
                return Ok(());
            }
            Err(error) => {
                return Err(AwsError::from(call_error("GetObject", error)).into());
            }
        };
        let max = self
            .config
            .tuning
            .existence_cache_entries
            .get()
            .saturating_mul(48)
            .saturating_add(1024);
        let mut data = Vec::new();
        loop {
            match body.try_next().await {
                Ok(Some(chunk)) if chunk.len() <= max.saturating_sub(data.len()) => {
                    data.extend_from_slice(&chunk);
                }
                Ok(Some(_)) => {
                    return Err(PortError::backend(std::io::Error::other(
                        "existence snapshot is too large",
                    )));
                }
                Ok(None) => break,
                Err(error) => {
                    return Err(PortError::unavailable(error));
                }
            }
        }
        let existence = Arc::clone(&self.existence);
        let now = self.clock.wall();
        tokio::task::spawn_blocking(move || existence.restore(&data, now, epoch))
            .await
            .map_err(PortError::backend)?
            .map_err(PortError::backend)
    }

    pub(crate) async fn reconcile_cache(&self) -> Result<(), PortError> {
        if !self.config.tuning.existence_snapshot {
            return Ok(());
        }
        let mut version = self.snapshot_etag.lock().await;
        *version = SnapshotVersion::Unknown;
        let key = format!(
            "{}meta/existence-cache-v1.zst",
            self.config.key_prefix.as_str()
        );
        match self
            .client()
            .await
            .head_object()
            .bucket(self.bucket())
            .key(key)
            .send()
            .await
        {
            Ok(output) => {
                *version = snapshot_version(output.e_tag(), "HeadObject")?;
            }
            Err(error) if is_head_not_found(&error) => *version = SnapshotVersion::Missing,
            Err(error) => {
                return Err(AwsError::from(call_error("HeadObject", error)).into());
            }
        }
        Ok(())
    }

    pub(crate) async fn flush_cache(&self) -> Result<CacheFlush, PortError> {
        if !self.config.tuning.existence_snapshot {
            return Ok(CacheFlush::Complete);
        }
        // Snapshot capture and publication share one ordering with warmup and reconciliation.
        let mut version = self.snapshot_etag.lock().await;
        if matches!(*version, SnapshotVersion::Unknown) {
            return Err(AwsError::SnapshotVersionUnknown.into());
        }
        let existence = Arc::clone(&self.existence);
        let now = self.clock.wall();
        let snapshot = tokio::task::spawn_blocking(move || existence.snapshot(now))
            .await
            .map_err(PortError::backend)?
            .map_err(PortError::backend)?;
        let Some((data, revision)) = snapshot else {
            return Ok(CacheFlush::Complete);
        };
        let key = format!(
            "{}meta/existence-cache-v1.zst",
            self.config.key_prefix.as_str()
        );
        let request = self
            .client()
            .await
            .put_object()
            .bucket(self.bucket())
            .key(key)
            .body(ByteStream::from(data));
        let request = match &*version {
            SnapshotVersion::Unknown => return Err(AwsError::SnapshotVersionUnknown.into()),
            SnapshotVersion::Missing => request.if_none_match("*"),
            SnapshotVersion::Present(etag) => request.if_match(etag),
        };
        // Cancellation can follow an S3 commit without receiving its ETag.
        *version = SnapshotVersion::Unknown;
        let output = match request.send().await {
            Ok(output) => output,
            Err(SdkError::ServiceError(service)) if service.raw().status().as_u16() == 412 => {
                return Ok(CacheFlush::Conflict);
            }
            Err(error) => return Err(AwsError::from(call_error("PutObject", error)).into()),
        };
        *version = snapshot_version(output.e_tag(), "PutObject")?;
        self.existence.saved(revision);
        Ok(CacheFlush::Complete)
    }

    pub(crate) fn bucket(&self) -> &str {
        self.config.bucket.as_str()
    }

    pub(crate) fn upload_prefix(&self) -> String {
        format!("{}uploads/", self.config.key_prefix.as_str())
    }

    pub(crate) fn wall(&self) -> Timestamp {
        self.clock.wall()
    }

    fn min_remaining_lifetime(&self) -> Duration {
        self.config.tuning.min_remaining_lifetime.get()
    }

    async fn head_object(&self, key: &str) -> Result<Option<HeadObjectOutput>, PortError> {
        let _permit = self
            .head_permits
            .acquire()
            .await
            .map_err(PortError::backend)?;
        let result = self
            .client()
            .await
            .head_object()
            .bucket(self.bucket())
            .key(key)
            .send()
            .await;
        match result {
            Ok(head) => Ok(Some(head)),
            Err(error) if is_head_not_found(&error) => Ok(None),
            Err(error) => Err(AwsError::from(call_error("HeadObject", error)).into()),
        }
    }

    async fn fresh_expiration(
        self: &Arc<Self>,
        key: &str,
        expiration: Option<Timestamp>,
        policy: RefreshPolicy<'_>,
    ) -> Result<Option<Timestamp>, RefreshMiss> {
        if !is_expiring(expiration, self.min_remaining_lifetime(), self.wall()) {
            return Ok(expiration);
        }
        let refreshed = self
            .refresh(key, policy.is_chunk())
            .await
            .ok_or(RefreshMiss)?;
        if let RefreshPolicy::Action(etag) = policy
            && etag != Some(refreshed.source_etag.as_ref())
        {
            return Err(RefreshMiss);
        }
        Ok(refreshed.freshness.expiration)
    }

    async fn refresh(self: &Arc<Self>, key: &str, chunk: bool) -> Option<RefreshedObject> {
        let backend = Arc::clone(self);
        let key: Arc<str> = Arc::from(key);
        self.refreshes
            .run_detached(Arc::clone(&key), move || async move {
                let _permit = backend.refresh_permits.acquire().await.ok()?;
                let head = backend.head_object(&key).await.ok()??;
                let freshness = ObjectFreshness::from_head(&head);
                let source_etag: Arc<str> = Arc::from(head.e_tag()?);
                // A caller may have observed an old expiration just before another flight copied it.
                if !freshness.needs_refresh(chunk, backend.min_remaining_lifetime(), backend.wall())
                {
                    return Some(RefreshedObject {
                        source_etag,
                        freshness,
                    });
                }
                let started = backend.clock.monotonic();
                let result = backend.copy_refresh(&key, &head, &source_etag, chunk).await;
                let latency = backend.clock.monotonic().saturating_duration_since(started);
                tracing::info!(
                    target: "gang_aws::cache",
                    refresh_attempted = 1_u64,
                    refresh_succeeded = u64::from(result.is_ok()),
                    refresh_failed = u64::from(result.is_err()),
                    refresh_latency_ms = u64::try_from(latency.as_millis()).unwrap_or(u64::MAX),
                    error = result.as_ref().err().map(tracing::field::display),
                    "s3 object refresh"
                );
                Some(RefreshedObject {
                    source_etag,
                    freshness: result.ok()?,
                })
            })
            .await
    }

    async fn copy_refresh(
        &self,
        key: &str,
        head: &HeadObjectOutput,
        etag: &str,
        chunk: bool,
    ) -> Result<ObjectFreshness, PortError> {
        let size = head
            .content_length()
            .and_then(|size| u64::try_from(size).ok())
            .ok_or_else(|| AwsError::malformed("HeadObject", "content_length"))?;
        // Legacy whole objects above the single-copy limit fall back to re-upload. A multipart
        // self-copy would need its own fenced completion and abort lifecycle; FastCDC avoids it.
        if size > MAX_MULTIPART_PART_BYTES {
            return Err(PortError::Unsupported {
                operation: "refresh an S3 object over 5 GiB",
            });
        }
        let source = format!("{}/{}", self.bucket(), utf8_percent_encode(key, COPY_KEY));
        let response = self
            .client()
            .await
            .copy_object()
            .bucket(self.bucket())
            .key(key)
            .copy_source(source)
            .copy_source_if_match(etag)
            .if_match(etag)
            .metadata_directive(MetadataDirective::Replace)
            .set_metadata(head.metadata().cloned())
            .set_content_type(head.content_type().map(str::to_owned))
            .set_content_encoding(head.content_encoding().map(str::to_owned))
            .set_content_language(head.content_language().map(str::to_owned))
            .set_content_disposition(head.content_disposition().map(str::to_owned))
            .set_cache_control(head.cache_control().map(str::to_owned))
            .set_expires(head.expires_string().and_then(|value| {
                DateTime::from_str(value, aws_smithy_types::date_time::Format::HttpDate).ok()
            }))
            .set_website_redirect_location(head.website_redirect_location().map(str::to_owned))
            .set_storage_class(head.storage_class().cloned())
            .send()
            .await
            .map_err(|error| AwsError::from(call_error("CopyObject", error)))?;
        let copy = response
            .copy_object_result()
            .ok_or_else(|| AwsError::malformed("CopyObject", "copy_object_result"))?;
        let mut freshness = ObjectFreshness {
            last_modified: parse_last_modified(copy.last_modified()),
            expiration: parse_expiration(response.expiration()),
        };
        let expects_expiration = parse_expiration(head.expiration()).is_some();
        if (expects_expiration && freshness.expiration.is_none())
            || (chunk && freshness.last_modified.is_none())
        {
            let verified = self
                .head_object(key)
                .await?
                .filter(|head| head.e_tag().is_some() && head.e_tag() == copy.e_tag())
                .ok_or_else(|| AwsError::malformed("CopyObject", "refreshed object"))?;
            freshness = ObjectFreshness::from_head(&verified);
        }
        if expects_expiration && freshness.expiration.is_none() {
            return Err(AwsError::malformed("CopyObject", "expiration").into());
        }
        check_write_expiration(
            freshness.expiration,
            self.min_remaining_lifetime(),
            self.wall(),
        )?;
        Ok(freshness)
    }

    #[cfg(test)]
    pub(crate) fn existence(&self) -> &S3ExistenceCache {
        &self.existence
    }
}

impl Drop for S3Backend {
    fn drop(&mut self) {
        // Dropping the final store must not cancel aborts already issued by upload guards.
        // Call drain_multipart_aborts before shutting down the runtime to wait for completion.
        self.multipart_aborts.get_mut().detach_all();
    }
}

/// A multipart upload that is aborted when it is dropped before it completes.
pub(crate) struct MultipartAbortGuard {
    backend: Arc<S3Backend>,
    pub(crate) client: aws_sdk_s3::Client,
    runtime: tokio::runtime::Handle,
    pub(crate) key: String,
    pub(crate) upload_id: String,
    pub(crate) armed: bool,
}

impl MultipartAbortGuard {
    /// Creates a multipart upload of `key`, stored zstd encoded when `compressed`.
    pub(crate) async fn create(
        backend: &Arc<S3Backend>,
        key: String,
        compressed: bool,
    ) -> Result<Self, PortError> {
        let client = backend.client().await;
        let created = client
            .create_multipart_upload()
            .bucket(backend.bucket())
            .key(&key)
            .set_content_encoding(compressed.then(|| "zstd".to_owned()))
            .send()
            .await
            .map_err(|err| {
                PortError::from(AwsError::from(call_error("CreateMultipartUpload", err)))
            })?;
        let upload_id = created.upload_id().map(str::to_owned).ok_or_else(|| {
            PortError::from(AwsError::malformed("CreateMultipartUpload", "upload_id"))
        })?;
        Ok(Self {
            backend: Arc::clone(backend),
            client: client.clone(),
            runtime: tokio::runtime::Handle::current(),
            key,
            upload_id,
            armed: true,
        })
    }

    pub(crate) async fn abort(&mut self) {
        match abort_multipart(
            &self.client,
            self.backend.bucket(),
            &self.key,
            &self.upload_id,
        )
        .await
        {
            Ok(()) => self.armed = false,
            Err(error) => tracing::warn!(%error, "failed to abort S3 multipart upload"),
        }
    }
}

impl Drop for MultipartAbortGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let client = self.client.clone();
        let bucket = self.backend.bucket().to_owned();
        let key = std::mem::take(&mut self.key);
        let upload_id = std::mem::take(&mut self.upload_id);
        let mut tasks = self.backend.multipart_aborts.lock();
        while tasks.try_join_next().is_some() {}
        tasks.spawn_on(
            async move {
                if let Err(error) = abort_multipart(&client, &bucket, &key, &upload_id).await {
                    tracing::warn!(%error, "failed to abort cancelled S3 multipart upload");
                }
            },
            &self.runtime,
        );
    }
}

async fn abort_multipart(
    client: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<(), PortError> {
    client
        .abort_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(upload_id)
        .send()
        .await
        .map_err(|error| {
            PortError::from(AwsError::from(call_error("AbortMultipartUpload", error)))
        })?;
    Ok(())
}

/// Computes the CAS S3 key prefix (`<key_prefix>cas/`), matching `v0.3.9`.
#[must_use]
pub(crate) fn cas_key_prefix(config: &S3CacheConfig) -> String {
    format!("{}{CONTENT_PREFIX}", config.key_prefix.as_str())
}

/// Computes the AC S3 key prefix (`<key_prefix>ac/`), matching `v0.3.9`.
#[must_use]
pub(crate) fn action_key_prefix(config: &S3CacheConfig) -> String {
    format!("{}{ACTION_PREFIX}", config.key_prefix.as_str())
}

/// Formats an object key under `prefix` using the v0.3.9-compatible `{hex}-{size}` digest layout.
#[must_use]
pub(crate) fn object_key(prefix: &str, digest: Digest) -> String {
    format!("{prefix}{}-{}", digest.hex(), digest.size())
}

/// S3-backed [`ContentStore`] implementation.
#[derive(Debug, Clone)]
pub struct S3ContentStore {
    backend: Arc<S3Backend>,
    prefix: String,
    small: Option<Arc<SmallBlobCache>>,
    /// Misses of the small-blob cache in flight, one S3 read per blob however many callers ask.
    small_fills: Arc<SingleFlight<(Digest, Fence), SmallFill>>,
    /// Bytes of blobs being filled for the cache; a fill that outlives its caller holds its size.
    fill_budget: Arc<Semaphore>,
}

/// The outcome of one coalesced fill of the small-blob cache.
#[derive(Debug, Clone)]
enum SmallFill {
    /// The whole blob, now in the cache.
    Filled(Bytes),
    /// S3 does not have the blob.
    Absent,
    /// The read failed; every caller that shared it sees the same failure.
    Failed(SharedPortError),
    /// There was no budget to read it past its caller; each caller reads it for itself.
    Unfilled,
}

impl S3ContentStore {
    pub(crate) fn new(backend: Arc<S3Backend>) -> Self {
        let prefix = cas_key_prefix(&backend.config);
        Self {
            backend,
            prefix,
            small: None,
            small_fills: Arc::new(SingleFlight::new()),
            fill_budget: Arc::new(Semaphore::new(0)),
        }
    }

    pub(crate) fn controller(backend: Arc<S3Backend>) -> Self {
        let share = backend.config.tuning.small_blob_share();
        let max = backend.config.tuning.small_blob_max_bytes.get();
        let mut store = Self::new(backend);
        if share.cache > 0 && max > 0 {
            store.small = Some(store.backend.existence.small_cache(share.cache, max));
            let fills = usize::try_from(share.fills)
                .unwrap_or(usize::MAX)
                .min(Semaphore::MAX_PERMITS);
            store.fill_budget = Arc::new(Semaphore::new(fills));
        }
        store
    }

    /// Waits for cancellation-triggered multipart aborts to finish.
    ///
    /// Stop uploads before calling this during shutdown, and keep the Tokio runtime alive until
    /// it returns. Abort failures are logged by their cleanup tasks.
    pub async fn drain_multipart_aborts(&self) {
        while std::future::poll_fn(|cx| self.backend.multipart_aborts.lock().poll_join_next(cx))
            .await
            .is_some()
        {}
    }

    fn key(&self, digest: Digest) -> String {
        object_key(&self.prefix, digest)
    }

    fn invalidate_blob(&self, digest: &Digest) {
        self.backend.existence.invalidate(digest);
    }

    async fn read_small(
        &self,
        digest: Digest,
        range: ByteRange,
        cache: &Arc<SmallBlobCache>,
        now: Timestamp,
    ) -> Result<Option<BlobStream>, PortError> {
        if let Some(bytes) = cache.get(&digest, now) {
            return slice_small(&bytes, range).map(Some);
        }
        // Callers that ask for the blob while it is being read share that read, and one failure.
        // The flight is keyed by the blob's fence, so a blob uploaded or invalidated meanwhile
        // starts a new one; what happens to other blobs does not. The read runs on a task of its
        // own, so a worker that went away (one whose hedged read S3 won) does not stop the cache
        // warming, but only while the fill budget has room for it: past that a caller reads for
        // itself, and its read ends with it.
        let fence = self.backend.existence.fence(&digest);
        let store = self.clone();
        let filling = Arc::clone(cache);
        let budget = Arc::clone(&self.fill_budget);
        let fill = self
            .small_fills
            .run_detached((digest, fence), move || async move {
                let held = u32::try_from(digest.size())
                    .ok()
                    .and_then(|bytes| budget.try_acquire_many_owned(bytes).ok());
                let Some(_held) = held else {
                    return SmallFill::Unfilled;
                };
                match Box::pin(store.read_small_uncoalesced(digest, ByteRange::FULL, &filling, now))
                    .await
                {
                    Ok(Some(stream)) => match stream.collect().await {
                        Ok(bytes) => SmallFill::Filled(bytes),
                        Err(error) => SmallFill::Failed(SharedPortError::new(error)),
                    },
                    Ok(None) => SmallFill::Absent,
                    Err(error) => SmallFill::Failed(SharedPortError::new(error)),
                }
            })
            .await;
        match fill {
            SmallFill::Filled(bytes) => slice_small(&bytes, range).map(Some),
            SmallFill::Absent => Ok(None),
            SmallFill::Failed(error) => Err(error.into_port_error()),
            SmallFill::Unfilled => {
                Box::pin(self.read_small_uncoalesced(digest, range, cache, now)).await
            }
        }
    }

    async fn read_small_uncoalesced(
        &self,
        digest: Digest,
        range: ByteRange,
        cache: &SmallBlobCache,
        now: Timestamp,
    ) -> Result<Option<BlobStream>, PortError> {
        let key = self.key(digest);
        let fence = self.backend.existence.fence(&digest);
        let Some(output) = self.get_full_blob(digest, &key).await? else {
            return Ok(None);
        };
        let Ok(expiration) = self
            .backend
            .fresh_expiration(
                &key,
                parse_expiration(output.expiration()),
                RefreshPolicy::Object,
            )
            .await
        else {
            self.invalidate_blob(&digest);
            return Ok(None);
        };
        if range.offset > digest.size() {
            return Err(PortError::refused(Rejection::OutOfRange));
        }
        if is_chunked(&output) {
            return Box::pin(self.read_chunked(digest, range, output)).await;
        }
        let length = output.content_length().and_then(|v| u64::try_from(v).ok());
        let observation = ReadObservation { now, fence };
        let stream = match output.content_encoding() {
            Some("zstd") => {
                let decoded = decompress_zstd_stream(digest, raw_read_stream(output.body));
                verified_range_stream(
                    digest,
                    ByteRange::FULL,
                    decoded.chunks,
                    Arc::clone(&self.backend.existence),
                    expiration,
                    observation,
                )
            }
            None | Some("identity") => {
                match self.full_read_stream(
                    digest,
                    key.clone(),
                    output.body,
                    length,
                    expiration,
                    observation,
                ) {
                    Ok(stream) => stream,
                    Err(error) => {
                        self.invalidate_blob(&digest);
                        return Err(error);
                    }
                }
            }
            _ => {
                self.invalidate_blob(&digest);
                return Err(PortError::refused(Rejection::DigestMismatch));
            }
        };
        let bytes = collect_small(digest, stream)
            .await
            .inspect_err(|_| self.invalidate_blob(&digest))?;
        let Ok(final_expiration) = self
            .backend
            .fresh_expiration(&key, expiration, RefreshPolicy::Object)
            .await
        else {
            self.invalidate_blob(&digest);
            return Ok(None);
        };
        let expires_at = self.backend.existence.compute_expiry(final_expiration, now);
        let finished = self.backend.clock.wall();
        if final_expiration != expiration {
            self.backend
                .existence
                .record_head(digest, final_expiration, finished, fence);
        }
        self.backend.existence.if_unfenced(&digest, fence, || {
            cache.insert(digest, &bytes, expires_at, finished);
        });
        slice_small(&bytes, range).map(Some)
    }

    async fn get_blob(
        &self,
        digest: Digest,
        key: &str,
        range: ByteRange,
        is_full_read: bool,
    ) -> Result<Option<(aws_sdk_s3::operation::get_object::GetObjectOutput, bool)>, PortError> {
        let mut request = self
            .backend
            .client()
            .await
            .get_object()
            .bucket(self.backend.bucket())
            .key(key);
        if !is_full_read {
            let range_header = match range.limit {
                Some(limit) => {
                    let end_inclusive = range.offset.saturating_add(limit.get()).saturating_sub(1);
                    format!("bytes={}-{end_inclusive}", range.offset)
                }
                None => format!("bytes={}-", range.offset),
            };
            request = request.range(range_header);
        }

        let (mut output, mut full_response) = match request.send().await {
            Err(SdkError::ServiceError(ref error))
                if !is_full_read && error.raw().status().as_u16() == 416 =>
            {
                let Some(output) = self.get_full_blob(digest, key).await? else {
                    return Ok(None);
                };
                (output, true)
            }
            result => {
                let Some(output) = self.get_result(digest, result)? else {
                    return Ok(None);
                };
                (output, is_full_read)
            }
        };

        if (output.content_encoding() == Some("zstd") || is_chunked(&output)) && !full_response {
            let Some(full) = self.get_full_blob(digest, key).await? else {
                return Ok(None);
            };
            output = full;
            full_response = true;
        }

        Ok(Some((output, full_response)))
    }

    async fn get_full_blob(
        &self,
        digest: Digest,
        key: &str,
    ) -> Result<Option<aws_sdk_s3::operation::get_object::GetObjectOutput>, PortError> {
        let result = self
            .backend
            .client()
            .await
            .get_object()
            .bucket(self.backend.bucket())
            .key(key)
            .send()
            .await;
        self.get_result(digest, result)
    }

    fn get_result(
        &self,
        digest: Digest,
        result: Result<
            aws_sdk_s3::operation::get_object::GetObjectOutput,
            SdkError<GetObjectError, HttpResponse>,
        >,
    ) -> Result<Option<aws_sdk_s3::operation::get_object::GetObjectOutput>, PortError> {
        match result {
            Ok(output) => Ok(Some(output)),
            Err(error) if is_get_not_found(&error) => {
                self.invalidate_blob(&digest);
                Ok(None)
            }
            Err(error) => Err(PortError::from(AwsError::from(call_error(
                "GetObject",
                error,
            )))),
        }
    }

    async fn head_blob(&self, digest: Digest, now: Timestamp) -> Result<Option<u64>, PortError> {
        let fence = self.backend.existence.fence(&digest);
        let key = self.key(digest);
        let Some(head) = self.backend.head_object(&key).await? else {
            self.invalidate_blob(&digest);
            return Ok(None);
        };

        let Some(content_length) = head
            .content_length()
            .and_then(|length| u64::try_from(length).ok())
        else {
            self.invalidate_blob(&digest);
            return Err(PortError::from(AwsError::malformed(
                "HeadObject",
                "content_length",
            )));
        };

        let marked = head
            .metadata()
            .and_then(|metadata| metadata.get("gang-format"))
            .is_some_and(|value| value == s3_chunks::FORMAT);
        if marked {
            return Box::pin(self.head_chunked(digest, now, fence)).await;
        }
        let valid = match head.content_encoding() {
            None | Some("identity") => content_length == digest.size(),
            Some("zstd") => content_length > 0,
            Some(_) => false,
        };
        if !valid {
            self.invalidate_blob(&digest);
            return Ok(None);
        }
        let Ok(expiration) = self
            .backend
            .fresh_expiration(
                &key,
                parse_expiration(head.expiration()),
                RefreshPolicy::Object,
            )
            .await
        else {
            self.invalidate_blob(&digest);
            return Ok(None);
        };
        self.backend
            .existence
            .record_head(digest, expiration, now, fence);
        Ok(Some(digest.size()))
    }

    fn read_whole(
        &self,
        digest: Digest,
        range: ByteRange,
        output: aws_sdk_s3::operation::get_object::GetObjectOutput,
        full_response: bool,
        expiration: Option<Timestamp>,
        observation: ReadObservation,
    ) -> Result<Option<BlobStream>, PortError> {
        let is_full_read =
            range.offset == 0 && range.limit.is_none_or(|limit| limit.get() >= digest.size());
        let key = self.key(digest);
        let content_length = output
            .content_length()
            .and_then(|length| u64::try_from(length).ok());

        if output.content_encoding() == Some("zstd") {
            let decoded = decompress_zstd_stream(digest, raw_read_stream(output.body));
            return Ok(Some(verified_range_stream(
                digest,
                range,
                decoded.chunks,
                Arc::clone(&self.backend.existence),
                expiration,
                observation,
            )));
        }
        if !matches!(output.content_encoding(), None | Some("identity")) {
            self.invalidate_blob(&digest);
            return Err(PortError::refused(Rejection::DigestMismatch));
        }
        if full_response && !is_full_read {
            let verified = self.full_read_stream(
                digest,
                key,
                output.body,
                content_length,
                expiration,
                observation,
            )?;
            return Ok(Some(verified_range_stream(
                digest,
                range,
                verified.chunks,
                Arc::clone(&self.backend.existence),
                expiration,
                observation,
            )));
        }
        if is_full_read {
            return self
                .full_read_stream(
                    digest,
                    key,
                    output.body,
                    content_length,
                    expiration,
                    observation,
                )
                .map(Some);
        }

        let stream_size = content_length.unwrap_or_else(|| {
            let available = digest.size().saturating_sub(range.offset);
            range
                .limit
                .map_or(available, |limit| available.min(limit.get()))
        });
        let chunks = raw_read_stream(output.body);
        Ok(Some(BlobStream {
            size: stream_size,
            chunks,
        }))
    }

    async fn upload_single(
        &self,
        digest: Digest,
        body: BlobStream,
    ) -> Result<Option<Timestamp>, PortError> {
        let capacity = usize::try_from(digest.size()).map_err(|_| {
            PortError::from(AwsError::Config {
                field: "single_put_max",
                reason: "blob size exceeds addressable memory".to_owned(),
            })
        })?;
        let mut buffer = BytesMut::with_capacity(capacity);
        let mut hasher = Sha256::new();
        let mut actual_size: u64 = 0;
        let mut chunks = body.chunks;
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk?;
            let chunk_len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
            actual_size = actual_size.saturating_add(chunk_len);
            if actual_size > digest.size() {
                return Err(PortError::refused(Rejection::DigestMismatch));
            }
            hasher.update(&chunk);
            buffer.extend_from_slice(&chunk);
        }
        let actual_hash: [u8; 32] = hasher.finalize().into();
        if actual_size != digest.size() || actual_hash != *digest.hash() {
            return Err(PortError::refused(Rejection::DigestMismatch));
        }

        let raw = buffer.freeze();
        let compressed =
            if self.backend.config.compression == S3Compression::Zstd && raw.len() >= 256 {
                let encoded = compress_zstd(&raw, DEFAULT_ZSTD_LEVEL)?;
                (encoded.len() < raw.len()).then_some(encoded)
            } else {
                None
            };
        let encoding = compressed.as_ref().map(|_| "zstd");
        let payload = compressed.unwrap_or(raw);
        let content_length = i64::try_from(payload.len()).unwrap_or(i64::MAX);
        let output = self
            .backend
            .client()
            .await
            .put_object()
            .bucket(self.backend.bucket())
            .key(self.key(digest))
            .content_length(content_length)
            .set_content_encoding(encoding.map(str::to_owned))
            .body(ByteStream::from(payload))
            .send()
            .await
            .map_err(|err| PortError::from(AwsError::from(call_error("PutObject", err))))?;

        Ok(parse_expiration(output.expiration()))
    }

    /// Writes a blob above `single_put_max`, compressed when a sample of it compresses. One
    /// reservation, taken before anything is allocated and split once into exact shares, covers
    /// the sample, the streaming compressor, two parts and the list of completed parts; the
    /// upload never waits for budget again, and the compressor writes straight into the parts.
    async fn upload_compressed(
        &self,
        digest: Digest,
        body: BlobStream,
    ) -> Result<Option<Timestamp>, PortError> {
        let sizes = self.backend.sizes;
        let single_put_max = usize_from(sizes.single_put_max);
        let [sample_share, encoder_share, first, second, list_share] = self
            .backend
            .uploads
            .reserve_shares(sizes.sampled_shares(digest.size()))
            .await?;

        let mut input = verify_identity_stream(digest, body.chunks).chunks;
        let mut sample = BytesMut::with_capacity(single_put_max);
        let mut remainder = Bytes::new();
        while sample.len() < single_put_max {
            let Some(chunk) = input.next().await else {
                break;
            };
            let chunk = chunk?;
            let take = (single_put_max - sample.len()).min(chunk.len());
            sample.extend_from_slice(&chunk[..take]);
            if take < chunk.len() {
                remainder = chunk.slice(take..);
                break;
            }
        }
        let sampled = Sampled {
            digest,
            input,
            sample,
            remainder,
            sample_share,
            first,
            second,
            _list_share: list_share,
        };
        if compress_zstd(&sampled.sample, DEFAULT_ZSTD_LEVEL)?.len() < sampled.sample.len() {
            self.upload_sampled_compressed(sampled, encoder_share).await
        } else {
            drop(encoder_share);
            self.upload_sampled_plain(sampled).await
        }
    }

    /// The sample compresses: the compressor fills parts, and the upload is one request if
    /// everything compressed fits in one request.
    async fn upload_sampled_compressed(
        &self,
        sampled: Sampled,
        _encoder_share: Reservation,
    ) -> Result<Option<Timestamp>, PortError> {
        let Sampled {
            digest,
            mut input,
            sample,
            remainder,
            sample_share,
            first,
            second,
            _list_share,
        } = sampled;
        let sizes = self.backend.sizes;
        let part_size = usize_from(sizes.part_size(digest.size(), true));
        let budget = &self.backend.uploads;
        let mut compressor = ZstdCompressor::new(DEFAULT_ZSTD_LEVEL)?;
        let mut sink = PartSink::new(
            Arc::clone(&self.backend),
            PartPlan {
                key: self.key(digest),
                compressed: true,
                part_size,
                max_in_flight: self.max_parts_in_flight(),
                max_parts: usize_from(sizes.sampled_parts(digest.size())),
                whole_up_to: usize_from(sizes.single_put_max),
            },
            PartBuffer::new(first, part_size),
            vec![second],
        );
        let written = async {
            sink.compress(budget, &mut compressor, &sample).await?;
            drop((sample, sample_share));
            sink.compress(budget, &mut compressor, &remainder).await?;
            drop(remainder);
            while let Some(chunk) = sink.next_input(&mut input).await? {
                sink.compress(budget, &mut compressor, &chunk).await?;
            }
            sink.finish_compressor(budget, &mut compressor).await
        }
        .await;
        self.finish_parts(digest, true, sink, written).await
    }

    /// The sample does not compress: the bytes go into parts as they are, starting with the
    /// sample, which is copied into the first part. The shares were made for compressed parts,
    /// which are not smaller than these, so they cover them as they are; the compressor's was
    /// dropped as soon as the sample was judged.
    async fn upload_sampled_plain(&self, sampled: Sampled) -> Result<Option<Timestamp>, PortError> {
        let Sampled {
            digest,
            mut input,
            sample,
            remainder,
            sample_share,
            first,
            second,
            _list_share,
        } = sampled;
        let sizes = self.backend.sizes;
        let part_size = usize_from(sizes.part_size(digest.size(), false));
        let budget = &self.backend.uploads;
        let mut sink = PartSink::new(
            Arc::clone(&self.backend),
            PartPlan {
                key: self.key(digest),
                compressed: false,
                part_size,
                max_in_flight: self.max_parts_in_flight(),
                max_parts: usize_from(sizes.sampled_parts(digest.size())),
                whole_up_to: 0,
            },
            PartBuffer::new(first, part_size),
            vec![second],
        );
        let written = async {
            sink.create().await?;
            let mut head = sample.freeze();
            sink.fill(budget, &mut head).await?;
            drop((head, sample_share));
            let mut rest = remainder;
            sink.fill(budget, &mut rest).await?;
            while let Some(mut chunk) = sink.next_input(&mut input).await? {
                sink.fill(budget, &mut chunk).await?;
            }
            Ok(())
        }
        .await;
        self.finish_parts(digest, false, sink, written).await
    }

    /// A blob of known size above `single_put_max`, uploaded in parts as it is. Two parts' shares
    /// and the list of completed parts are reserved up front (one part's, if the budget holds no
    /// more), and every later part reuses the share of one that completed, so the upload never
    /// waits for budget again.
    async fn upload_multipart(
        &self,
        digest: Digest,
        body: BlobStream,
    ) -> Result<Option<Timestamp>, PortError> {
        let sizes = self.backend.sizes;
        let shares = sizes.multipart_shares(digest.size());
        let budget = &self.backend.uploads;
        // Two parts when the budget holds them, else one: the list and the part being filled.
        let (first, spare, _list_share) = if budget.fit(UploadSizes::total(shares)).is_ok() {
            let [first, second, list] = budget.reserve_shares(shares).await?;
            (first, vec![second], list)
        } else {
            let [part, _, list] = shares;
            let [first, list] = budget.reserve_shares([part, list]).await?;
            (first, Vec::new(), list)
        };
        let mut input = verify_identity_stream(digest, body.chunks).chunks;
        let part_size = usize_from(sizes.part_size(digest.size(), false));
        let mut sink = PartSink::new(
            Arc::clone(&self.backend),
            PartPlan {
                key: self.key(digest),
                compressed: false,
                part_size,
                max_in_flight: self.max_parts_in_flight(),
                max_parts: usize_from(sizes.parts(digest.size(), false)),
                whole_up_to: 0,
            },
            PartBuffer::new(first, part_size),
            spare,
        );
        let written = async {
            sink.create().await?;
            while let Some(mut chunk) = sink.next_input(&mut input).await? {
                sink.fill(budget, &mut chunk).await?;
            }
            Ok(())
        }
        .await;
        self.finish_parts(digest, false, sink, written).await
    }

    fn max_parts_in_flight(&self) -> usize {
        usize_from(u64::from(
            self.backend
                .config
                .tuning
                .multipart_max_concurrent_uploads
                .get(),
        ))
    }

    /// Ends an upload made of parts, given how writing them went: one request when nothing was
    /// sent as a part, else the multipart upload, completed, or aborted when anything went wrong.
    async fn finish_parts(
        &self,
        digest: Digest,
        compressed: bool,
        mut sink: PartSink,
        written: Result<(), PortError>,
    ) -> Result<Option<Timestamp>, PortError> {
        let ended = match written {
            Ok(()) => sink.finish().await,
            Err(error) => Err(error),
        };
        let expiration = match ended {
            Ok(Finished::Whole(part)) => {
                return self.put_whole(digest, compressed, part).await;
            }
            Ok(Finished::Parts(parts)) => sink.complete(parts).await,
            Err(error) => Err(error),
        };
        if expiration.is_err() {
            sink.abort().await;
        }
        expiration
    }

    /// Writes what a sink holds as one object.
    async fn put_whole(
        &self,
        digest: Digest,
        compressed: bool,
        part: PartBuffer,
    ) -> Result<Option<Timestamp>, PortError> {
        let (body, _share) = part.into_body();
        let content_length = i64::try_from(body.len()).unwrap_or(i64::MAX);
        let output = self
            .backend
            .client()
            .await
            .put_object()
            .bucket(self.backend.bucket())
            .key(self.key(digest))
            .set_content_encoding(compressed.then(|| "zstd".to_owned()))
            .content_length(content_length)
            .body(ByteStream::from(body))
            .send()
            .await
            .map_err(|err| PortError::from(AwsError::from(call_error("PutObject", err))))?;
        Ok(parse_expiration(output.expiration()))
    }
}

/// What a sampled upload has made when it knows whether the sample compresses.
struct Sampled {
    digest: Digest,
    input: BoxStream<'static, Result<Bytes, PortError>>,
    sample: BytesMut,
    remainder: Bytes,
    sample_share: Reservation,
    first: Reservation,
    second: Reservation,
    /// Covers the list of completed parts until the upload ends.
    _list_share: Reservation,
}

/// `value` as a `usize`, saturating, for sizes that are addressable memory when they are buffers.
fn usize_from(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

/// Completes the multipart upload with `parts` in part-number order, returning the object's
/// lifecycle expiration.
pub(crate) async fn complete_multipart(
    client: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
    mut parts: Vec<CompletedPart>,
) -> Result<Option<Timestamp>, PortError> {
    parts.sort_unstable_by_key(CompletedPart::part_number);
    let output = client
        .complete_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(upload_id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .set_parts(Some(parts))
                .build(),
        )
        .send()
        .await
        .map_err(|err| {
            PortError::from(AwsError::from(call_error("CompleteMultipartUpload", err)))
        })?;
    Ok(parse_expiration(output.expiration()))
}

/// How a blob is uploaded, by size, chunking and compression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UploadPath {
    /// Content-defined chunks, each its own object, and a manifest.
    Chunked,
    /// One `PutObject` request.
    Single,
    /// Compressed into multipart parts after sampling whether it compresses.
    Sampled,
    /// Multipart parts of the bytes as they are.
    Multipart,
}

impl S3ContentStore {
    fn upload_path(&self, size: u64) -> UploadPath {
        let config = &self.backend.config;
        if config.chunking == S3Chunking::Fastcdc && size >= CHUNK_THRESHOLD {
            UploadPath::Chunked
        } else if size <= config.tuning.single_put_max.as_u64() {
            UploadPath::Single
        } else if config.compression == S3Compression::Zstd {
            UploadPath::Sampled
        } else {
            UploadPath::Multipart
        }
    }

    /// Takes the budget `path` holds for a blob of `size` bytes before it allocates, whole, so
    /// the upload never waits for budget while holding some. The sampled and multipart paths
    /// take theirs themselves, split into the exact shares of their buffers, compressor and
    /// parts.
    async fn hold_buffers(
        &self,
        path: UploadPath,
        size: u64,
        admits_small: bool,
    ) -> Result<Option<Reservation>, PortError> {
        let sizes = self.backend.sizes;
        let bytes = match path {
            UploadPath::Chunked => sizes.chunked(size),
            // A small blob is first collected in a buffer of its size.
            UploadPath::Single if admits_small => sizes.single(size).saturating_add(size),
            UploadPath::Single => sizes.single(size),
            UploadPath::Sampled | UploadPath::Multipart => return Ok(None),
        };
        self.backend.uploads.reserve(bytes).await.map(Some)
    }
}

impl S3ContentStore {
    /// Whether the empty blob, the small-blob cache or the existence cache vouches for `digest` at
    /// `now`, without a request to S3.
    fn cached_present(&self, digest: &Digest, now: Timestamp) -> bool {
        digest.is_empty()
            || self
                .small
                .as_ref()
                .is_some_and(|cache| cache.contains_fresh(digest, now))
            || self.backend.existence.contains_fresh(digest, now)
    }
}

impl ContentStore for S3ContentStore {
    fn invalidate_existence(&self, digests: &[Digest]) {
        self.backend.existence.invalidate_many(digests);
    }

    fn knows_present(&self, digest: &Digest) -> bool {
        self.cached_present(digest, self.backend.clock.wall())
    }

    fn small_blob_limit(&self) -> u64 {
        self.small
            .as_ref()
            .map_or(0, |cache| cache.largest_admitted())
    }

    fn cached_blob(&self, digest: &Digest) -> Option<Bytes> {
        let now = self.backend.clock.wall();
        self.small.as_ref()?.get(digest, now)
    }

    fn peek_cached_blob(&self, digest: &Digest) -> Option<Bytes> {
        let now = self.backend.clock.wall();
        self.small.as_ref()?.peek(digest, now)
    }

    async fn find_missing(
        &self,
        digests: &[Digest],
        missing: &mut Vec<Digest>,
    ) -> Result<(), PortError> {
        missing.clear();
        if digests.is_empty() {
            return Ok(());
        }

        let now = self.backend.clock.wall();
        let mut present = HashSet::new();
        let mut to_check = Vec::new();
        let mut seen_checks = HashSet::new();

        for &digest in digests {
            if self.cached_present(&digest, now) {
                present.insert(digest);
            } else if seen_checks.insert(digest) {
                to_check.push(digest);
            }
        }

        if !to_check.is_empty() {
            let concurrency = self.backend.config.tuning.head_concurrency.get();
            let results: Vec<(Digest, bool)> = stream::iter(to_check)
                .map(|digest| async move {
                    let exists = Box::pin(self.head_blob(digest, now)).await?.is_some();
                    Ok::<_, PortError>((digest, exists))
                })
                .buffer_unordered(concurrency)
                .try_collect()
                .await?;

            for (digest, exists) in results {
                if exists {
                    present.insert(digest);
                }
            }
        }

        for &digest in digests {
            if !digest.is_empty() && !present.contains(&digest) {
                missing.push(digest);
            }
        }
        Ok(())
    }

    async fn read(
        &self,
        digest: Digest,
        range: ByteRange,
    ) -> Result<Option<BlobStream>, PortError> {
        if digest.is_empty() {
            if range.offset > 0 {
                return Err(PortError::refused(Rejection::OutOfRange));
            }
            return Ok(Some(BlobStream::empty()));
        }

        let now = self.backend.clock.wall();
        if let Some(cache) = &self.small
            && cache.admits(digest.size())
        {
            return Box::pin(self.read_small(digest, range, cache, now)).await;
        }
        if range.offset >= digest.size() {
            let Some(total) = self.head_blob(digest, now).await? else {
                return Ok(None);
            };
            if range.offset > total {
                return Err(PortError::refused(Rejection::OutOfRange));
            }
            return Ok(Some(BlobStream::empty()));
        }

        let is_full_read =
            range.offset == 0 && range.limit.is_none_or(|limit| limit.get() >= digest.size());
        let key = self.key(digest);
        let fence = self.backend.existence.fence(&digest);

        let Some((output, full_response)) =
            self.get_blob(digest, &key, range, is_full_read).await?
        else {
            return Ok(None);
        };

        let Ok(expiration) = self
            .backend
            .fresh_expiration(
                &key,
                parse_expiration(output.expiration()),
                RefreshPolicy::Object,
            )
            .await
        else {
            self.invalidate_blob(&digest);
            return Ok(None);
        };

        if is_chunked(&output) {
            return Box::pin(self.read_chunked(digest, range, output)).await;
        }

        self.read_whole(
            digest,
            range,
            output,
            full_response,
            expiration,
            ReadObservation { now, fence },
        )
    }

    async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
        if body.size != digest.size() {
            return Err(PortError::refused(Rejection::DigestMismatch));
        }
        if digest.is_empty() {
            let mut chunks = body.chunks;
            while let Some(chunk) = chunks.next().await {
                if !chunk?.is_empty() {
                    return Err(PortError::refused(Rejection::DigestMismatch));
                }
            }
            return Ok(());
        }

        let path = self.upload_path(digest.size());
        let admits_small = path == UploadPath::Single
            && self
                .small
                .as_ref()
                .is_some_and(|cache| cache.admits(digest.size()));
        // Held until the write ends: what the path buffers is charged before it allocates.
        let _held = self.hold_buffers(path, digest.size(), admits_small).await?;
        let (body, small) = if admits_small {
            let mut chunks = body.chunks;
            let mut buffer = BytesMut::with_capacity(usize_from(digest.size()));
            while let Some(chunk) = chunks.next().await {
                let chunk = chunk?;
                if u64::try_from(buffer.len())
                    .unwrap_or(u64::MAX)
                    .saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX))
                    > digest.size()
                {
                    return Err(PortError::refused(Rejection::DigestMismatch));
                }
                buffer.extend_from_slice(&chunk);
            }
            let bytes = buffer.freeze();
            (BlobStream::from_bytes(bytes.clone()), Some(bytes))
        } else {
            (body, None)
        };
        let fence = self.backend.existence.fence(&digest);
        let upload_result = match path {
            UploadPath::Chunked => Box::pin(self.upload_chunked(digest, body)).await,
            UploadPath::Single => self.upload_single(digest, body).await,
            UploadPath::Sampled => self.upload_compressed(digest, body).await,
            UploadPath::Multipart => self.upload_multipart(digest, body).await,
        };
        let expiration = match upload_result {
            Ok(expiration) => expiration,
            Err(error) => {
                if matches!(error, PortError::Config(_)) {
                    self.invalidate_blob(&digest);
                }
                return Err(error);
            }
        };
        let finished = self.backend.clock.wall();
        if let Err(error) =
            check_write_expiration(expiration, self.backend.min_remaining_lifetime(), finished)
        {
            self.invalidate_blob(&digest);
            return Err(error);
        }
        self.backend
            .existence
            .record_write(digest, expiration, finished, fence, small.as_deref());
        Ok(())
    }

    fn usage(&self) -> Option<EngineStore> {
        None
    }

    async fn shutdown(&self) {
        self.drain_multipart_aborts().await;
    }
}

fn valid_chunk_head(
    head: &aws_sdk_s3::operation::head_object::HeadObjectOutput,
    digest: Digest,
) -> bool {
    let length = head
        .content_length()
        .and_then(|length| u64::try_from(length).ok());
    let encoding = head.content_encoding();
    let metadata = head
        .metadata()
        .and_then(|metadata| metadata.get("gang-encoding"))
        .map(String::as_str);
    if metadata.is_some_and(|value| {
        !matches!(value, "identity" | "zstd") || Some(value) != encoding.or(Some("identity"))
    }) {
        return false;
    }
    match encoding {
        None | Some("identity") => length == Some(digest.size()),
        Some("zstd") => length.is_some_and(|length| length > 0),
        _ => false,
    }
}

fn is_chunked(output: &aws_sdk_s3::operation::get_object::GetObjectOutput) -> bool {
    output
        .metadata()
        .and_then(|metadata| metadata.get("gang-format"))
        .is_some_and(|value| value == s3_chunks::FORMAT)
}

#[derive(Clone, Copy)]
struct ObjectFreshness {
    last_modified: Option<Timestamp>,
    expiration: Option<Timestamp>,
}

const FALLBACK_CHUNK_REFRESH_AGE: Duration = Duration::from_hours(12);

impl ObjectFreshness {
    fn from_head(head: &HeadObjectOutput) -> Self {
        Self {
            last_modified: parse_last_modified(head.last_modified()),
            expiration: parse_expiration(head.expiration()),
        }
    }

    fn needs_refresh(self, chunk: bool, margin: Duration, now: Timestamp) -> bool {
        if is_expiring(self.expiration, margin, now) {
            return true;
        }
        if !chunk {
            return false;
        }
        self.last_modified
            .is_none_or(|modified| match self.expiration {
                Some(expiry) => {
                    let lifetime = expiry.saturating_duration_since(modified);
                    expiry.saturating_duration_since(now) <= lifetime / 2
                }
                None => modified + FALLBACK_CHUNK_REFRESH_AGE <= now,
            })
    }
}

#[derive(Clone)]
struct RefreshedObject {
    source_etag: Arc<str>,
    freshness: ObjectFreshness,
}

#[derive(Clone, Copy)]
enum RefreshPolicy<'a> {
    Object,
    Chunk,
    Action(Option<&'a str>),
}

impl RefreshPolicy<'_> {
    fn is_chunk(self) -> bool {
        matches!(self, Self::Chunk)
    }
}

struct RefreshMiss;

impl S3ContentStore {
    fn chunk_key(&self, digest: Digest) -> String {
        object_key(&format!("{}chunks/sha256/", self.prefix), digest)
    }

    async fn head_chunk(&self, digest: Digest) -> Result<Option<HeadObjectOutput>, PortError> {
        if self.backend.corrupt_chunks.lock().contains(&digest) {
            return Ok(None);
        }
        Ok(self
            .backend
            .head_object(&self.chunk_key(digest))
            .await?
            .filter(|head| valid_chunk_head(head, digest)))
    }

    fn chunk_needs_refresh(&self, freshness: ObjectFreshness, now: Timestamp) -> bool {
        freshness.needs_refresh(true, self.backend.min_remaining_lifetime(), now)
    }

    async fn put_chunk(&self, bytes: Bytes) -> Result<(Digest, ObjectFreshness), PortError> {
        let now = self.backend.wall();
        let started = Timestamp::from_unix_millis(now.as_unix_millis() / 1000 * 1000);
        let digest = Digest::from_bytes(&bytes);
        let (corrupt_gen, flagged) = {
            let corrupt = self.backend.corrupt_chunks.lock();
            (corrupt.generation(), corrupt.peek(&digest))
        };
        if flagged.is_none()
            && let Some(head) = Box::pin(self.head_chunk(digest)).await?
        {
            let freshness = ObjectFreshness::from_head(&head);
            let freshness = if self.chunk_needs_refresh(freshness, self.backend.wall()) {
                self.backend
                    .refresh(&self.chunk_key(digest), true)
                    .await
                    .map(|result| result.freshness)
            } else {
                Some(freshness)
            };
            if let Some(freshness) = freshness
                && self.backend.corrupt_chunks.lock().generation() == corrupt_gen
            {
                return Ok((digest, freshness));
            }
        }
        let flagged = self.backend.corrupt_chunks.lock().peek(&digest);
        let result = Box::pin(self.upload_chunk_bytes(digest, bytes)).await;
        if result.is_ok()
            && let Some(observed) = flagged
        {
            self.backend
                .corrupt_chunks
                .lock()
                .clear_if(&digest, observed);
        }
        let expiration = result?;
        let finished = self.backend.wall();
        check_write_expiration(expiration, self.backend.min_remaining_lifetime(), finished)?;
        Ok((
            digest,
            ObjectFreshness {
                last_modified: Some(started),
                expiration,
            },
        ))
    }

    async fn upload_chunk_bytes(
        &self,
        digest: Digest,
        bytes: Bytes,
    ) -> Result<Option<Timestamp>, PortError> {
        let compressed = if self.backend.config.compression == S3Compression::Zstd {
            let data = compress_zstd(&bytes, DEFAULT_ZSTD_LEVEL)?;
            (data.len() < bytes.len()).then_some(data)
        } else {
            None
        };
        let encoding = compressed.as_ref().map(|_| "zstd".to_owned());
        let output = self
            .backend
            .client()
            .await
            .put_object()
            .bucket(self.backend.bucket())
            .key(self.chunk_key(digest))
            .set_content_encoding(encoding)
            .body(ByteStream::from(compressed.unwrap_or(bytes)))
            .send()
            .await
            .map_err(|error| PortError::from(AwsError::from(call_error("PutObject", error))))?;
        Ok(parse_expiration(output.expiration()))
    }

    fn mark_corrupt_chunk(&self, blob: Digest, chunk: Digest) {
        self.invalidate_blob(&blob);
        self.backend.corrupt_chunks.lock().mark(chunk);
    }

    async fn upload_chunked(
        &self,
        digest: Digest,
        body: BlobStream,
    ) -> Result<Option<Timestamp>, PortError> {
        // The bookkeeping is allocated for the most chunks the blob has, as its charge assumes.
        let entries = usize_from(UploadSizes::chunk_entries(digest.size()));
        let mut chunks = HashMap::with_capacity(entries);
        let mut chunker = FastCdcChunker::default();
        let mut input = body.chunks;
        let mut hasher = Sha256::new();
        let mut size = 0_u64;
        let mut manifest = Vec::with_capacity(entries);
        let mut unique = HashSet::with_capacity(entries);
        let mut pending = FuturesUnordered::new();
        let mut uploaded = Vec::new();
        let concurrency = usize::try_from(
            self.backend
                .config
                .tuning
                .multipart_max_concurrent_uploads
                .get(),
        )
        .unwrap_or(usize::MAX);
        while let Some(bytes) = next_driving(&mut input, &mut pending, &mut uploaded).await? {
            chunks.extend(uploaded.drain(..));
            size = size
                .checked_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX))
                .ok_or_else(|| PortError::refused(Rejection::DigestMismatch))?;
            if size > digest.size() {
                return Err(PortError::refused(Rejection::DigestMismatch));
            }
            hasher.update(&bytes);
            let mut slice = bytes.as_ref();
            while let Some(chunk) = chunker.next_chunk(&mut slice) {
                if manifest.len() >= (s3_chunks::MAX_MANIFEST - 20) / 36 {
                    return Err(PortError::refused(Rejection::DigestMismatch));
                }
                let chunk_digest = Digest::from_bytes(&chunk);
                manifest.push(chunk_digest);
                if unique.insert(chunk_digest) {
                    pending.push(Box::pin(self.put_chunk(chunk)));
                    if pending.len() >= concurrency
                        && let Some((completed, freshness)) = pending.next().await.transpose()?
                    {
                        chunks.insert(completed, freshness);
                    }
                }
            }
            if manifest.len() > s3_chunks::MAX_MANIFEST / 36 {
                return Err(PortError::refused(Rejection::DigestMismatch));
            }
        }
        if let Some(chunk) = chunker.finish() {
            if manifest.len() >= (s3_chunks::MAX_MANIFEST - 20) / 36 {
                return Err(PortError::refused(Rejection::DigestMismatch));
            }
            let chunk_digest = Digest::from_bytes(&chunk);
            manifest.push(chunk_digest);
            if unique.insert(chunk_digest) {
                pending.push(Box::pin(self.put_chunk(chunk)));
            }
        }
        while let Some((chunk, freshness)) = pending.next().await.transpose()? {
            chunks.insert(chunk, freshness);
        }
        chunks.extend(uploaded.drain(..));
        let hash: [u8; 32] = hasher.finalize().into();
        if size != digest.size() || hash != *digest.hash() {
            return Err(PortError::refused(Rejection::DigestMismatch));
        }
        let earliest_chunks = Box::pin(self.refresh_dependencies(&mut chunks)).await?;
        let encoded = s3_chunks::encode(size, &manifest)
            .ok_or_else(|| PortError::refused(Rejection::DigestMismatch))?;
        let output = self
            .backend
            .client()
            .await
            .put_object()
            .bucket(self.backend.bucket())
            .key(self.key(digest))
            .metadata("gang-format", s3_chunks::FORMAT)
            .body(ByteStream::from(encoded))
            .send()
            .await
            .map_err(|error| PortError::from(AwsError::from(call_error("PutObject", error))))?;
        let manifest_expiration = parse_expiration(output.expiration());
        Ok(min_expiration(earliest_chunks, manifest_expiration))
    }

    async fn refresh_dependencies(
        &self,
        chunks: &mut HashMap<Digest, ObjectFreshness>,
    ) -> Result<Option<Timestamp>, PortError> {
        let now = self.backend.wall();
        let refresh: Vec<_> = chunks
            .iter()
            .filter_map(|(&chunk, &freshness)| {
                self.chunk_needs_refresh(freshness, now).then_some(chunk)
            })
            .collect();
        for chunk in refresh {
            let refreshed = self
                .backend
                .refresh(&self.chunk_key(chunk), true)
                .await
                .ok_or_else(|| PortError::refused(Rejection::DigestMismatch))?;
            chunks.insert(chunk, refreshed.freshness);
        }
        let now = self.backend.wall();
        let mut earliest = None;
        for &freshness in chunks.values() {
            if self.chunk_needs_refresh(freshness, now) {
                return Err(PortError::unavailable(std::io::Error::other(
                    "chunk freshness elapsed before manifest publication",
                )));
            }
            earliest = min_expiration(earliest, freshness.expiration);
        }
        Ok(earliest)
    }

    async fn read_manifest(
        &self,
        digest: Digest,
        output: aws_sdk_s3::operation::get_object::GetObjectOutput,
    ) -> Result<Option<Vec<Digest>>, PortError> {
        let mut body = output.body;
        let mut encoded = BytesMut::new();
        while let Some(item) = body.next().await {
            let bytes = item.map_err(PortError::unavailable)?;
            if bytes.len() > s3_chunks::MAX_MANIFEST.saturating_sub(encoded.len()) {
                self.invalidate_blob(&digest);
                return Ok(None);
            }
            encoded.extend_from_slice(&bytes);
        }
        let result = s3_chunks::decode(&encoded, digest);
        if result.is_none() {
            self.invalidate_blob(&digest);
        }
        Ok(result)
    }

    async fn head_chunked(
        &self,
        digest: Digest,
        now: Timestamp,
        fence: Fence,
    ) -> Result<Option<u64>, PortError> {
        let key = self.key(digest);
        let Some(output) = self.get_full_blob(digest, &key).await? else {
            return Ok(None);
        };
        if !is_chunked(&output) {
            self.invalidate_blob(&digest);
            return Ok(None);
        }
        let Ok(manifest_expiration) = self
            .backend
            .fresh_expiration(
                &key,
                parse_expiration(output.expiration()),
                RefreshPolicy::Object,
            )
            .await
        else {
            self.invalidate_blob(&digest);
            return Ok(None);
        };
        let Some(chunks) = Box::pin(self.read_manifest(digest, output)).await? else {
            return Ok(None);
        };
        let checks = stream::iter(chunks)
            .map(|chunk| async move {
                let Some(head) = Box::pin(self.head_chunk(chunk)).await? else {
                    return Ok(Err(RefreshMiss));
                };
                Ok::<_, PortError>(
                    self.backend
                        .fresh_expiration(
                            &self.chunk_key(chunk),
                            parse_expiration(head.expiration()),
                            RefreshPolicy::Chunk,
                        )
                        .await,
                )
            })
            .buffer_unordered(self.backend.config.tuning.head_concurrency.get());
        let results: Vec<_> = checks.try_collect().await?;
        let mut earliest = manifest_expiration;
        for expiration in results {
            let Ok(chunk_expiration) = expiration else {
                self.invalidate_blob(&digest);
                return Ok(None);
            };
            earliest = min_expiration(earliest, chunk_expiration);
        }
        self.backend
            .existence
            .record_head(digest, earliest, now, fence);
        Ok(Some(digest.size()))
    }

    async fn load_chunk(&self, blob: Digest, digest: Digest) -> Result<Option<Bytes>, PortError> {
        let key = self.chunk_key(digest);
        let result = self
            .backend
            .client()
            .await
            .get_object()
            .bucket(self.backend.bucket())
            .key(&key)
            .send()
            .await;
        let Some(output) = self.get_result(blob, result)? else {
            return Ok(None);
        };
        if self
            .backend
            .fresh_expiration(
                &key,
                parse_expiration(output.expiration()),
                RefreshPolicy::Chunk,
            )
            .await
            .is_err()
        {
            self.invalidate_blob(&blob);
            return Ok(None);
        }
        let chunks = match output.content_encoding() {
            Some("zstd") => decompress_zstd_stream(digest, raw_read_stream(output.body)).chunks,
            None | Some("identity") => raw_read_stream(output.body),
            _ => {
                self.mark_corrupt_chunk(blob, digest);
                return Ok(None);
            }
        };
        let mut chunks = chunks;
        let mut data = BytesMut::new();
        while let Some(item) = chunks.next().await {
            let bytes = match item {
                Ok(bytes) => bytes,
                Err(PortError::Rejected {
                    reason: Rejection::DigestMismatch,
                    ..
                }) => {
                    self.mark_corrupt_chunk(blob, digest);
                    return Ok(None);
                }
                Err(error) => return Err(error),
            };
            if u64::try_from(data.len())
                .unwrap_or(u64::MAX)
                .saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX))
                > digest.size()
            {
                self.mark_corrupt_chunk(blob, digest);
                return Ok(None);
            }
            data.extend_from_slice(&bytes);
        }
        let data = data.freeze();
        if Digest::from_bytes(&data) != digest {
            self.mark_corrupt_chunk(blob, digest);
            return Ok(None);
        }
        Ok(Some(data))
    }

    async fn read_chunked(
        &self,
        digest: Digest,
        range: ByteRange,
        output: aws_sdk_s3::operation::get_object::GetObjectOutput,
    ) -> Result<Option<BlobStream>, PortError> {
        let Some(manifest) = Box::pin(self.read_manifest(digest, output)).await? else {
            return Ok(None);
        };
        let size = range.limit.map_or(digest.size() - range.offset, |limit| {
            (digest.size() - range.offset).min(limit.get())
        });
        let end = range.offset + size;
        let mut offset = 0_u64;
        let mut selected = Vec::new();
        for chunk in manifest {
            let next = offset + chunk.size();
            if next > range.offset && offset < end {
                let start =
                    usize::try_from(range.offset.saturating_sub(offset)).unwrap_or(usize::MAX);
                let stop = usize::try_from((end - offset).min(chunk.size())).unwrap_or(usize::MAX);
                selected.push((chunk, start, stop));
            }
            offset = next;
        }
        let Some((first, start, stop)) = selected.first().copied() else {
            return Ok(Some(BlobStream::empty()));
        };
        let Some(first) = Box::pin(self.load_chunk(digest, first)).await? else {
            return Ok(None);
        };
        let rest = selected.into_iter().skip(1);
        let store = self.clone();
        let chunks = stream::iter(rest)
            .map(move |(chunk, start, stop)| {
                let store = store.clone();
                async move {
                    match Box::pin(store.load_chunk(digest, chunk)).await? {
                        Some(bytes) => Ok(bytes.slice(start..stop)),
                        None => Err(PortError::refused(Rejection::DigestMismatch)),
                    }
                }
            })
            .buffered(4);
        let chunks = stream::once(std::future::ready(Ok(first.slice(start..stop)))).chain(chunks);
        let chunks: BoxStream<'static, Result<Bytes, PortError>> =
            if range.offset == 0 && size == digest.size() {
                let verified = verify_identity_stream(digest, Box::pin(chunks));
                let existence = Arc::clone(&self.backend.existence);
                Box::pin(verified.chunks.map(move |item| {
                    if item.is_err() {
                        existence.invalidate(&digest);
                    }
                    item
                }))
            } else {
                Box::pin(chunks)
            };
        Ok(Some(BlobStream { size, chunks }))
    }
}

async fn collect_small(digest: Digest, mut stream: BlobStream) -> Result<Bytes, PortError> {
    let mut remaining = digest.size();
    let mut bytes = BytesMut::new();
    while let Some(chunk) = stream.chunks.next().await {
        let chunk = chunk?;
        remaining = remaining
            .checked_sub(u64::try_from(chunk.len()).unwrap_or(u64::MAX))
            .ok_or_else(|| PortError::refused(Rejection::DigestMismatch))?;
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes.freeze())
}

fn slice_small(bytes: &Bytes, range: ByteRange) -> Result<BlobStream, PortError> {
    let offset =
        usize::try_from(range.offset).map_err(|_| PortError::refused(Rejection::OutOfRange))?;
    if offset > bytes.len() {
        return Err(PortError::refused(Rejection::OutOfRange));
    }
    let available = bytes.len() - offset;
    let len = range.limit.map_or(available, |limit| {
        available.min(usize::try_from(limit.get()).unwrap_or(usize::MAX))
    });
    Ok(BlobStream::from_bytes(bytes.slice(offset..offset + len)))
}

#[derive(Clone, Copy)]
struct ReadObservation {
    now: Timestamp,
    fence: Fence,
}

fn verified_range_stream(
    digest: Digest,
    range: ByteRange,
    input: BoxStream<'static, Result<Bytes, PortError>>,
    existence: Arc<S3ExistenceCache>,
    expiration: Option<Timestamp>,
    observation: ReadObservation,
) -> BlobStream {
    let available = digest.size() - range.offset;
    let size = range
        .limit
        .map_or(available, |limit| available.min(limit.get()));
    let state = (input, range.offset, size, existence, false);
    let chunks = Box::pin(stream::unfold(
        state,
        move |(mut input, mut skip, mut remaining, existence, done)| async move {
            if done {
                return None;
            }
            loop {
                match input.next().await {
                    Some(Ok(chunk)) => {
                        let start =
                            usize::try_from(skip.min(chunk.len() as u64)).unwrap_or(chunk.len());
                        skip -= start as u64;
                        let count = usize::try_from(remaining.min((chunk.len() - start) as u64))
                            .unwrap_or(chunk.len() - start);
                        remaining -= count as u64;
                        if count != 0 {
                            return Some((
                                Ok(chunk.slice(start..start + count)),
                                (input, skip, remaining, existence, false),
                            ));
                        }
                    }
                    Some(Err(error)) => {
                        existence.invalidate(&digest);
                        return Some((Err(error), (input, skip, remaining, existence, true)));
                    }
                    None => {
                        existence.record_head(
                            digest,
                            expiration,
                            observation.now,
                            observation.fence,
                        );
                        return None;
                    }
                }
            }
        },
    ));
    BlobStream { size, chunks }
}

impl S3ContentStore {
    fn full_read_stream(
        &self,
        digest: Digest,
        key: String,
        body: ByteStream,
        content_length: Option<u64>,
        expiration: Option<Timestamp>,
        observation: ReadObservation,
    ) -> Result<BlobStream, PortError> {
        if let Some(len) = content_length
            && len != digest.size()
        {
            tracing::error!(
                key = %key,
                expected = %digest,
                actual_bytes = len,
                "S3 blob content length mismatch on full read"
            );
            self.invalidate_blob(&digest);
            return Err(PortError::rejected(
                Rejection::DigestMismatch,
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "S3 object {key} length {len} does not match expected {}",
                        digest.size()
                    ),
                ),
            ));
        }
        let chunks = verified_read_stream(
            body,
            digest,
            key,
            Arc::clone(&self.backend.existence),
            expiration,
            observation.now,
            observation.fence,
        );
        Ok(BlobStream {
            size: digest.size(),
            chunks,
        })
    }
}

/// State machine for streaming whole-blob SHA-256 verification.
struct VerifiedReadState {
    body: ByteStream,
    hasher: Sha256,
    bytes_read: u64,
    expected: Digest,
    key: String,
    existence: Arc<S3ExistenceCache>,
    expiration: Option<Timestamp>,
    now: Timestamp,
    fence: Fence,
    done: bool,
}

fn verified_read_stream(
    body: ByteStream,
    expected: Digest,
    key: String,
    existence: Arc<S3ExistenceCache>,
    expiration: Option<Timestamp>,
    now: Timestamp,
    fence: Fence,
) -> BoxStream<'static, Result<Bytes, PortError>> {
    let state = VerifiedReadState {
        body,
        hasher: Sha256::new(),
        bytes_read: 0,
        expected,
        key,
        existence,
        expiration,
        now,
        fence,
        done: false,
    };
    Box::pin(stream::unfold(state, |mut state| async move {
        if state.done {
            return None;
        }
        loop {
            match state.body.next().await {
                Some(Ok(chunk)) => {
                    if chunk.is_empty() {
                        continue;
                    }
                    state.hasher.update(&chunk);
                    let len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
                    state.bytes_read = state.bytes_read.saturating_add(len);
                    return Some((Ok(chunk), state));
                }
                Some(Err(err)) => {
                    state.done = true;
                    return Some((Err(PortError::unavailable(err)), state));
                }
                None => {
                    state.done = true;
                    let actual_hash: [u8; 32] = state.hasher.finalize_reset().into();
                    if state.bytes_read != state.expected.size()
                        || actual_hash != *state.expected.hash()
                    {
                        tracing::error!(
                            key = %state.key,
                            expected = %state.expected,
                            actual_bytes = state.bytes_read,
                            "S3 blob digest mismatch on full read"
                        );
                        state.existence.invalidate(&state.expected);
                        return Some((
                            Err(PortError::rejected(
                                Rejection::DigestMismatch,
                                std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    format!("S3 object {} failed SHA-256 verification", state.key),
                                ),
                            )),
                            state,
                        ));
                    }
                    state.existence.record_head(
                        state.expected,
                        state.expiration,
                        state.now,
                        state.fence,
                    );
                    return None;
                }
            }
        }
    }))
}

fn raw_read_stream(body: ByteStream) -> BoxStream<'static, Result<Bytes, PortError>> {
    Box::pin(stream::unfold(
        (body, false),
        |(mut body, done)| async move {
            if done {
                return None;
            }
            loop {
                match body.next().await {
                    Some(Ok(chunk)) => {
                        if chunk.is_empty() {
                            continue;
                        }
                        return Some((Ok(chunk), (body, false)));
                    }
                    Some(Err(err)) => {
                        return Some((Err(PortError::unavailable(err)), (body, true)));
                    }
                    None => return None,
                }
            }
        },
    ))
}

/// S3-backed [`ActionStore`] implementation.
#[derive(Debug, Clone)]
pub struct S3ActionStore {
    backend: Arc<S3Backend>,
    prefix: String,
}

impl S3ActionStore {
    pub(crate) fn new(backend: Arc<S3Backend>) -> Self {
        let prefix = action_key_prefix(&backend.config);
        Self { backend, prefix }
    }

    fn key(&self, action: Digest) -> String {
        object_key(&self.prefix, action)
    }
}

impl ActionStore for S3ActionStore {
    async fn open(&self, action: Digest) -> Result<Option<ActionRead>, PortError> {
        let key = self.key(action);
        let output = self
            .backend
            .client()
            .await
            .get_object()
            .bucket(self.backend.bucket())
            .key(&key)
            .send()
            .await;

        let object = match output {
            Ok(object) => object,
            Err(sdk_err) if is_get_not_found(&sdk_err) => return Ok(None),
            Err(sdk_err) => {
                return Err(PortError::from(AwsError::from(call_error(
                    "GetObject",
                    sdk_err,
                ))));
            }
        };

        if self
            .backend
            .fresh_expiration(
                &key,
                parse_expiration(object.expiration()),
                RefreshPolicy::Action(object.e_tag()),
            )
            .await
            .is_err()
        {
            return Ok(None);
        }

        let size = object
            .content_length()
            .and_then(|size| u64::try_from(size).ok())
            .ok_or_else(|| AwsError::malformed("GetObject", "content_length"))?;
        Ok(Some(ActionRead::new(size, async move {
            object
                .body
                .collect()
                .await
                .map(AggregatedBytes::into_bytes)
                .map_err(PortError::unavailable)
        })))
    }

    async fn put(&self, action: Digest, result: Bytes) -> Result<(), PortError> {
        let content_length = i64::try_from(result.len()).unwrap_or(i64::MAX);
        let output = self
            .backend
            .client()
            .await
            .put_object()
            .bucket(self.backend.bucket())
            .key(self.key(action))
            .content_length(content_length)
            .body(ByteStream::from(result))
            .send()
            .await
            .map_err(|err| PortError::from(AwsError::from(call_error("PutObject", err))))?;
        check_write_expiration(
            parse_expiration(output.expiration()),
            self.backend.min_remaining_lifetime(),
            self.backend.clock.wall(),
        )?;
        Ok(())
    }

    fn usage(&self) -> Option<EngineStore> {
        None
    }
}

fn is_head_not_found(err: &SdkError<HeadObjectError, HttpResponse>) -> bool {
    match err {
        SdkError::ServiceError(service) => {
            matches!(service.err(), HeadObjectError::NotFound(_))
                || service.raw().status().as_u16() == HTTP_NOT_FOUND
        }
        _ => false,
    }
}

fn is_get_not_found(err: &SdkError<GetObjectError, HttpResponse>) -> bool {
    match err {
        SdkError::ServiceError(service) => {
            matches!(service.err(), GetObjectError::NoSuchKey(_))
                || service.raw().status().as_u16() == HTTP_NOT_FOUND
        }
        _ => false,
    }
}

fn parse_last_modified(dt: Option<&DateTime>) -> Option<Timestamp> {
    let millis = dt.and_then(|value| value.to_millis().ok())?;
    let clamped = u64::try_from(millis).unwrap_or(0);
    Some(Timestamp::from_unix_millis(clamped))
}

fn parse_expiration(header: Option<&str>) -> Option<Timestamp> {
    let header = header?;
    let value = extract_expiration_param(header, "expiry-date")?;
    let Ok(dt) = DateTime::from_str(value, aws_smithy_types::date_time::Format::HttpDate) else {
        tracing::warn!(
            header,
            "ignoring unparseable expiry-date in x-amz-expiration header"
        );
        return None;
    };
    let millis = dt.to_millis().ok()?;
    let clamped = u64::try_from(millis).unwrap_or(0);
    Some(Timestamp::from_unix_millis(clamped))
}

fn extract_expiration_param<'a>(header: &'a str, target: &str) -> Option<&'a str> {
    let mut rest = header;
    while !rest.is_empty() {
        rest = rest.trim_start_matches(|ch: char| ch.is_ascii_whitespace() || ch == ',');
        if rest.is_empty() {
            break;
        }
        let eq = rest.find('=')?;
        let key = rest[..eq].trim();
        rest = rest[eq + 1..].trim_start();
        let value = if let Some(after_quote) = rest.strip_prefix('"') {
            let mut end = None;
            let mut escaped = false;
            for (idx, ch) in after_quote.char_indices() {
                if escaped {
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == '"' {
                    end = Some(idx);
                    break;
                }
            }
            let end = end?;
            let value = &after_quote[..end];
            rest = &after_quote[end + 1..];
            if let Some(comma) = rest.find(',') {
                rest = &rest[comma + 1..];
            } else {
                rest = "";
            }
            value
        } else {
            let (value, tail) = match rest.find(',') {
                Some(comma) => (&rest[..comma], &rest[comma + 1..]),
                None => (rest, ""),
            };
            rest = tail;
            value.trim()
        };
        if key.eq_ignore_ascii_case(target) {
            return Some(value);
        }
    }
    None
}

fn is_expiring(
    s3_expiry: Option<Timestamp>,
    min_remaining_lifetime: Duration,
    now: Timestamp,
) -> bool {
    s3_expiry.is_some_and(|expiry| expiry - min_remaining_lifetime <= now)
}

fn min_expiration(a: Option<Timestamp>, b: Option<Timestamp>) -> Option<Timestamp> {
    match (a, b) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (Some(value), None) | (None, Some(value)) => Some(value),
        (None, None) => None,
    }
}

fn check_write_expiration(
    s3_expiry: Option<Timestamp>,
    min_remaining_lifetime: Duration,
    now: Timestamp,
) -> Result<(), PortError> {
    if let Some(expires_at) = s3_expiry
        && is_expiring(Some(expires_at), min_remaining_lifetime, now)
    {
        return Err(AwsError::ExpirationTooShort {
            expires_at,
            remaining: expires_at.saturating_duration_since(now),
            min_remaining_lifetime,
        }
        .into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::fmt::Write as _;
    use std::num::{NonZeroU32, NonZeroU64};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use aws_credential_types::Credentials;
    use axum::Router;
    use axum::body::Bytes as AxumBytes;
    use axum::extract::{DefaultBodyLimit, Path, State};
    use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
    use axum::response::{IntoResponse, Response};
    use axum::routing::{delete, get, head, post, put};
    use gang_aws_sdk::{ClientSettings, Region, loader};
    use gang_clock::{Clock, TestClock, Timestamp};
    use gang_spi::{CacheStorePort as _, Plugin as _};
    use gang_testkit::{action_store_contract, content_store_contract};
    use gang_types::NonZeroDuration;
    use parking_lot::Mutex;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;

    use super::*;
    use crate::cache::S3Cache;
    use crate::test_support::context;
    use crate::upload_budget::STREAM_ZSTD_CONTEXT;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    #[derive(Clone)]
    struct StoredObject {
        data: Vec<u8>,
        last_modified: Timestamp,
        expiration: Option<Timestamp>,
        encoding: Option<String>,
        format: Option<String>,
        metadata: HeaderMap,
    }

    enum RangeReplacement {
        Remove,
        Replace(StoredObject),
    }

    impl StoredObject {
        fn etag(&self) -> String {
            format!("\"{}\"", Digest::from_bytes(&self.data).hex())
        }
    }

    /// Whether the fake keeps the bytes of uploaded parts, which a test of blobs of hundreds of
    /// MiB cannot afford to.
    #[derive(Clone, Copy)]
    enum PartRetention {
        Keep,
        Discard,
    }

    #[derive(Default)]
    struct MultipartUpload {
        key: String,
        parts: BTreeMap<i32, Vec<u8>>,
        encoding: Option<String>,
    }

    struct FakeS3State {
        bucket: String,
        clock: Arc<TestClock>,
        objects: HashMap<String, StoredObject>,
        uploads: HashMap<String, MultipartUpload>,
        next_upload_id: u64,
        head_requests: usize,
        head_observed: Arc<tokio::sync::Notify>,
        head_length: Option<u64>,
        put_requests: usize,
        copy_requests: usize,
        copy_denied: bool,
        chunk_delete_requests: usize,
        fail_upload_head: bool,
        fail_next_snapshot_put: bool,
        snapshot_status: Option<StatusCode>,
        get_requests: usize,
        get_keys: Vec<String>,
        after_range: Option<RangeReplacement>,
        create_multipart_requests: usize,
        upload_part_requests: usize,
        in_flight_parts: usize,
        max_concurrent_parts: usize,
        part_delay: Duration,
        /// The length of the entity tag the fake returns for a part, when it is not its default.
        part_etag_length: Option<usize>,
        /// What the fake keeps of the parts uploaded.
        part_retention: PartRetention,
        complete_multipart_requests: usize,
        abort_multipart_requests: usize,
        abort_received: Arc<tokio::sync::Notify>,
        in_flight_heads: Arc<AtomicUsize>,
        max_concurrent_heads: Arc<AtomicUsize>,
        head_delay: Duration,
        head_gate: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
        chunk_head_gate: Option<(Arc<tokio::sync::Notify>, Arc<Semaphore>)>,
        branch_reads: Option<Arc<CleanupGate>>,
        tree_deletes: Option<Arc<CleanupGate>>,
        cleanup_unblocked: HashSet<String>,
        object_removed: Arc<tokio::sync::Notify>,
        get_gate: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
        put_gate: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
        commit_gate: Option<Arc<PutCommitGate>>,
        accepted_puts: JoinSet<()>,
        snapshot_conflicts: usize,
        lifecycle_ttl: Option<Duration>,
    }

    impl FakeS3State {
        fn new(bucket: String, clock: Arc<TestClock>) -> Self {
            Self {
                bucket,
                clock,
                objects: HashMap::new(),
                uploads: HashMap::new(),
                next_upload_id: 1,
                head_requests: 0,
                head_observed: Arc::new(tokio::sync::Notify::new()),
                head_length: None,
                put_requests: 0,
                copy_requests: 0,
                copy_denied: false,
                chunk_delete_requests: 0,
                fail_upload_head: false,
                fail_next_snapshot_put: false,
                snapshot_status: None,
                get_requests: 0,
                get_keys: Vec::new(),
                after_range: None,
                create_multipart_requests: 0,
                upload_part_requests: 0,
                in_flight_parts: 0,
                max_concurrent_parts: 0,
                part_delay: Duration::ZERO,
                part_etag_length: None,
                part_retention: PartRetention::Keep,
                complete_multipart_requests: 0,
                abort_multipart_requests: 0,
                abort_received: Arc::new(tokio::sync::Notify::new()),
                in_flight_heads: Arc::new(AtomicUsize::new(0)),
                max_concurrent_heads: Arc::new(AtomicUsize::new(0)),
                head_delay: Duration::ZERO,
                head_gate: None,
                chunk_head_gate: None,
                branch_reads: None,
                tree_deletes: None,
                cleanup_unblocked: HashSet::new(),
                object_removed: Arc::new(tokio::sync::Notify::new()),
                get_gate: None,
                put_gate: None,
                commit_gate: None,
                accepted_puts: JoinSet::new(),
                snapshot_conflicts: 0,
                lifecycle_ttl: None,
            }
        }

        fn object_expiration(&self, now: Timestamp) -> Option<Timestamp> {
            self.lifecycle_ttl.map(|ttl| {
                let raw = now + ttl;
                Timestamp::from_unix_millis(raw.as_unix_millis() / 1_000 * 1_000)
            })
        }
    }

    #[derive(Default)]
    struct PutCommitGate {
        accepted: tokio::sync::Notify,
        release: tokio::sync::Notify,
        committed: tokio::sync::Notify,
    }

    #[derive(Default)]
    struct CleanupConcurrency {
        in_flight: AtomicUsize,
        max_inflight: AtomicUsize,
    }

    struct CleanupGate {
        in_flight: AtomicUsize,
        max_inflight: AtomicUsize,
        entered: tokio::sync::Notify,
        release: tokio::sync::Semaphore,
        combined: Arc<CleanupConcurrency>,
    }

    impl CleanupGate {
        fn new(combined: Arc<CleanupConcurrency>) -> Self {
            Self {
                in_flight: AtomicUsize::new(0),
                max_inflight: AtomicUsize::new(0),
                entered: tokio::sync::Notify::new(),
                release: tokio::sync::Semaphore::new(0),
                combined,
            }
        }

        async fn enter(&self, block: bool) {
            let combined = self.combined.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.combined
                .max_inflight
                .fetch_max(combined, Ordering::SeqCst);
            let active = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_inflight.fetch_max(active, Ordering::SeqCst);
            self.entered.notify_one();
            if block && let Ok(permit) = self.release.acquire().await {
                permit.forget();
            }
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            self.combined.in_flight.fetch_sub(1, Ordering::SeqCst);
        }

        async fn wait_for_concurrency(&self, expected: usize) {
            loop {
                let entered = self.entered.notified();
                if self.max_inflight.load(Ordering::SeqCst) >= expected {
                    return;
                }
                entered.await;
            }
        }
    }

    struct FakeS3 {
        endpoint: String,
        state: Arc<Mutex<FakeS3State>>,
        connections: Arc<AtomicUsize>,
        server: JoinHandle<()>,
    }

    impl Drop for FakeS3 {
        fn drop(&mut self) {
            self.state.lock().accepted_puts.abort_all();
            self.server.abort();
        }
    }

    impl FakeS3 {
        async fn start(bucket: &str, clock: Arc<TestClock>) -> Result<Self, std::io::Error> {
            use axum::serve::ListenerExt as _;

            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let state = Arc::new(Mutex::new(FakeS3State::new(bucket.to_owned(), clock)));
            let router = Router::new()
                .route("/{bucket}/{*key}", head(handle_head))
                .route("/{bucket}/{*key}", get(handle_get))
                .route("/{bucket}/{*key}", put(handle_put))
                .route("/{bucket}/{*key}", post(handle_post))
                .route("/{bucket}/{*key}", delete(handle_delete))
                .layer(DefaultBodyLimit::max(80 * 1024 * 1024))
                .with_state(Arc::clone(&state));
            let connections = Arc::new(AtomicUsize::new(0));
            let accepted = Arc::clone(&connections);
            let listener = listener.tap_io(move |_| {
                accepted.fetch_add(1, Ordering::Relaxed);
            });
            let server = tokio::spawn(async move {
                let _ = axum::serve(listener, router).await;
            });
            Ok(Self {
                endpoint: format!("http://{address}"),
                state,
                connections,
                server,
            })
        }

        async fn s3_client(&self) -> aws_sdk_s3::Client {
            self.s3_client_with_http(gang_aws_sdk::http_client()).await
        }

        async fn s3_client_with_http(
            &self,
            transport: aws_smithy_runtime_api::client::http::SharedHttpClient,
        ) -> aws_sdk_s3::Client {
            let region = Region::try_new("us-east-1").expect("valid test region");
            let settings = ClientSettings {
                request_timeout: NonZeroDuration::from_hours(1),
                connect_timeout: NonZeroDuration::from_hours(1),
                max_attempts: NonZeroU32::MIN,
                retry_initial_backoff: NonZeroDuration::from_millis(1),
                retry_max_backoff: NonZeroDuration::from_millis(1),
            };
            let sdk = loader(&region, &settings)
                .http_client(transport)
                .endpoint_url(&self.endpoint)
                .credentials_provider(Credentials::new(
                    "AKIDEXAMPLE",
                    "secretexample",
                    None,
                    None,
                    "fake-s3",
                ))
                .load()
                .await;
            let conf = aws_sdk_s3::config::Builder::from(&sdk)
                .endpoint_url(&self.endpoint)
                .force_path_style(true)
                .build();
            aws_sdk_s3::Client::from_conf(conf)
        }
    }

    #[test]
    fn public_and_worker_s3_requests_use_distinct_runtime_pools() -> TestResult {
        let control = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let data = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let owner = control.handle().clone();
        let result = control.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(15),
                split_pools(owner, data.handle().clone()),
            )
            .await?
        });
        data.shutdown_timeout(Duration::from_secs(1));
        control.shutdown_timeout(Duration::from_secs(1));
        result
    }

    async fn split_pools(
        control: tokio::runtime::Handle,
        data: tokio::runtime::Handle,
    ) -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_800_000_000_000,
        )));
        let fake = FakeS3::start("runtime-test", clock.clone()).await?;
        let transport = gang_aws_sdk::http_client_for_runtimes(control, data.clone());
        let client = fake.s3_client_with_http(transport).await;
        let config: S3CacheConfig = serde_json::from_value(json!({
            "region": "us-east-1", "bucket": "runtime-test", "endpoint": &fake.endpoint,
            "force_path_style": true,
        }))?;
        let cache = S3Cache::with_s3_client(config, clock, client);
        let store = Arc::new(cache.s3_content_store());
        let public = Arc::clone(&store);
        let public_digest = Digest::from_bytes(b"public");
        let missing = data
            .spawn(async move {
                let mut missing = Vec::new();
                public.find_missing(&[public_digest], &mut missing).await?;
                Ok::<_, PortError>(missing)
            })
            .await??;
        assert_eq!(missing, vec![public_digest]);
        assert_eq!(fake.connections.load(Ordering::Relaxed), 1);
        worker_store_while_stalled(&store, &data).await?;
        assert_eq!(
            fake.connections.load(Ordering::Relaxed),
            2,
            "worker traffic reused the public runtime's S3 connection pool"
        );
        Ok(())
    }

    async fn worker_store_while_stalled(
        store: &S3ContentStore,
        data: &tokio::runtime::Handle,
    ) -> TestResult {
        let (entered, entry) = std::sync::mpsc::sync_channel(1);
        let (release, released) = std::sync::mpsc::sync_channel(1);
        let stalled = data.spawn(async move {
            entered.send(()).expect("stall observer");
            released
                .recv_timeout(Duration::from_secs(5))
                .expect("release data runtime");
        });
        entry.recv_timeout(Duration::from_secs(5))?;
        let worker_digest = Digest::from_bytes(b"worker");
        let mut missing = Vec::new();
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            store.find_missing(&[worker_digest], &mut missing),
        )
        .await;
        let _ = release.send(());
        stalled.await?;
        result??;
        assert_eq!(missing, vec![worker_digest]);
        Ok(())
    }

    fn format_http_date(timestamp: Timestamp) -> String {
        let secs = i64::try_from(timestamp.as_unix_millis() / 1_000).unwrap_or(0);
        let days = secs.div_euclid(86_400);
        let sod = secs.rem_euclid(86_400);
        let hour = sod / 3_600;
        let minute = (sod % 3_600) / 60;
        let second = sod % 60;
        let weekday = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"]
            [usize::try_from((days + 7_000_000) % 7).unwrap_or(0)];

        // Howard Hinnant's civil-from-days conversion.
        let z = days + 719_468;
        let era = z.div_euclid(146_097);
        let doe = u64::try_from(z - era * 146_097).unwrap_or(0);
        let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
        let y = i64::try_from(yoe).unwrap_or(0) + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let day = doy - (153 * mp + 2) / 5 + 1;
        let month = if mp < 10 { mp + 3 } else { mp - 9 };
        let year = y + i64::from(month <= 2);
        let month_name = [
            "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
        ][usize::try_from(month - 1).unwrap_or(0)];

        format!("{weekday}, {day:02} {month_name} {year:04} {hour:02}:{minute:02}:{second:02} GMT")
    }

    fn insert_expiration_header(headers: &mut HeaderMap, expiration: Option<Timestamp>) {
        if let Some(expiration) = expiration
            && let Ok(val) = HeaderValue::from_str(&format!(
                "expiry-date=\"{}\", rule-id=\"expire-cache-objects\"",
                format_http_date(expiration)
            ))
        {
            headers.insert("x-amz-expiration", val);
        }
    }

    fn not_found_response(code: &str) -> Response {
        let body = format!("<Error><Code>{code}</Code><Message>not found</Message></Error>");
        (
            StatusCode::NOT_FOUND,
            [(header::CONTENT_TYPE, "application/xml")],
            body,
        )
            .into_response()
    }

    async fn handle_head(
        Path((bucket, key)): Path<(String, String)>,
        State(state): State<Arc<Mutex<FakeS3State>>>,
    ) -> Response {
        let (
            delay,
            in_flight,
            max_concurrent,
            expected_bucket,
            gate,
            chunk_gate,
            object,
            length_override,
        ) = {
            let mut guard = state.lock();
            guard.head_requests += 1;
            guard.head_observed.notify_one();
            if key.ends_with("meta/existence-cache-v1.zst")
                && let Some(status) = guard.snapshot_status
            {
                return status.into_response();
            }
            (
                guard.head_delay,
                Arc::clone(&guard.in_flight_heads),
                Arc::clone(&guard.max_concurrent_heads),
                guard.bucket.clone(),
                guard.head_gate.clone(),
                if key.contains("cas/chunks/") {
                    guard.chunk_head_gate.clone()
                } else {
                    None
                },
                guard.objects.get(&key).cloned(),
                guard.head_length,
            )
        };
        let active = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        max_concurrent.fetch_max(active, Ordering::SeqCst);
        if let Some((started, release)) = chunk_gate {
            started.notify_one();
            if let Ok(permit) = release.acquire().await {
                permit.forget();
            }
        }
        if let Some((started, release)) = gate {
            started.notify_one();
            release.notified().await;
        }
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        in_flight.fetch_sub(1, Ordering::SeqCst);

        if bucket != expected_bucket {
            return StatusCode::NOT_FOUND.into_response();
        }
        match object {
            Some(obj) => {
                let mut headers = obj.metadata.clone();
                let length = length_override
                    .unwrap_or_else(|| u64::try_from(obj.data.len()).unwrap_or(u64::MAX));
                if let Ok(val) = HeaderValue::from_str(&length.to_string()) {
                    headers.insert(header::CONTENT_LENGTH, val);
                }
                if let Ok(val) = HeaderValue::from_str(&format_http_date(obj.last_modified)) {
                    headers.insert(header::LAST_MODIFIED, val);
                }
                insert_expiration_header(&mut headers, obj.expiration);
                headers.insert(
                    header::ETAG,
                    HeaderValue::from_str(&obj.etag()).expect("valid ETag"),
                );
                if let Some(value) = obj
                    .format
                    .as_ref()
                    .and_then(|value| HeaderValue::from_str(value).ok())
                {
                    headers.insert("x-amz-meta-gang-format", value);
                }
                if let Some(value) = obj
                    .encoding
                    .as_ref()
                    .and_then(|v| HeaderValue::from_str(v).ok())
                {
                    headers.insert(header::CONTENT_ENCODING, value);
                }
                (StatusCode::OK, headers).into_response()
            }
            None => StatusCode::NOT_FOUND.into_response(),
        }
    }

    async fn handle_get(
        Path((bucket, key)): Path<(String, String)>,
        headers: HeaderMap,
        State(state): State<Arc<Mutex<FakeS3State>>>,
    ) -> Response {
        let (gate, block) = {
            let guard = state.lock();
            let gate = if key.contains("/nodes/") {
                guard.branch_reads.clone()
            } else {
                None
            };
            (gate, !guard.cleanup_unblocked.contains(&key))
        };
        if let Some(gate) = gate {
            gate.enter(block).await;
        }
        let (object, gate) = {
            let mut guard = state.lock();
            guard.get_requests += 1;
            guard.get_keys.push(key.clone());
            if key.ends_with("meta/existence-cache-v1.zst")
                && let Some(status) = guard.snapshot_status
            {
                return status.into_response();
            }
            if bucket != guard.bucket {
                return not_found_response("NoSuchBucket");
            }
            let object = guard.objects.get(&key).cloned();
            if headers.contains_key(header::RANGE)
                && let Some(replacement) = guard.after_range.take()
            {
                match replacement {
                    RangeReplacement::Replace(replacement) => {
                        guard.objects.insert(key.clone(), replacement);
                    }
                    RangeReplacement::Remove => {
                        guard.objects.remove(&key);
                    }
                }
            }
            (object, guard.get_gate.clone())
        };
        if let Some((started, release)) = gate {
            started.notify_one();
            release.notified().await;
        }
        let Some(obj) = object else {
            return not_found_response("NoSuchKey");
        };

        let mut resp_headers = obj.metadata.clone();
        if let Ok(val) = HeaderValue::from_str(&format_http_date(obj.last_modified)) {
            resp_headers.insert(header::LAST_MODIFIED, val);
        }
        insert_expiration_header(&mut resp_headers, obj.expiration);
        resp_headers.insert(
            header::ETAG,
            HeaderValue::from_str(&obj.etag()).expect("valid ETag"),
        );
        if let Some(value) = obj
            .format
            .as_ref()
            .and_then(|value| HeaderValue::from_str(value).ok())
        {
            resp_headers.insert("x-amz-meta-gang-format", value);
        }
        if let Some(value) = obj
            .encoding
            .as_ref()
            .and_then(|v| HeaderValue::from_str(v).ok())
        {
            resp_headers.insert(header::CONTENT_ENCODING, value);
        }

        if let Some(response) = range_response(&obj, &headers, &mut resp_headers) {
            return response;
        }

        if let Ok(val) = HeaderValue::from_str(&obj.data.len().to_string()) {
            resp_headers.insert(header::CONTENT_LENGTH, val);
        }
        (StatusCode::OK, resp_headers, obj.data).into_response()
    }

    fn range_response(
        obj: &StoredObject,
        headers: &HeaderMap,
        resp_headers: &mut HeaderMap,
    ) -> Option<Response> {
        let range_val = headers.get(header::RANGE).and_then(|v| v.to_str().ok())?;
        let spec = range_val.strip_prefix("bytes=")?;
        let (start_s, end_s) = spec.split_once('-')?;
        let start = start_s.parse::<usize>().ok()?;
        if start >= obj.data.len() {
            return Some(StatusCode::RANGE_NOT_SATISFIABLE.into_response());
        }
        let end_inclusive = if end_s.is_empty() {
            obj.data.len() - 1
        } else if let Ok(end) = end_s.parse::<usize>() {
            end.min(obj.data.len() - 1)
        } else {
            return Some(StatusCode::BAD_REQUEST.into_response());
        };
        if end_inclusive < start {
            return Some(StatusCode::RANGE_NOT_SATISFIABLE.into_response());
        }
        let slice = obj.data[start..=end_inclusive].to_vec();
        if let Ok(val) = HeaderValue::from_str(&slice.len().to_string()) {
            resp_headers.insert(header::CONTENT_LENGTH, val);
        }
        if let Ok(val) =
            HeaderValue::from_str(&format!("bytes {start}-{end_inclusive}/{}", obj.data.len()))
        {
            resp_headers.insert(header::CONTENT_RANGE, val);
        }
        Some((StatusCode::PARTIAL_CONTENT, resp_headers.clone(), slice).into_response())
    }

    fn parse_query(uri: &Uri) -> HashMap<String, String> {
        uri.query()
            .unwrap_or("")
            .split('&')
            .filter(|pair| !pair.is_empty())
            .map(|pair| match pair.split_once('=') {
                Some((key, val)) => (key.to_owned(), val.to_owned()),
                None => (pair.to_owned(), String::new()),
            })
            .collect()
    }

    async fn handle_put(
        Path((bucket, key)): Path<(String, String)>,
        uri: Uri,
        headers: HeaderMap,
        State(state): State<Arc<Mutex<FakeS3State>>>,
        body: AxumBytes,
    ) -> Response {
        let gate = state.lock().commit_gate.take();
        if let Some(gate) = gate {
            // Accepted S3 operations outlive a disconnected HTTP client.
            let (reply, response) = tokio::sync::oneshot::channel();
            let accepted = Arc::clone(&state);
            state.lock().accepted_puts.spawn(async move {
                gate.accepted.notify_one();
                gate.release.notified().await;
                let output = store_put(&bucket, &key, &uri, &headers, &accepted, &body);
                gate.committed.notify_one();
                let _ = reply.send(output);
            });
            return response
                .await
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
        }
        let is_part = {
            let query = parse_query(&uri);
            query.contains_key("uploadId") && query.contains_key("partNumber")
        };
        let part_delay = if is_part {
            let mut guard = state.lock();
            guard.in_flight_parts += 1;
            guard.max_concurrent_parts = guard.max_concurrent_parts.max(guard.in_flight_parts);
            guard.part_delay
        } else {
            Duration::ZERO
        };
        if !part_delay.is_zero() {
            tokio::time::sleep(part_delay).await;
        }
        let response = store_put(&bucket, &key, &uri, &headers, &state, &body);
        let gate = state.lock().put_gate.clone();
        if let Some((started, release)) = gate {
            started.notify_one();
            release.notified().await;
        }
        if is_part {
            state.lock().in_flight_parts -= 1;
        }
        response
    }

    fn store_put(
        bucket: &str,
        key: &str,
        uri: &Uri,
        headers: &HeaderMap,
        state: &Mutex<FakeS3State>,
        body: &AxumBytes,
    ) -> Response {
        let query = parse_query(uri);
        let mut guard = state.lock();
        if bucket != guard.bucket {
            return not_found_response("NoSuchBucket");
        }
        if let Some(source) = headers.get("x-amz-copy-source") {
            return store_copy(bucket, key, source, headers, &mut guard);
        }
        if let (Some(upload_id), Some(part_number_str)) =
            (query.get("uploadId"), query.get("partNumber"))
        {
            guard.upload_part_requests += 1;
            let Ok(part_number) = part_number_str.parse::<i32>() else {
                return StatusCode::BAD_REQUEST.into_response();
            };
            let kept = match guard.part_retention {
                PartRetention::Keep => body.to_vec(),
                PartRetention::Discard => Vec::new(),
            };
            let Some(upload) = guard.uploads.get_mut(upload_id) else {
                return not_found_response("NoSuchUpload");
            };
            upload.parts.insert(part_number, kept);
            let mut headers = HeaderMap::new();
            let etag = match guard.part_etag_length {
                Some(length) => format!("\"{}\"", "e".repeat(length.saturating_sub(2))),
                None => format!("\"part-{part_number}\""),
            };
            if let Ok(val) = HeaderValue::from_str(&etag) {
                headers.insert(header::ETAG, val);
            }
            return (StatusCode::OK, headers).into_response();
        }

        let existing = guard.objects.get(key);
        if headers
            .get(header::IF_NONE_MATCH)
            .is_some_and(|value| value == "*")
            && existing.is_some()
        {
            if key.ends_with("meta/existence-cache-v1.zst") {
                guard.snapshot_conflicts += 1;
            }
            return StatusCode::PRECONDITION_FAILED.into_response();
        }
        if let Some(expected) = headers.get(header::IF_MATCH) {
            let matches =
                existing.is_some_and(|object| expected.as_bytes() == object.etag().as_bytes());
            if !matches {
                if key.ends_with("meta/existence-cache-v1.zst") {
                    guard.snapshot_conflicts += 1;
                }
                return StatusCode::PRECONDITION_FAILED.into_response();
            }
        }
        if guard.fail_upload_head
            && key.ends_with("/head")
            && headers.contains_key(header::IF_MATCH)
        {
            guard.fail_upload_head = false;
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        guard.put_requests += 1;
        if key.ends_with("meta/existence-cache-v1.zst") && guard.fail_next_snapshot_put {
            guard.fail_next_snapshot_put = false;
            return StatusCode::BAD_REQUEST.into_response();
        }
        let now = guard.clock.wall();
        let expiration = guard.object_expiration(now);
        let etag = format!("\"{}\"", Digest::from_bytes(body).hex());
        guard.objects.insert(
            key.to_owned(),
            StoredObject {
                data: body.to_vec(),
                last_modified: now,
                expiration,
                format: headers
                    .get("x-amz-meta-gang-format")
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned),
                encoding: headers
                    .get(header::CONTENT_ENCODING)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned),
                metadata: object_metadata(headers),
            },
        );
        let mut headers = HeaderMap::new();
        headers.insert(
            header::ETAG,
            HeaderValue::from_str(&etag).expect("valid ETag"),
        );
        insert_expiration_header(&mut headers, expiration);
        (StatusCode::OK, headers).into_response()
    }

    fn object_metadata(headers: &HeaderMap) -> HeaderMap {
        headers
            .iter()
            .filter(|(name, _)| {
                *name == header::CONTENT_TYPE
                    || (name.as_str().starts_with("x-amz-meta-")
                        && name.as_str() != "x-amz-meta-gang-format")
            })
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect()
    }

    fn store_copy(
        bucket: &str,
        key: &str,
        source: &HeaderValue,
        headers: &HeaderMap,
        state: &mut FakeS3State,
    ) -> Response {
        state.copy_requests += 1;
        if state.copy_denied {
            return StatusCode::FORBIDDEN.into_response();
        }
        if headers
            .get("x-amz-metadata-directive")
            .is_none_or(|value| value != "REPLACE")
            || percent_encoding::percent_decode(source.as_bytes())
                .decode_utf8()
                .as_deref()
                != Ok(format!("{bucket}/{key}").as_str())
        {
            return StatusCode::BAD_REQUEST.into_response();
        }
        let now = state.clock.wall();
        let expiration = state.object_expiration(now);
        let Some(object) = state.objects.get_mut(key) else {
            return not_found_response("NoSuchKey");
        };
        let etag = object.etag();
        if ["x-amz-copy-source-if-match", "if-match"]
            .into_iter()
            .any(|name| {
                headers
                    .get(name)
                    .is_some_and(|value| value.as_bytes() != etag.as_bytes())
            })
        {
            return StatusCode::PRECONDITION_FAILED.into_response();
        }
        object.last_modified = now;
        object.expiration = expiration;
        object.encoding = headers
            .get(header::CONTENT_ENCODING)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        object.format = headers
            .get("x-amz-meta-gang-format")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        object.metadata = object_metadata(headers);
        let secs = now.as_unix_millis() / 1_000;
        let last_modified = DateTime::from_secs(i64::try_from(secs).unwrap_or(i64::MAX))
            .fmt(aws_smithy_types::date_time::Format::DateTime)
            .expect("valid copy time");
        let mut reply = HeaderMap::new();
        reply.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/xml"),
        );
        insert_expiration_header(&mut reply, expiration);
        let xml = format!(
            "<CopyObjectResult><LastModified>{last_modified}</LastModified><ETag>{etag}</ETag></CopyObjectResult>"
        );
        (StatusCode::OK, reply, xml).into_response()
    }

    async fn handle_post(
        Path((bucket, key)): Path<(String, String)>,
        uri: Uri,
        headers: HeaderMap,
        State(state): State<Arc<Mutex<FakeS3State>>>,
        body: AxumBytes,
    ) -> Response {
        let query = parse_query(&uri);
        let mut guard = state.lock();
        if bucket != guard.bucket {
            return not_found_response("NoSuchBucket");
        }
        if query.contains_key("uploads") {
            guard.create_multipart_requests += 1;
            let id = format!("upload-{}", guard.next_upload_id);
            guard.next_upload_id += 1;
            guard.uploads.insert(
                id.clone(),
                MultipartUpload {
                    key: key.clone(),
                    parts: BTreeMap::new(),
                    encoding: headers
                        .get(header::CONTENT_ENCODING)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned),
                },
            );
            let xml = format!(
                "<InitiateMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{key}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
            );
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/xml")],
                xml,
            )
                .into_response();
        }
        if let Some(upload_id) = query.get("uploadId") {
            guard.complete_multipart_requests += 1;
            let Some(upload) = guard.uploads.remove(upload_id) else {
                return not_found_response("NoSuchUpload");
            };
            let part_numbers = parse_completed_part_numbers(&body);
            let mut assembled = Vec::new();
            for part_num in part_numbers {
                if let Some(bytes) = upload.parts.get(&part_num) {
                    assembled.extend_from_slice(bytes);
                }
            }
            let now = guard.clock.wall();
            let expiration = guard.object_expiration(now);
            guard.objects.insert(
                upload.key,
                StoredObject {
                    data: assembled,
                    last_modified: now,
                    expiration,
                    encoding: upload.encoding,
                    format: None,
                    metadata: HeaderMap::new(),
                },
            );
            let xml = format!(
                "<CompleteMultipartUploadResult><Location>http://127.0.0.1/{bucket}/{key}</Location><Bucket>{bucket}</Bucket><Key>{key}</Key><ETag>\"done\"</ETag></CompleteMultipartUploadResult>"
            );
            let mut resp_headers = HeaderMap::new();
            resp_headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/xml"),
            );
            insert_expiration_header(&mut resp_headers, expiration);
            return (StatusCode::OK, resp_headers, xml).into_response();
        }
        StatusCode::BAD_REQUEST.into_response()
    }

    async fn handle_delete(
        Path((bucket, key)): Path<(String, String)>,
        uri: Uri,
        headers: HeaderMap,
        State(state): State<Arc<Mutex<FakeS3State>>>,
    ) -> Response {
        let (gate, block) = {
            let guard = state.lock();
            let gate = if key.contains("/nodes/") || key.contains("/chunks/") {
                guard.tree_deletes.clone()
            } else {
                None
            };
            (gate, !guard.cleanup_unblocked.contains(&key))
        };
        if let Some(gate) = gate {
            gate.enter(block).await;
        }
        let query = parse_query(&uri);
        let mut guard = state.lock();
        if bucket != guard.bucket {
            return not_found_response("NoSuchBucket");
        }
        if let Some(upload_id) = query.get("uploadId") {
            guard.abort_multipart_requests += 1;
            guard.uploads.remove(upload_id);
            guard.abort_received.notify_one();
            return StatusCode::NO_CONTENT.into_response();
        }
        if key.contains("cas/chunks/") {
            guard.chunk_delete_requests += 1;
        }
        if let Some(expected) = headers.get(header::IF_MATCH)
            && guard
                .objects
                .get(&key)
                .is_some_and(|object| expected.as_bytes() != object.etag().as_bytes())
        {
            return StatusCode::PRECONDITION_FAILED.into_response();
        }
        guard.objects.remove(&key);
        guard.object_removed.notify_one();
        StatusCode::NO_CONTENT.into_response()
    }

    #[tokio::test]
    async fn upload_prefix_starts_reading_without_loading_all_chunk_metadata() -> TestResult {
        Box::pin(tokio::time::timeout(
            std::time::Duration::from_secs(10),
            async {
                use gang_spi::{CacheStorePort, UploadSessionStore};
                const CHUNK_SIZE: usize = 2;
                const CHUNKS: u8 = 33;
                let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
                    1_700_000_000_000,
                )));
                let fake = FakeS3::start("example-bucket", clock.clone()).await?;
                let store = make_cache(&fake, clock, json!({}))
                    .await?
                    .upload_session_store()?;
                let session = Digest::from_bytes(b"streaming-prefix");
                let mut offset = 0;
                for value in 0..CHUNKS {
                    let bytes = Bytes::from(vec![value; CHUNK_SIZE]);
                    store.append(session, offset, bytes.clone()).await?;
                    offset += u64::try_from(bytes.len())?;
                }
                let before = {
                    let state = fake.state.lock();
                    state.get_requests + state.head_requests
                };
                let max_chunk = NonZeroUsize::MIN;
                let mut prefix = store
                    .load(session, max_chunk)
                    .await?
                    .ok_or("missing prefix")?;
                assert_eq!(prefix.size, offset);
                let mut collected = Vec::with_capacity(usize::try_from(offset)?);
                while collected.len() < CHUNK_SIZE {
                    let frame = prefix.chunks.next().await.ok_or("missing first chunk")??;
                    assert!(frame.len() <= max_chunk.get());
                    collected.extend_from_slice(&frame);
                }
                assert_eq!(&collected[..CHUNK_SIZE], &[0; CHUNK_SIZE]);
                let after = {
                    let state = fake.state.lock();
                    state.get_requests + state.head_requests
                };
                assert!(
                    after - before <= 16,
                    "first prefix chunk took {} storage reads for {CHUNKS} chunks",
                    after - before
                );
                while let Some(frame) = prefix.chunks.next().await {
                    let frame = frame?;
                    assert!(frame.len() <= max_chunk.get());
                    collected.extend_from_slice(&frame);
                }
                assert_eq!(u64::try_from(collected.len())?, offset);
                for (index, chunk) in collected.chunks_exact(CHUNK_SIZE).enumerate() {
                    let expected = u8::try_from(index)?;
                    assert!(chunk.iter().all(|&byte| byte == expected));
                }
                let before_remove = fake.state.lock().get_requests;
                store.remove(session).await?;
                let remove_gets = fake.state.lock().get_requests - before_remove;
                assert!(
                    remove_gets <= 16,
                    "remove() should not traverse the {CHUNKS}-chunk tree synchronously ({remove_gets} GETs)"
                );
                wait_for_empty_objects(&fake).await?;
                Ok(())
            },
        ))
        .await?
    }

    #[tokio::test]
    async fn upload_tree_cleanup_pipelines_branch_reads_and_deletes() -> TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            use gang_spi::{UploadAppend, UploadSessionStore};

            let clock = Arc::new(TestClock::new(Timestamp::UNIX_EPOCH));
            let fake = FakeS3::start("example-bucket", clock.clone()).await?;
            let store = make_cache(&fake, clock, json!({}))
                .await?
                .upload_session_store()?;
            let session = Digest::from_bytes(b"pipelined-cleanup");
            for value in 0..128_u8 {
                assert_eq!(
                    store
                        .append(session, u64::from(value), Bytes::from(vec![value]))
                        .await?,
                    UploadAppend::Appended
                );
            }
            let combined = Arc::new(CleanupConcurrency::default());
            let reads = Arc::new(CleanupGate::new(Arc::clone(&combined)));
            let deletes = Arc::new(CleanupGate::new(Arc::clone(&combined)));
            {
                let mut state = fake.state.lock();
                assert_eq!(state.objects.len(), 256, "head, 127 branches, 128 leaves");
                // Let the upper levels expand; hold the 32 subtrees of height two and below.
                state.cleanup_unblocked = state
                    .objects
                    .iter()
                    .filter_map(|(key, object)| {
                        let branch: Value = serde_json::from_slice(&object.data).ok()?;
                        (branch.get("left")?.get("height")?.as_u64()? >= 2).then(|| key.clone())
                    })
                    .collect();
                state.branch_reads = Some(Arc::clone(&reads));
                state.tree_deletes = Some(Arc::clone(&deletes));
            }
            // Both gates hold sibling requests. remove() must return before reclamation finishes.
            store.remove(session).await?;
            assert!(
                store
                    .load(
                        session,
                        NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                    )
                    .await?
                    .is_none()
            );
            reads.wait_for_concurrency(16).await;
            reads.release.close();
            deletes.wait_for_concurrency(16).await;
            deletes.release.close();
            wait_for_empty_objects(&fake).await?;
            assert_eq!(reads.max_inflight.load(Ordering::SeqCst), 16);
            assert_eq!(deletes.max_inflight.load(Ordering::SeqCst), 16);
            assert_eq!(combined.max_inflight.load(Ordering::SeqCst), 16);
            assert!(
                fake.state.lock().objects.is_empty(),
                "all branches and leaves reclaimed"
            );
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn cancelled_upload_append_accepts_different_retry_chunk_boundaries() -> TestResult {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            use gang_spi::{CacheStorePort, UploadAppend, UploadSessionStore};
            let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
                1_700_000_000_000,
            )));
            let fake = FakeS3::start("example-bucket", clock.clone()).await?;
            let store = make_cache(&fake, clock, json!({}))
                .await?
                .upload_session_store()?;
            let session = Digest::from_bytes(b"cancelled-before-head");
            store.append(session, 0, Bytes::new()).await?;
            fake.state.lock().fail_upload_head = true;
            assert!(
                store
                    .append(session, 0, Bytes::from_static(b"abc"))
                    .await
                    .is_err()
            );
            assert_eq!(
                store
                    .load(
                        session,
                        NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                    )
                    .await?
                    .ok_or("known upload lost")?
                    .size,
                0
            );
            assert_eq!(
                store
                    .append(session, 0, Bytes::from_static(b"abcdef"))
                    .await?,
                UploadAppend::Appended
            );
            assert_eq!(
                store
                    .load(
                        session,
                        NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                    )
                    .await?
                    .ok_or("retried upload lost")?
                    .collect()
                    .await?,
                b"abcdef".as_slice()
            );
            store.remove(session).await?;
            assert!(
                store
                    .load(
                        session,
                        NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                    )
                    .await?
                    .is_none()
            );
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn upload_sessions_share_atomic_offsets_across_backends_and_expire() -> TestResult {
        Box::pin(tokio::time::timeout(
            std::time::Duration::from_secs(10),
            async {
                use gang_spi::{CacheStorePort, UploadSessionStore};
                let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
                    1_700_000_000_000,
                )));
                let fake = FakeS3::start("example-bucket", clock.clone()).await?;
                let first = make_cache(&fake, clock.clone(), json!({"key_prefix": "test/"}))
                    .await?
                    .upload_session_store()?;
                Box::pin(gang_testkit::upload_session_contract(&first)).await?;
                let second = make_cache(&fake, clock.clone(), json!({"key_prefix": "test/"}))
                    .await?
                    .upload_session_store()?;
                let session = Digest::from_bytes(b"replacement");
                first
                    .append(session, 0, Bytes::from_static(b"persisted"))
                    .await?;
                assert_eq!(
                    second
                        .load(
                            session,
                            NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                        )
                        .await?
                        .ok_or("successor lost upload")?
                        .collect()
                        .await?,
                    b"persisted".as_slice()
                );
                clock.advance(gang_spi::UPLOAD_SESSION_TTL / 2);
                second
                    .append(session, 9, Bytes::from_static(b"tail"))
                    .await?;
                clock.advance(gang_spi::UPLOAD_SESSION_TTL / 2);
                assert!(
                    second
                        .load(
                            session,
                            NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                        )
                        .await?
                        .is_none()
                );
                wait_for_empty_objects(&fake).await?;
                Ok(())
            },
        ))
        .await?
    }

    async fn wait_for_empty_objects(fake: &FakeS3) -> TestResult {
        let removed = Arc::clone(&fake.state.lock().object_removed);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let notified = removed.notified();
                if fake.state.lock().objects.is_empty() {
                    return;
                }
                notified.await;
            }
        })
        .await
        .map_err(|_| "expiry and commit cleanup must remove staging objects")?;
        Ok(())
    }

    fn parse_completed_part_numbers(xml: &[u8]) -> Vec<i32> {
        let text = String::from_utf8_lossy(xml);
        let mut numbers = Vec::new();
        let mut rest = text.as_ref();
        while let Some(start) = rest.find("<PartNumber>") {
            let after_start = &rest[start + "<PartNumber>".len()..];
            let Some(end) = after_start.find("</PartNumber>") else {
                break;
            };
            if let Ok(n) = after_start[..end].trim().parse::<i32>() {
                numbers.push(n);
            }
            rest = &after_start[end + "</PartNumber>".len()..];
        }
        numbers
    }

    async fn make_cache(
        fake: &FakeS3,
        clock: Arc<TestClock>,
        extra: Value,
    ) -> Result<S3Cache, Box<dyn std::error::Error>> {
        let mut config = json!({
            "region": "us-east-1",
            "bucket": "example-bucket",
            "endpoint": fake.endpoint,
            "force_path_style": true,
        });
        if let (Some(base), Value::Object(extra)) = (config.as_object_mut(), extra) {
            base.extend(extra);
        }
        let parsed: S3CacheConfig = serde_json::from_value(config)?;
        Ok(S3Cache::with_s3_client(
            parsed,
            clock,
            fake.s3_client().await,
        ))
    }

    fn chunk_payload() -> Bytes {
        let mut state = 0x1234_5678_9abc_def0_u64;
        let bytes: Vec<u8> = (0..5 * 1024 * 1024)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()[0] & 0x3f
            })
            .collect();
        Bytes::from(bytes)
    }

    fn test_clock() -> Arc<TestClock> {
        Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )))
    }

    fn manifest_chunks(
        fake: &FakeS3,
        store: &S3ContentStore,
        digest: Digest,
    ) -> Result<Vec<Digest>, Box<dyn std::error::Error>> {
        let state = fake.state.lock();
        let object = state
            .objects
            .get(&store.key(digest))
            .ok_or("missing manifest")?;
        assert_eq!(object.format.as_deref(), Some(s3_chunks::FORMAT));
        s3_chunks::decode(&object.data, digest).ok_or_else(|| "invalid manifest".into())
    }

    #[tokio::test]
    async fn chunked_round_trip_and_cross_configuration_reads() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let bytes = chunk_payload();
        for compression in ["none", "zstd"] {
            let writer = make_cache(
                &fake,
                Arc::clone(&clock),
                json!({"chunking": "fastcdc", "compression": compression}),
            )
            .await?
            .s3_content_store();
            let reader = make_cache(&fake, Arc::clone(&clock), json!({}))
                .await?
                .s3_content_store();
            let digest = Digest::from_bytes(&bytes);
            writer
                .write(digest, BlobStream::from_bytes(bytes.clone()))
                .await?;
            let chunks = manifest_chunks(&fake, &writer, digest)?;
            assert!(chunks.len() > 1);
            if compression == "zstd" {
                assert!(chunks.iter().any(|chunk| {
                    fake.state
                        .lock()
                        .objects
                        .get(&writer.chunk_key(*chunk))
                        .is_some_and(|object| object.encoding.as_deref() == Some("zstd"))
                }));
            }
            for chunk in chunks {
                assert!(
                    fake.state
                        .lock()
                        .objects
                        .contains_key(&writer.chunk_key(chunk))
                );
            }
            assert_eq!(
                reader
                    .read(digest, ByteRange::FULL)
                    .await?
                    .ok_or("missing")?
                    .collect()
                    .await?,
                bytes
            );
            // Remove shared chunks so the compression setting is tested on new objects.
            fake.state
                .lock()
                .objects
                .retain(|key, _| !key.contains("chunks/sha256/"));
        }
        let whole = make_cache(&fake, Arc::clone(&clock), json!({}))
            .await?
            .s3_content_store();
        let chunked = make_cache(&fake, clock, json!({"chunking": "fastcdc"}))
            .await?
            .s3_content_store();
        let digest = Digest::from_bytes(&bytes);
        whole
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        assert_eq!(
            chunked
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await?,
            bytes
        );
        Ok(())
    }

    #[tokio::test]
    async fn chunked_writes_deduplicate_shifted_content() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let store = make_cache(&fake, clock, json!({"chunking": "fastcdc"}))
            .await?
            .s3_content_store();
        let original = chunk_payload();
        store
            .write(
                Digest::from_bytes(&original),
                BlobStream::from_bytes(original.clone()),
            )
            .await?;
        let before = fake.state.lock().put_requests;
        let mut shifted = vec![42; 4096];
        shifted.extend_from_slice(&original);
        let digest = Digest::from_bytes(&shifted);
        store
            .write(digest, BlobStream::from_bytes(Bytes::from(shifted)))
            .await?;
        let count = manifest_chunks(&fake, &store, digest)?.len();
        let puts = fake.state.lock().put_requests - before - 1;
        assert!(puts * 2 < count, "uploaded {puts} of {count} chunks");
        Ok(())
    }

    #[tokio::test]
    async fn chunked_range_fetches_only_overlapping_chunks() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let store = make_cache(&fake, clock, json!({"chunking": "fastcdc"}))
            .await?
            .s3_content_store();
        let bytes = chunk_payload();
        let digest = Digest::from_bytes(&bytes);
        store
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        let chunks = manifest_chunks(&fake, &store, digest)?;
        assert!(chunks.len() > 2);
        let boundary = chunks[0].size();
        let range = ByteRange {
            offset: boundary - 10,
            limit: NonZeroU64::new(20),
        };
        fake.state.lock().get_keys.clear();
        let actual = store
            .read(digest, range)
            .await?
            .ok_or("missing")?
            .collect()
            .await?;
        let start = usize::try_from(range.offset)?;
        assert_eq!(actual, bytes.slice(start..start + 20));
        let keys = &fake.state.lock().get_keys;
        let fetched: Vec<_> = keys
            .iter()
            .filter(|key| key.contains("chunks/sha256/"))
            .collect();
        assert_eq!(fetched.len(), 2);
        assert!(fetched.contains(&&store.chunk_key(chunks[0])));
        assert!(fetched.contains(&&store.chunk_key(chunks[1])));
        Ok(())
    }

    #[tokio::test]
    async fn chunked_missing_denied_and_corrupt_objects_fail_closed() -> TestResult {
        for kind in [
            "missing",
            "refresh-denied",
            "chunk-corrupt",
            "manifest-corrupt",
        ] {
            let clock = test_clock();
            let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
            fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(2));
            let store = make_cache(
                &fake,
                Arc::clone(&clock),
                json!({"chunking": "fastcdc", "tuning": {"min_remaining_lifetime": "60s"}}),
            )
            .await?
            .s3_content_store();
            let bytes = chunk_payload();
            let digest = Digest::from_bytes(&bytes);
            store.write(digest, BlobStream::from_bytes(bytes)).await?;
            let chunk = manifest_chunks(&fake, &store, digest)?[0];
            {
                let mut state = fake.state.lock();
                match kind {
                    "missing" => {
                        state.objects.remove(&store.chunk_key(chunk));
                    }
                    "refresh-denied" => {
                        state.copy_denied = true;
                        state
                            .objects
                            .get_mut(&store.chunk_key(chunk))
                            .ok_or("missing chunk")?
                            .expiration = Some(clock.wall() + Duration::from_mins(1));
                    }
                    "chunk-corrupt" => {
                        state
                            .objects
                            .get_mut(&store.chunk_key(chunk))
                            .ok_or("missing chunk")?
                            .data[0] ^= 1;
                    }
                    _ => {
                        state
                            .objects
                            .get_mut(&store.key(digest))
                            .ok_or("missing manifest")?
                            .data[0] ^= 1;
                    }
                }
            }
            assert!(
                store.read(digest, ByteRange::FULL).await?.is_none(),
                "{kind}"
            );
            assert!(
                !store
                    .backend
                    .existence
                    .contains_fresh(&digest, clock.wall()),
                "{kind}"
            );
            if matches!(kind, "missing" | "refresh-denied") {
                let mut missing = Vec::new();
                store.find_missing(&[digest], &mut missing).await?;
                assert_eq!(missing, vec![digest]);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn chunked_read_detects_missing_later_chunk_and_assembled_digest_mismatch() -> TestResult
    {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let store = make_cache(&fake, clock, json!({"chunking": "fastcdc"}))
            .await?
            .s3_content_store();
        let bytes = chunk_payload();
        let digest = Digest::from_bytes(&bytes);
        store
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        let mut chunks = manifest_chunks(&fake, &store, digest)?;
        assert!(chunks.len() > 2);
        let removed = fake
            .state
            .lock()
            .objects
            .remove(&store.chunk_key(chunks[1]))
            .ok_or("missing chunk")?;
        let stream = store
            .read(digest, ByteRange::FULL)
            .await?
            .ok_or("missing")?;
        assert!(stream.collect().await.is_err());
        fake.state
            .lock()
            .objects
            .insert(store.chunk_key(chunks[1]), removed);
        chunks.swap(0, 1);
        fake.state
            .lock()
            .objects
            .get_mut(&store.key(digest))
            .ok_or("missing manifest")?
            .data = s3_chunks::encode(digest.size(), &chunks).ok_or("invalid manifest")?;
        let stream = store
            .read(digest, ByteRange::FULL)
            .await?
            .ok_or("missing")?;
        assert!(stream.collect().await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn chunked_reupload_refreshes_expired_chunks() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(2));
        let store = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({"chunking": "fastcdc", "tuning": {"min_remaining_lifetime": "60s"}}),
        )
        .await?
        .s3_content_store();
        let bytes = chunk_payload();
        let digest = Digest::from_bytes(&bytes);
        store
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        let chunks = manifest_chunks(&fake, &store, digest)?;
        clock.advance(Duration::from_mins(1));
        let before = fake.state.lock().put_requests;
        store
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        assert_eq!(fake.state.lock().put_requests - before, 1);
        assert_eq!(fake.state.lock().copy_requests, chunks.len());
        for chunk in chunks {
            assert_eq!(
                fake.state
                    .lock()
                    .objects
                    .get(&store.chunk_key(chunk))
                    .ok_or("missing chunk")?
                    .last_modified,
                clock.wall()
            );
        }
        assert_eq!(
            store
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await?,
            bytes
        );
        Ok(())
    }

    #[tokio::test]
    async fn reused_chunks_bound_existence_expiry() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(2));
        let store = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({"chunking": "fastcdc", "tuning": {"min_remaining_lifetime": "60s", "existence_ttl": "1h"}}),
        )
        .await?
        .s3_content_store();
        let bytes = chunk_payload();
        let digest = Digest::from_bytes(&bytes);
        store
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        clock.advance(Duration::from_secs(20));
        store.write(digest, BlobStream::from_bytes(bytes)).await?;
        assert!(
            store
                .backend
                .existence
                .contains_fresh(&digest, clock.wall())
        );
        clock.advance(Duration::from_secs(40));
        assert!(
            !store
                .backend
                .existence
                .contains_fresh(&digest, clock.wall())
        );
        let mut missing = Vec::new();
        store.find_missing(&[digest], &mut missing).await?;
        assert!(missing.is_empty());
        let chunks = manifest_chunks(&fake, &store, digest)?;
        assert_eq!(fake.state.lock().copy_requests, chunks.len());
        Ok(())
    }

    #[tokio::test]
    async fn chunked_write_does_not_publish_invalid_digest() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let store = make_cache(&fake, clock, json!({"chunking": "fastcdc"}))
            .await?
            .s3_content_store();
        let bytes = chunk_payload();
        let digest = Digest::new([0; 32], u64::try_from(bytes.len())?);
        assert!(
            store
                .write(digest, BlobStream::from_bytes(bytes))
                .await
                .is_err()
        );
        assert!(!fake.state.lock().objects.contains_key(&store.key(digest)));
        Ok(())
    }

    #[test]
    fn chunk_heads_reject_invalid_encoding_and_length() {
        use aws_sdk_s3::operation::head_object::HeadObjectOutput;
        let digest = Digest::from_bytes(b"chunk");
        let valid = HeadObjectOutput::builder().content_length(5).build();
        assert!(valid_chunk_head(&valid, digest));
        let wrong_length = HeadObjectOutput::builder().content_length(4).build();
        assert!(!valid_chunk_head(&wrong_length, digest));
        let bad_metadata = HeadObjectOutput::builder()
            .content_length(5)
            .metadata("gang-encoding", "bad")
            .build();
        assert!(!valid_chunk_head(&bad_metadata, digest));
        let mismatched = HeadObjectOutput::builder()
            .content_length(5)
            .content_encoding("zstd")
            .metadata("gang-encoding", "identity")
            .build();
        assert!(!valid_chunk_head(&mismatched, digest));
    }

    #[tokio::test]
    async fn corrupt_chunks_are_overwritten() -> TestResult {
        for wrong_length in [true, false] {
            let clock = test_clock();
            let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
            let store = make_cache(&fake, clock, json!({"chunking": "fastcdc"}))
                .await?
                .s3_content_store();
            let bytes = chunk_payload();
            let digest = Digest::from_bytes(&bytes);
            store
                .write(digest, BlobStream::from_bytes(bytes.clone()))
                .await?;
            let chunk = manifest_chunks(&fake, &store, digest)?[0];
            {
                let mut state = fake.state.lock();
                let object = state
                    .objects
                    .get_mut(&store.chunk_key(chunk))
                    .ok_or("missing chunk")?;
                if wrong_length {
                    let _ = object.data.pop();
                } else {
                    object.data[0] ^= 1;
                }
            }
            store.invalidate_existence(&[digest]);
            if wrong_length {
                let mut missing = Vec::new();
                store.find_missing(&[digest], &mut missing).await?;
                assert_eq!(missing, vec![digest]);
            } else {
                assert!(store.read(digest, ByteRange::FULL).await?.is_none());
                assert!(store.backend.corrupt_chunks.lock().contains(&chunk));
            }
            store
                .write(digest, BlobStream::from_bytes(bytes.clone()))
                .await?;
            assert!(!store.backend.corrupt_chunks.lock().contains(&chunk));
            assert_eq!(
                store
                    .read(digest, ByteRange::FULL)
                    .await?
                    .ok_or("missing")?
                    .collect()
                    .await?,
                bytes
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn corruption_observed_during_head_forces_chunk_upload() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let store = make_cache(
            &fake,
            clock,
            json!({"chunking": "fastcdc", "tuning": {"multipart_max_concurrent_uploads": 1}}),
        )
        .await?
        .s3_content_store();
        let bytes = chunk_payload();
        let digest = Digest::from_bytes(&bytes);
        store
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        let chunk = manifest_chunks(&fake, &store, digest)?[0];
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(Semaphore::new(0));
        fake.state.lock().chunk_head_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let worker = store.clone();
        let input = bytes.clone();
        let task = tokio::spawn(async move {
            Box::pin(worker.write(digest, BlobStream::from_bytes(input))).await
        });
        tokio::time::timeout(
            Duration::from_secs(5),
            Box::pin(async { started.notified().await }),
        )
        .await?;
        fake.state
            .lock()
            .objects
            .get_mut(&store.chunk_key(chunk))
            .ok_or("missing chunk")?
            .data[0] ^= 1;
        assert!(store.read(digest, ByteRange::FULL).await?.is_none());
        assert!(store.backend.corrupt_chunks.lock().contains(&chunk));
        for index in 0_u32..4096 {
            store.mark_corrupt_chunk(digest, Digest::from_bytes(&index.to_le_bytes()));
        }
        assert!(
            !store.backend.corrupt_chunks.lock().contains(&chunk),
            "evicting the LRU marker while HEAD is in flight must not lose the generation fence"
        );
        fake.state.lock().chunk_head_gate = None;
        release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(5), task).await???;
        assert!(!store.backend.corrupt_chunks.lock().contains(&chunk));
        assert_eq!(
            store
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await?,
            bytes
        );
        Ok(())
    }

    #[tokio::test]
    async fn repair_preserves_same_etag_and_never_deletes_chunk() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let store = make_cache(&fake, clock, json!({"chunking": "fastcdc"}))
            .await?
            .s3_content_store();
        let bytes = chunk_payload();
        let digest = Digest::from_bytes(&bytes);
        store
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        let chunk = manifest_chunks(&fake, &store, digest)?[0];
        let etag = {
            let mut state = fake.state.lock();
            let object = state
                .objects
                .get_mut(&store.chunk_key(chunk))
                .ok_or("missing chunk")?;
            object.encoding = Some("zstd".to_owned());
            object.etag()
        };
        assert!(store.read(digest, ByteRange::FULL).await?.is_none());
        assert!(store.backend.corrupt_chunks.lock().contains(&chunk));
        store
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        {
            let state = fake.state.lock();
            let object = state
                .objects
                .get(&store.chunk_key(chunk))
                .ok_or("deleted repaired chunk")?;
            assert_eq!(object.etag(), etag);
            assert!(object.encoding.is_none());
            assert_eq!(state.chunk_delete_requests, 0);
        }
        assert_eq!(
            store
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await?,
            bytes
        );
        Ok(())
    }

    #[tokio::test]
    async fn corruption_during_put_is_not_cleared() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let store = make_cache(&fake, clock, json!({"chunking": "fastcdc"}))
            .await?
            .s3_content_store();
        let bytes = Bytes::from_static(b"repair me");
        let chunk = Digest::from_bytes(&bytes);
        store.mark_corrupt_chunk(chunk, chunk);
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().put_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let worker = store.clone();
        let task = tokio::spawn(async move { Box::pin(worker.put_chunk(bytes)).await });
        tokio::time::timeout(
            Duration::from_secs(5),
            Box::pin(async { started.notified().await }),
        )
        .await?;
        store.mark_corrupt_chunk(chunk, chunk);
        fake.state.lock().put_gate = None;
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), task).await???;
        assert!(store.backend.corrupt_chunks.lock().contains(&chunk));
        Ok(())
    }

    #[tokio::test]
    async fn chunks_at_half_expiry_are_refreshed() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(2));
        let store = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({"chunking": "fastcdc", "tuning": {"min_remaining_lifetime": "10s"}}),
        )
        .await?
        .s3_content_store();
        let bytes = chunk_payload();
        let digest = Digest::from_bytes(&bytes);
        store
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        let chunks = manifest_chunks(&fake, &store, digest)?;
        clock.advance(Duration::from_mins(1));
        store.write(digest, BlobStream::from_bytes(bytes)).await?;
        for chunk in chunks {
            assert_eq!(
                fake.state
                    .lock()
                    .objects
                    .get(&store.chunk_key(chunk))
                    .ok_or("missing chunk")?
                    .last_modified,
                clock.wall()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn short_lifetime_refreshes_chunks_on_reupload() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_secs(2));
        let store = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({"chunking": "fastcdc", "tuning": {"min_remaining_lifetime": "1s"}}),
        )
        .await?
        .s3_content_store();
        let bytes = chunk_payload();
        let digest = Digest::from_bytes(&bytes);
        store
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        clock.advance(Duration::from_secs(1));
        let before = fake.state.lock().put_requests;
        store.write(digest, BlobStream::from_bytes(bytes)).await?;
        assert_eq!(fake.state.lock().put_requests - before, 1);
        let chunks = manifest_chunks(&fake, &store, digest)?;
        assert_eq!(fake.state.lock().copy_requests, chunks.len());
        Ok(())
    }

    #[tokio::test]
    async fn delayed_chunk_put_expiring_in_flight_fails_closed() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_secs(2));
        let store = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({"chunking": "fastcdc", "tuning": {"min_remaining_lifetime": "1s", "multipart_max_concurrent_uploads": 1}}),
        )
        .await?
        .s3_content_store();
        let bytes = chunk_payload();
        let digest = Digest::from_bytes(&bytes);
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().put_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let worker = store.clone();
        let input = bytes.clone();
        let task = tokio::spawn(async move {
            Box::pin(worker.write(digest, BlobStream::from_bytes(input))).await
        });
        tokio::time::timeout(
            Duration::from_secs(5),
            Box::pin(async { started.notified().await }),
        )
        .await?;
        // FakeS3 stored the chunk with expiration = t0 + 2s before holding the response;
        // advancing 1s leaves 1s remaining (== min_remaining_lifetime), so the write fails closed.
        clock.advance(Duration::from_secs(1));
        fake.state.lock().put_gate = None;
        release.notify_one();
        let result = tokio::time::timeout(Duration::from_secs(5), task).await??;
        assert!(matches!(result, Err(PortError::Config(_))));
        assert!(!fake.state.lock().objects.contains_key(&store.key(digest)));
        Ok(())
    }

    #[tokio::test]
    async fn short_lifetime_refreshes_aged_chunks_before_publication() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_secs(4));
        let store = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({"chunking": "fastcdc", "tuning": {"min_remaining_lifetime": "1s", "multipart_max_concurrent_uploads": 1}}),
        )
        .await?
        .s3_content_store();
        let bytes = chunk_payload();
        let digest = Digest::from_bytes(&bytes);
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().put_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let worker = store.clone();
        let input = bytes.clone();
        let task = tokio::spawn(async move {
            Box::pin(worker.write(digest, BlobStream::from_bytes(input))).await
        });
        tokio::time::timeout(
            Duration::from_secs(5),
            Box::pin(async { started.notified().await }),
        )
        .await?;
        // 2s elapsed out of 4s lifetime: still > 1s min_remaining_lifetime, but at half-life so
        // refresh_dependencies copies the aged chunk before manifest publication.
        clock.advance(Duration::from_secs(2));
        fake.state.lock().put_gate = None;
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), task).await???;
        let chunks = manifest_chunks(&fake, &store, digest)?;
        for chunk in chunks {
            assert_eq!(
                fake.state
                    .lock()
                    .objects
                    .get(&store.chunk_key(chunk))
                    .ok_or("missing chunk")?
                    .last_modified,
                clock.wall()
            );
        }
        assert_eq!(
            store
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await?,
            bytes
        );
        Ok(())
    }

    #[tokio::test]
    async fn slow_upload_refreshes_chunks_before_publishing_manifest() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(2));
        let store = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({"chunking": "fastcdc", "tuning": {"min_remaining_lifetime": "10s"}}),
        )
        .await?
        .s3_content_store();
        let bytes = chunk_payload();
        let original = Digest::from_bytes(&bytes);
        store
            .write(original, BlobStream::from_bytes(bytes.clone()))
            .await?;
        clock.advance(Duration::from_secs(40));
        let mut altered = bytes.to_vec();
        altered.extend_from_slice(&[123; 4096]);
        let altered = Bytes::from(altered);
        let digest = Digest::from_bytes(&altered);
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().put_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let worker = store.clone();
        let task = tokio::spawn(async move {
            Box::pin(worker.write(digest, BlobStream::from_bytes(altered))).await
        });
        tokio::time::timeout(
            Duration::from_secs(5),
            Box::pin(async { started.notified().await }),
        )
        .await?;
        clock.advance(Duration::from_secs(21));
        fake.state.lock().put_gate = None;
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), task).await???;
        let chunks = manifest_chunks(&fake, &store, digest)?;
        for chunk in chunks {
            let expiration = fake
                .state
                .lock()
                .objects
                .get(&store.chunk_key(chunk))
                .ok_or("missing chunk")?
                .expiration
                .ok_or("missing chunk expiration")?;
            assert!(expiration > clock.wall() + Duration::from_mins(1));
        }
        Ok(())
    }

    #[tokio::test]
    async fn old_chunks_refresh_without_configured_expiry() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let store = make_cache(&fake, Arc::clone(&clock), json!({"chunking": "fastcdc"}))
            .await?
            .s3_content_store();
        let bytes = chunk_payload();
        let digest = Digest::from_bytes(&bytes);
        store
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        let chunks = manifest_chunks(&fake, &store, digest)?;
        clock.advance(Duration::from_hours(12));
        store.write(digest, BlobStream::from_bytes(bytes)).await?;
        for chunk in chunks {
            assert_eq!(
                fake.state
                    .lock()
                    .objects
                    .get(&store.chunk_key(chunk))
                    .ok_or("missing chunk")?
                    .last_modified,
                clock.wall()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn the_advertised_small_blob_limit_is_what_the_controller_cache_admits() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        for (tuning, controller_admits) in [
            (json!({}), 256 * 1024),
            (
                json!({"small_blob_cache_bytes": "4MiB", "small_blob_max_bytes": "2MiB"}),
                2 * 1024 * 1024,
            ),
            // The cache holds three quarters of a 1 MiB setting; the limit follows what it holds.
            (
                json!({"small_blob_cache_bytes": "1MiB", "small_blob_max_bytes": "2MiB"}),
                768 * 1024 - 640,
            ),
            (json!({"small_blob_cache_bytes": "0B"}), 0),
            (json!({"small_blob_max_bytes": "0B"}), 0),
        ] {
            let cache = make_cache(&fake, Arc::clone(&clock), json!({"tuning": tuning})).await?;
            assert_eq!(
                cache.controller_content_store()?.small_blob_limit(),
                controller_admits,
                "{tuning}"
            );
            assert_eq!(
                cache.content_store()?.small_blob_limit(),
                0,
                "a worker's own store keeps no small blobs: {tuning}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_misses_of_the_small_cache_share_one_s3_read() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, json!({"chunking": "none"})).await?;
        let bytes = Bytes::from(vec![9; 4096]);
        let digest = Digest::from_bytes(&bytes);
        cache
            .content_store()?
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        // A controller that restarted: it has the blob in S3 and nothing in its cache.
        let cold = cache.controller_content_store()?;
        let before = fake.state.lock().get_requests;

        let reads = futures::future::join_all((0..20).map(|_| cold.read(digest, ByteRange::FULL)));
        for read in reads.await {
            assert_eq!(read?.ok_or("missing")?.collect().await?, bytes);
        }

        assert_eq!(
            fake.state.lock().get_requests - before,
            1,
            "twenty callers, one GET"
        );
        Ok(())
    }

    /// What a worker's relayed read finds after a client uploaded the blob: `ByteStream.Write`
    /// makes one `write` on the store (`reapi_bytestream.rs`, a whole upload), the store makes one
    /// PUT and keeps the blob, and the `BatchReadBlobs` that follows is answered from memory.
    #[tokio::test]
    async fn a_blob_uploaded_through_the_controller_is_served_to_the_relay_without_a_get()
    -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, json!({"chunking": "none"})).await?;
        let controller = cache.controller_content_store()?;
        let bytes = Bytes::from(vec![5; 16 * 1024]);
        let digest = Digest::from_bytes(&bytes);
        let (puts, gets, heads) = {
            let state = fake.state.lock();
            (state.put_requests, state.get_requests, state.head_requests)
        };

        controller
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        assert_eq!(fake.state.lock().put_requests - puts, 1, "one PUT");
        assert!(
            controller.knows_present(&digest),
            "known, so a second upload makes no request"
        );
        assert!(controller.small_blob_limit() >= digest.size());

        let served = controller
            .read(digest, ByteRange::FULL)
            .await?
            .ok_or("missing")?
            .collect()
            .await?;

        assert_eq!(served, bytes);
        let state = fake.state.lock();
        assert_eq!(state.get_requests, gets, "served from the small-blob cache");
        assert_eq!(state.head_requests, heads);
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_miss_is_one_failure_shared_by_every_caller_that_joined_it() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, json!({"chunking": "none"})).await?;
        let bytes = Bytes::from(vec![9; 4096]);
        let digest = Digest::from_bytes(&bytes);
        cache
            .content_store()?
            .write(digest, BlobStream::from_bytes(bytes))
            .await?;
        let cold = cache.controller_content_store()?;
        // The object in S3 no longer hashes to its name.
        let key = cold.key(digest);
        fake.state
            .lock()
            .objects
            .get_mut(&key)
            .ok_or("object stored")?
            .data[0] ^= 0xff;
        let before = fake.state.lock().get_requests;

        let reads = futures::future::join_all((0..10).map(|_| cold.read(digest, ByteRange::FULL)));
        for read in reads.await {
            assert!(
                read.is_err(),
                "a blob that does not hash to its name is an error"
            );
        }

        assert_eq!(
            fake.state.lock().get_requests - before,
            1,
            "ten callers, one GET, one failure"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_fill_finishes_and_warms_the_cache_when_its_caller_has_gone() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, Arc::clone(&clock), json!({"chunking": "none"})).await?;
        let bytes = Bytes::from(vec![9; 4096]);
        let digest = Digest::from_bytes(&bytes);
        cache
            .content_store()?
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        let cold = cache.controller_content_store()?;
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().get_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let caller = {
            let store = cold.clone();
            tokio::spawn(async move { store.read(digest, ByteRange::FULL).await })
        };
        tokio::time::timeout(Duration::from_secs(5), started.notified()).await?;

        // A worker whose hedged read S3 won drops its call while the controller's read is in flight.
        caller.abort();
        fake.state.lock().get_gate = None;
        release.notify_one();

        let small = cold
            .small
            .clone()
            .ok_or("the controller keeps small blobs")?;
        tokio::time::timeout(Duration::from_secs(5), async {
            while small.get(&digest, clock.wall()).is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn without_fill_budget_a_caller_reads_for_itself() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        // A cache of 8 KiB gives the fills 2 KiB: not enough for a 4 KiB blob.
        let cache = make_cache(
            &fake,
            clock,
            json!({"chunking": "none", "tuning": {"small_blob_cache_bytes": "8KiB"}}),
        )
        .await?;
        let bytes = Bytes::from(vec![9; 4096]);
        let digest = Digest::from_bytes(&bytes);
        cache
            .content_store()?
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        let cold = cache.controller_content_store()?;
        let before = fake.state.lock().get_requests;

        let reads = futures::future::join_all((0..3).map(|_| cold.read(digest, ByteRange::FULL)));
        for read in reads.await {
            assert_eq!(read?.ok_or("missing")?.collect().await?, bytes);
        }

        assert!(
            fake.state.lock().get_requests - before > 1,
            "no budget, no shared read"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_read_after_an_invalidation_does_not_join_the_read_in_flight() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, json!({"chunking": "none"})).await?;
        let bytes = Bytes::from(vec![9; 4096]);
        let digest = Digest::from_bytes(&bytes);
        cache
            .content_store()?
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        let cold = cache.controller_content_store()?;
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().get_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let first = {
            let store = cold.clone();
            tokio::spawn(async move { store.read(digest, ByteRange::FULL).await })
        };
        tokio::time::timeout(Duration::from_secs(5), started.notified()).await?;

        cold.invalidate_existence(&[digest]);
        let second = {
            let store = cold.clone();
            tokio::spawn(async move { store.read(digest, ByteRange::FULL).await })
        };
        // A read that began before the invalidation must not answer for one that began after it.
        tokio::time::timeout(Duration::from_secs(5), started.notified()).await?;
        fake.state.lock().get_gate = None;
        release.notify_waiters();
        release.notify_one();
        release.notify_one();

        for read in [first, second] {
            let stream = tokio::time::timeout(Duration::from_secs(5), read)
                .await???
                .ok_or("blob present")?;
            assert_eq!(stream.collect().await?, bytes);
        }
        Ok(())
    }

    #[tokio::test]
    async fn large_whole_blob_uses_configured_small_cache() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, json!({"chunking": "none", "tuning": {"small_blob_cache_bytes": "4MiB", "small_blob_max_bytes": "2MiB"}})).await?;
        let store = cache.controller_content_store()?;
        let bytes = Bytes::from(vec![42; 1536 * 1024]);
        let digest = Digest::from_bytes(&bytes);
        store
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        store.invalidate_existence(&[digest]);
        assert_eq!(
            store
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await?,
            bytes
        );
        let before = fake.state.lock().get_requests;
        assert_eq!(
            store
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await?,
            bytes
        );
        assert_eq!(fake.state.lock().get_requests, before);
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_chunked_heads_share_one_limit() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let store = make_cache(
            &fake,
            clock,
            json!({"chunking": "fastcdc", "tuning": {"head_concurrency": 3}}),
        )
        .await?
        .s3_content_store();
        let payload = chunk_payload();
        let mut digests = Vec::new();
        for byte in 0..4_u8 {
            let mut bytes = vec![byte; 4096];
            bytes.extend_from_slice(&payload);
            let bytes = Bytes::from(bytes);
            let digest = Digest::from_bytes(&bytes);
            store.write(digest, BlobStream::from_bytes(bytes)).await?;
            digests.push(digest);
        }
        store.invalidate_existence(&digests);
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(Semaphore::new(0));
        let in_flight = Arc::clone(&fake.state.lock().in_flight_heads);
        let maximum = Arc::clone(&fake.state.lock().max_concurrent_heads);
        maximum.store(0, Ordering::SeqCst);
        fake.state.lock().chunk_head_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let worker = store.clone();
        let task = tokio::spawn(async move {
            let mut missing = Vec::new();
            Box::pin(worker.find_missing(&digests, &mut missing)).await?;
            Ok::<_, PortError>(missing)
        });
        tokio::time::timeout(
            Duration::from_secs(5),
            Box::pin(async {
                loop {
                    let notified = started.notified();
                    if in_flight.load(Ordering::SeqCst) >= 3 {
                        break;
                    }
                    notified.await;
                }
            }),
        )
        .await?;
        fake.state.lock().chunk_head_gate = None;
        release.add_permits(3);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), task)
                .await???
                .is_empty()
        );
        assert!(maximum.load(Ordering::SeqCst) <= 3);
        Ok(())
    }

    #[tokio::test]
    async fn chunking_bypasses_small_blobs() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let store = make_cache(&fake, clock, json!({"chunking": "fastcdc"}))
            .await?
            .s3_content_store();
        let bytes = Bytes::from(vec![42; usize::try_from(CHUNK_THRESHOLD)? - 1]);
        let digest = Digest::from_bytes(&bytes);
        store
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        assert!(
            fake.state
                .lock()
                .objects
                .get(&store.key(digest))
                .ok_or("missing")?
                .format
                .is_none()
        );
        assert_eq!(
            store
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await?,
            bytes
        );
        Ok(())
    }

    #[test]
    fn key_layout_matches_v039_nativelink_keys() -> TestResult {
        let digest = Digest::from_bytes(b"key-parity-payload");
        let nativelink_digest_key = {
            let mut s = String::with_capacity(64 + 1 + 20);
            for byte in digest.hash() {
                let _ = write!(s, "{byte:02x}");
            }
            let _ = write!(s, "-{}", digest.size());
            s
        };

        for prefix in ["", "gang/", "org/team/"] {
            let config_json = json!({
                "region": "us-east-1",
                "bucket": "example-bucket",
                "key_prefix": prefix,
            });
            let cache = S3Cache::build(serde_json::from_value(config_json)?, &context())?;

            let cas_store = cache.content_store()?;
            assert_eq!(
                cas_store.key(digest),
                format!("{prefix}cas/{nativelink_digest_key}")
            );

            let ac_store = cache.action_store()?;
            assert_eq!(
                ac_store.key(digest),
                format!("{prefix}ac/{nativelink_digest_key}")
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn compressed_cas_interoperates_with_uncompressed_configuration() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let compressed = make_cache(&fake, Arc::clone(&clock), json!({"compression": "zstd"}))
            .await?
            .s3_content_store();
        let raw = make_cache(&fake, Arc::clone(&clock), json!({}))
            .await?
            .s3_content_store();
        let original = Bytes::from(vec![42; 4096]);
        let digest = Digest::from_bytes(&original);
        raw.write(digest, BlobStream::from_bytes(original.clone()))
            .await?;
        assert_eq!(
            compressed
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing raw")?
                .collect()
                .await?,
            original
        );
        let mut missing = Vec::new();
        compressed.find_missing(&[digest], &mut missing).await?;
        assert!(missing.is_empty());
        compressed
            .write(digest, BlobStream::from_bytes(original.clone()))
            .await?;
        assert_eq!(
            fake.state
                .lock()
                .objects
                .get(&compressed.key(digest))
                .and_then(|o| o.encoding.as_deref()),
            Some("zstd")
        );
        assert_eq!(
            raw.read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing compressed")?
                .collect()
                .await?,
            original
        );
        raw.invalidate_existence(&[digest]);
        raw.find_missing(&[digest], &mut missing).await?;
        assert!(missing.is_empty());
        let range = ByteRange {
            offset: 3000,
            limit: NonZeroU64::new(123),
        };
        let result = raw.read(digest, range).await?.ok_or("missing range")?;
        assert_eq!(result.size, 123);
        assert_eq!(result.collect().await?.as_ref(), &original[3000..3123]);
        Ok(())
    }

    #[tokio::test]
    async fn partial_reads_use_range_and_retry_compressed_responses() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let raw = make_cache(&fake, Arc::clone(&clock), json!({}))
            .await?
            .s3_content_store();
        let compressed = make_cache(&fake, clock, json!({"compression": "zstd"}))
            .await?
            .s3_content_store();
        let payload = Bytes::from(vec![42; 4096]);
        let digest = Digest::from_bytes(&payload);
        let range = ByteRange {
            offset: 1,
            limit: NonZeroU64::new(5),
        };
        raw.write(digest, BlobStream::from_bytes(payload.clone()))
            .await?;
        let before = fake.state.lock().get_requests;
        assert_eq!(
            raw.read(digest, range)
                .await?
                .ok_or("missing")?
                .collect()
                .await?
                .as_ref(),
            &payload[1..6]
        );
        assert_eq!(fake.state.lock().get_requests - before, 1);
        compressed
            .write(digest, BlobStream::from_bytes(payload.clone()))
            .await?;
        let before = fake.state.lock().get_requests;
        let result = raw.read(digest, range).await?.ok_or("missing")?;
        assert_eq!(result.size, 5);
        assert_eq!(result.collect().await?.as_ref(), &payload[1..6]);
        assert_eq!(fake.state.lock().get_requests - before, 2);
        Ok(())
    }

    #[tokio::test]
    async fn unknown_content_encoding_is_rejected() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let content = make_cache(&fake, Arc::clone(&clock), json!({}))
            .await?
            .s3_content_store();
        let bytes = Bytes::from_static(b"payload");
        let digest = Digest::from_bytes(&bytes);
        content.write(digest, BlobStream::from_bytes(bytes)).await?;
        fake.state
            .lock()
            .objects
            .get_mut(&content.key(digest))
            .ok_or("missing")?
            .encoding = Some("gzip".to_owned());
        assert!(matches!(
            content.read(digest, ByteRange::FULL).await,
            Err(PortError::Rejected {
                reason: Rejection::DigestMismatch,
                ..
            })
        ));
        assert!(
            !content
                .backend
                .existence
                .contains_fresh(&digest, clock.wall())
        );
        Ok(())
    }

    #[tokio::test]
    async fn ranged_retry_handles_deleted_or_replaced_object() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let content = make_cache(&fake, Arc::clone(&clock), json!({"compression": "zstd"}))
            .await?
            .s3_content_store();
        let payload = Bytes::from(vec![42; 4096]);
        let digest = Digest::from_bytes(&payload);
        let range = ByteRange {
            offset: 1,
            limit: NonZeroU64::new(5),
        };
        for offset in [1, 3000] {
            content
                .write(digest, BlobStream::from_bytes(payload.clone()))
                .await?;
            fake.state.lock().after_range = Some(RangeReplacement::Remove);
            assert!(
                content
                    .read(digest, ByteRange { offset, ..range })
                    .await?
                    .is_none()
            );
            assert!(
                !content
                    .backend
                    .existence
                    .contains_fresh(&digest, clock.wall())
            );
        }
        content
            .write(digest, BlobStream::from_bytes(payload.clone()))
            .await?;
        fake.state.lock().after_range = Some(RangeReplacement::Replace(StoredObject {
            format: None,
            data: payload.to_vec(),
            last_modified: clock.wall(),
            expiration: None,
            encoding: None,
            metadata: HeaderMap::new(),
        }));
        let blob = content.read(digest, range).await?.ok_or("missing")?;
        assert_eq!(blob.size, 5);
        assert_eq!(blob.collect().await?.as_ref(), &payload[1..6]);
        Ok(())
    }

    #[tokio::test]
    async fn compressed_cas_rejects_corrupt_frames_and_bombs() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let content = make_cache(&fake, Arc::clone(&clock), json!({"compression": "zstd"}))
            .await?
            .s3_content_store();
        let payload = Bytes::from(vec![7; 1024]);
        let digest = Digest::from_bytes(&payload);
        let valid = compress_zstd(&payload, DEFAULT_ZSTD_LEVEL)?;
        for bad in [
            Bytes::from_static(b"invalid"),
            valid.slice(..valid.len() - 1),
            compress_zstd(&vec![7; 2048], DEFAULT_ZSTD_LEVEL)?,
            compress_zstd(&vec![8; 1024], DEFAULT_ZSTD_LEVEL)?,
        ] {
            content
                .write(digest, BlobStream::from_bytes(payload.clone()))
                .await?;
            fake.state
                .lock()
                .objects
                .get_mut(&content.key(digest))
                .ok_or("missing")?
                .data = bad.to_vec();
            let error = content
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await
                .err()
                .ok_or("expected mismatch")?;
            assert!(matches!(
                error,
                PortError::Rejected {
                    reason: Rejection::DigestMismatch,
                    ..
                }
            ));
            assert!(
                !content
                    .backend
                    .existence
                    .contains_fresh(&digest, clock.wall())
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn compressed_cas_checks_trailing_and_concatenated_frames() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let content = make_cache(&fake, Arc::clone(&clock), json!({"compression": "zstd"}))
            .await?
            .s3_content_store();
        let payload = Bytes::from(vec![7; 1024]);
        let digest = Digest::from_bytes(&payload);
        content
            .write(digest, BlobStream::from_bytes(payload.clone()))
            .await?;
        let mut encoded = compress_zstd(&payload, DEFAULT_ZSTD_LEVEL)?.to_vec();
        encoded.extend_from_slice(b"garbage");
        fake.state
            .lock()
            .objects
            .get_mut(&content.key(digest))
            .ok_or("missing")?
            .data = encoded;
        let error = content
            .read(digest, ByteRange::FULL)
            .await?
            .ok_or("missing")?
            .collect()
            .await
            .err()
            .ok_or("expected mismatch")?;
        assert!(matches!(
            error,
            PortError::Rejected {
                reason: Rejection::DigestMismatch,
                ..
            }
        ));
        assert!(
            !content
                .backend
                .existence
                .contains_fresh(&digest, clock.wall())
        );
        let mut encoded = compress_zstd(&payload[..512], DEFAULT_ZSTD_LEVEL)?.to_vec();
        encoded.extend_from_slice(&compress_zstd(&payload[512..], DEFAULT_ZSTD_LEVEL)?);
        fake.state
            .lock()
            .objects
            .get_mut(&content.key(digest))
            .ok_or("missing")?
            .data = encoded;
        assert_eq!(
            content
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await?,
            payload
        );
        Ok(())
    }

    #[tokio::test]
    async fn incompressible_small_blob_is_stored_raw() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let content = make_cache(&fake, clock, json!({"compression": "zstd"}))
            .await?
            .s3_content_store();
        let mut state = 1_u32;
        let bytes: Vec<u8> = (0..4096)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state.to_le_bytes()[0]
            })
            .collect();
        let digest = Digest::from_bytes(&bytes);
        content
            .write(digest, BlobStream::from_bytes(Bytes::from(bytes.clone())))
            .await?;
        let guard = fake.state.lock();
        let object = guard.objects.get(&content.key(digest)).ok_or("missing")?;
        assert!(object.encoding.is_none());
        assert_eq!(object.data, bytes);
        Ok(())
    }

    #[tokio::test]
    async fn compressed_large_object_uses_single_put_when_small_after_encoding() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let content = make_cache(&fake, clock, json!({"compression": "zstd"}))
            .await?
            .s3_content_store();
        let payload = Bytes::from(vec![19; 5 * 1024 * 1024 + 1]);
        let digest = Digest::from_bytes(&payload);
        content
            .write(digest, BlobStream::from_bytes(payload.clone()))
            .await?;
        assert_eq!(fake.state.lock().create_multipart_requests, 0);
        assert_eq!(
            content
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await?,
            payload
        );
        Ok(())
    }

    #[tokio::test]
    async fn compressed_large_object_uses_multipart_when_needed() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let content = make_cache(&fake, clock, json!({"compression": "zstd"}))
            .await?
            .s3_content_store();
        let mut state = 1_u32;
        let bytes: Vec<u8> = (0..(5 * 1024 * 1024 + 65536))
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state.to_le_bytes()[0]
            })
            .collect();
        let digest = Digest::from_bytes(&bytes);
        content
            .write(digest, BlobStream::from_bytes(Bytes::from(bytes.clone())))
            .await?;
        assert_eq!(fake.state.lock().create_multipart_requests, 1);
        assert!(
            fake.state
                .lock()
                .objects
                .get(&content.key(digest))
                .ok_or("missing")?
                .encoding
                .is_none()
        );
        assert_eq!(
            content
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await?
                .as_ref(),
            bytes
        );
        Ok(())
    }

    #[tokio::test]
    async fn content_and_action_stores_satisfy_contracts() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, json!({})).await?;

        let content = cache.s3_content_store();
        assert!(content.usage().is_none());
        content_store_contract(&content).await?;

        let ac = cache.s3_action_store();
        assert!(ac.usage().is_none());
        action_store_contract(&ac).await?;
        Ok(())
    }

    #[tokio::test]
    async fn full_read_detects_corrupted_s3_object_and_invalidates_existence() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
        let content = cache.s3_content_store();

        let payload = b"original-valid-payload";
        let digest = Digest::from_bytes(payload);
        content
            .write(digest, BlobStream::from_bytes(Bytes::from_static(payload)))
            .await?;

        // Corrupt bytes in S3 with identical byte length.
        let key = content.key(digest);
        {
            let mut guard = fake.state.lock();
            let obj = guard.objects.get_mut(&key).ok_or("stored object missing")?;
            obj.data[0] ^= 0xff;
        }

        // Full read streams and fails with Rejection::DigestMismatch.
        let stream = content
            .read(digest, ByteRange::FULL)
            .await?
            .ok_or("corrupted object is still returned before stream verification")?;
        let err = stream
            .collect()
            .await
            .err()
            .ok_or("corrupted stream unexpectedly succeeded")?;
        assert!(matches!(
            err,
            PortError::Rejected {
                reason: Rejection::DigestMismatch,
                ..
            }
        ));

        // Corrupt length is also caught immediately on full read.
        {
            let mut guard = fake.state.lock();
            let obj = guard.objects.get_mut(&key).ok_or("stored object missing")?;
            obj.data.pop();
        }
        let err = content
            .read(digest, ByteRange::FULL)
            .await
            .err()
            .ok_or("truncated object unexpectedly succeeded")?;
        assert!(matches!(
            err,
            PortError::Rejected {
                reason: Rejection::DigestMismatch,
                ..
            }
        ));

        // Existence cache was invalidated so find_missing hits S3 again and sees length mismatch -> missing.
        let mut missing = Vec::new();
        content.find_missing(&[digest], &mut missing).await?;
        assert_eq!(missing, vec![digest]);
        Ok(())
    }

    /// Holds the first PUT of an upload at the fake, and returns once it is held with the
    /// upload parked behind it. What the upload has reserved by then is what it holds.
    async fn park_at_first_put(
        fake: &FakeS3,
        write: &mut (impl Future<Output = Result<(), PortError>> + Unpin),
    ) -> Result<Arc<tokio::sync::Notify>, Box<dyn std::error::Error>> {
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().put_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        tokio::time::timeout(Duration::from_mins(2), async {
            tokio::select! {
                result = write => Err(format!("the upload ended before a PUT was held: {result:?}")),
                () = started.notified() => Ok(()),
            }
        })
        .await??;
        fake.state.lock().put_gate = None;
        Ok(release)
    }

    const UPLOAD_BUDGET: u64 = 70 * 1024 * 1024;

    fn upload_tuning(extra: Value) -> Value {
        let mut tuning = json!({
            "upload_buffer_bytes": "70MiB",
            "multipart_max_concurrent_uploads": 1,
        });
        if let (Some(base), Value::Object(extra)) = (tuning.as_object_mut(), extra) {
            base.extend(extra);
        }
        tuning
    }

    fn noise(len: usize) -> Bytes {
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        Bytes::from(
            (0..len)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state.to_le_bytes()[0]
                })
                .collect::<Vec<u8>>(),
        )
    }

    /// Writes `payload` through a cache with `config`, parks the upload at its first PUT, and
    /// returns the bytes of the upload budget it holds there.
    async fn held_at_first_put(
        config: Value,
        payload: Bytes,
    ) -> Result<u64, Box<dyn std::error::Error>> {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, config).await?;
        let content = cache.controller_content_store()?;
        let digest = Digest::from_bytes(&payload);
        let mut write = Box::pin(content.write(digest, BlobStream::from_bytes(payload)));
        let release = park_at_first_put(&fake, &mut write).await?;
        let held = UPLOAD_BUDGET - content.backend.uploads.available();
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(30), write).await??;
        assert_eq!(
            content.backend.uploads.available(),
            UPLOAD_BUDGET,
            "every share of the budget must come back"
        );
        Ok(held)
    }

    const MIB_BYTES: u64 = 1024 * 1024;

    /// What the list of `parts` completed parts is charged: 418 B each (a 272 B `CompletedPart`,
    /// a 130 B entity tag at its longest and 16 B of allocator), in whole KiB.
    fn list_of(parts: u64) -> u64 {
        (parts * 418).div_ceil(1024) * 1024
    }

    /// A single request holds the blob and, when compressing, the zstd copy and context: the bound
    /// `ZSTD_COMPRESSBOUND(n)` = n + n/256 for n of 128 KiB or more, here 3 MiB + 12 KiB, and the
    /// 2 MiB the sizes assume of a one-shot context.
    #[tokio::test]
    async fn a_single_request_holds_the_blob_and_its_compressed_copy() -> TestResult {
        let payload = noise(3 * 1024 * 1024);
        let plain =
            held_at_first_put(json!({"tuning": upload_tuning(json!({}))}), payload.clone()).await?;
        assert_eq!(plain, 3 * MIB_BYTES);
        let compressing = held_at_first_put(
            json!({"compression": "zstd", "tuning": upload_tuning(json!({}))}),
            payload,
        )
        .await?;
        assert_eq!(
            compressing,
            3 * MIB_BYTES + (3 * MIB_BYTES + 12 * 1024) + 2 * MIB_BYTES
        );
        Ok(())
    }

    /// A small blob is first collected in a buffer of its own, then copied for the request.
    #[tokio::test]
    async fn a_small_blob_holds_its_collection_buffer_and_the_request_copy() -> TestResult {
        let held = held_at_first_put(
            json!({"tuning": upload_tuning(json!({"small_blob_max_bytes": "64KiB"}))}),
            noise(40 * 1024),
        )
        .await?;
        assert_eq!(held, 2 * 40 * 1024);
        Ok(())
    }

    /// A 5 MiB blob in 2 MiB chunks: the chunker's buffer, grown by doubling to 4 MiB, and the
    /// two chunks awaiting upload (the upload concurrency plus the last), 2 x 4 MiB, and the
    /// bookkeeping of the manifest: 41 entries at most, in 64 buckets, worked out by hand to
    /// 1 640 B of vector, 2 624 B of set, 4 672 B of freshness map and 1 496 B of manifest.
    #[tokio::test]
    async fn a_chunked_upload_holds_the_chunker_and_its_pending_chunks() -> TestResult {
        let held = held_at_first_put(
            json!({"chunking": "fastcdc", "tuning": upload_tuning(json!({}))}),
            noise(5 * 1024 * 1024),
        )
        .await?;
        // The budget counts in units of 1 KiB: 12 593 344 B rounds up to 12 299 of them.
        assert_eq!(held, 12_299 * 1024);
        Ok(())
    }

    /// A multipart upload takes the shares of two parts and of its list of eight completed parts
    /// when it starts, one part being sent and one being filled, and holds no more: with one part
    /// in flight at a time, it waits for its own part, never for budget.
    #[tokio::test]
    async fn a_multipart_upload_holds_every_part_it_has_assembled() -> TestResult {
        let held = held_at_first_put(
            json!({"tuning": upload_tuning(json!({}))}),
            noise(8 * 5 * 1024 * 1024),
        )
        .await?;
        assert_eq!(held, 2 * 5 * MIB_BYTES + list_of(8));
        Ok(())
    }

    /// A sampled compressed upload takes the sample (5 MiB), the streaming compressor (4 MiB), two
    /// 5 MiB parts and the list of its four completed parts when it starts. Once the sample is
    /// compressed and its share released, it holds the compressor, the parts and the list, 14 MiB
    /// and a bit, for the rest of the upload.
    #[tokio::test]
    async fn a_compressed_multipart_upload_holds_its_compressor_and_two_parts() -> TestResult {
        let held = held_at_first_put(
            json!({"compression": "zstd", "tuning": upload_tuning(json!({}))}),
            compressible_then_random(),
        )
        .await?;
        assert_eq!(held, STREAM_ZSTD_CONTEXT + 2 * 5 * MIB_BYTES + list_of(4));
        Ok(())
    }

    /// An upload that does not fit beside what others hold waits for it instead of allocating,
    /// sends nothing meanwhile, and finishes once the budget is given back.
    #[tokio::test]
    async fn an_upload_that_does_not_fit_waits_for_the_budget_others_hold() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(
            &fake,
            clock,
            json!({"chunking": "fastcdc", "tuning": upload_tuning(json!({}))}),
        )
        .await?;
        let content = cache.s3_content_store();
        // What a 5 MiB chunked upload holds is 12 MiB and change; leave it 8 MiB.
        let others = content
            .backend
            .uploads
            .reserve(UPLOAD_BUDGET - 8 * MIB_BYTES)
            .await?;
        let payload = noise(5 * 1024 * 1024);
        let digest = Digest::from_bytes(&payload);
        let mut write = Box::pin(content.write(digest, BlobStream::from_bytes(payload)));
        for _ in 0..50 {
            assert!(
                futures::poll!(write.as_mut()).is_pending(),
                "the upload must wait for the budget others hold"
            );
            tokio::task::yield_now().await;
        }
        assert_eq!(
            fake.state.lock().put_requests,
            0,
            "the waiting upload must not have sent anything"
        );
        drop(others);
        tokio::time::timeout(Duration::from_mins(1), write).await??;
        assert_eq!(content.backend.uploads.available(), UPLOAD_BUDGET);
        Ok(())
    }

    /// A blob whose bytes arrive when the test sends them.
    fn fed(size: u64) -> (tokio::sync::mpsc::UnboundedSender<Bytes>, BlobStream) {
        let (feed, received) = tokio::sync::mpsc::unbounded_channel::<Bytes>();
        let chunks = stream::unfold(received, |mut received| async move {
            received.recv().await.map(|chunk| (Ok(chunk), received))
        });
        (
            feed,
            BlobStream {
                size,
                chunks: Box::pin(chunks),
            },
        )
    }

    /// Waits, with a hard deadline and without sleeping, until `done` holds, polling `work` so that
    /// the uploads under test run.
    ///
    /// The budget tests do not pause the clock: the fake S3 is a real loopback server and the SDK
    /// has operation timeouts, so an idle runtime waiting on a socket would jump time and fire them.
    /// What they wait for is a state (a PUT held, a share taken), reached by yielding, and the
    /// 30 s and 60 s deadlines only end a hang.
    async fn drive_until<T>(
        work: &mut (impl Future<Output = T> + Unpin),
        mut done: impl FnMut() -> bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        tokio::time::timeout(Duration::from_secs(30), async {
            while !done() {
                tokio::select! {
                    biased;
                    _ = &mut *work => return Err("the uploads ended before the condition held"),
                    () = tokio::task::yield_now() => {}
                }
            }
            Ok(())
        })
        .await??;
        Ok(())
    }

    /// An upload's parts are charged when it starts, not when they are sent. Seven uploads each
    /// stall in the middle of their first part; the budget funds six uploads of two 5 MiB parts
    /// and a list, so six hold it. The seventh is queued: the budget hands it the permits that
    /// come free, but it holds no memory and does not start. A charge taken only when a part is
    /// sent would leave the whole budget free here.
    #[tokio::test]
    async fn parts_take_their_budget_when_assembly_begins() -> TestResult {
        const UPLOADS: u8 = 7;
        const BLOB: usize = 6 * 1024 * 1024;
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, json!({"tuning": upload_tuning(json!({}))})).await?;
        let content = cache.s3_content_store();
        let mut feeds = Vec::new();
        let mut writes = Vec::new();
        for fill in 1..=UPLOADS {
            let payload = Bytes::from(vec![fill; BLOB]);
            let (feed, body) = fed(BLOB as u64);
            feed.send(payload.slice(..1024 * 1024))?;
            writes.push(content.write(Digest::from_bytes(&payload), body));
            feeds.push((feed, payload));
        }
        let mut all = Box::pin(futures::future::join_all(writes));

        // The seventh is queued, receiving the permits that are free, so the budget reads empty
        // while only six uploads have begun.
        drive_until(&mut all, || {
            fake.state.lock().create_multipart_requests == 6
                && content.backend.uploads.available() == 0
        })
        .await?;
        for _ in 0..50 {
            tokio::task::yield_now().await;
            assert!(futures::poll!(all.as_mut()).is_pending());
        }
        assert_eq!(fake.state.lock().create_multipart_requests, 6);
        assert_eq!(fake.state.lock().upload_part_requests, 0);

        for (feed, payload) in feeds {
            feed.send(payload.slice(1024 * 1024..))?;
        }
        let results = tokio::time::timeout(Duration::from_mins(1), all).await?;
        for result in results {
            result?;
        }
        assert_eq!(
            fake.state.lock().upload_part_requests,
            2 * usize::from(UPLOADS)
        );
        assert_eq!(content.backend.uploads.available(), UPLOAD_BUDGET);
        Ok(())
    }

    /// The streaming compressor lives as long as a compressed multipart upload, so its share of
    /// the budget stays held, with the two parts', after the sample's is released: 4 + 2 x 5 MiB.
    /// Dropping the compressor's share, or keeping the sample's, gives another figure.
    #[tokio::test]
    async fn a_compressed_multipart_upload_keeps_its_compressor_charged() -> TestResult {
        const MIB_: u64 = 1024 * 1024;
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(
            &fake,
            clock,
            json!({"compression": "zstd", "tuning": upload_tuning(json!({}))}),
        )
        .await?;
        let content = cache.s3_content_store();
        // A sample that compresses, then bytes that do not: the compressed bytes overflow the
        // first part by about 1 MiB, which is copied into a second part.
        let mut bytes = vec![0_u8; 5 * 1024 * 1024];
        bytes.extend_from_slice(&noise(6 * 1024 * 1024));
        let payload = Bytes::from(bytes);
        let (feed, body) = fed(payload.len() as u64);
        feed.send(payload.clone())?;
        let mut write = Box::pin(content.write(Digest::from_bytes(&payload), body));

        let held = || UPLOAD_BUDGET - content.backend.uploads.available();
        drive_until(&mut write, || {
            fake.state.lock().upload_part_requests == 1
                && held() == STREAM_ZSTD_CONTEXT + 2 * 5 * MIB_ + list_of(3)
        })
        .await?;

        drop(feed);
        tokio::time::timeout(Duration::from_mins(1), write).await??;
        assert_eq!(content.backend.uploads.available(), UPLOAD_BUDGET);
        Ok(())
    }

    /// Parallelism beyond the two shares an upload starts with comes only from budget that is
    /// free when a buffer is needed, never from waiting, and goes back as parts land. At three
    /// parts in flight an upload holds at most four buffers, and when its parts have landed it is
    /// back on two shares. Without the extra buffers the peak is never reached; if surplus shares
    /// were kept, the end state would hold four.
    #[tokio::test]
    async fn extra_parallelism_is_taken_only_from_free_budget_and_given_back() -> TestResult {
        const MIB_: usize = 1024 * 1024;
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(
            &fake,
            clock,
            json!({"tuning": upload_tuning(json!({
                "upload_buffer_bytes": "140MiB", "multipart_max_concurrent_uploads": 3,
            }))}),
        )
        .await?;
        let content = cache.s3_content_store();
        let idle = content.backend.uploads.available();
        let held = || idle - content.backend.uploads.available();
        let payload = noise(21 * MIB_);
        let (feed, body) = fed(payload.len() as u64);
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().put_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        for range in [0..5, 5..10, 10..15, 15..16] {
            feed.send(payload.slice(range.start * MIB_..range.end * MIB_))?;
        }
        let mut write = Box::pin(content.write(Digest::from_bytes(&payload), body));

        // Three parts in flight, held at the fake, and a fourth being filled: two shares it started
        // with and two it found free.
        let five_parts = list_of(5);
        drive_until(&mut write, || {
            fake.state.lock().upload_part_requests == 3
                && held() == 4 * 5 * MIB_ as u64 + five_parts
        })
        .await?;

        // The parts land: the extra shares go back, and the upload is on its two.
        fake.state.lock().put_gate = None;
        for _ in 0..3 {
            release.notify_one();
        }
        drive_until(&mut write, || held() == 2 * 5 * MIB_ as u64 + five_parts).await?;

        feed.send(payload.slice(16 * MIB_..))?;
        drop(feed);
        tokio::time::timeout(Duration::from_mins(1), write).await??;
        assert_eq!(fake.state.lock().upload_part_requests, 5);
        assert_eq!(
            fake.state.lock().max_concurrent_parts,
            3,
            "the parts in flight reach the concurrency and no more"
        );
        assert_eq!(content.backend.uploads.available(), idle);
        Ok(())
    }

    /// The compressed length of `zeros` zero bytes and then the first `noise_len` bytes of
    /// `noise`, as the upload's own compressor makes it.
    fn compressed_length(zeros: usize, noise_bytes: &[u8]) -> Result<usize, PortError> {
        let mut compressor = ZstdCompressor::new(DEFAULT_ZSTD_LEVEL)?;
        let mut buffer = vec![0_u8; 64 * 1024];
        let mut total = 0;
        for part in [&vec![0_u8; zeros][..], noise_bytes] {
            let mut rest = part;
            while !rest.is_empty() {
                total += compressor.compress(&mut rest, &mut buffer)?;
            }
        }
        loop {
            let (written, done) = compressor.finish(&mut buffer)?;
            total += written;
            if done {
                return Ok(total);
            }
        }
    }

    /// The end of the compressed frame crosses a part boundary: the frame is a few bytes more than
    /// one part, so its last block straddles part 1 and part 2, and the upload must write the
    /// rest of the frame into the next part and read back whole.
    #[tokio::test]
    async fn the_end_of_a_compressed_frame_can_cross_a_part_boundary() -> TestResult {
        const MIB_: usize = 1024 * 1024;
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(
            &fake,
            clock,
            json!({"compression": "zstd", "tuning": upload_tuning(json!({}))}),
        )
        .await?;
        let content = cache.s3_content_store();
        let all_noise = noise(5 * MIB_ + 64 * 1024);
        let mut noise_len = 5 * MIB_;
        let mut over = 0;
        for _ in 0..20 {
            let length = compressed_length(5 * MIB_, &all_noise[..noise_len])?;
            over = length.abs_diff(5 * MIB_);
            if length > 5 * MIB_ && over <= 8 {
                break;
            }
            noise_len = (noise_len + 5 * MIB_ + 3).saturating_sub(length);
        }
        assert!(
            (1..=8).contains(&over),
            "no frame was found 1 to 8 B over a part: the closest is {over} B over"
        );
        let mut bytes = vec![0_u8; 5 * MIB_];
        bytes.extend_from_slice(&all_noise[..noise_len]);
        let payload = Bytes::from(bytes);
        let digest = Digest::from_bytes(&payload);

        tokio::time::timeout(
            Duration::from_mins(1),
            content.write(digest, BlobStream::from_bytes(payload.clone())),
        )
        .await??;
        assert_eq!(
            fake.state.lock().upload_part_requests,
            2,
            "the frame has two parts"
        );
        let read_back = content
            .read(digest, ByteRange::FULL)
            .await?
            .ok_or("uploaded object readable")?
            .collect()
            .await?;
        assert!(read_back == payload, "the blob must read back whole");
        Ok(())
    }

    /// The list of completed parts is charged at the longest entity tag a part may have, and a
    /// longer one is refused, so the charge is a bound on every endpoint: a tag of the longest
    /// length is taken, one byte more is a retryable error and the upload is aborted.
    #[tokio::test]
    async fn an_entity_tag_longer_than_the_charged_maximum_is_refused() -> TestResult {
        use crate::upload_budget::MAX_ETAG_BYTES;
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, json!({"tuning": upload_tuning(json!({}))})).await?;
        let content = cache.s3_content_store();
        let payload = noise(12 * 1024 * 1024);
        let digest = Digest::from_bytes(&payload);

        fake.state.lock().part_etag_length = Some(MAX_ETAG_BYTES);
        content
            .write(digest, BlobStream::from_bytes(payload.clone()))
            .await?;

        fake.state.lock().part_etag_length = Some(MAX_ETAG_BYTES + 1);
        let error = content
            .write(digest, BlobStream::from_bytes(payload))
            .await
            .err()
            .ok_or("an oversized entity tag must be refused")?;
        assert!(
            matches!(error, PortError::Unavailable(_)),
            "retryable, as the error classification says: {error:?}"
        );
        assert_eq!(content.backend.uploads.available(), UPLOAD_BUDGET);
        Ok(())
    }

    /// Parts whose size is not a whole number of budget units, because `single_put_max` is not: a
    /// compressed upload and one whose sample does not compress both get every share they need.
    /// Reserving the bytes and then rounding each share separately took one unit too many.
    #[tokio::test]
    async fn unaligned_part_sizes_get_all_their_shares() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(
            &fake,
            clock,
            json!({"compression": "zstd", "tuning": upload_tuning(json!({
                "single_put_max": "5242881B",
            }))}),
        )
        .await?;
        let content = cache.s3_content_store();
        for payload in [compressible_then_random(), noise(12 * 1024 * 1024)] {
            let digest = Digest::from_bytes(&payload);
            tokio::time::timeout(
                Duration::from_mins(1),
                content.write(digest, BlobStream::from_bytes(payload.clone())),
            )
            .await??;
            let read_back = content
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("uploaded object readable")?
                .collect()
                .await?;
            assert!(read_back == payload, "the blob must read back whole");
        }
        assert_eq!(content.backend.uploads.available(), UPLOAD_BUDGET);
        Ok(())
    }

    /// After its up-front reservation an upload never waits for budget: the parts that follow
    /// reuse the shares of parts that completed. Everything else is held by another upload, which
    /// does not let go until this one has finished, and this one still sends eight parts.
    #[tokio::test]
    async fn an_upload_finishes_on_the_two_shares_it_started_with() -> TestResult {
        const BLOB: usize = 8 * 5 * 1024 * 1024;
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, json!({"tuning": upload_tuning(json!({}))})).await?;
        let content = cache.s3_content_store();
        let payload = noise(BLOB);
        let digest = Digest::from_bytes(&payload);
        let others = content
            .backend
            .uploads
            .reserve(UPLOAD_BUDGET - 2 * 5 * MIB_BYTES - list_of(8))
            .await?;
        tokio::time::timeout(
            Duration::from_mins(1),
            content.write(digest, BlobStream::from_bytes(payload)),
        )
        .await??;
        assert_eq!(fake.state.lock().upload_part_requests, 8);
        assert_eq!(
            content.backend.uploads.available(),
            2 * 5 * MIB_BYTES + list_of(8)
        );
        drop(others);
        assert_eq!(content.backend.uploads.available(), UPLOAD_BUDGET);
        Ok(())
    }

    /// A blob of `zeros` zero bytes and then `noise_len` bytes of noise, streamed in chunks of
    /// 1 MiB. It is made once; each call of the returned function streams it again.
    fn generated(zeros: usize, noise_len: usize) -> (Digest, impl Fn() -> BlobStream) {
        const CHUNK: usize = 1024 * 1024;
        let mut bytes = vec![0_u8; zeros];
        bytes.extend_from_slice(&noise(noise_len));
        let blob = Bytes::from(bytes);
        let total = blob.len();
        let hash: [u8; 32] = Sha256::new().chain_update(&blob).finalize().into();
        let digest = Digest::new(hash, total as u64);
        let make = move || {
            let blob = blob.clone();
            BlobStream {
                size: total as u64,
                chunks: Box::pin(stream::iter(
                    (0..total)
                        .step_by(CHUNK)
                        .map(move |offset| Ok(blob.slice(offset..total.min(offset + CHUNK)))),
                )),
            }
        };
        (digest, make)
    }

    /// Two compressed uploads whose budgets cannot be held together both finish: the second waits
    /// for its reservation, holding nothing, while the first runs to the end. With a
    /// `single_put_max` of 12 MiB under a 60 MiB budget (a little above the least the tuning
    /// accepts) each takes 40 MiB and its list at the start (the sample, the compressor, two parts)
    /// and 28 MiB once its sample is compressed, so the second fits neither beside the first's
    /// start nor beside its remainder. Uploads that
    /// took their parts' budget one at a time would each hold part of what they need while
    /// waiting for the rest, and every write would hang behind them.
    ///
    /// The deadline only ends a hang; nothing here waits for time to pass.
    #[tokio::test]
    async fn two_compressed_uploads_that_do_not_fit_together_both_finish() -> TestResult {
        const MIB: usize = 1024 * 1024;
        const PART: usize = 12 * MIB;
        const BUDGET: usize = 60 * MIB;
        // The compressor's context and two parts, which the first upload keeps once its sample is
        // compressed.
        const HELD: usize = 4 * MIB + 2 * PART;
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().part_retention = PartRetention::Discard;
        let cache = make_cache(
            &fake,
            clock,
            json!({"compression": "zstd", "tuning": {
                "single_put_max": "12MiB", "upload_buffer_bytes": "60MiB",
                "multipart_max_concurrent_uploads": 1,
            }}),
        )
        .await?;
        let content = cache.s3_content_store();
        // A sample that compresses, then more bytes that do not than one request carries, so the
        // upload is a multipart upload.
        let (first_digest, first) = generated(PART, PART + MIB);
        let (second_digest, second) = generated(PART, PART + 2 * MIB);
        let mut write_first = Box::pin(content.write(first_digest, first()));
        let release = park_at_first_put(&fake, &mut write_first).await?;
        assert_eq!(
            content.backend.uploads.available(),
            (BUDGET - HELD) as u64 - list_of(3),
            "the first upload keeps its compressor, two parts and the list of its three"
        );

        let mut write_second = Box::pin(content.write(second_digest, second()));
        assert!(
            futures::poll!(write_second.as_mut()).is_pending(),
            "the second upload must wait for its reservation"
        );
        assert_eq!(fake.state.lock().create_multipart_requests, 1);
        release.notify_one();
        let (first, second) = tokio::time::timeout(
            Duration::from_mins(5),
            futures::future::join(write_first, write_second),
        )
        .await?;
        first?;
        second?;
        assert_eq!(fake.state.lock().complete_multipart_requests, 2);
        assert_eq!(content.backend.uploads.available(), BUDGET as u64);
        Ok(())
    }

    #[tokio::test]
    async fn a_part_larger_than_the_upload_budget_is_refused_before_any_upload() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, json!({"tuning": upload_tuning(json!({}))})).await?;
        let content = cache.s3_content_store();
        // 1 TiB needs parts of 105 MiB to stay within 10 000 parts: more than the 70 MiB budget.
        // The body is never read: the refusal precedes any request.
        let size = 1024 * 1024 * 1024 * 1024_u64;
        let digest = Digest::new([7; 32], size);
        let body = BlobStream {
            size,
            chunks: Box::pin(stream::once(std::future::ready(Err(PortError::backend(
                std::io::Error::other("the body must not be read"),
            ))))),
        };

        let error = content
            .write(digest, body)
            .await
            .err()
            .ok_or("an oversized part must be refused")?;
        let PortError::Config(source) = &error else {
            return Err(format!("expected a configuration error, got {error:?}").into());
        };
        let aws = source
            .downcast_ref::<AwsError>()
            .ok_or("the cause is an AwsError")?;
        let fix = gang_types::Fix::fix(aws).ok_or("the error carries a fix")?;
        assert!(fix.contains("upload_buffer_bytes"), "fix was {fix}");
        assert_eq!(fake.state.lock().create_multipart_requests, 0);
        Ok(())
    }

    #[tokio::test]
    async fn cancelling_multipart_upload_aborts_uploaded_parts() -> TestResult {
        cancel_multipart_upload(false, false).await
    }

    #[tokio::test]
    async fn cancelling_multipart_upload_then_dropping_store_still_aborts() -> TestResult {
        cancel_multipart_upload(true, false).await
    }

    #[tokio::test]
    async fn cancelling_compressed_multipart_aborts_uploaded_parts() -> TestResult {
        cancel_multipart_upload(false, true).await
    }

    fn compressible_then_random() -> Bytes {
        let mut bytes = vec![0x5a; 5 * 1024 * 1024];
        let mut state = 1_u32;
        for _ in 0..(11 * 1024 * 1024) {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            bytes.push(state.to_le_bytes()[0]);
        }
        Bytes::from(bytes)
    }

    #[tokio::test]
    async fn compressible_sample_allows_compressed_multipart() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let content = make_cache(&fake, clock, json!({"compression": "zstd"}))
            .await?
            .s3_content_store();
        let bytes = compressible_then_random();
        let digest = Digest::from_bytes(&bytes);
        content
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        {
            let guard = fake.state.lock();
            assert_eq!(guard.create_multipart_requests, 1);
            assert_eq!(
                guard
                    .objects
                    .get(&content.key(digest))
                    .ok_or("missing")?
                    .encoding
                    .as_deref(),
                Some("zstd")
            );
        }
        assert_eq!(
            content
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await?,
            bytes
        );
        Ok(())
    }

    #[tokio::test]
    async fn compressed_multipart_digest_mismatch_aborts() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let content = make_cache(&fake, clock, json!({"compression": "zstd"}))
            .await?
            .s3_content_store();
        let bytes = compressible_then_random();
        let mut wrong = bytes.to_vec();
        wrong[0] ^= 1;
        let digest = Digest::from_bytes(&wrong);
        let result = content.write(digest, BlobStream::from_bytes(bytes)).await;
        assert!(matches!(
            result,
            Err(PortError::Rejected {
                reason: Rejection::DigestMismatch,
                ..
            })
        ));
        let guard = fake.state.lock();
        assert_eq!(guard.create_multipart_requests, 1);
        assert_eq!(guard.abort_multipart_requests, 1);
        assert!(guard.objects.is_empty());
        Ok(())
    }

    async fn cancel_multipart_upload(drop_stores: bool, compressed: bool) -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(
            &fake,
            clock,
            json!({"compression": if compressed { "zstd" } else { "none" }, "tuning": {
                "single_put_max": "5MiB", "multipart_max_concurrent_uploads": 1
            }}),
        )
        .await?;
        let content = cache.s3_content_store();
        let payload = if compressed {
            compressible_then_random()
        } else {
            Bytes::from(vec![0x5a; 10 * 1024 * 1024 + 1])
        };
        let digest = Digest::from_bytes(&payload);
        let (blocked_tx, blocked_rx) = tokio::sync::oneshot::channel();
        let body = BlobStream {
            size: digest.size(),
            chunks: Box::pin(
                stream::once(std::future::ready(Ok(payload))).chain(stream::once(async move {
                    let _ = blocked_tx.send(());
                    std::future::pending::<Result<Bytes, PortError>>().await
                })),
            ),
        };
        let mut upload = Box::pin(content.write(digest, body));
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                result = &mut upload => panic!("upload unexpectedly finished: {result:?}"),
                result = blocked_rx => result.expect("upload reached blocked body"),
            }
        })
        .await?;
        {
            let state = fake.state.lock();
            assert_eq!(state.create_multipart_requests, 1);
            assert_eq!(
                state.upload_part_requests, 1,
                "first part must exist before cancellation"
            );
            assert_eq!(
                state
                    .uploads
                    .values()
                    .next()
                    .expect("active upload")
                    .parts
                    .len(),
                1
            );
        }
        drop(upload);
        if drop_stores {
            let abort_received = Arc::clone(&fake.state.lock().abort_received);
            drop(content);
            drop(cache);
            tokio::time::timeout(Duration::from_secs(10), abort_received.notified()).await?;
        } else {
            tokio::time::timeout(Duration::from_secs(10), content.drain_multipart_aborts()).await?;
        }
        let state = fake.state.lock();
        assert_eq!(state.abort_multipart_requests, 1);
        assert!(
            state.uploads.is_empty(),
            "cancelled upload must not leave orphaned parts"
        );
        assert_eq!(state.complete_multipart_requests, 0);
        assert!(state.objects.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn multipart_upload_streams_and_aborts_on_mismatch() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({
                "tuning": {
                    "single_put_max": "5MiB",
                    "multipart_max_concurrent_uploads": 2
                }
            }),
        )
        .await?;
        let content = cache.s3_content_store();

        // 5 MiB + 100 bytes forces multipart upload (2 parts: 5 MiB + 100 B).
        let five_mib = 5 * 1024 * 1024;
        let total_len = five_mib + 100;
        let payload: Vec<u8> = (0..total_len)
            .map(|i| u8::try_from(i % 251).unwrap_or(0))
            .collect();
        let digest = Digest::from_bytes(&payload);

        let chunk1 = Bytes::copy_from_slice(&payload[..3 * 1024 * 1024]);
        let chunk2 = Bytes::copy_from_slice(&payload[3 * 1024 * 1024..]);
        let stream = BlobStream {
            size: digest.size(),
            chunks: Box::pin(stream::iter([Ok(chunk1), Ok(chunk2)])),
        };
        content.write(digest, stream).await?;

        {
            let guard = fake.state.lock();
            assert_eq!(guard.put_requests, 0);
            assert_eq!(guard.create_multipart_requests, 1);
            assert_eq!(guard.upload_part_requests, 2);
            assert_eq!(guard.complete_multipart_requests, 1);
            assert_eq!(guard.abort_multipart_requests, 0);
            assert!(guard.uploads.is_empty());
        }

        let read_back = content
            .read(digest, ByteRange::FULL)
            .await?
            .ok_or("multipart object readable")?
            .collect()
            .await?;
        assert_eq!(read_back.as_ref(), payload.as_slice());

        // Now send mismatched bytes for a multipart-sized digest and assert abort + invisibility.
        let mut corrupted = payload.clone();
        corrupted[total_len - 1] ^= 0xff;
        let bad_target = Digest::from_bytes(&vec![0xaa_u8; total_len]);
        let bad_stream = BlobStream::from_bytes(Bytes::from(corrupted));
        let err = content
            .write(bad_target, bad_stream)
            .await
            .err()
            .ok_or("mismatched multipart upload succeeded")?;
        assert!(matches!(
            err,
            PortError::Rejected {
                reason: Rejection::DigestMismatch,
                ..
            }
        ));
        {
            let guard = fake.state.lock();
            assert_eq!(guard.abort_multipart_requests, 1);
            assert_eq!(guard.complete_multipart_requests, 1);
            assert!(guard.uploads.is_empty());
        }
        assert!(content.read(bad_target, ByteRange::FULL).await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn invalidation_during_put_fences_presence_and_small_bytes() -> TestResult {
        tokio::time::timeout(Duration::from_secs(10), Box::pin(async {
            let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
                1_794_960_000_000,
            )));
            let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
            let cache = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
            let content = cache.controller_content_store()?;
            let bytes = Bytes::from_static(b"invalidated write");
            let digest = Digest::from_bytes(&bytes);
            let started = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            fake.state.lock().put_gate = Some((Arc::clone(&started), Arc::clone(&release)));
            let write = content.write(digest, BlobStream::from_bytes(bytes));
            tokio::pin!(write);
            tokio::select! {
                result = &mut write => return Err(format!("PUT was not held: {result:?}").into()),
                () = started.notified() => {}
            }
            fake.state.lock().objects.remove(&content.key(digest));
            cache.content_store()?.invalidate_existence(&[digest]);
            release.notify_one();
            write.await?;
            let mut missing = Vec::new();
            content.find_missing(&[digest], &mut missing).await?;
            assert_eq!(
                missing,
                [digest],
                "neither cache tier may resurrect the invalidated PUT"
            );
            assert!(content.read(digest, ByteRange::FULL).await?.is_none());
            Ok(())
        }))
        .await?
    }

    #[tokio::test]
    async fn delayed_put_uses_s3_expiration_from_put_response() -> TestResult {
        tokio::time::timeout(Duration::from_secs(10), Box::pin(async {
            let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
                1_794_960_000_999,
            )));
            let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
            fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(2));
            let cache = make_cache(
                &fake,
                Arc::clone(&clock),
                json!({"tuning": {
                    "min_remaining_lifetime": "60s", "existence_ttl": "1h"
                }}),
            )
            .await?;
            let content = cache.controller_content_store()?;
            let bytes = Bytes::from_static(b"delayed response");
            let digest = Digest::from_bytes(&bytes);
            let started = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            fake.state.lock().put_gate = Some((Arc::clone(&started), Arc::clone(&release)));
            let write = content.write(digest, BlobStream::from_bytes(bytes.clone()));
            tokio::pin!(write);
            tokio::select! {
                result = &mut write => return Err(format!("PUT was not held: {result:?}").into()),
                () = started.notified() => {}
            }
            // S3 stored the object at 1_794_960_000_999 with expiration 1_794_960_120_000 (120s
            // truncated to whole seconds). Advance 30s before the response arrives.
            clock.advance(Duration::from_secs(30));
            fake.state.lock().put_gate = None;
            release.notify_one();
            write.await?;
            // Usable deadline is 1_794_960_120_000 - 60s = 1_794_960_060_000;
            // current wall is 1_794_960_030_999 (29.001s left).
            clock.advance(Duration::from_secs(29));
            assert_eq!(
                content
                    .read(digest, ByteRange::FULL)
                    .await?
                    .ok_or("missing")?
                    .collect()
                    .await?,
                bytes
            );
            assert_eq!(fake.state.lock().get_requests, 0);
            clock.advance(Duration::from_millis(1));
            let mut missing = Vec::new();
            content.find_missing(&[digest], &mut missing).await?;
            assert!(missing.is_empty());
            assert_eq!(fake.state.lock().copy_requests, 1,
                "S3 x-amz-expiration minus min_remaining_lifetime bounds both tiers");
            assert!(content.read(digest, ByteRange::FULL).await?.is_some());
            assert_eq!(fake.state.lock().copy_requests, 1);
            Ok(())
        }))
        .await?
    }

    #[test]
    fn warmup_and_queued_flush_publish_the_latest_revision() -> TestResult {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()?
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(10), Box::pin(async {
                    let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
                        1_794_960_000_000,
                    )));
                    let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
                    let cache = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
                    cache.warm_cache().await?;
                    let content = cache.content_store()?;
                    let first = Bytes::from_static(b"first revision");
                    let initial = Digest::from_bytes(&first);
                    content
                        .write(initial, BlobStream::from_bytes(first))
                        .await?;
                    assert_eq!(cache.flush_cache().await?, gang_spi::CacheFlush::Complete);
                    let started = Arc::new(tokio::sync::Notify::new());
                    let release = Arc::new(tokio::sync::Notify::new());
                    fake.state.lock().get_gate = Some((Arc::clone(&started), Arc::clone(&release)));
                    let mut warm = Box::pin(cache.warm_cache());
                    tokio::select! {
                        result = &mut warm => return Err(format!("warmup was not held: {result:?}").into()),
                        () = started.notified() => {}
                    }
                    let next = Bytes::from_static(b"next revision");
                    let pending = Digest::from_bytes(&next);
                    content.write(pending, BlobStream::from_bytes(next)).await?;
                    let mut flush = Box::pin(cache.flush_cache());
                    assert!(futures::poll!(flush.as_mut()).is_pending());
                    // The sole blocking worker completes any snapshot queued before the lock.
                    tokio::task::spawn_blocking(|| {}).await?;
                    let last = Bytes::from_static(b"latest revision");
                    let latest = Digest::from_bytes(&last);
                    content.write(latest, BlobStream::from_bytes(last)).await?;
                    fake.state.lock().get_gate = None;
                    release.notify_one();
                    let (publication, restoration) = tokio::join!(biased; &mut flush, &mut warm);
                    assert_eq!(publication?, CacheFlush::Complete);
                    restoration?;
                    assert_snapshot_contains(&fake, &clock, &[initial, pending, latest]).await?;
                    let tail = Bytes::from_static(b"after warmup");
                    let after = Digest::from_bytes(&tail);
                    content.write(after, BlobStream::from_bytes(tail)).await?;
                    assert_eq!(cache.flush_cache().await?, gang_spi::CacheFlush::Complete);
                    assert_snapshot_contains(&fake, &clock, &[initial, pending, latest, after]).await
                }))
                .await?
            })
    }

    async fn assert_snapshot_contains(
        fake: &FakeS3,
        clock: &Arc<TestClock>,
        digests: &[Digest],
    ) -> TestResult {
        let reader = make_cache(fake, Arc::clone(clock), json!({})).await?;
        reader.warm_cache().await?;
        for digest in digests {
            assert!(
                reader
                    .existence_cache()
                    .contains_fresh(digest, clock.wall()),
                "published snapshot lost {digest}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn reconcile_recovers_a_cancelled_committed_checkpoint() -> TestResult {
        tokio::time::timeout(Duration::from_secs(10), Box::pin(async {
            let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_794_960_000_000)));
            let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
            let cache = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
            cache.warm_cache().await?;
            let content = cache.content_store()?;
            let bytes = Bytes::from_static(b"periodic checkpoint");
            let periodic = Digest::from_bytes(&bytes);
            content.write(periodic, BlobStream::from_bytes(bytes)).await?;
            let started = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            fake.state.lock().put_gate = Some((Arc::clone(&started), Arc::clone(&release)));
            let mut flush = Box::pin(cache.flush_cache());
            tokio::select! {
                result = &mut flush => return Err(format!("checkpoint was not held: {result:?}").into()),
                () = started.notified() => {}
            }
            drop(flush);
            fake.state.lock().put_gate = None;
            release.notify_one();
            let bytes = Bytes::from_static(b"after cancelled checkpoint");
            let intervening = Digest::from_bytes(&bytes);
            content.write(intervening, BlobStream::from_bytes(bytes)).await?;
            cache.reconcile_cache().await?;
            assert_eq!(cache.flush_cache().await?, gang_spi::CacheFlush::Complete);
            assert_snapshot_contains(&fake, &clock, &[periodic, intervening]).await
        })).await?
    }

    #[tokio::test]
    async fn final_checkpoint_recovers_a_cancelled_put_committed_after_head() -> TestResult {
        tokio::time::timeout(Duration::from_secs(10), Box::pin(async {
            let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_794_960_000_000)));
            let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
            let cache = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
            cache.warm_cache().await?;
            let content = cache.content_store()?;
            let initial = write_snapshot_entry(&content, b"initial checkpoint").await?;
            assert_eq!(cache.flush_cache().await?, gang_spi::CacheFlush::Complete);
            let periodic = write_snapshot_entry(&content, b"periodic checkpoint").await?;
            let gate = Arc::new(PutCommitGate::default());
            fake.state.lock().commit_gate = Some(Arc::clone(&gate));
            let (fence, keeper) = gang_spi::Fence::lease(clock.clone(), NonZeroDuration::from_secs(5));
            keeper.extend_to(clock.monotonic() + Duration::from_mins(1));
            let mut checkpoint = Box::pin(gang_spi::checkpoint_cache(&fence, &cache));
            tokio::select! {
                result = &mut checkpoint => return Err(format!("periodic PUT was not held: {result:?}").into()),
                () = gate.accepted.notified() => {}
            }
            drop(checkpoint);
            let intervening = write_snapshot_entry(&content, b"after periodic cancellation").await?;
            let head_seen = Arc::new(tokio::sync::Notify::new());
            let head_release = Arc::new(tokio::sync::Notify::new());
            let heads = fake.state.lock().head_requests;
            fake.state.lock().head_gate = Some((Arc::clone(&head_seen), Arc::clone(&head_release)));
            let mut final_flush = Box::pin(gang_spi::checkpoint_cache(&fence, &cache));
            tokio::select! {
                result = &mut final_flush => return Err(format!("final HEAD was not held: {result:?}").into()),
                () = head_seen.notified() => {}
            }
            gate.release.notify_one();
            gate.committed.notified().await;
            fake.state.lock().head_gate = None;
            head_release.notify_one();
            final_flush.await?;
            assert_eq!(fake.state.lock().snapshot_conflicts, 1,
                "the final PUT must actually observe the late periodic commit's 412");
            assert_eq!(fake.state.lock().head_requests, heads + 2,
                "the conflict must refresh the stale publication precondition");
            assert_snapshot_contains(&fake, &clock, &[initial, periodic, intervening]).await
        })).await?
    }

    async fn write_snapshot_entry(
        content: &S3ContentStore,
        bytes: &'static [u8],
    ) -> Result<Digest, PortError> {
        let digest = Digest::from_bytes(bytes);
        content
            .write(digest, BlobStream::from_bytes(Bytes::from_static(bytes)))
            .await?;
        Ok(digest)
    }

    #[tokio::test]
    async fn snapshot_hooks_return_backend_and_unknown_version_errors() -> TestResult {
        tokio::time::timeout(
            Duration::from_secs(10),
            Box::pin(async {
                let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
                    1_794_960_000_000,
                )));
                let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
                let cache = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
                let bytes = Bytes::from_static(b"unsaved");
                cache
                    .content_store()?
                    .write(Digest::from_bytes(&bytes), BlobStream::from_bytes(bytes))
                    .await?;
                assert!(matches!(
                    cache.flush_cache().await,
                    Err(PortError::Backend(_))
                ));
                fake.state.lock().snapshot_status = Some(StatusCode::BAD_REQUEST);
                assert!(matches!(
                    cache.warm_cache().await,
                    Err(PortError::Backend(_))
                ));
                assert!(matches!(
                    cache.reconcile_cache().await,
                    Err(PortError::Backend(_))
                ));
                fake.state.lock().snapshot_status = Some(StatusCode::OK);
                assert!(
                    matches!(cache.warm_cache().await, Err(PortError::Backend(_))),
                    "a successful GET without an ETag cannot establish the publication version"
                );
                assert!(
                    matches!(cache.reconcile_cache().await, Err(PortError::Backend(_))),
                    "a successful HEAD without an ETag cannot establish the publication version"
                );
                fake.state.lock().snapshot_status = None;
                cache.reconcile_cache().await?;
                fake.state.lock().fail_next_snapshot_put = true;
                assert!(matches!(
                    cache.flush_cache().await,
                    Err(PortError::Backend(_))
                ));
                assert!(matches!(
                    cache.flush_cache().await,
                    Err(PortError::Backend(_))
                ));
                cache.reconcile_cache().await?;
                assert_eq!(cache.flush_cache().await?, gang_spi::CacheFlush::Complete);
                assert_snapshot_contains(&fake, &clock, &[Digest::from_bytes(b"unsaved")]).await
            }),
        )
        .await?
    }

    #[tokio::test]
    async fn existence_snapshot_warms_a_new_controller() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let first = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
        first.warm_cache().await?;
        let bytes = Bytes::from_static(b"snapshot entry");
        let digest = Digest::from_bytes(&bytes);
        first
            .content_store()?
            .write(digest, BlobStream::from_bytes(bytes))
            .await?;
        assert_eq!(first.flush_cache().await?, gang_spi::CacheFlush::Complete);
        let writes = fake.state.lock().put_requests;
        assert_eq!(first.flush_cache().await?, gang_spi::CacheFlush::Complete);
        assert_eq!(fake.state.lock().put_requests, writes);
        let second = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
        second.warm_cache().await?;
        let mut missing = Vec::new();
        second
            .controller_content_store()?
            .find_missing(&[digest], &mut missing)
            .await?;
        assert!(missing.is_empty());
        assert_eq!(fake.state.lock().head_requests, 0);
        Ok(())
    }

    #[tokio::test]
    async fn stale_snapshot_writer_cannot_replace_newer_checkpoint() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let first = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
        first.warm_cache().await?;
        let initial = Bytes::from_static(b"initial");
        first
            .content_store()?
            .write(
                Digest::from_bytes(&initial),
                BlobStream::from_bytes(initial),
            )
            .await?;
        assert_eq!(first.flush_cache().await?, gang_spi::CacheFlush::Complete);
        let stale = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
        stale.warm_cache().await?;
        let fresh = Bytes::from_static(b"new checkpoint");
        let fresh_digest = Digest::from_bytes(&fresh);
        first
            .content_store()?
            .write(fresh_digest, BlobStream::from_bytes(fresh))
            .await?;
        assert_eq!(first.flush_cache().await?, gang_spi::CacheFlush::Complete);
        let old = Bytes::from_static(b"old controller");
        stale
            .content_store()?
            .write(Digest::from_bytes(&old), BlobStream::from_bytes(old))
            .await?;
        assert_eq!(stale.flush_cache().await?, CacheFlush::Conflict);
        let reader = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
        reader.warm_cache().await?;
        let mut missing = Vec::new();
        reader
            .content_store()?
            .find_missing(&[fresh_digest], &mut missing)
            .await?;
        assert!(missing.is_empty());
        assert_eq!(fake.state.lock().head_requests, 0);

        // The successor refreshes the precondition only while it owns leadership.
        stale.reconcile_cache().await?;
        assert_eq!(stale.flush_cache().await?, gang_spi::CacheFlush::Complete);
        let successor = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
        successor.warm_cache().await?;
        let old_digest = Digest::from_bytes(b"old controller");
        let heads = fake.state.lock().head_requests;
        successor
            .content_store()?
            .find_missing(&[old_digest], &mut missing)
            .await?;
        assert!(missing.is_empty());
        assert_eq!(fake.state.lock().head_requests, heads);

        let after_failure = Bytes::from_static(b"after failure");
        let after_digest = Digest::from_bytes(&after_failure);
        stale
            .content_store()?
            .write(after_digest, BlobStream::from_bytes(after_failure))
            .await?;
        fake.state.lock().fail_next_snapshot_put = true;
        assert!(matches!(
            stale.flush_cache().await,
            Err(PortError::Backend(_))
        ));
        stale.reconcile_cache().await?;
        assert_eq!(stale.flush_cache().await?, gang_spi::CacheFlush::Complete);
        let recovered = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
        recovered.warm_cache().await?;
        let heads = fake.state.lock().head_requests;
        recovered
            .content_store()?
            .find_missing(&[after_digest], &mut missing)
            .await?;
        assert!(missing.is_empty());
        assert_eq!(fake.state.lock().head_requests, heads);
        Ok(())
    }

    #[tokio::test]
    async fn controller_small_blobs_are_written_through_and_expire() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, Arc::clone(&clock), json!({"tuning": {
            "small_blob_cache_bytes": "1024B", "small_blob_max_bytes": "16B", "existence_ttl": "10s"
        }})).await?;
        let controller = cache.controller_content_store()?;
        let worker = cache.content_store()?;
        assert!(controller.small.is_some());
        assert!(worker.small.is_none());
        let bytes = Bytes::from_static(b"small-blob");
        let digest = Digest::from_bytes(&bytes);
        controller
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        let range = ByteRange {
            offset: 2,
            limit: std::num::NonZeroU64::new(3),
        };
        assert_eq!(
            controller
                .read(digest, range)
                .await?
                .ok_or("missing")?
                .collect()
                .await?,
            bytes.slice(2..5)
        );
        let mut missing = Vec::new();
        controller.find_missing(&[digest], &mut missing).await?;
        assert!(missing.is_empty());
        assert_eq!(fake.state.lock().get_requests, 0);
        assert_eq!(fake.state.lock().head_requests, 0);
        clock.advance(Duration::from_secs(10));
        assert_eq!(
            controller
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await?,
            bytes
        );
        assert_eq!(fake.state.lock().get_requests, 1);
        controller.invalidate_existence(&[digest]);
        fake.state.lock().objects.remove(&controller.key(digest));
        assert!(controller.read(digest, ByteRange::FULL).await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn small_read_uses_s3_expiration_for_its_deadline() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(2));
        let cache = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({"tuning": {
                "min_remaining_lifetime": "60s", "existence_ttl": "1h"
            }}),
        )
        .await?;
        let content = cache.controller_content_store()?;
        let bytes = Bytes::from_static(b"old blob");
        let digest = Digest::from_bytes(&bytes);
        fake.state.lock().objects.insert(
            content.key(digest),
            StoredObject {
                format: None,
                data: bytes.to_vec(),
                last_modified: clock.wall() - Duration::from_secs(50),
                expiration: Some(clock.wall() + Duration::from_secs(70)),
                encoding: None,
                metadata: HeaderMap::new(),
            },
        );
        assert_eq!(
            content
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing")?
                .collect()
                .await?,
            bytes
        );
        clock.advance(Duration::from_secs(9));
        assert!(content.read(digest, ByteRange::FULL).await?.is_some());
        assert_eq!(fake.state.lock().get_requests, 1);
        clock.advance(Duration::from_secs(1));
        let read = content
            .read(digest, ByteRange::FULL)
            .await?
            .ok_or("refresh missed")?;
        assert_eq!(read.collect().await?, bytes);
        assert_eq!(fake.state.lock().get_requests, 2);
        assert_eq!(fake.state.lock().copy_requests, 1);
        assert!(content.read(digest, ByteRange::FULL).await?.is_some());
        assert_eq!(fake.state.lock().get_requests, 2);
        Ok(())
    }

    #[tokio::test]
    async fn failed_put_never_populates_the_small_cache() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("different-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
        let content = cache.controller_content_store()?;
        let bytes = Bytes::from_static(b"not persisted");
        let digest = Digest::from_bytes(&bytes);
        assert!(
            content
                .write(digest, BlobStream::from_bytes(bytes))
                .await
                .is_err()
        );
        assert!(content.read(digest, ByteRange::FULL).await?.is_none());
        assert_eq!(fake.state.lock().get_requests, 1);
        Ok(())
    }

    #[tokio::test]
    async fn large_blobs_bypass_controller_cache() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({"tuning": {
                "small_blob_cache_bytes": "1024B", "small_blob_max_bytes": "4B"
            }}),
        )
        .await?;
        let content = cache.controller_content_store()?;
        let bytes = Bytes::from_static(b"too large");
        let digest = Digest::from_bytes(&bytes);
        content
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        for _ in 0..2 {
            assert_eq!(
                content
                    .read(digest, ByteRange::FULL)
                    .await?
                    .ok_or("missing")?
                    .collect()
                    .await?,
                bytes
            );
        }
        assert_eq!(fake.state.lock().get_requests, 2);
        Ok(())
    }

    #[tokio::test]
    async fn missing_and_corrupt_snapshots_leave_the_cache_cold() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let digest = Digest::from_bytes(b"absent");
        for bytes in [None, Some(b"corrupt".as_slice())] {
            if let Some(bytes) = bytes {
                fake.state.lock().objects.insert(
                    "meta/existence-cache-v1.zst".to_owned(),
                    StoredObject {
                        format: None,
                        data: bytes.to_vec(),
                        last_modified: clock.wall(),
                        expiration: None,
                        encoding: None,
                        metadata: HeaderMap::new(),
                    },
                );
            }
            let cache = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
            let result = cache.warm_cache().await;
            assert_eq!(result.is_err(), bytes.is_some(), "{result:?}");
            let mut missing = Vec::new();
            cache
                .controller_content_store()?
                .find_missing(&[digest], &mut missing)
                .await?;
            assert_eq!(missing, vec![digest]);
        }
        assert_eq!(fake.state.lock().head_requests, 2);
        Ok(())
    }

    #[tokio::test]
    async fn min_remaining_lifetime_applies_to_cas_and_ac() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(2));
        let cache = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({
                "tuning": {
                    "min_remaining_lifetime": "60s",
                    "existence_ttl": "1h"
                }
            }),
        )
        .await?;
        let content = cache.s3_content_store();
        let actions = cache.s3_action_store();

        let blob = Bytes::from_static(b"expiring-cas-blob");
        let blob_digest = Digest::from_bytes(&blob);
        content
            .write(blob_digest, BlobStream::from_bytes(blob.clone()))
            .await?;

        let action_digest = Digest::from_bytes(b"expiring-action");
        actions
            .put(action_digest, Bytes::from_static(b"cached-action-result"))
            .await?;

        // Before 60s remaining: fresh in both existence cache and S3.
        clock.advance(Duration::from_secs(59));
        let mut missing = Vec::new();
        content.find_missing(&[blob_digest], &mut missing).await?;
        assert!(missing.is_empty());
        assert_eq!(fake.state.lock().head_requests, 0);
        assert!(content.read(blob_digest, ByteRange::FULL).await?.is_some());
        assert!(actions.get(action_digest).await?.is_some());
        assert_eq!(fake.state.lock().copy_requests, 0);

        clock.advance(Duration::from_secs(1));
        content.find_missing(&[blob_digest], &mut missing).await?;
        assert!(
            missing.is_empty(),
            "an expiring blob is still present in S3"
        );
        assert_eq!(fake.state.lock().copy_requests, 1);
        let heads = fake.state.lock().head_requests;
        content.find_missing(&[blob_digest], &mut missing).await?;
        assert!(missing.is_empty());
        assert_eq!(fake.state.lock().head_requests, heads);
        assert!(content.read(blob_digest, ByteRange::FULL).await?.is_some());
        assert!(actions.get(action_digest).await?.is_some());
        assert_eq!(fake.state.lock().copy_requests, 2);
        assert!(actions.get(action_digest).await?.is_some());
        assert_eq!(fake.state.lock().copy_requests, 2);
        Ok(())
    }

    #[tokio::test]
    async fn find_missing_coalesces_concurrent_refreshes() -> TestResult {
        const CALLS: usize = 12;
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(2));
        let store = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({
                "key_prefix": "cache +%?#/",
                "tuning": {"min_remaining_lifetime": "60s", "refresh_concurrency": 1}
            }),
        )
        .await?
        .s3_content_store();
        let bytes = Bytes::from_static(b"shared expiring blob");
        let digest = Digest::from_bytes(&bytes);
        store
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        {
            let mut state = fake.state.lock();
            let object = state
                .objects
                .get_mut(&store.key(digest))
                .ok_or("missing object")?;
            object.encoding = Some("identity".to_owned());
            object.metadata.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/custom"),
            );
            object
                .metadata
                .insert("x-amz-meta-custom", HeaderValue::from_static("kept"));
        }
        clock.advance(Duration::from_mins(1));
        let gate = Arc::new(PutCommitGate::default());
        let observed = {
            let mut state = fake.state.lock();
            state.commit_gate = Some(Arc::clone(&gate));
            Arc::clone(&state.head_observed)
        };
        let mut tasks = JoinSet::new();
        for _ in 0..CALLS {
            let store = store.clone();
            tasks.spawn(async move {
                let mut missing = Vec::new();
                store.find_missing(&[digest], &mut missing).await?;
                Ok::<_, PortError>(missing)
            });
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            gate.accepted.notified().await;
            while fake.state.lock().head_requests <= CALLS {
                observed.notified().await;
            }
        })
        .await?;
        gate.release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(result) = tasks.join_next().await {
                assert!(result??.is_empty());
            }
            Ok::<_, Box<dyn std::error::Error>>(())
        })
        .await??;
        let state = fake.state.lock();
        assert_eq!(state.copy_requests, 1);
        assert_eq!(state.put_requests, 1);
        let object = state
            .objects
            .get(&store.key(digest))
            .ok_or("missing object")?;
        assert_eq!(object.data, bytes.as_ref());
        assert_eq!(object.encoding.as_deref(), Some("identity"));
        assert_eq!(object.metadata[header::CONTENT_TYPE], "application/custom");
        assert_eq!(object.metadata["x-amz-meta-custom"], "kept");
        assert_eq!(
            object.expiration,
            Some(clock.wall() + Duration::from_mins(2))
        );
        Ok(())
    }

    #[tokio::test]
    async fn find_missing_fails_closed_for_absent_denied_or_oversized_blobs() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(2));
        let store = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({
                "tuning": {"min_remaining_lifetime": "60s"}
            }),
        )
        .await?
        .s3_content_store();
        let bytes = Bytes::from_static(b"refresh may fail");
        let digest = Digest::from_bytes(&bytes);
        let mut missing = Vec::new();
        store.find_missing(&[digest], &mut missing).await?;
        assert_eq!(missing, [digest]);
        assert_eq!(fake.state.lock().copy_requests, 0);
        store.write(digest, BlobStream::from_bytes(bytes)).await?;
        clock.advance(Duration::from_mins(1));
        fake.state.lock().copy_denied = true;
        store.find_missing(&[digest], &mut missing).await?;
        assert_eq!(missing, [digest]);
        assert_eq!(fake.state.lock().copy_requests, 1);
        let oversized = Digest::new(*digest.hash(), MAX_MULTIPART_PART_BYTES + 1);
        {
            let mut state = fake.state.lock();
            state.copy_denied = false;
            state.head_length = Some(oversized.size());
            let object = state
                .objects
                .remove(&store.key(digest))
                .ok_or("missing object")?;
            state.objects.insert(store.key(oversized), object);
        }
        store.find_missing(&[oversized], &mut missing).await?;
        assert_eq!(missing, [oversized]);
        assert_eq!(fake.state.lock().copy_requests, 1);
        Ok(())
    }

    #[test]
    fn parse_expiration_handles_s3_formats_and_malformed_headers() -> TestResult {
        let expected = DateTime::from_str(
            "Sun, 06 Dec 2026 00:00:00 GMT",
            aws_smithy_types::date_time::Format::HttpDate,
        )?;
        let expected = Timestamp::from_unix_millis(u64::try_from(expected.to_millis()?)?);
        assert_eq!(
            parse_expiration(Some(
                r#"expiry-date="Sun, 06 Dec 2026 00:00:00 GMT", rule-id="expire-cache-objects""#
            )),
            Some(expected)
        );
        assert_eq!(
            parse_expiration(Some(
                r#"rule-id="expire-cache-objects", expiry-date="Sun, 06 Dec 2026 00:00:00 GMT""#
            )),
            Some(expected)
        );
        assert_eq!(
            parse_expiration(Some(
                r#"rule-id="expiry-date=\"ignored\"", expiry-date="Sun, 06 Dec 2026 00:00:00 GMT""#
            )),
            Some(expected)
        );
        assert_eq!(parse_expiration(None), None);
        assert_eq!(parse_expiration(Some(r#"rule-id="only-rule""#)), None);
        assert_eq!(
            parse_expiration(Some(r#"expiry-date="not-a-date", rule-id="r""#)),
            None
        );
        assert_eq!(
            parse_expiration(Some(r#"expiry-date="Sun, 06 Dec 2026 00:00:00 GMT"#)),
            None
        );
        Ok(())
    }

    #[tokio::test]
    async fn write_fails_closed_when_s3_expiration_within_min_remaining_lifetime() -> TestResult {
        Box::pin(tokio::time::timeout(
            Duration::from_secs(10),
            write_rejects_short_expiration(),
        ))
        .await?
    }

    async fn write_rejects_short_expiration() -> TestResult {
        let clock: Arc<dyn Clock> = test_clock();
        let client = short_expiration_s3_client(clock.wall() + Duration::from_mins(1));
        let mut config: S3CacheConfig = serde_json::from_value(json!({
            "region": "us-east-1",
            "bucket": "example-bucket",
            "tuning": {
                "min_remaining_lifetime": "60s",
                "existence_ttl": "1h"
            }
        }))?;
        let cache = S3Cache::with_s3_client(config.clone(), Arc::clone(&clock), client.clone());
        let content = cache.controller_content_store()?;
        let actions = cache.s3_action_store();

        let small = Bytes::from_static(b"too-short-lifecycle");
        let small_digest = Digest::from_bytes(&small);
        assert!(matches!(
            content
                .write(small_digest, BlobStream::from_bytes(small))
                .await,
            Err(PortError::Config(_))
        ));
        assert!(
            !content
                .backend
                .existence
                .contains_fresh(&small_digest, clock.wall())
        );

        let large = Bytes::from(vec![0xAB; 5 * 1024 * 1024 + 1]);
        let large_digest = Digest::from_bytes(&large);
        assert!(matches!(
            content
                .write(large_digest, BlobStream::from_bytes(large))
                .await,
            Err(PortError::Config(_))
        ));

        let action_digest = Digest::from_bytes(b"short-action");
        assert!(matches!(
            actions
                .put(action_digest, Bytes::from_static(b"result"))
                .await,
            Err(PortError::Config(_))
        ));

        config.chunking = S3Chunking::Fastcdc;
        let chunked_cache = S3Cache::with_s3_client(config, clock, client);
        let chunked = chunked_cache.s3_content_store();
        let chunked_bytes = Bytes::from(vec![17; usize::try_from(CHUNK_THRESHOLD)?]);
        let chunked_digest = Digest::from_bytes(&chunked_bytes);
        assert!(matches!(
            chunked
                .write(chunked_digest, BlobStream::from_bytes(chunked_bytes))
                .await,
            Err(PortError::Config(_))
        ));
        Ok(())
    }

    fn short_expiration_s3_client(expiration: Timestamp) -> aws_sdk_s3::Client {
        use aws_sdk_s3::config::{BehaviorVersion, Region};
        use aws_smithy_http_client::test_util::infallible_client_fn;
        use aws_smithy_types::retry::RetryConfig;
        use axum::http::{Method, Response};

        let transport = infallible_client_fn(move |request| {
            let query = request.uri().query().unwrap_or_default();
            let mut response = Response::new(Bytes::new());
            match *request.method() {
                Method::HEAD => *response.status_mut() = StatusCode::NOT_FOUND,
                Method::POST if matches!(query, "uploads" | "uploads=") => {
                    *response.body_mut() = Bytes::from_static(
                        b"<InitiateMultipartUploadResult><UploadId>expired</UploadId></InitiateMultipartUploadResult>",
                    );
                }
                Method::POST if query == "uploadId=expired" => {
                    *response.body_mut() = Bytes::from_static(
                        b"<CompleteMultipartUploadResult><ETag>\"test\"</ETag></CompleteMultipartUploadResult>",
                    );
                    insert_expiration_header(response.headers_mut(), Some(expiration));
                }
                Method::PUT if query.contains("partNumber=") => {
                    response
                        .headers_mut()
                        .insert(header::ETAG, HeaderValue::from_static("\"test\""));
                }
                Method::PUT if query == "x-id=PutObject" => {
                    insert_expiration_header(response.headers_mut(), Some(expiration));
                }
                _ => panic!(
                    "unexpected S3 request: {} {}",
                    request.method(),
                    request.uri()
                ),
            }
            response
        });
        aws_sdk_s3::Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .credentials_provider(Credentials::new("AKID", "SECRET", None, None, "test"))
                .endpoint_url("http://s3.test")
                .force_path_style(true)
                .retry_config(RetryConfig::disabled())
                .http_client(transport)
                .build(),
        )
    }

    #[tokio::test]
    async fn multipart_upload_uses_s3_expiration_from_complete_response() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(2));
        let cache = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({
                "tuning": {
                    "min_remaining_lifetime": "60s",
                    "existence_ttl": "1h"
                }
            }),
        )
        .await?;
        let content = cache.s3_content_store();
        let bytes = Bytes::from(vec![0x5A; 5 * 1024 * 1024 + 1]);
        let digest = Digest::from_bytes(&bytes);
        content.write(digest, BlobStream::from_bytes(bytes)).await?;
        assert_eq!(fake.state.lock().complete_multipart_requests, 1);

        clock.advance(Duration::from_secs(59));
        let mut missing = Vec::new();
        content.find_missing(&[digest], &mut missing).await?;
        assert!(missing.is_empty());
        assert_eq!(fake.state.lock().head_requests, 0);

        clock.advance(Duration::from_secs(1));
        content.find_missing(&[digest], &mut missing).await?;
        assert!(missing.is_empty());
        assert_eq!(fake.state.lock().copy_requests, 1);
        Ok(())
    }

    #[tokio::test]
    async fn rejected_write_invalidates_cached_presence_and_blocks_overlapping_read() -> TestResult
    {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(2));
        let cache = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({
                "tuning": {
                    "min_remaining_lifetime": "60s",
                    "existence_ttl": "1h"
                }
            }),
        )
        .await?;
        let controller = cache.controller_content_store()?;
        let worker = cache.s3_content_store();
        let bytes = Bytes::from_static(b"cached-then-shortened");
        let digest = Digest::from_bytes(&bytes);
        controller
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        assert!(
            controller
                .backend
                .existence
                .contains_fresh(&digest, clock.wall())
        );

        // Shorten bucket lifecycle and overwrite: write fails closed and evicts both caches.
        fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(1));
        assert!(matches!(
            controller
                .write(digest, BlobStream::from_bytes(bytes.clone()))
                .await,
            Err(PortError::Config(_))
        ));
        assert!(
            !controller
                .backend
                .existence
                .contains_fresh(&digest, clock.wall())
        );
        assert!(controller.read(digest, ByteRange::FULL).await?.is_none());
        let mut missing = Vec::new();
        controller.find_missing(&[digest], &mut missing).await?;
        assert_eq!(missing, vec![digest]);

        // An overlapping read that saw the older 120s object must not re-admit after the
        // rejected write advances the invalidation generation.
        fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(2));
        worker
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        worker.invalidate_existence(&[digest]);
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().get_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let reader = worker.clone();
        let read_task = tokio::spawn(async move { reader.read(digest, ByteRange::FULL).await });
        tokio::time::timeout(
            Duration::from_secs(5),
            Box::pin(async { started.notified().await }),
        )
        .await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(1));
        assert!(matches!(
            controller
                .write(digest, BlobStream::from_bytes(bytes.clone()))
                .await,
            Err(PortError::Config(_))
        ));
        fake.state.lock().get_gate = None;
        release.notify_one();
        let stream = tokio::time::timeout(Duration::from_secs(5), read_task)
            .await???
            .ok_or("overlapping read missing")?;
        assert_eq!(stream.collect().await?, bytes);
        assert!(
            !controller
                .backend
                .existence
                .contains_fresh(&digest, clock.wall())
        );
        Ok(())
    }

    #[tokio::test]
    async fn overlapping_read_cannot_undo_shortened_write_deadline() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().lifecycle_ttl = Some(Duration::from_mins(2));
        let cache = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({
                "tuning": {
                    "min_remaining_lifetime": "60s",
                    "existence_ttl": "1h"
                }
            }),
        )
        .await?;
        let controller = cache.controller_content_store()?;
        let bytes = Bytes::from_static(b"shortened-while-reading");
        let digest = Digest::from_bytes(&bytes);
        controller
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        // Evict caches so the next controller read goes to S3 and observes the 120s object.
        controller.invalidate_existence(&[digest]);

        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().get_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let reader = controller.clone();
        let read_task = tokio::spawn(async move { reader.read(digest, ByteRange::FULL).await });
        tokio::time::timeout(
            Duration::from_secs(5),
            Box::pin(async { started.notified().await }),
        )
        .await?;

        // Shorten lifecycle to 70s (10s usable) and overwrite while the older 120s GET is in flight.
        fake.state.lock().lifecycle_ttl = Some(Duration::from_secs(70));
        controller
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;

        fake.state.lock().get_gate = None;
        release.notify_one();
        let stream = tokio::time::timeout(Duration::from_secs(5), read_task)
            .await???
            .ok_or("overlapping read missing")?;
        assert_eq!(stream.collect().await?, bytes);

        // Both caches must retain the shortened 10s deadline, never the stale 60s GET deadline.
        clock.advance(Duration::from_secs(9));
        let gets_before = fake.state.lock().get_requests;
        assert!(
            controller
                .backend
                .existence
                .contains_fresh(&digest, clock.wall())
        );
        assert_eq!(
            controller
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("missing before shortened deadline")?
                .collect()
                .await?,
            bytes
        );
        assert_eq!(fake.state.lock().get_requests, gets_before);
        clock.advance(Duration::from_secs(1));
        assert!(
            !controller
                .backend
                .existence
                .contains_fresh(&digest, clock.wall())
        );
        assert!(
            controller
                .small
                .as_ref()
                .is_some_and(|small| small.get(&digest, clock.wall()).is_none())
        );
        let mut missing = Vec::new();
        controller.find_missing(&[digest], &mut missing).await?;
        assert!(missing.is_empty());
        assert_eq!(fake.state.lock().copy_requests, 1);
        assert!(controller.read(digest, ByteRange::FULL).await?.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn worker_negative_read_invalidates_controller_bytes() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
        let controller = cache.controller_content_store()?;
        let worker = cache.content_store()?;
        let bytes = Bytes::from_static(b"removed remotely");
        let digest = Digest::from_bytes(&bytes);
        controller
            .write(digest, BlobStream::from_bytes(bytes))
            .await?;
        fake.state.lock().objects.remove(&controller.key(digest));
        assert!(worker.read(digest, ByteRange::FULL).await?.is_none());
        assert!(controller.read(digest, ByteRange::FULL).await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn missing_head_invalidates_an_overlapping_small_get() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
        let content = cache.controller_content_store()?;
        let bytes = Bytes::from_static(b"overlapping get");
        let digest = Digest::from_bytes(&bytes);
        content.write(digest, BlobStream::from_bytes(bytes)).await?;
        content.invalidate_existence(&[digest]);
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().get_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let reader = content.clone();
        let task = tokio::spawn(async move {
            reader
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or_else(|| PortError::unavailable("missing"))?
                .collect()
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), started.notified()).await?;
        fake.state.lock().objects.remove(&content.key(digest));
        assert!(content.head_blob(digest, clock.wall()).await?.is_none());
        fake.state.lock().get_gate = None;
        release.notify_one();
        let _: Bytes = tokio::time::timeout(Duration::from_secs(5), task).await???;
        assert!(content.read(digest, ByteRange::FULL).await?.is_none());
        Ok(())
    }

    /// A blob that was never cached, found missing: what every client upload's `FindMissingBlobs`
    /// does to the digests it is about to upload.
    fn unrelated_blob() -> Digest {
        Digest::from_bytes(b"a blob some other build is looking for")
    }

    #[tokio::test]
    async fn a_miss_for_another_blob_does_not_stop_a_put_being_kept() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, json!({"chunking": "none"})).await?;
        let content = cache.controller_content_store()?;
        let bytes = Bytes::from(vec![3; 4096]);
        let digest = Digest::from_bytes(&bytes);
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().put_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let writer = content.clone();
        let write = tokio::spawn({
            let bytes = bytes.clone();
            async move { writer.write(digest, BlobStream::from_bytes(bytes)).await }
        });
        tokio::time::timeout(Duration::from_secs(5), started.notified()).await?;

        content.invalidate_existence(&[unrelated_blob()]);
        fake.state.lock().put_gate = None;
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), write).await???;

        assert!(
            content.knows_present(&digest),
            "the upload's presence is kept"
        );
        let gets = fake.state.lock().get_requests;
        let read = content.read(digest, ByteRange::FULL).await?;
        assert_eq!(read.ok_or("missing")?.collect().await?, bytes);
        assert_eq!(
            fake.state.lock().get_requests,
            gets,
            "its bytes are kept: the read makes no GET"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_miss_for_another_blob_does_not_stop_a_fill_being_kept() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, json!({"chunking": "none"})).await?;
        let bytes = Bytes::from(vec![4; 4096]);
        let digest = Digest::from_bytes(&bytes);
        cache
            .content_store()?
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        let cold = cache.controller_content_store()?;
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().get_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let reader = cold.clone();
        let read = tokio::spawn(async move { reader.read(digest, ByteRange::FULL).await });
        tokio::time::timeout(Duration::from_secs(5), started.notified()).await?;

        cold.invalidate_existence(&[unrelated_blob()]);
        fake.state.lock().get_gate = None;
        release.notify_one();
        let stream = tokio::time::timeout(Duration::from_secs(5), read)
            .await???
            .ok_or("missing")?;
        assert_eq!(stream.collect().await?, bytes);

        let gets = fake.state.lock().get_requests;
        let again = cold.read(digest, ByteRange::FULL).await?;
        assert_eq!(again.ok_or("missing")?.collect().await?, bytes);
        assert_eq!(
            fake.state.lock().get_requests,
            gets,
            "the fill was kept: the second read makes no GET"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_miss_for_another_blob_does_not_stop_a_head_being_kept() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, json!({"chunking": "none"})).await?;
        let content = cache.s3_content_store();
        let bytes = Bytes::from(vec![5; 4096]);
        let digest = Digest::from_bytes(&bytes);
        content.write(digest, BlobStream::from_bytes(bytes)).await?;
        content.invalidate_existence(&[digest]);
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().head_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let check = content.clone();
        let task = tokio::spawn(async move {
            let mut missing = Vec::new();
            check
                .find_missing(&[digest], &mut missing)
                .await
                .map(|()| missing)
        });
        tokio::time::timeout(Duration::from_secs(5), started.notified()).await?;

        content.invalidate_existence(&[unrelated_blob()]);
        fake.state.lock().head_gate = None;
        release.notify_one();
        assert!(
            tokio::time::timeout(Duration::from_secs(5), task)
                .await???
                .is_empty()
        );

        assert!(content.knows_present(&digest), "the HEAD's answer is kept");
        Ok(())
    }

    #[tokio::test]
    async fn misses_for_the_same_blob_share_one_read_while_others_are_found_missing() -> TestResult
    {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, clock, json!({"chunking": "none"})).await?;
        let bytes = Bytes::from(vec![6; 4096]);
        let digest = Digest::from_bytes(&bytes);
        cache
            .content_store()?
            .write(digest, BlobStream::from_bytes(bytes.clone()))
            .await?;
        let cold = cache.controller_content_store()?;
        let before = fake.state.lock().get_requests;
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().get_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let first = {
            let store = cold.clone();
            tokio::spawn(async move { store.read(digest, ByteRange::FULL).await })
        };
        tokio::time::timeout(Duration::from_secs(5), started.notified()).await?;

        cold.invalidate_existence(&[unrelated_blob()]);
        let second = {
            let store = cold.clone();
            tokio::spawn(async move { store.read(digest, ByteRange::FULL).await })
        };
        // The runtime is single-threaded: one yield lets the second read reach the flight.
        tokio::task::yield_now().await;
        fake.state.lock().get_gate = None;
        release.notify_one();
        release.notify_one();

        for read in [first, second] {
            let stream = tokio::time::timeout(Duration::from_secs(5), read)
                .await???
                .ok_or("missing")?;
            assert_eq!(stream.collect().await?, bytes);
        }
        assert_eq!(
            fake.state.lock().get_requests - before,
            1,
            "an unrelated miss does not start a second read"
        );
        Ok(())
    }

    #[tokio::test]
    async fn invalidation_during_head_does_not_restore_cached_presence() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
        let content = cache.s3_content_store();
        let bytes = Bytes::from_static(b"stale head");
        let digest = Digest::from_bytes(&bytes);
        content.write(digest, BlobStream::from_bytes(bytes)).await?;
        content.invalidate_existence(&[digest]);
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        fake.state.lock().head_gate = Some((Arc::clone(&started), Arc::clone(&release)));
        let check = content.clone();
        let task = tokio::spawn(async move {
            let mut missing = Vec::new();
            check
                .find_missing(&[digest], &mut missing)
                .await
                .map(|()| missing)
        });
        tokio::time::timeout(Duration::from_secs(5), started.notified()).await?;
        fake.state.lock().objects.remove(&content.key(digest));
        content.invalidate_existence(&[digest]);
        fake.state.lock().head_gate = None;
        release.notify_one();
        assert!(
            tokio::time::timeout(Duration::from_secs(5), task)
                .await???
                .is_empty()
        );
        let mut missing = Vec::new();
        content.find_missing(&[digest], &mut missing).await?;
        assert_eq!(missing, vec![digest]);
        Ok(())
    }

    #[tokio::test]
    async fn find_missing_bounds_head_concurrency_and_uses_existence_cache() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        fake.state.lock().head_delay = Duration::from_millis(20);
        let cache = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({
                "tuning": {
                    "head_concurrency": 3,
                    "existence_ttl": "5m"
                }
            }),
        )
        .await?;
        let content = cache.s3_content_store();

        let digests: Vec<Digest> = (0_u32..10)
            .map(|i| Digest::from_bytes(format!("blob-{i}").as_bytes()))
            .collect();
        for &digest in &digests[..5] {
            let bytes = Bytes::from(format!(
                "blob-{}",
                digests
                    .iter()
                    .position(|d| *d == digest)
                    .unwrap_or_default()
            ));
            content.write(digest, BlobStream::from_bytes(bytes)).await?;
        }
        // Invalidate existence cache for the written blobs so find_missing must HeadObject all 10.
        for digest in &digests[..5] {
            cache.existence_cache().invalidate(digest);
        }

        let mut missing = Vec::new();
        content.find_missing(&digests, &mut missing).await?;
        assert_eq!(missing, digests[5..]);

        {
            let guard = fake.state.lock();
            assert_eq!(guard.head_requests, 10);
            assert!(
                guard.max_concurrent_heads.load(Ordering::SeqCst) <= 3,
                "max concurrent heads exceeded 3: {}",
                guard.max_concurrent_heads.load(Ordering::SeqCst)
            );
        }

        // Second find_missing hits existence cache for the 5 present blobs (only 5 missing HEADs).
        content.find_missing(&digests, &mut missing).await?;
        assert_eq!(missing, digests[5..]);
        assert_eq!(fake.state.lock().head_requests, 15);

        // A worker observation invalidates a positive entry without a controller read.
        let key0 = content.key(digests[0]);
        fake.state.lock().objects.remove(&key0);
        content.find_missing(&[digests[0]], &mut missing).await?;
        assert!(missing.is_empty());
        let heads_before = fake.state.lock().head_requests;
        content.invalidate_existence(&[digests[0]]);
        content.find_missing(&[digests[0]], &mut missing).await?;
        assert_eq!(missing, vec![digests[0]]);
        assert_eq!(fake.state.lock().head_requests, heads_before + 1);
        Ok(())
    }

    /// A client asks whether a blob is present before it uploads, for every blob of every action;
    /// that must not make the blob look recently used, or the checks alone decide what stays.
    #[tokio::test]
    async fn an_existence_check_does_not_refresh_a_small_blob() -> TestResult {
        let clock = test_clock();
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        // A small-blob cache that holds two blobs of 100 bytes and no third.
        let cache = make_cache(
            &fake,
            clock,
            json!({"chunking": "none", "tuning": {
                "small_blob_cache_bytes": "2400B", "small_blob_max_bytes": "128B",
            }}),
        )
        .await?;
        let store = cache.controller_content_store()?;
        let blobs: Vec<(Digest, Bytes)> = (0_u8..3)
            .map(|index| {
                let bytes = Bytes::from(vec![index; 100]);
                (Digest::from_bytes(&bytes), bytes)
            })
            .collect();
        for (digest, bytes) in &blobs[..2] {
            store
                .write(*digest, BlobStream::from_bytes(bytes.clone()))
                .await?;
        }

        let mut missing = Vec::new();
        store.find_missing(&[blobs[0].0], &mut missing).await?;
        assert!(missing.is_empty(), "the check finds it");
        store
            .write(blobs[2].0, BlobStream::from_bytes(blobs[2].1.clone()))
            .await?;

        let gets = fake.state.lock().get_requests;
        let read = store.read(blobs[1].0, ByteRange::FULL).await?;
        assert_eq!(read.ok_or("missing")?.collect().await?, blobs[1].1);
        assert_eq!(
            fake.state.lock().get_requests,
            gets,
            "the blob nobody asked about was kept, so the check did not make the other one newer"
        );
        let read = store.read(blobs[0].0, ByteRange::FULL).await?;
        assert_eq!(read.ok_or("missing")?.collect().await?, blobs[0].1);
        assert_eq!(
            fake.state.lock().get_requests,
            gets + 1,
            "the cache holds two blobs: the one that was asked about was the oldest, and went"
        );
        Ok(())
    }

    #[tokio::test]
    async fn knows_present_is_what_the_caches_hold_and_makes_no_request() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(
            &fake,
            Arc::clone(&clock),
            json!({ "tuning": { "existence_ttl": "5m" } }),
        )
        .await?;
        let content = cache.s3_content_store();
        let written = Digest::from_bytes(b"written");
        let stored_elsewhere = Digest::from_bytes(b"stored elsewhere");
        fake.state.lock().objects.insert(
            content.key(stored_elsewhere),
            StoredObject {
                format: None,
                data: b"stored elsewhere".to_vec(),
                last_modified: clock.wall(),
                expiration: None,
                encoding: None,
                metadata: HeaderMap::new(),
            },
        );
        content
            .write(
                written,
                BlobStream::from_bytes(Bytes::from_static(b"written")),
            )
            .await?;

        assert!(content.knows_present(&Digest::EMPTY));
        assert!(content.knows_present(&written));
        assert!(
            !content.knows_present(&stored_elsewhere),
            "a blob only S3 holds is unknown, not absent"
        );
        content.invalidate_existence(&[written]);
        assert!(!content.knows_present(&written));
        content
            .write(
                written,
                BlobStream::from_bytes(Bytes::from_static(b"written")),
            )
            .await?;
        assert!(content.knows_present(&written));
        clock.advance(Duration::from_mins(6));
        assert!(
            !content.knows_present(&written),
            "an entry past the existence TTL no longer vouches"
        );
        assert_eq!(fake.state.lock().head_requests, 0);
        Ok(())
    }

    #[tokio::test]
    async fn read_range_with_clipping_and_at_end() -> TestResult {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(
            1_794_960_000_000,
        )));
        let fake = FakeS3::start("example-bucket", Arc::clone(&clock)).await?;
        let cache = make_cache(&fake, Arc::clone(&clock), json!({})).await?;
        let content = cache.s3_content_store();

        let payload = b"abcdefghij";
        let digest = Digest::from_bytes(payload);
        content
            .write(digest, BlobStream::from_bytes(Bytes::from_static(payload)))
            .await?;

        let stream = content
            .read(
                digest,
                ByteRange {
                    offset: 0,
                    limit: NonZeroU64::new(100),
                },
            )
            .await?
            .ok_or("range covering full object exists")?;
        assert_eq!(stream.size, 10);
        assert_eq!(stream.collect().await?.as_ref(), payload);
        Ok(())
    }
}
