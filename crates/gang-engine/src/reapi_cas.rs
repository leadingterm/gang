//! `REAPI v2` `ContentAddressableStorage` (`CAS`) gRPC service and shared in-flight blob budget.
//!
//! Implements `FindMissingBlobs`, `BatchUpdateBlobs`, `BatchReadBlobs`, and paginated `GetTree`
//! over an [`Arc<C>`](Arc) implementing [`gang_spi::ContentStore`], bounded by [`InflightBlobBudget`]
//! (`max_inflight_blob_bytes`). `SplitBlob`, `GetChunkMapping`, `SpliceBlob`, and
//! `RegisterChunkMapping` return `UNIMPLEMENTED`.

use std::collections::{HashSet, VecDeque};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use base64::Engine as _;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use bytes::Bytes;
use futures::StreamExt as _;
use futures::stream::{self, BoxStream};
use gang_cas::{Compression, DEFAULT_ZSTD_LEVEL, decompress_zstd_bounded};
use gang_reapi::build::bazel::remote::execution::v2::content_addressable_storage_server::{
    ContentAddressableStorage, ContentAddressableStorageServer,
};
use gang_reapi::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchReadBlobsResponse, BatchUpdateBlobsRequest,
    BatchUpdateBlobsResponse, Digest as ProtoDigest, Directory, FindMissingBlobsRequest,
    FindMissingBlobsResponse, GetChunkMappingRequest, GetChunkMappingResponse, GetTreeRequest,
    GetTreeResponse, RegisterChunkMappingRequest, RegisterChunkMappingResponse, SpliceBlobRequest,
    SpliceBlobResponse, SplitBlobRequest, SplitBlobResponse, batch_read_blobs_response,
    batch_update_blobs_response, compressor, digest_function,
};
use gang_reapi::google::rpc::{Code as RpcCode, Status as RpcStatus};
use gang_reapi::{from_proto, to_proto};
use gang_spi::{BlobStream, ByteRange, ContentStore, PortError, Rejection};
use gang_types::{Digest, NonZeroBytes};
use prost::Message as _;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tonic::{Request, Response, Status, Streaming};

use crate::cache_frame::framed_len;
use crate::cache_limit::{CacheAdmission, CacheClass, charged_unary};

const DEFAULT_MAX_BATCH_BYTES: NonZeroBytes = NonZeroBytes::mib(4);
const DEFAULT_MAX_TREE_PAGE_SIZE: NonZeroUsize = NonZeroUsize::MIN.saturating_add(1023);
const DEFAULT_MAX_TREE_DIRECTORIES: NonZeroUsize = NonZeroUsize::MIN.saturating_add(99_999);

/// Maximum number of CAS store operations polled concurrently per request.
const BATCH_IO_CONCURRENCY: usize = 16;
const TREE_MISSING_WINDOW: usize = 64;
const MIN_BATCH_DIGEST_FIELD_BYTES: u64 = 68;
const MAX_BATCH_STATUS_MESSAGE_BYTES: usize = 96;
const MAX_BATCH_RESPONSE_ITEM_OVERHEAD: u64 = 200;
const MAX_MISSING_DIGEST_FIELD_BYTES: u64 = 78;

const TREE_TOKEN_PREFIX: &str = "v1:";
const TREE_TOKEN_BYTES: usize = 48;

pub(crate) fn minimum_cache_budget(configured: u64, message_limit: u64) -> u64 {
    let items = message_limit.div_ceil(MIN_BATCH_DIGEST_FIELD_BYTES);
    let read_retained = zstd_bound(message_limit) + items * (64 + MAX_BATCH_RESPONSE_ITEM_OVERHEAD);
    let read = message_limit.max(framed_len(read_retained)) + read_retained;
    let update = InflightBlobBudget::required_capacity(
        configured,
        message_limit,
        batch_response_space(items) + message_limit,
    );
    InflightBlobBudget::required_capacity(
        configured,
        message_limit,
        read.max(response_space(message_limit)),
    )
    .max(update)
}

pub(crate) fn batch_response_space(items: u64) -> u64 {
    response_space(items * MAX_BATCH_RESPONSE_ITEM_OVERHEAD)
}

fn missing_response_space(items: u64) -> u64 {
    response_space(items * MAX_MISSING_DIGEST_FIELD_BYTES)
}

fn response_space(payload: u64) -> u64 {
    payload + framed_len(payload)
}

fn zstd_bound(bytes: u64) -> u64 {
    zstd::zstd_safe::compress_bound(usize::try_from(bytes).unwrap_or(usize::MAX)) as u64
}

#[derive(Debug)]
struct BudgetInner {
    capacity: u64,
    unit: u64,
    permits: Arc<Semaphore>,
    intake: Semaphore,
    released: Notify,
    granted: AtomicU64,
}

struct WakeIntakeOnCancel<'a>(Option<&'a Notify>);

impl Drop for WakeIntakeOnCancel<'_> {
    fn drop(&mut self) {
        if let Some(released) = self.0 {
            released.notify_one();
        }
    }
}

/// Shared byte-level semaphore bounding cache payload bytes held in flight concurrently.
///
/// Maps to `[server] max_inflight_blob_bytes`.
#[derive(Debug, Clone)]
pub struct InflightBlobBudget {
    inner: Arc<BudgetInner>,
    public: Option<PublicByteWait>,
}

#[derive(Clone)]
struct PublicByteWait {
    admission: Arc<CacheAdmission>,
    class: CacheClass,
}

impl std::fmt::Debug for PublicByteWait {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PublicByteWait")
            .field("class", &self.class)
            .finish_non_exhaustive()
    }
}

/// RAII permit reserving `bytes` from an [`InflightBlobBudget`].
///
/// Dropping the permit returns its reserved bytes to the budget and wakes waiting callers.
#[derive(Debug)]
pub struct BlobPermit {
    bytes: u64,
    inner: Arc<BudgetInner>,
    permit: Option<OwnedSemaphorePermit>,
}

impl BlobPermit {
    /// Returns the number of bytes reserved by this permit.
    #[must_use]
    pub const fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Combines reservations from the same budget without releasing bytes.
    pub(crate) fn merge(&mut self, mut other: Self) {
        self.bytes = self.bytes.saturating_add(other.bytes);
        if let Some(other) = other.permit.take() {
            if let Some(permit) = self.permit.as_mut() {
                permit.merge(other);
            } else {
                self.permit = Some(other);
            }
        }
    }

    /// Releases the reservation above `new_bytes`, retaining at most the current size.
    pub(crate) fn shrink(&mut self, new_bytes: u64) {
        if new_bytes >= self.bytes {
            return;
        }
        self.bytes = new_bytes;
        if let Some(permit) = &mut self.permit {
            let wanted = usize::try_from(new_bytes.div_ceil(self.inner.unit)).unwrap_or(usize::MAX);
            let released = permit.num_permits().saturating_sub(wanted);
            if released != 0
                && let Some(released) = permit.split(released)
            {
                self.inner.release(released);
            }
        }
    }
}

impl Drop for BlobPermit {
    fn drop(&mut self) {
        if let Some(permit) = self.permit.take() {
            self.inner.release(permit);
        }
    }
}

impl BudgetInner {
    fn release(&self, permit: OwnedSemaphorePermit) {
        let units = permit.num_permits() as u64;
        self.granted.fetch_sub(units, Ordering::Relaxed);
        drop(permit);
        if units != 0 {
            self.released.notify_one();
        }
    }

    fn unit(capacity: u64) -> u64 {
        let max_permits = u64::from(u32::MAX).min(Semaphore::MAX_PERMITS as u64);
        let mut unit = 1;
        while capacity / unit > max_permits {
            unit *= 1024;
        }
        unit
    }

    fn units_for(&self, bytes: u64) -> Result<u32, Status> {
        if bytes > self.capacity {
            return Err(Status::failed_precondition(format!(
                "requested {bytes} in-flight blob bytes exceeds budget capacity of {} bytes",
                self.capacity
            )));
        }
        u32::try_from(bytes.div_ceil(self.unit)).map_err(|_| {
            Status::failed_precondition("in-flight byte reservation exceeds semaphore capacity")
        })
    }
}

impl InflightBlobBudget {
    /// Creates a new in-flight byte budget with capacity `max_inflight_blob_bytes`.
    #[must_use]
    pub fn new(max_inflight_blob_bytes: NonZeroBytes) -> Self {
        let capacity = max_inflight_blob_bytes.as_u64();
        let unit = BudgetInner::unit(capacity);
        let units = usize::try_from(capacity / unit).unwrap_or(Semaphore::MAX_PERMITS);
        Self {
            inner: Arc::new(BudgetInner {
                capacity: (units as u64) * unit,
                unit,
                permits: Arc::new(Semaphore::new(units)),
                intake: Semaphore::new(1),
                released: Notify::new(),
                granted: AtomicU64::new(0),
            }),
            public: None,
        }
    }

    pub(crate) fn with_admission(&self, admission: &Arc<CacheAdmission>) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            public: Some(PublicByteWait {
                admission: Arc::clone(admission),
                class: CacheClass::Unary,
            }),
        }
    }

    pub(crate) fn for_streaming(&self) -> Self {
        self.for_class(CacheClass::Streaming)
    }

    pub(crate) fn for_class(&self, class: CacheClass) -> Self {
        let mut budget = self.clone();
        if let Some(public) = &mut budget.public {
            public.class = class;
        }
        budget
    }

    /// Returns the total byte capacity of this budget.
    #[must_use]
    pub fn capacity(&self) -> u64 {
        self.inner.capacity
    }

    /// Returns the currently unreserved byte capacity.
    #[must_use]
    pub fn available(&self) -> u64 {
        (self.inner.permits.available_permits() as u64) * self.inner.unit
    }

    pub(crate) fn granted(&self) -> u64 {
        self.inner.granted.load(Ordering::Relaxed) * self.inner.unit
    }

    /// Reserves `bytes` from the budget, waiting if another in-flight operation currently holds them.
    ///
    /// # Errors
    ///
    /// Returns [`Status::failed_precondition`] if `bytes` exceeds the total budget and
    /// [`Status::resource_exhausted`] if the public admission wait expires.
    pub async fn acquire(&self, bytes: u64) -> Result<BlobPermit, Status> {
        if let Some(permit) = self.try_acquire(bytes)? {
            return Ok(permit);
        }
        let units = self.inner.units_for(bytes)?;
        let reservation = async {
            let mut wake_intake = WakeIntakeOnCancel(Some(&self.inner.released));
            let permit = Arc::clone(&self.inner.permits)
                .acquire_many_owned(units)
                .await
                .map_err(|_| Status::unavailable("in-flight byte pool closed"))?;
            wake_intake.0 = None;
            Ok(self.wrap(bytes, Some(permit)))
        };
        self.wait_for_bytes(reservation).await
    }

    pub(crate) async fn acquire_pair(
        &self,
        first: u64,
        second: u64,
    ) -> Result<(BlobPermit, BlobPermit), Status> {
        if let Some(pair) = self.try_acquire_pair(first, second)? {
            return Ok(pair);
        }
        let (first_units, second_units, total_units) = self.pair_units(first, second)?;
        let reservation = async {
            let mut wake_intake = WakeIntakeOnCancel(Some(&self.inner.released));
            let permit = Arc::clone(&self.inner.permits)
                .acquire_many_owned(total_units)
                .await
                .map_err(|_| Status::unavailable("in-flight byte pool closed"))?;
            wake_intake.0 = None;
            Ok(self.split_pair(first, first_units, second, second_units, permit))
        };
        self.wait_for_bytes(reservation).await
    }

    pub(crate) fn try_acquire_pair(
        &self,
        first: u64,
        second: u64,
    ) -> Result<Option<(BlobPermit, BlobPermit)>, Status> {
        let (first_units, second_units, total_units) = self.pair_units(first, second)?;
        if total_units == 0 {
            return Ok(Some((self.wrap(0, None), self.wrap(0, None))));
        }
        match Arc::clone(&self.inner.permits).try_acquire_many_owned(total_units) {
            Ok(permit) => Ok(Some(self.split_pair(
                first,
                first_units,
                second,
                second_units,
                permit,
            ))),
            Err(TryAcquireError::NoPermits) => Ok(None),
            Err(TryAcquireError::Closed) => Err(Status::unavailable("in-flight byte pool closed")),
        }
    }

    fn pair_units(&self, first: u64, second: u64) -> Result<(u32, u32, u32), Status> {
        let first_units = self.inner.units_for(first)?;
        let second_units = self.inner.units_for(second)?;
        let max_units = u32::try_from(self.inner.capacity / self.inner.unit).unwrap_or(u32::MAX);
        let total_units = first_units
            .checked_add(second_units)
            .filter(|total| *total <= max_units)
            .ok_or_else(|| {
                Status::failed_precondition(format!(
                    "requested {} in-flight blob bytes exceeds budget capacity of {} bytes",
                    first.saturating_add(second),
                    self.inner.capacity
                ))
            })?;
        Ok((first_units, second_units, total_units))
    }

    fn split_pair(
        &self,
        first: u64,
        first_units: u32,
        second: u64,
        second_units: u32,
        mut permit: OwnedSemaphorePermit,
    ) -> (BlobPermit, BlobPermit) {
        if first_units == 0 {
            return (self.wrap(0, None), self.wrap(second, Some(permit)));
        }
        if second_units == 0 {
            return (self.wrap(first, Some(permit)), self.wrap(0, None));
        }
        let second_permit = permit.split(second_units as usize);
        (
            self.wrap(first, Some(permit)),
            self.wrap(second, second_permit),
        )
    }

    pub(crate) async fn acquire_intake(&self, bytes: u64) -> Result<BlobPermit, Status> {
        let units = self.inner.units_for(bytes)?;
        if units == 0 {
            return Ok(self.wrap(0, None));
        }
        let turn = self.inner.intake.try_acquire().ok();
        if turn.is_some()
            && let Some(permit) = self.try_reserve(bytes, units)?
        {
            return Ok(permit);
        }
        let reservation = async {
            let _turn = match turn {
                Some(turn) => turn,
                None => self
                    .inner
                    .intake
                    .acquire()
                    .await
                    .map_err(|_| Status::unavailable("cache request byte gate closed"))?,
            };
            loop {
                let released = self.inner.released.notified();
                if let Some(permit) = self.try_reserve(bytes, units)? {
                    return Ok(permit);
                }
                released.await;
            }
        };
        self.wait_for_bytes(reservation).await
    }

    async fn wait_for_bytes<T>(
        &self,
        reservation: impl std::future::Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        match &self.public {
            Some(public) => {
                public
                    .admission
                    .wait_for_bytes(public.class, reservation)
                    .await
            }
            None => reservation.await,
        }
    }

    fn wrap(&self, bytes: u64, permit: Option<OwnedSemaphorePermit>) -> BlobPermit {
        if let Some(permit) = &permit {
            self.inner
                .granted
                .fetch_add(permit.num_permits() as u64, Ordering::Relaxed);
        }
        BlobPermit {
            bytes,
            inner: Arc::clone(&self.inner),
            permit,
        }
    }

    fn required_capacity(configured: u64, request: u64, extra: u64) -> u64 {
        let unit = BudgetInner::unit(configured);
        (request.div_ceil(unit) + extra.div_ceil(unit)) * unit
    }

    /// Attempts to reserve `bytes` immediately without waiting.
    ///
    /// Returns `Ok(None)` if fewer than `bytes` are currently available.
    ///
    /// # Errors
    ///
    /// Returns [`Status::failed_precondition`] if `bytes` exceeds [`capacity`](Self::capacity).
    pub fn try_acquire(&self, bytes: u64) -> Result<Option<BlobPermit>, Status> {
        if bytes == 0 {
            return Ok(Some(self.wrap(0, None)));
        }
        self.try_reserve(bytes, self.inner.units_for(bytes)?)
    }

    fn try_reserve(&self, bytes: u64, units: u32) -> Result<Option<BlobPermit>, Status> {
        match Arc::clone(&self.inner.permits).try_acquire_many_owned(units) {
            Ok(permit) => Ok(Some(self.wrap(bytes, Some(permit)))),
            Err(TryAcquireError::NoPermits) => Ok(None),
            Err(TryAcquireError::Closed) => Err(Status::unavailable("in-flight byte pool closed")),
        }
    }
}

/// Configuration for [`CasService`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CasConfig {
    /// Maximum batch payload or encoded `GetTreeResponse` size (the gRPC message limit).
    pub max_batch_total_size_bytes: NonZeroBytes,
    /// Maximum number of `Directory` messages emitted in a single `GetTreeResponse` page.
    pub max_tree_page_size: NonZeroUsize,
    /// Maximum number of unique directories traversed in a single `GetTree` call.
    pub max_tree_directories: NonZeroUsize,
}

impl Default for CasConfig {
    fn default() -> Self {
        Self {
            max_batch_total_size_bytes: DEFAULT_MAX_BATCH_BYTES,
            max_tree_page_size: DEFAULT_MAX_TREE_PAGE_SIZE,
            max_tree_directories: DEFAULT_MAX_TREE_DIRECTORIES,
        }
    }
}

/// `REAPI v2` `ContentAddressableStorage` gRPC server backed by a [`ContentStore`].
#[derive(Debug, Clone)]
pub struct CasService<C> {
    store: Arc<C>,
    budget: InflightBlobBudget,
    config: CasConfig,
}

/// Reads one blob of a `BatchReadBlobs` request into its response item.
async fn read_batch_item<C: ContentStore>(
    store: &C,
    use_zstd: bool,
    proto: ProtoDigest,
    digest: Digest,
) -> batch_read_blobs_response::Response {
    let result = if digest.is_empty() {
        Ok((Bytes::new(), compressor::Value::Identity as i32))
    } else {
        match store.read(digest, ByteRange::FULL).await {
            Ok(None) => Err(not_found_rpc_status(format!("blob {digest} not found"))),
            Ok(Some(stream)) => match stream.collect().await {
                Ok(raw) if use_zstd => zstd::bulk::compress(&raw, DEFAULT_ZSTD_LEVEL)
                    .map(|data| (Bytes::from(data), compressor::Value::Zstd as i32))
                    .map_err(|err| port_error_to_rpc_status(&PortError::backend(err))),
                Ok(raw) => Ok((raw, compressor::Value::Identity as i32)),
                Err(err) => Err(port_error_to_rpc_status(&err)),
            },
            Err(err) => Err(port_error_to_rpc_status(&err)),
        }
    };
    let (data, compressor, status) = match result {
        Ok((data, compressor)) => (data, compressor, ok_rpc_status()),
        Err(status) => (Bytes::new(), compressor::Value::Identity as i32, status),
    };
    batch_read_blobs_response::Response {
        digest: Some(proto),
        data,
        compressor,
        status: Some(bound_batch_status(status)),
    }
}

impl<C: ContentStore> CasService<C> {
    /// Creates a [`CasService`] backed by `store`, `budget`, and `config`.
    #[must_use]
    pub const fn new(store: Arc<C>, budget: InflightBlobBudget, config: CasConfig) -> Self {
        Self {
            store,
            budget,
            config,
        }
    }

    /// Creates a [`CasService`] with default [`CasConfig`].
    #[must_use]
    pub fn with_defaults(store: Arc<C>, budget: InflightBlobBudget) -> Self {
        Self::new(store, budget, CasConfig::default())
    }

    /// Wraps this service in a tonic [`ContentAddressableStorageServer`].
    #[must_use]
    pub fn into_server(self) -> ContentAddressableStorageServer<Self> {
        ContentAddressableStorageServer::new(self)
    }
}

/// Validates that `digest_function` is either `UNKNOWN` (REAPI <= v2.12 default) or `SHA256`.
pub(crate) fn validate_sha256_function(digest_function: i32) -> Result<(), Status> {
    match digest_function::Value::try_from(digest_function) {
        Ok(digest_function::Value::Unknown | digest_function::Value::Sha256) => Ok(()),
        Ok(other) => Err(Status::invalid_argument(format!(
            "unsupported digest function {other:?}; only SHA256 is supported"
        ))),
        Err(_) => Err(Status::invalid_argument(format!(
            "unknown digest function {digest_function}"
        ))),
    }
}

/// Parses an optional `REAPI v2` protobuf digest into a validated [`Digest`].
pub(crate) fn parse_proto_digest(
    proto: Option<&ProtoDigest>,
    field_name: &str,
) -> Result<Digest, Status> {
    let proto = proto.ok_or_else(|| Status::invalid_argument(format!("missing {field_name}")))?;
    from_proto(proto)
        .map_err(|err| Status::invalid_argument(format!("invalid {field_name}: {err}")))
}

/// Maps a [`PortError`] to a `tonic::Status`.
pub(crate) fn map_port_error(error: &PortError) -> Status {
    match error {
        PortError::NotFound(_) => Status::not_found(error.to_string()),
        PortError::Rejected {
            reason: Rejection::OutOfRange,
            ..
        } => Status::out_of_range(error.to_string()),
        PortError::Rejected {
            reason:
                Rejection::ResourceExhausted
                | Rejection::DiskShortage
                | Rejection::AttemptScratchQuota { .. },
            ..
        } => Status::resource_exhausted(error.to_string()),
        PortError::Rejected {
            reason: Rejection::DigestMismatch | Rejection::MalformedRequest,
            ..
        } => Status::invalid_argument(error.to_string()),
        PortError::Rejected {
            reason: Rejection::PolicyDenied | Rejection::PrincipalRevoked,
            ..
        } => Status::permission_denied(error.to_string()),
        PortError::Rejected {
            reason: Rejection::InvalidProof,
            ..
        } => Status::unauthenticated(error.to_string()),
        PortError::Rejected {
            reason:
                Rejection::WorkerRetiring
                | Rejection::RetirementUnsupported
                | Rejection::CacheDirectoryLocked,
            ..
        } => Status::failed_precondition(error.to_string()),
        PortError::Unsupported { .. } => Status::unimplemented(error.to_string()),
        PortError::Unavailable(_) => Status::unavailable(error.to_string()),
        PortError::Config(_) | PortError::Backend(_) => Status::internal(error.to_string()),
    }
}

/// Maps a [`PortError`] to a `google.rpc.Status` for per-item batch responses.
pub(crate) fn port_error_to_rpc_status(error: &PortError) -> RpcStatus {
    let code = match error {
        PortError::NotFound(_) => RpcCode::NotFound,
        PortError::Rejected {
            reason: Rejection::OutOfRange,
            ..
        } => RpcCode::OutOfRange,
        PortError::Rejected {
            reason:
                Rejection::ResourceExhausted
                | Rejection::DiskShortage
                | Rejection::AttemptScratchQuota { .. },
            ..
        } => RpcCode::ResourceExhausted,
        PortError::Rejected {
            reason: Rejection::DigestMismatch | Rejection::MalformedRequest,
            ..
        } => RpcCode::InvalidArgument,
        PortError::Rejected {
            reason: Rejection::PolicyDenied | Rejection::PrincipalRevoked,
            ..
        } => RpcCode::PermissionDenied,
        PortError::Rejected {
            reason: Rejection::InvalidProof,
            ..
        } => RpcCode::Unauthenticated,
        PortError::Rejected {
            reason:
                Rejection::WorkerRetiring
                | Rejection::RetirementUnsupported
                | Rejection::CacheDirectoryLocked,
            ..
        } => RpcCode::FailedPrecondition,
        PortError::Unsupported { .. } => RpcCode::Unimplemented,
        PortError::Unavailable(_) => RpcCode::Unavailable,
        PortError::Config(_) | PortError::Backend(_) => RpcCode::Internal,
    };
    RpcStatus {
        code: code as i32,
        message: error.to_string(),
        details: Vec::new(),
    }
}

fn ok_rpc_status() -> RpcStatus {
    RpcStatus {
        code: RpcCode::Ok as i32,
        message: String::new(),
        details: Vec::new(),
    }
}

fn invalid_arg_rpc_status(message: impl Into<String>) -> RpcStatus {
    RpcStatus {
        code: RpcCode::InvalidArgument as i32,
        message: message.into(),
        details: Vec::new(),
    }
}

fn not_found_rpc_status(message: impl Into<String>) -> RpcStatus {
    RpcStatus {
        code: RpcCode::NotFound as i32,
        message: message.into(),
        details: Vec::new(),
    }
}

fn bound_batch_status(mut status: RpcStatus) -> RpcStatus {
    if status.message.len() > MAX_BATCH_STATUS_MESSAGE_BYTES {
        status.message.truncate(
            status
                .message
                .floor_char_boundary(MAX_BATCH_STATUS_MESSAGE_BYTES),
        );
        status.message.shrink_to_fit();
    }
    status
}

fn parse_batch_compressor(value: i32) -> Result<Compression, String> {
    match compressor::Value::try_from(value) {
        Ok(compressor::Value::Identity) => Ok(Compression::Identity),
        Ok(compressor::Value::Zstd) => Ok(Compression::Zstd),
        Ok(other) => Err(format!("unsupported batch compressor {other:?}")),
        Err(_) => Err(format!("unknown batch compressor {value}")),
    }
}

fn decode_batch_payload(
    digest: Digest,
    compression: Compression,
    data: Bytes,
) -> Result<Bytes, PortError> {
    match compression {
        Compression::Identity => {
            let actual_size = u64::try_from(data.len()).unwrap_or(u64::MAX);
            if actual_size != digest.size() || Digest::from_bytes(&data) != digest {
                return Err(PortError::refused(Rejection::DigestMismatch));
            }
            Ok(data)
        }
        Compression::Zstd => decompress_zstd_bounded(digest, &data),
    }
}

fn encode_tree_token(root: Digest, skip: u64) -> String {
    let mut raw = [0_u8; TREE_TOKEN_BYTES];
    raw[..32].copy_from_slice(root.hash());
    raw[32..40].copy_from_slice(&root.size().to_le_bytes());
    raw[40..48].copy_from_slice(&skip.to_le_bytes());
    let encoded = BASE64_URL_SAFE_NO_PAD.encode(raw);
    format!("{TREE_TOKEN_PREFIX}{encoded}")
}

fn decode_tree_token(token: &str, expected_root: Digest) -> Result<u64, Status> {
    let Some(payload) = token.strip_prefix(TREE_TOKEN_PREFIX) else {
        return Err(Status::invalid_argument("invalid GetTree page_token"));
    };
    let bytes = BASE64_URL_SAFE_NO_PAD
        .decode(payload.as_bytes())
        .map_err(|_| Status::invalid_argument("invalid GetTree page_token"))?;
    if bytes.len() != TREE_TOKEN_BYTES {
        return Err(Status::invalid_argument("invalid GetTree page_token"));
    }
    let mut hash = [0_u8; 32];
    hash.copy_from_slice(&bytes[..32]);
    let mut size_buf = [0_u8; 8];
    size_buf.copy_from_slice(&bytes[32..40]);
    let mut skip_buf = [0_u8; 8];
    skip_buf.copy_from_slice(&bytes[40..48]);

    let token_root = Digest::new(hash, u64::from_le_bytes(size_buf));
    if token_root != expected_root {
        return Err(Status::invalid_argument(
            "GetTree page_token does not match root_digest",
        ));
    }
    Ok(u64::from_le_bytes(skip_buf))
}

async fn read_directory<C: ContentStore>(
    store: &C,
    digest: Digest,
) -> Result<Option<Directory>, Status> {
    if digest.is_empty() {
        return Ok(Some(Directory::default()));
    }
    let Some(stream) = store
        .read(digest, ByteRange::FULL)
        .await
        .map_err(|err| map_port_error(&err))?
    else {
        return Ok(None);
    };
    let raw = stream.collect().await.map_err(|err| map_port_error(&err))?;
    Directory::decode(raw)
        .map(Some)
        .map_err(|err| Status::data_loss(format!("corrupt Directory proto {digest}: {err}")))
}

fn directory_entry_bytes(size: u64) -> u64 {
    let size_usize = usize::try_from(size).unwrap_or(usize::MAX);
    size.saturating_add(1 + prost::length_delimiter_len(size_usize) as u64)
}

type DirectoryReads = BoxStream<'static, (BlobPermit, Result<Option<Directory>, Status>)>;

struct TreeTraversalState<C> {
    store: Arc<C>,
    budget: InflightBlobBudget,
    root_digest: Digest,
    page_size: usize,
    page_byte_limit: u64,
    page_permits: Vec<BlobPermit>,
    max_directories: usize,
    skip: u64,
    emitted_count: u64,
    queue: VecDeque<Digest>,
    visited: HashSet<Digest>,
    lookahead: Option<(Directory, BlobPermit)>,
    yielded_any: bool,
    done: bool,
}

impl<C: ContentStore> TreeTraversalState<C> {
    fn enqueue_children(&mut self, dir: &Directory) -> Result<(), Status> {
        for child in &dir.directories {
            let child_digest = parse_proto_digest(child.digest.as_ref(), "DirectoryNode.digest")?;
            if self.visited.contains(&child_digest) {
                continue;
            }
            if self.visited.len() >= self.max_directories {
                return Err(Status::resource_exhausted(format!(
                    "directory tree exceeds maximum traversal limit of {} directories",
                    self.max_directories
                )));
            }
            self.visited.insert(child_digest);
            self.queue.push_back(child_digest);
        }
        Ok(())
    }

    async fn prune_missing_directories(&mut self) -> Result<(), Status> {
        while !self.queue.is_empty() {
            let window: Vec<_> = self
                .queue
                .iter()
                .take(TREE_MISSING_WINDOW)
                .copied()
                .collect();
            let mut missing = Vec::new();
            self.store
                .find_missing(&window, &mut missing)
                .await
                .map_err(|err| map_port_error(&err))?;
            let missing: HashSet<_> = missing.into_iter().collect();
            let count = window
                .iter()
                .take_while(|digest| missing.contains(*digest))
                .count();
            drop(self.queue.drain(..count));
            if count < window.len() {
                break;
            }
        }
        Ok(())
    }

    async fn prefetch_frontier(
        &self,
        digest: Digest,
        page_len: usize,
        page_bytes: u64,
        token_bytes: u64,
    ) -> Result<Option<(DirectoryReads, usize)>, Status> {
        let permit = if page_len == 0 {
            self.budget.acquire(digest.size()).await?
        } else {
            let Some(permit) = self.budget.try_acquire(digest.size())? else {
                return Ok(None);
            };
            permit
        };
        let skip =
            usize::try_from(self.skip.saturating_sub(self.emitted_count)).unwrap_or(usize::MAX);
        let slots = self.page_size.saturating_sub(page_len).saturating_add(skip);
        let mut projected = page_bytes;
        if skip == 0 {
            projected = projected.saturating_add(directory_entry_bytes(digest.size()));
        }
        let mut reads = vec![(digest, permit)];
        for (index, &next) in self
            .queue
            .iter()
            .enumerate()
            .skip(1)
            .take(slots.min(BATCH_IO_CONCURRENCY).saturating_sub(1))
        {
            let entry_bytes = directory_entry_bytes(next.size());
            if entry_bytes > self.page_byte_limit {
                break;
            }
            if index >= skip {
                let next_bytes = projected.saturating_add(entry_bytes);
                if next_bytes.saturating_add(token_bytes) > self.page_byte_limit {
                    break;
                }
                projected = next_bytes;
            }
            let Ok(Some(permit)) = self.budget.try_acquire(next.size()) else {
                break;
            };
            reads.push((next, permit));
        }
        let count = reads.len();
        let store = Arc::clone(&self.store);
        let pending = stream::iter(reads)
            .map(move |(digest, permit)| {
                let store = Arc::clone(&store);
                async move {
                    let result = read_directory(store.as_ref(), digest).await;
                    (permit, result)
                }
            })
            .buffered(BATCH_IO_CONCURRENCY);
        Ok(Some((Box::pin(pending), count)))
    }

    async fn finish_page(
        &mut self,
        directories: Vec<Directory>,
    ) -> Result<Option<GetTreeResponse>, Status> {
        self.prune_missing_directories().await?;
        if directories.is_empty() {
            self.done = true;
            if !self.yielded_any {
                self.yielded_any = true;
                return Ok(Some(GetTreeResponse {
                    directories: Vec::new(),
                    next_page_token: String::new(),
                }));
            }
            return Ok(None);
        }

        let next_page_token = if self.queue.is_empty() {
            self.done = true;
            String::new()
        } else {
            encode_tree_token(self.root_digest, self.emitted_count)
        };

        self.yielded_any = true;
        Ok(Some(GetTreeResponse {
            directories,
            next_page_token,
        }))
    }

    async fn next_page(&mut self) -> Result<Option<GetTreeResponse>, Status> {
        // A poll for the next page acknowledges consumption of the previous page.
        self.page_permits.clear();
        if self.done {
            return Ok(None);
        }

        let token_bytes = GetTreeResponse {
            directories: Vec::new(),
            next_page_token: encode_tree_token(self.root_digest, 0),
        }
        .encoded_len() as u64;
        let mut directories = Vec::new();
        let mut page_bytes = 0_u64;
        let mut pending: DirectoryReads = Box::pin(stream::empty());
        let mut pending_count = 0_usize;
        while directories.len() < self.page_size {
            let (dir, permit) = if let Some(first) = self.lookahead.take() {
                first
            } else {
                let Some(&digest) = self.queue.front() else {
                    break;
                };
                let entry_bytes = directory_entry_bytes(digest.size());
                if !directories.is_empty()
                    && page_bytes
                        .saturating_add(entry_bytes)
                        .saturating_add(token_bytes)
                        > self.page_byte_limit
                {
                    break;
                }
                if entry_bytes > self.page_byte_limit {
                    return Err(Status::resource_exhausted(
                        "Directory exceeds GetTree page byte limit",
                    ));
                }
                if pending_count == 0 {
                    let Some((reads, count)) = self
                        .prefetch_frontier(digest, directories.len(), page_bytes, token_bytes)
                        .await?
                    else {
                        break;
                    };
                    pending = reads;
                    pending_count = count;
                }
                let Some((permit, result)) = pending.next().await else {
                    break;
                };
                pending_count -= 1;
                self.queue.pop_front();
                let Some(dir) = result? else {
                    continue;
                };
                self.enqueue_children(&dir)?;
                (dir, permit)
            };
            if self.emitted_count < self.skip {
                self.emitted_count = self.emitted_count.saturating_add(1);
                continue;
            }
            page_bytes = page_bytes.saturating_add(directory_entry_bytes(dir.encoded_len() as u64));
            let response_bytes = page_bytes.saturating_add(if self.queue.is_empty() {
                0
            } else {
                token_bytes
            });
            if response_bytes > self.page_byte_limit {
                return Err(Status::resource_exhausted(
                    "Directory exceeds GetTree page byte limit",
                ));
            }
            self.emitted_count = self.emitted_count.saturating_add(1);
            directories.push(dir);
            self.page_permits.push(permit);
        }

        drop(pending);
        self.finish_page(directories).await
    }
}

#[tonic::async_trait]
impl<C: ContentStore> ContentAddressableStorage for CasService<C> {
    type GetTreeStream = BoxStream<'static, Result<GetTreeResponse, Status>>;
    type GetChunkMappingStream = BoxStream<'static, Result<GetChunkMappingResponse, Status>>;

    async fn find_missing_blobs(
        &self,
        request: Request<FindMissingBlobsRequest>,
    ) -> Result<Response<FindMissingBlobsResponse>, Status> {
        let req = request.into_inner();
        validate_sha256_function(req.digest_function)?;
        let mut seen = HashSet::with_capacity(req.blob_digests.len());
        let mut query = Vec::with_capacity(req.blob_digests.len());
        for proto in &req.blob_digests {
            let digest = parse_proto_digest(Some(proto), "blob_digests")?;
            if !digest.is_empty() && seen.insert(digest) {
                query.push(digest);
            }
        }

        if query.is_empty() {
            return Ok(charged_unary(FindMissingBlobsResponse::default(), None));
        }

        let mut permit = self
            .budget
            .acquire(missing_response_space(query.len() as u64))
            .await?;
        let mut missing = Vec::new();
        self.store
            .find_missing(&query, &mut missing)
            .await
            .map_err(|err| map_port_error(&err))?;

        let mut missing_blob_digests = Vec::with_capacity(missing.len());
        for digest in missing {
            let proto = to_proto(&digest)
                .map_err(|err| Status::internal(format!("digest conversion failed: {err}")))?;
            missing_blob_digests.push(proto);
        }

        let response = FindMissingBlobsResponse {
            missing_blob_digests,
        };
        permit.shrink(response_space(response.encoded_len() as u64));
        Ok(charged_unary(response, Some(permit)))
    }

    async fn batch_update_blobs(
        &self,
        request: Request<BatchUpdateBlobsRequest>,
    ) -> Result<Response<BatchUpdateBlobsResponse>, Status> {
        let req = request.into_inner();
        validate_sha256_function(req.digest_function)?;

        let max_batch = self.config.max_batch_total_size_bytes.as_u64();
        let mut total_wire_bytes = 0_u64;
        let mut total_uncompressed_bytes = 0_u64;
        let response_bound = batch_response_space(req.requests.len() as u64);
        let mut decompressed_bytes = 0_u64;
        let mut parsed_items = Vec::with_capacity(req.requests.len());

        for item in req.requests {
            let proto = item
                .digest
                .ok_or_else(|| Status::invalid_argument("missing request digest"))?;
            let digest = parse_proto_digest(Some(&proto), "request.digest")?;
            let wire_len = u64::try_from(item.data.len()).unwrap_or(u64::MAX);
            total_wire_bytes = total_wire_bytes.saturating_add(wire_len);
            total_uncompressed_bytes = total_uncompressed_bytes.saturating_add(digest.size());
            if item.compressor == compressor::Value::Zstd as i32 {
                decompressed_bytes = decompressed_bytes.saturating_add(digest.size());
            }
            parsed_items.push((proto, digest, item.compressor, item.data));
        }

        if total_wire_bytes > max_batch || total_uncompressed_bytes > max_batch {
            return Err(Status::invalid_argument(format!(
                "batch update size exceeds maximum of {max_batch} bytes"
            )));
        }

        let mut permit = self
            .budget
            .acquire(response_bound + decompressed_bytes)
            .await?;

        let responses = stream::iter(parsed_items)
            .map(|(proto, digest, compressor_id, data)| async move {
                let status = match parse_batch_compressor(compressor_id) {
                    Err(message) => invalid_arg_rpc_status(message),
                    Ok(compression) => match decode_batch_payload(digest, compression, data) {
                        Err(err) => port_error_to_rpc_status(&err),
                        Ok(_) if digest.is_empty() => ok_rpc_status(),
                        Ok(decoded) => {
                            match self
                                .store
                                .write(digest, BlobStream::from_bytes(decoded))
                                .await
                            {
                                Ok(()) => ok_rpc_status(),
                                Err(err) => port_error_to_rpc_status(&err),
                            }
                        }
                    },
                };
                batch_update_blobs_response::Response {
                    digest: Some(proto),
                    status: Some(bound_batch_status(status)),
                }
            })
            .buffered(BATCH_IO_CONCURRENCY)
            .collect()
            .await;

        let response = BatchUpdateBlobsResponse { responses };
        permit.shrink(response_space(response.encoded_len() as u64));
        Ok(charged_unary(response, Some(permit)))
    }

    async fn batch_read_blobs(
        &self,
        request: Request<BatchReadBlobsRequest>,
    ) -> Result<Response<BatchReadBlobsResponse>, Status> {
        let req = request.into_inner();
        validate_sha256_function(req.digest_function)?;

        let use_zstd = req
            .acceptable_compressors
            .contains(&(compressor::Value::Zstd as i32));
        let max_batch = self.config.max_batch_total_size_bytes.as_u64();

        let mut total_bytes = 0_u64;
        let mut digests = Vec::with_capacity(req.digests.len());
        for proto in req.digests {
            let digest = parse_proto_digest(Some(&proto), "digests")?;
            total_bytes = total_bytes
                .checked_add(digest.size())
                .ok_or_else(|| Status::invalid_argument("batch read size overflow"))?;
            digests.push((proto, digest));
        }

        if total_bytes > max_batch {
            return Err(Status::invalid_argument(format!(
                "batch read size {total_bytes} exceeds maximum of {max_batch} bytes"
            )));
        }

        let mut retained_bytes = digests.len() as u64 * MAX_BATCH_RESPONSE_ITEM_OVERHEAD;
        let mut workspace_bytes = 0;
        if use_zstd {
            for (_, digest) in &digests {
                if !digest.is_empty() {
                    retained_bytes = retained_bytes.saturating_add(zstd_bound(digest.size()));
                }
            }
            workspace_bytes = total_bytes;
        } else {
            retained_bytes = retained_bytes.saturating_add(total_bytes);
        }
        let mut permit = self
            .budget
            .acquire(retained_bytes + workspace_bytes.max(framed_len(retained_bytes)))
            .await?;
        let store = Arc::clone(&self.store);
        let responses: Vec<_> = tokio::spawn(async move {
            stream::iter(digests)
                .map(|(proto, digest)| read_batch_item(&*store, use_zstd, proto, digest))
                .buffered(BATCH_IO_CONCURRENCY)
                .collect()
                .await
        })
        .await
        .map_err(|error| Status::internal(error.to_string()))?;

        let response = BatchReadBlobsResponse { responses };
        let encoded = response.encoded_len() as u64;
        let retained = if use_zstd { retained_bytes } else { encoded };
        permit.shrink(retained + framed_len(encoded));
        Ok(charged_unary(response, Some(permit)))
    }

    async fn get_tree(
        &self,
        request: Request<GetTreeRequest>,
    ) -> Result<Response<Self::GetTreeStream>, Status> {
        let req = request.into_inner();
        validate_sha256_function(req.digest_function)?;

        let root_digest = parse_proto_digest(req.root_digest.as_ref(), "root_digest")?;
        if req.page_size < 0 {
            return Err(Status::invalid_argument("page_size cannot be negative"));
        }
        let max_page = self.config.max_tree_page_size.get();
        let page_size = if req.page_size == 0 {
            max_page
        } else {
            usize::try_from(req.page_size)
                .unwrap_or(max_page)
                .min(max_page)
        };

        let skip = if req.page_token.is_empty() {
            0
        } else {
            decode_tree_token(&req.page_token, root_digest)?
        };

        let page_byte_limit = self
            .budget
            .capacity()
            .min(self.config.max_batch_total_size_bytes.as_u64());
        if directory_entry_bytes(root_digest.size()) > page_byte_limit {
            return Err(Status::resource_exhausted(
                "Directory exceeds GetTree page byte limit",
            ));
        }
        let budget = self.budget.for_streaming();
        let root_permit = budget.acquire(root_digest.size()).await?;
        let Some(root_dir) = read_directory(self.store.as_ref(), root_digest).await? else {
            return Err(Status::not_found(format!(
                "tree root directory {root_digest} not found"
            )));
        };

        let mut visited = HashSet::new();
        visited.insert(root_digest);
        let mut state = TreeTraversalState {
            store: Arc::clone(&self.store),
            budget,
            root_digest,
            page_size,
            page_byte_limit,
            page_permits: Vec::new(),
            max_directories: self.config.max_tree_directories.get(),
            skip,
            emitted_count: 0,
            queue: VecDeque::new(),
            visited,
            lookahead: None,
            yielded_any: false,
            done: false,
        };
        state.enqueue_children(&root_dir)?;
        state.lookahead = Some((root_dir, root_permit));

        let stream = stream::unfold(state, |mut state| async move {
            match state.next_page().await {
                Ok(Some(page)) => Some((Ok(page), state)),
                Ok(None) => None,
                Err(status) => {
                    state.done = true;
                    state.page_permits.clear();
                    state.lookahead = None;
                    Some((Err(status), state))
                }
            }
        });

        Ok(Response::new(Box::pin(stream)))
    }

    async fn split_blob(
        &self,
        _request: Request<SplitBlobRequest>,
    ) -> Result<Response<SplitBlobResponse>, Status> {
        Err(Status::unimplemented("SplitBlob is not supported"))
    }

    async fn get_chunk_mapping(
        &self,
        _request: Request<GetChunkMappingRequest>,
    ) -> Result<Response<Self::GetChunkMappingStream>, Status> {
        Err(Status::unimplemented("GetChunkMapping is not supported"))
    }

    async fn splice_blob(
        &self,
        _request: Request<SpliceBlobRequest>,
    ) -> Result<Response<SpliceBlobResponse>, Status> {
        Err(Status::unimplemented("SpliceBlob is not supported"))
    }

    async fn register_chunk_mapping(
        &self,
        _request: Request<Streaming<RegisterChunkMappingRequest>>,
    ) -> Result<Response<RegisterChunkMappingResponse>, Status> {
        Err(Status::unimplemented(
            "RegisterChunkMapping is not supported",
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Poll;
    use std::time::Duration;

    use bytes::Bytes;
    use futures::StreamExt as _;
    use gang_cas::{DEFAULT_ZSTD_LEVEL, compress_zstd};
    use gang_reapi::build::bazel::remote::execution::v2::content_addressable_storage_server::ContentAddressableStorage;
    use gang_reapi::build::bazel::remote::execution::v2::{
        BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest as ProtoDigest, Directory,
        DirectoryNode, FileNode, FindMissingBlobsRequest, GetTreeRequest, GetTreeResponse,
        batch_update_blobs_request, compressor, digest_function,
    };
    use gang_reapi::google::rpc::Code as RpcCode;
    use gang_reapi::{from_proto, to_proto};
    use gang_spi::{BlobStream, ByteRange, ContentStore, EngineStore, PortError};
    use gang_testkit::MemoryContentStore;
    use gang_types::{Digest, NonZeroBytes};
    use parking_lot::Mutex;
    use prost::Message as _;
    use tonic::{Code, Request};

    use super::{CasConfig, CasService, InflightBlobBudget, encode_tree_token};

    #[derive(Debug, Default)]
    struct Inflight {
        current: AtomicUsize,
        maximum: AtomicUsize,
    }

    struct InflightGuard<'a>(&'a Inflight);

    impl Drop for InflightGuard<'_> {
        fn drop(&mut self) {
            self.0.current.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl Inflight {
        async fn enter(&self) -> InflightGuard<'_> {
            let current = self.current.fetch_add(1, Ordering::SeqCst) + 1;
            self.maximum.fetch_max(current, Ordering::SeqCst);
            let guard = InflightGuard(self);
            let mut first_poll = true;
            futures::future::poll_fn(|cx| {
                if first_poll {
                    first_poll = false;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
            guard
        }
    }

    #[derive(Debug, Default)]
    struct ConcurrentStore {
        inner: MemoryContentStore,
        reads: Inflight,
        read_counts: Mutex<HashMap<Digest, usize>>,
        writes: Inflight,
        missing_window: AtomicUsize,
    }

    impl ContentStore for ConcurrentStore {
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            self.missing_window
                .fetch_max(digests.len(), Ordering::SeqCst);
            self.inner.find_missing(digests, missing).await
        }

        async fn read(
            &self,
            digest: Digest,
            range: ByteRange,
        ) -> Result<Option<BlobStream>, PortError> {
            *self.read_counts.lock().entry(digest).or_default() += 1;
            let _guard = self.reads.enter().await;
            self.inner.read(digest, range).await
        }

        async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
            let _guard = self.writes.enter().await;
            self.inner.write(digest, body).await
        }

        fn usage(&self) -> Option<EngineStore> {
            self.inner.usage()
        }
    }

    #[tokio::test]
    async fn batch_update_pipelines_ordered_writes_and_errors() {
        let store = Arc::new(ConcurrentStore::default());
        let budget = InflightBlobBudget::new(NonZeroBytes::mib(1));
        let svc = CasService::with_defaults(Arc::clone(&store), budget.clone());
        let first = Bytes::from_static(b"first payload");
        let second = Bytes::from_static(b"second payload");
        let digests = [Digest::from_bytes(&first), Digest::from_bytes(&second)];
        let items = [
            (
                digests[0],
                first.clone(),
                compressor::Value::Identity as i32,
            ),
            (digests[1], second, -1),
            (
                digests[1],
                Bytes::from_static(b"second payload"),
                compressor::Value::Identity as i32,
            ),
            (digests[0], first, compressor::Value::Identity as i32),
        ];
        let requests = items
            .iter()
            .map(
                |(digest, data, compressor)| batch_update_blobs_request::Request {
                    digest: Some(to_proto(digest).expect("digest")),
                    data: data.clone(),
                    compressor: *compressor,
                },
            )
            .collect();
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            svc.batch_update_blobs(Request::new(BatchUpdateBlobsRequest {
                requests,
                digest_function: digest_function::Value::Sha256 as i32,
                ..Default::default()
            })),
        )
        .await
        .expect("deadline")
        .expect("update")
        .into_inner();
        assert_eq!(response.responses.len(), items.len());
        assert!(store.writes.maximum.load(Ordering::SeqCst) > 1);
        for (response, (digest, _, _)) in response.responses.iter().zip(&items) {
            assert_eq!(response.digest, Some(to_proto(digest).expect("digest")));
        }
        let codes: Vec<_> = response
            .responses
            .iter()
            .map(|item| item.status.as_ref().expect("status").code)
            .collect();
        assert_eq!(
            codes,
            vec![
                RpcCode::Ok as i32,
                RpcCode::InvalidArgument as i32,
                RpcCode::Ok as i32,
                RpcCode::Ok as i32,
            ]
        );
        assert_eq!(budget.available(), budget.capacity());
    }

    #[tokio::test]
    async fn batch_read_pipelines_ordered_zstd_and_missing() {
        let store = Arc::new(ConcurrentStore::default());
        let first = Bytes::from_static(b"first payload");
        let second = Bytes::from_static(b"second payload");
        let a = store.inner.insert(first.to_vec());
        let b = store.inner.insert(second.to_vec());
        let missing = Digest::from_bytes(b"missing payload");
        let digests = [a, missing, b, Digest::EMPTY];
        let budget = InflightBlobBudget::new(NonZeroBytes::mib(1));
        let svc = CasService::with_defaults(Arc::clone(&store), budget.clone());
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            svc.batch_read_blobs(Request::new(BatchReadBlobsRequest {
                digests: digests
                    .iter()
                    .map(|digest| to_proto(digest).expect("digest"))
                    .collect(),
                acceptable_compressors: vec![compressor::Value::Zstd as i32],
                digest_function: digest_function::Value::Sha256 as i32,
                ..Default::default()
            })),
        )
        .await
        .expect("deadline")
        .expect("read")
        .into_inner();
        assert_eq!(response.responses.len(), digests.len());
        assert!(store.reads.maximum.load(Ordering::SeqCst) > 1);
        for (response, digest) in response.responses.iter().zip(digests) {
            assert_eq!(response.digest, Some(to_proto(&digest).expect("digest")));
        }
        assert_eq!(
            response.responses[1].status.as_ref().expect("status").code,
            RpcCode::NotFound as i32
        );
        for (index, digest, data) in [(0, a, first), (2, b, second)] {
            let item = &response.responses[index];
            assert_eq!(
                item.status.as_ref().expect("status").code,
                RpcCode::Ok as i32
            );
            assert_eq!(item.compressor, compressor::Value::Zstd as i32);
            assert_eq!(
                gang_cas::decompress_zstd_bounded(digest, &item.data).expect("decompress"),
                data
            );
        }
        assert_eq!(
            response.responses[3].compressor,
            compressor::Value::Identity as i32
        );
        assert_eq!(budget.available(), budget.capacity());
    }

    #[tokio::test]
    async fn get_tree_pipelines_frontier_and_batches_pruning() {
        let store = Arc::new(ConcurrentStore::default());
        let leaf = |name: &str| Directory {
            files: vec![FileNode {
                name: name.to_owned(),
                digest: Some(to_proto(&Digest::EMPTY).expect("empty")),
                is_executable: false,
                node_properties: None,
            }],
            ..Default::default()
        };
        let left = leaf("left");
        let right = leaf("right");
        let left_digest = store.inner.insert(left.encode_to_vec());
        let right_digest = store.inner.insert(right.encode_to_vec());
        let missing_a = Digest::from_bytes(b"missing-a");
        let missing_b = Digest::from_bytes(b"missing-b");
        let children = [missing_a, missing_b, left_digest, right_digest, left_digest];
        let root = Directory {
            directories: children
                .iter()
                .enumerate()
                .map(|(index, digest)| DirectoryNode {
                    name: format!("child-{index}"),
                    digest: Some(to_proto(digest).expect("digest")),
                })
                .collect(),
            ..Default::default()
        };
        let root_digest = store.inner.insert(root.encode_to_vec());
        let limit = GetTreeResponse {
            directories: vec![root.clone()],
            next_page_token: encode_tree_token(root_digest, 0),
        }
        .encoded_len() as u64;
        assert!(limit >= left_digest.size() + right_digest.size());
        let capacity = NonZeroBytes::new(gang_types::Bytes::new(limit)).expect("nonzero");
        let budget = InflightBlobBudget::new(capacity);
        let svc = CasService::with_defaults(Arc::clone(&store), budget.clone());
        let request = |token| {
            Request::new(GetTreeRequest {
                root_digest: Some(to_proto(&root_digest).expect("root")),
                page_size: 4,
                page_token: token,
                digest_function: digest_function::Value::Sha256 as i32,
                ..Default::default()
            })
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut stream = svc
                .get_tree(request(String::new()))
                .await
                .expect("tree")
                .into_inner();
            let first = stream.next().await.expect("root page").expect("root");
            assert_eq!(first.directories, vec![root.clone()]);
            assert_eq!(first.next_page_token, encode_tree_token(root_digest, 1));
            assert!(first.encoded_len() as u64 <= limit);
            assert!(store.missing_window.load(Ordering::SeqCst) >= 4);
            let second = stream.next().await.expect("leaves page").expect("leaves");
            assert_eq!(second.directories, vec![left.clone(), right.clone()]);
            assert!(second.next_page_token.is_empty());
            assert!(second.encoded_len() as u64 <= limit);
            assert!(store.reads.maximum.load(Ordering::SeqCst) > 1);
            assert_eq!(store.reads.current.load(Ordering::SeqCst), 0);
            assert!(stream.next().await.is_none());
            assert_eq!(store.read_counts.lock().values().sum::<usize>(), 3);
            drop(stream);
            let mut resumed = svc
                .get_tree(request(first.next_page_token))
                .await
                .expect("resume")
                .into_inner();
            assert_eq!(
                resumed
                    .next()
                    .await
                    .expect("leaves page")
                    .expect("leaves")
                    .directories,
                vec![left, right]
            );
            assert!(resumed.next().await.is_none());
            drop(resumed);
        })
        .await
        .expect("tree deadline");
        assert_eq!(store.reads.current.load(Ordering::SeqCst), 0);
        assert_eq!(budget.available(), budget.capacity());

        let too_small =
            NonZeroBytes::new(gang_types::Bytes::new(root_digest.size())).expect("nonzero");
        let limited = CasService::with_defaults(store, InflightBlobBudget::new(too_small));
        let result = limited.get_tree(request(String::new())).await;
        assert!(matches!(result, Err(status) if status.code() == Code::ResourceExhausted));
    }

    #[tokio::test]
    async fn get_tree_does_not_prefetch_beyond_page_size() {
        let store = Arc::new(ConcurrentStore::default());
        let leaf = |name: &str| Directory {
            files: vec![FileNode {
                name: name.to_owned(),
                digest: Some(to_proto(&Digest::EMPTY).expect("empty")),
                is_executable: false,
                node_properties: None,
            }],
            ..Default::default()
        };
        let left = leaf("left");
        let right = leaf("right");
        let children = [
            store.inner.insert(left.encode_to_vec()),
            store.inner.insert(right.encode_to_vec()),
        ];
        let root = Directory {
            directories: children
                .iter()
                .enumerate()
                .map(|(index, digest)| DirectoryNode {
                    name: format!("child-{index}"),
                    digest: Some(to_proto(digest).expect("digest")),
                })
                .collect(),
            ..Default::default()
        };
        let root_digest = store.inner.insert(root.encode_to_vec());
        let svc = CasService::with_defaults(
            Arc::clone(&store),
            InflightBlobBudget::new(NonZeroBytes::mib(1)),
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut stream = svc
                .get_tree(Request::new(GetTreeRequest {
                    root_digest: Some(to_proto(&root_digest).expect("root")),
                    page_size: 1,
                    digest_function: digest_function::Value::Sha256 as i32,
                    ..Default::default()
                }))
                .await
                .expect("tree")
                .into_inner();
            for (expected, count) in [(root, 1), (left, 2), (right, 3)] {
                let page = stream.next().await.expect("page").expect("ok");
                assert_eq!(page.directories, vec![expected]);
                assert_eq!(store.read_counts.lock().values().sum::<usize>(), count);
            }
            assert!(stream.next().await.is_none());
        })
        .await
        .expect("deadline");
    }

    #[tokio::test]
    async fn get_tree_does_not_prefetch_oversized_directory() {
        let store = Arc::new(ConcurrentStore::default());
        let directory = |name: String| Directory {
            files: vec![FileNode {
                name,
                digest: Some(to_proto(&Digest::EMPTY).expect("empty")),
                is_executable: false,
                node_properties: None,
            }],
            ..Default::default()
        };
        let small = directory("small".to_owned());
        let oversized = directory("x".repeat(2048));
        let small_digest = store.inner.insert(small.encode_to_vec());
        let oversized_digest = store.inner.insert(oversized.encode_to_vec());
        let root = Directory {
            directories: [small_digest, oversized_digest]
                .iter()
                .enumerate()
                .map(|(index, digest)| DirectoryNode {
                    name: format!("child-{index}"),
                    digest: Some(to_proto(digest).expect("digest")),
                })
                .collect(),
            ..Default::default()
        };
        let root_digest = store.inner.insert(root.encode_to_vec());
        let limit = GetTreeResponse {
            directories: vec![root.clone(), small.clone()],
            next_page_token: encode_tree_token(root_digest, 0),
        }
        .encoded_len() as u64;
        assert!(oversized_digest.size() > limit);
        let budget = InflightBlobBudget::new(NonZeroBytes::kib(64));
        assert!(
            root_digest.size() + small_digest.size() + oversized_digest.size() < budget.capacity()
        );
        let svc = CasService::new(
            Arc::clone(&store),
            budget.clone(),
            CasConfig {
                max_batch_total_size_bytes: NonZeroBytes::new(gang_types::Bytes::new(limit))
                    .expect("nonzero"),
                ..CasConfig::default()
            },
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut stream = svc
                .get_tree(Request::new(GetTreeRequest {
                    root_digest: Some(to_proto(&root_digest).expect("root")),
                    page_size: 4,
                    digest_function: digest_function::Value::Sha256 as i32,
                    ..Default::default()
                }))
                .await
                .expect("tree")
                .into_inner();
            let page = stream.next().await.expect("page").expect("ok");
            assert_eq!(page.directories, vec![root, small]);
            assert!(!page.next_page_token.is_empty());
            assert_eq!(store.read_counts.lock().get(&oversized_digest), None);
            let error = stream.next().await.expect("error").expect_err("oversized");
            assert_eq!(error.code(), Code::ResourceExhausted);
            assert_eq!(store.read_counts.lock().get(&oversized_digest), None);
            drop(stream);

            let mut skipped = svc
                .get_tree(Request::new(GetTreeRequest {
                    root_digest: Some(to_proto(&root_digest).expect("root")),
                    page_size: 4,
                    page_token: encode_tree_token(root_digest, 3),
                    digest_function: digest_function::Value::Sha256 as i32,
                    ..Default::default()
                }))
                .await
                .expect("tree with skip")
                .into_inner();
            let error = skipped.next().await.expect("error").expect_err("oversized");
            assert_eq!(error.code(), Code::ResourceExhausted);
            let counts = store.read_counts.lock();
            assert_eq!(counts.get(&root_digest), Some(&2));
            assert_eq!(counts.get(&small_digest), Some(&2));
            assert_eq!(counts.get(&oversized_digest), None);
        })
        .await
        .expect("deadline");
        assert_eq!(budget.available(), budget.capacity());
    }

    #[tokio::test]
    async fn get_tree_does_not_prefetch_past_page_byte_limit() {
        let store = Arc::new(ConcurrentStore::default());
        let leaf = |name: &str| Directory {
            files: vec![FileNode {
                name: name.to_owned(),
                digest: Some(to_proto(&Digest::EMPTY).expect("empty")),
                is_executable: false,
                node_properties: None,
            }],
            ..Default::default()
        };
        let left = leaf("left");
        let right = leaf("rght");
        let left_digest = store.inner.insert(left.encode_to_vec());
        let right_digest = store.inner.insert(right.encode_to_vec());
        let root = Directory {
            directories: [left_digest, right_digest]
                .iter()
                .enumerate()
                .map(|(index, digest)| DirectoryNode {
                    name: format!("child-{index}"),
                    digest: Some(to_proto(digest).expect("digest")),
                })
                .collect(),
            ..Default::default()
        };
        let root_digest = store.inner.insert(root.encode_to_vec());
        let limit = GetTreeResponse {
            directories: vec![root.clone(), left.clone()],
            next_page_token: encode_tree_token(root_digest, 0),
        }
        .encoded_len() as u64;
        assert!(super::directory_entry_bytes(left_digest.size()) <= limit);
        assert!(super::directory_entry_bytes(right_digest.size()) <= limit);
        assert!(
            GetTreeResponse {
                directories: vec![root.clone(), left.clone(), right.clone()],
                next_page_token: encode_tree_token(root_digest, 0),
            }
            .encoded_len() as u64
                > limit
        );
        let budget = InflightBlobBudget::new(NonZeroBytes::kib(64));
        assert!(root_digest.size() + left_digest.size() + right_digest.size() < budget.capacity());
        let svc = CasService::new(
            Arc::clone(&store),
            budget.clone(),
            CasConfig {
                max_batch_total_size_bytes: NonZeroBytes::new(gang_types::Bytes::new(limit))
                    .expect("nonzero"),
                ..CasConfig::default()
            },
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut stream = svc
                .get_tree(Request::new(GetTreeRequest {
                    root_digest: Some(to_proto(&root_digest).expect("root")),
                    page_size: 4,
                    digest_function: digest_function::Value::Sha256 as i32,
                    ..Default::default()
                }))
                .await
                .expect("tree")
                .into_inner();
            let first = stream.next().await.expect("page").expect("first");
            assert_eq!(first.directories, vec![root, left]);
            assert!(!first.next_page_token.is_empty());
            {
                let counts = store.read_counts.lock();
                assert_eq!(counts.get(&root_digest), Some(&1));
                assert_eq!(counts.get(&left_digest), Some(&1));
                assert_eq!(counts.get(&right_digest), None);
            }
            let second = stream.next().await.expect("page").expect("second");
            assert_eq!(second.directories, vec![right]);
            assert!(second.next_page_token.is_empty());
            assert!(stream.next().await.is_none());
            {
                let counts = store.read_counts.lock();
                assert_eq!(counts.get(&root_digest), Some(&1));
                assert_eq!(counts.get(&left_digest), Some(&1));
                assert_eq!(counts.get(&right_digest), Some(&1));
            }
        })
        .await
        .expect("deadline");
        assert_eq!(budget.available(), budget.capacity());
    }

    fn service_with(
        store: Arc<MemoryContentStore>,
        budget_bytes: u64,
    ) -> (CasService<MemoryContentStore>, InflightBlobBudget) {
        let cap = NonZeroBytes::new(gang_types::Bytes::new(budget_bytes)).expect("nonzero budget");
        let budget = InflightBlobBudget::new(cap);
        let svc = CasService::with_defaults(store, budget.clone());
        (svc, budget)
    }

    /// A store whose reads wait for a permit from `gate`.
    #[derive(Debug)]
    struct GatedStore {
        inner: MemoryContentStore,
        gate: tokio::sync::Semaphore,
        entered: AtomicUsize,
        dropped: AtomicUsize,
    }

    /// Counts a read that was dropped before it finished.
    struct DropCount<'a>(&'a AtomicUsize, bool);

    impl Drop for DropCount<'_> {
        fn drop(&mut self) {
            if !self.1 {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    impl ContentStore for GatedStore {
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            self.inner.find_missing(digests, missing).await
        }

        async fn read(
            &self,
            digest: Digest,
            range: ByteRange,
        ) -> Result<Option<BlobStream>, PortError> {
            self.entered.fetch_add(1, Ordering::SeqCst);
            let mut unfinished = DropCount(&self.dropped, false);
            let _permit = self.gate.acquire().await.map_err(PortError::backend)?;
            let read = self.inner.read(digest, range).await;
            unfinished.1 = true;
            read
        }

        async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
            self.inner.write(digest, body).await
        }

        fn usage(&self) -> Option<gang_spi::EngineStore> {
            None
        }
    }

    #[tokio::test]
    async fn a_batch_read_its_caller_abandons_is_cancelled_and_returns_its_budget() {
        let inner = MemoryContentStore::new();
        let digest = inner.insert(vec![42; 400]);
        let store = Arc::new(GatedStore {
            inner,
            gate: tokio::sync::Semaphore::new(0),
            entered: AtomicUsize::new(0),
            dropped: AtomicUsize::new(0),
        });
        let capacity =
            super::response_space(2 * (digest.size() + super::MAX_BATCH_RESPONSE_ITEM_OVERHEAD));
        let cap = NonZeroBytes::new(gang_types::Bytes::new(capacity)).expect("nonzero budget");
        let budget = InflightBlobBudget::new(cap);
        let svc = CasService::with_defaults(Arc::clone(&store), budget.clone());
        let mut call = Box::pin(svc.batch_read_blobs(Request::new(BatchReadBlobsRequest {
            digests: vec![to_proto(&digest).expect("digest")],
            digest_function: digest_function::Value::Sha256 as i32,
            ..Default::default()
        })));
        let deadline = std::time::Duration::from_secs(30);
        tokio::time::timeout(deadline, async {
            while store.entered.load(Ordering::SeqCst) == 0 {
                assert!(futures::poll!(call.as_mut()).is_pending());
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the read reached the store");
        assert!(budget.available() < capacity, "the read holds its bytes");

        drop(call);

        // A worker that kills its supervisor or cancels an attempt drops the call; the store read
        // blocked behind it must be dropped with it, as a hung read would otherwise never end.
        assert_eq!(
            store.dropped.load(Ordering::SeqCst),
            1,
            "the read was cancelled"
        );
        assert_eq!(budget.available(), capacity, "the budget came back at once");
    }

    #[tokio::test]
    async fn batch_read_reserves_the_entire_batch_before_reading() {
        let store = Arc::new(MemoryContentStore::new());
        let digest = store.insert(vec![42; 400]);
        let capacity =
            super::response_space(2 * (digest.size() + super::MAX_BATCH_RESPONSE_ITEM_OVERHEAD));
        let (svc, budget) = service_with(Arc::clone(&store), capacity);
        let held = budget.acquire(500).await.expect("reserve");
        let request = || {
            Request::new(BatchReadBlobsRequest {
                digests: vec![to_proto(&digest).expect("digest"); 2],
                digest_function: digest_function::Value::Sha256 as i32,
                ..Default::default()
            })
        };
        let first = svc.batch_read_blobs(request());
        let second = svc.batch_read_blobs(request());
        tokio::pin!(first, second);
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        assert_eq!(store.read_calls(), 0, "no partial batch may be read");
        drop(held);
        assert_eq!(
            first
                .await
                .expect("first batch")
                .into_inner()
                .responses
                .len(),
            2
        );
        assert_eq!(
            second
                .await
                .expect("second batch")
                .into_inner()
                .responses
                .len(),
            2
        );
        assert_eq!(budget.available(), capacity);
    }

    #[tokio::test]
    async fn batch_read_rejects_batch_larger_than_budget() {
        let store = Arc::new(MemoryContentStore::new());
        let digest = store.insert(vec![42; 600]);
        let (svc, _) = service_with(Arc::clone(&store), 1024);
        let error = svc
            .batch_read_blobs(Request::new(BatchReadBlobsRequest {
                digests: vec![to_proto(&digest).expect("digest"); 2],
                digest_function: digest_function::Value::Sha256 as i32,
                ..Default::default()
            }))
            .await
            .expect_err("batch exceeds budget");
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert!(error.details().is_empty());
        assert_eq!(store.read_calls(), 0);
    }

    #[tokio::test]
    async fn batch_read_reserves_codec_output_before_reading_compressed_blobs() {
        let store = Arc::new(MemoryContentStore::new());
        let digest = store.insert(vec![42]);
        let request = BatchReadBlobsRequest {
            digests: vec![to_proto(&digest).expect("digest")],
            acceptable_compressors: vec![compressor::Value::Zstd as i32],
            ..Default::default()
        };
        let capacity = super::MAX_BATCH_RESPONSE_ITEM_OVERHEAD + digest.size();
        let (svc, _) = service_with(Arc::clone(&store), capacity);
        let error = svc
            .batch_read_blobs(Request::new(request))
            .await
            .expect_err("raw bytes fit, but raw and compressed buffers cannot coexist");
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert_eq!(store.read_calls(), 0);
    }

    #[tokio::test]
    async fn find_missing_handles_empty_digest_and_invalid_inputs() {
        let store = Arc::new(MemoryContentStore::new());
        let present = store.insert(b"present-blob".to_vec());
        let missing = Digest::from_bytes(b"missing-blob");
        let (svc, _) = service_with(Arc::clone(&store), 1024 * 1024);

        let resp = svc
            .find_missing_blobs(Request::new(FindMissingBlobsRequest {
                instance_name: String::new(),
                blob_digests: vec![
                    to_proto(&Digest::EMPTY).expect("empty"),
                    to_proto(&present).expect("present"),
                    to_proto(&missing).expect("missing"),
                    to_proto(&missing).expect("duplicate missing"),
                ],
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .expect("find_missing_blobs")
            .into_inner();

        assert_eq!(resp.missing_blob_digests.len(), 1);
        assert_eq!(
            from_proto(&resp.missing_blob_digests[0]).expect("valid"),
            missing
        );

        // Only Digest::EMPTY does not even hit ContentStore::find_missing.
        store.reset_calls();
        let empty_only = svc
            .find_missing_blobs(Request::new(FindMissingBlobsRequest {
                instance_name: String::new(),
                blob_digests: vec![to_proto(&Digest::EMPTY).expect("empty")],
                digest_function: digest_function::Value::Unknown as i32,
            }))
            .await
            .expect("empty only")
            .into_inner();
        assert!(empty_only.missing_blob_digests.is_empty());
        assert_eq!(store.find_missing_calls(), 0);

        // Invalid digest -> INVALID_ARGUMENT.
        let bad = svc
            .find_missing_blobs(Request::new(FindMissingBlobsRequest {
                instance_name: String::new(),
                blob_digests: vec![ProtoDigest {
                    hash: "not-hex".to_owned(),
                    size_bytes: 1,
                }],
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .expect_err("invalid digest rejected");
        assert_eq!(bad.code(), Code::InvalidArgument);

        // Unsupported digest function -> INVALID_ARGUMENT.
        let bad_fn = svc
            .find_missing_blobs(Request::new(FindMissingBlobsRequest {
                instance_name: String::new(),
                blob_digests: Vec::new(),
                digest_function: digest_function::Value::Md5 as i32,
            }))
            .await
            .expect_err("md5 rejected");
        assert_eq!(bad_fn.code(), Code::InvalidArgument);
    }

    #[tokio::test]
    async fn batch_update_and_read_handle_empty_zstd_mismatches_and_misses() {
        let store = Arc::new(MemoryContentStore::new());
        let (svc, budget) = service_with(Arc::clone(&store), 1024 * 1024);

        let raw_payload = Bytes::from_static(b"batch-raw-payload");
        let raw_digest = Digest::from_bytes(&raw_payload);
        let zstd_payload = Bytes::from_static(b"batch-zstd-payload-repeated-repeated-repeated");
        let zstd_digest = Digest::from_bytes(&zstd_payload);
        let zstd_compressed =
            compress_zstd(&zstd_payload, DEFAULT_ZSTD_LEVEL).expect("compress zstd");
        let bad_digest = Digest::from_bytes(b"expected-something-else");

        let update = svc
            .batch_update_blobs(Request::new(BatchUpdateBlobsRequest {
                instance_name: String::new(),
                requests: vec![
                    batch_update_blobs_request::Request {
                        digest: Some(to_proto(&Digest::EMPTY).expect("empty")),
                        data: Bytes::new(),
                        compressor: compressor::Value::Identity as i32,
                    },
                    batch_update_blobs_request::Request {
                        digest: Some(to_proto(&raw_digest).expect("raw")),
                        data: raw_payload.clone(),
                        compressor: compressor::Value::Identity as i32,
                    },
                    batch_update_blobs_request::Request {
                        digest: Some(to_proto(&zstd_digest).expect("zstd")),
                        data: zstd_compressed,
                        compressor: compressor::Value::Zstd as i32,
                    },
                    batch_update_blobs_request::Request {
                        digest: Some(to_proto(&bad_digest).expect("bad")),
                        data: Bytes::from_static(b"wrong-bytes"),
                        compressor: compressor::Value::Identity as i32,
                    },
                ],
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .expect("batch_update_blobs")
            .into_inner();

        assert_eq!(store.write_calls(), 2, "Digest::EMPTY short-circuits");
        assert_eq!(update.responses.len(), 4);
        assert_eq!(
            update.responses[0].status.as_ref().expect("status").code,
            RpcCode::Ok as i32
        );
        assert_eq!(
            update.responses[1].status.as_ref().expect("status").code,
            RpcCode::Ok as i32
        );
        assert_eq!(
            update.responses[2].status.as_ref().expect("status").code,
            RpcCode::Ok as i32
        );
        assert_eq!(
            update.responses[3].status.as_ref().expect("status").code,
            RpcCode::InvalidArgument as i32
        );
        assert_eq!(budget.available(), budget.capacity());

        // BatchReadBlobs with Zstd accepted + missing blob + Digest::EMPTY.
        let missing = Digest::from_bytes(b"absent-blob");
        store.reset_calls();
        let read = svc
            .batch_read_blobs(Request::new(BatchReadBlobsRequest {
                instance_name: String::new(),
                digests: vec![
                    to_proto(&Digest::EMPTY).expect("empty"),
                    to_proto(&raw_digest).expect("raw"),
                    to_proto(&missing).expect("missing"),
                ],
                acceptable_compressors: vec![compressor::Value::Zstd as i32],
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .expect("batch_read_blobs")
            .into_inner();

        assert_eq!(store.read_calls(), 2, "Digest::EMPTY short-circuits");
        assert_eq!(read.responses.len(), 3);
        assert_eq!(
            read.responses[0].status.as_ref().expect("status").code,
            RpcCode::Ok as i32
        );
        assert!(read.responses[0].data.is_empty());

        assert_eq!(
            read.responses[1].status.as_ref().expect("status").code,
            RpcCode::Ok as i32
        );
        assert_eq!(read.responses[1].compressor, compressor::Value::Zstd as i32);
        let decoded = gang_cas::decompress_zstd_bounded(raw_digest, &read.responses[1].data)
            .expect("decompress batch read");
        assert_eq!(decoded, raw_payload);

        assert_eq!(
            read.responses[2].status.as_ref().expect("status").code,
            RpcCode::NotFound as i32
        );
        assert_eq!(budget.available(), budget.capacity());
    }

    #[tokio::test]
    async fn batch_update_rejects_zstd_bomb_per_item_and_enforces_batch_limit() {
        let store = Arc::new(MemoryContentStore::new());
        let cap = NonZeroBytes::kib(4);
        let budget = InflightBlobBudget::new(cap);
        let svc = CasService::new(
            Arc::clone(&store),
            budget,
            CasConfig {
                max_batch_total_size_bytes: NonZeroBytes::new(gang_types::Bytes::new(64))
                    .expect("64B"),
                ..CasConfig::default()
            },
        );

        let actual = vec![0_u8; 4096];
        let compressed_bomb = compress_zstd(&actual, DEFAULT_ZSTD_LEVEL).expect("compress bomb");
        let claimed = Digest::new([0x22_u8; 32], 32);

        let resp = svc
            .batch_update_blobs(Request::new(BatchUpdateBlobsRequest {
                instance_name: String::new(),
                requests: vec![batch_update_blobs_request::Request {
                    digest: Some(to_proto(&claimed).expect("claimed")),
                    data: compressed_bomb,
                    compressor: compressor::Value::Zstd as i32,
                }],
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .expect("returns per-item error")
            .into_inner();
        assert_eq!(
            resp.responses[0].status.as_ref().expect("status").code,
            RpcCode::InvalidArgument as i32
        );
        assert_eq!(store.write_calls(), 0, "decode overflow must not write");

        // Batch total exceeding max_batch_total_size_bytes -> top-level INVALID_ARGUMENT.
        let big = Bytes::from(vec![1_u8; 65]);
        let big_digest = Digest::from_bytes(&big);
        let err = svc
            .batch_update_blobs(Request::new(BatchUpdateBlobsRequest {
                instance_name: String::new(),
                requests: vec![batch_update_blobs_request::Request {
                    digest: Some(to_proto(&big_digest).expect("big")),
                    data: big,
                    compressor: compressor::Value::Identity as i32,
                }],
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .expect_err("oversized batch rejected");
        assert_eq!(err.code(), Code::InvalidArgument);
    }

    #[tokio::test]
    async fn get_tree_retains_bounded_pages_until_the_next_poll() {
        for message_limit in [1024, 4096] {
            let store = Arc::new(MemoryContentStore::new());
            let mut children = Vec::new();
            for index in 0..4 {
                let leaf = Directory {
                    files: vec![
                        FileNode {
                            name: format!("{index}{}", "x".repeat(220)),
                            ..Default::default()
                        },
                        FileNode {
                            name: "y".repeat(220),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                };
                let digest = store.insert(leaf.encode_to_vec());
                children.push(DirectoryNode {
                    name: index.to_string(),
                    digest: Some(to_proto(&digest).expect("digest")),
                });
            }
            let root = store.insert(
                Directory {
                    directories: children,
                    ..Default::default()
                }
                .encode_to_vec(),
            );
            let budget = InflightBlobBudget::new(
                NonZeroBytes::new(gang_types::Bytes::new(if message_limit == 1024 {
                    4096
                } else {
                    1024
                }))
                .expect("budget"),
            );
            let service = CasService::new(
                store,
                budget.clone(),
                CasConfig {
                    max_batch_total_size_bytes: NonZeroBytes::new(gang_types::Bytes::new(
                        message_limit,
                    ))
                    .expect("limit"),
                    ..Default::default()
                },
            );
            let mut pages = service
                .get_tree(Request::new(GetTreeRequest {
                    root_digest: Some(to_proto(&root).expect("root")),
                    ..Default::default()
                }))
                .await
                .expect("tree")
                .into_inner();
            let mut count = 0;
            let mut page_count = 0;
            while let Some(page) = tokio::time::timeout(Duration::from_secs(5), pages.next())
                .await
                .expect("page must not deadlock")
            {
                let page = page.expect("page");
                assert!(
                    u64::try_from(page.encoded_len()).expect("length")
                        <= message_limit.min(budget.capacity())
                );
                let retained: usize = page
                    .directories
                    .iter()
                    .map(prost::Message::encoded_len)
                    .sum();
                assert_eq!(
                    budget.capacity() - budget.available(),
                    u64::try_from(retained).expect("retained")
                );
                count += page.directories.len();
                page_count += 1;
            }
            assert_eq!(count, 5);
            assert!(page_count > 1, "tree must split at its byte limit");
            assert_eq!(budget.available(), budget.capacity());
        }
    }

    #[tokio::test]
    async fn concurrent_get_tree_pages_yield_instead_of_holding_and_waiting() {
        let store = Arc::new(MemoryContentStore::new());
        let leaf = Directory {
            files: vec![
                FileNode {
                    name: "x".repeat(220),
                    ..Default::default()
                },
                FileNode {
                    name: "y".repeat(220),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let child = store.insert(leaf.encode_to_vec());
        let root = store.insert(
            Directory {
                directories: (0..4)
                    .map(|index| DirectoryNode {
                        name: index.to_string(),
                        digest: Some(to_proto(&child).expect("child")),
                    })
                    .collect(),
                ..Default::default()
            }
            .encode_to_vec(),
        );
        let (service, budget) = service_with(store, 1024);
        let request = || {
            Request::new(GetTreeRequest {
                root_digest: Some(to_proto(&root).expect("root")),
                ..Default::default()
            })
        };
        let mut first = service
            .get_tree(request())
            .await
            .expect("first")
            .into_inner();
        let mut second = service
            .get_tree(request())
            .await
            .expect("second")
            .into_inner();
        let (first_page, second_page) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(first.next(), second.next())
        })
        .await
        .expect("partial pages must yield without waiting for each other");
        assert_eq!(
            first_page
                .expect("first page")
                .expect("page")
                .directories
                .len(),
            1
        );
        assert_eq!(
            second_page
                .expect("second page")
                .expect("page")
                .directories
                .len(),
            1
        );
        let (first_tail, second_tail) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(first.collect::<Vec<_>>(), second.collect::<Vec<_>>())
        })
        .await
        .expect("both traversals finish");
        for tail in [first_tail, second_tail] {
            assert_eq!(tail.len(), 1);
            assert_eq!(
                tail[0].as_ref().expect("tail").directories,
                vec![leaf.clone()]
            );
        }
        assert_eq!(budget.available(), budget.capacity());
    }

    #[tokio::test]
    async fn get_tree_paginates_deduplicates_dag_and_handles_missing_nodes() {
        let store = Arc::new(MemoryContentStore::new());
        let shared_leaf = Directory {
            files: vec![FileNode {
                name: "shared.txt".to_owned(),
                digest: Some(to_proto(&store.insert(b"leaf".to_vec())).expect("leaf")),
                is_executable: false,
                node_properties: None,
            }],
            ..Default::default()
        };
        let shared_digest = store.insert(shared_leaf.encode_to_vec());

        let left = Directory {
            directories: vec![DirectoryNode {
                name: "leaf".to_owned(),
                digest: Some(to_proto(&shared_digest).expect("shared")),
            }],
            ..Default::default()
        };
        let left_digest = store.insert(left.encode_to_vec());

        let right = Directory {
            directories: vec![
                DirectoryNode {
                    name: "leaf".to_owned(),
                    digest: Some(to_proto(&shared_digest).expect("shared")),
                },
                DirectoryNode {
                    name: "missing".to_owned(),
                    digest: Some(
                        to_proto(&Digest::from_bytes(b"missing-dir")).expect("missing dir"),
                    ),
                },
            ],
            ..Default::default()
        };
        let right_digest = store.insert(right.encode_to_vec());

        let root = Directory {
            directories: vec![
                DirectoryNode {
                    name: "left".to_owned(),
                    digest: Some(to_proto(&left_digest).expect("left")),
                },
                DirectoryNode {
                    name: "right".to_owned(),
                    digest: Some(to_proto(&right_digest).expect("right")),
                },
            ],
            ..Default::default()
        };
        let root_digest = store.insert(root.encode_to_vec());

        let (svc, _) = service_with(Arc::clone(&store), 1024 * 1024);

        // Stream all pages with page_size = 2: 4 unique directories -> 2 pages.
        let mut stream = svc
            .get_tree(Request::new(GetTreeRequest {
                instance_name: String::new(),
                root_digest: Some(to_proto(&root_digest).expect("root")),
                page_size: 2,
                page_token: String::new(),
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .expect("get_tree")
            .into_inner();

        let page1 = stream.next().await.expect("page1").expect("page1 ok");
        assert_eq!(page1.directories, vec![root.clone(), left.clone()]);
        assert!(!page1.next_page_token.is_empty());

        let page2 = stream.next().await.expect("page2").expect("page2 ok");
        assert_eq!(page2.directories, vec![right.clone(), shared_leaf.clone()]);
        assert!(page2.next_page_token.is_empty());
        assert!(stream.next().await.is_none());

        // Resume from page1's token -> only page2 directories are returned.
        let mut resumed = svc
            .get_tree(Request::new(GetTreeRequest {
                instance_name: String::new(),
                root_digest: Some(to_proto(&root_digest).expect("root")),
                page_size: 2,
                page_token: page1.next_page_token,
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .expect("resumed get_tree")
            .into_inner();
        let resumed_page = resumed
            .next()
            .await
            .expect("resumed page")
            .expect("resumed ok");
        assert_eq!(resumed_page.directories, vec![right, shared_leaf]);
        assert!(resumed_page.next_page_token.is_empty());
        assert!(resumed.next().await.is_none());

        // Missing root -> NOT_FOUND.
        let missing_root = svc
            .get_tree(Request::new(GetTreeRequest {
                instance_name: String::new(),
                root_digest: Some(to_proto(&Digest::from_bytes(b"no-such-root")).expect("root")),
                page_size: 10,
                page_token: String::new(),
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await;
        assert!(matches!(missing_root, Err(s) if s.code() == Code::NotFound));
    }

    #[derive(Debug)]
    struct CyclicDirStore {
        dirs: Mutex<HashMap<Digest, Bytes>>,
    }

    impl ContentStore for CyclicDirStore {
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            missing.clear();
            let dirs = self.dirs.lock();
            for &d in digests {
                if !d.is_empty() && !dirs.contains_key(&d) {
                    missing.push(d);
                }
            }
            Ok(())
        }

        async fn read(
            &self,
            digest: Digest,
            _range: ByteRange,
        ) -> Result<Option<BlobStream>, PortError> {
            Ok(self
                .dirs
                .lock()
                .get(&digest)
                .cloned()
                .map(BlobStream::from_bytes))
        }

        async fn write(&self, _digest: Digest, _body: BlobStream) -> Result<(), PortError> {
            Ok(())
        }

        fn usage(&self) -> Option<EngineStore> {
            None
        }
    }

    #[tokio::test]
    async fn get_tree_breaks_cycles_and_respects_directory_cap() {
        let a_digest = Digest::from_bytes(b"node-a");
        let b_digest = Digest::from_bytes(b"node-b");

        let dir_a = Directory {
            directories: vec![DirectoryNode {
                name: "b".to_owned(),
                digest: Some(to_proto(&b_digest).expect("b")),
            }],
            ..Default::default()
        };
        let dir_b = Directory {
            directories: vec![DirectoryNode {
                name: "back-to-a".to_owned(),
                digest: Some(to_proto(&a_digest).expect("a")),
            }],
            ..Default::default()
        };

        let store = Arc::new(CyclicDirStore {
            dirs: Mutex::new(HashMap::from([
                (a_digest, Bytes::from(dir_a.encode_to_vec())),
                (b_digest, Bytes::from(dir_b.encode_to_vec())),
            ])),
        });
        let budget = InflightBlobBudget::new(NonZeroBytes::mib(1));
        let svc = CasService::new(
            Arc::clone(&store),
            budget,
            CasConfig {
                max_tree_directories: NonZeroUsize::new(10).expect("10"),
                ..CasConfig::default()
            },
        );

        let mut stream = svc
            .get_tree(Request::new(GetTreeRequest {
                instance_name: String::new(),
                root_digest: Some(to_proto(&a_digest).expect("a")),
                page_size: 10,
                page_token: String::new(),
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .expect("cyclic tree terminates")
            .into_inner();

        let page = stream.next().await.expect("page").expect("ok");
        assert_eq!(page.directories, vec![dir_a, dir_b]);
        assert!(page.next_page_token.is_empty());
        assert!(stream.next().await.is_none());

        // Enforce max_tree_directories cap.
        let capped = CasService::new(
            store,
            InflightBlobBudget::new(NonZeroBytes::mib(1)),
            CasConfig {
                max_tree_directories: NonZeroUsize::new(1).expect("1"),
                ..CasConfig::default()
            },
        );
        let err = capped
            .get_tree(Request::new(GetTreeRequest {
                instance_name: String::new(),
                root_digest: Some(to_proto(&a_digest).expect("a")),
                page_size: 10,
                page_token: String::new(),
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .err()
            .expect("cap exceeded");
        assert_eq!(err.code(), Code::ResourceExhausted);
    }

    #[tokio::test]
    async fn inflight_budget_blocks_until_permit_released_and_rejects_oversized() {
        let store = Arc::new(MemoryContentStore::new());
        let update = |data: Bytes| BatchUpdateBlobsRequest {
            instance_name: String::new(),
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(to_proto(&Digest::from_bytes(&data)).expect("digest")),
                data,
                compressor: compressor::Value::Identity as i32,
            }],
            digest_function: digest_function::Value::Sha256 as i32,
        };
        let request = update(Bytes::from_static(b"blob payload"));
        let capacity = super::batch_response_space(1);
        let (svc, budget) = service_with(Arc::clone(&store), capacity);
        let held = budget
            .acquire(1)
            .await
            .expect("reserve the last required byte");
        let mut pending = Box::pin(svc.batch_update_blobs(Request::new(request)));
        assert!(
            futures::poll!(&mut pending).is_pending(),
            "blocked by in-flight budget"
        );
        assert_eq!(
            store.write_calls(),
            0,
            "no store write before byte admission"
        );

        drop(held);
        let resp = pending.await.expect("batch update completes");
        assert_eq!(
            capacity - budget.available(),
            super::response_space(resp.get_ref().encoded_len() as u64)
        );
        assert_eq!(
            resp.get_ref().responses[0]
                .status
                .as_ref()
                .expect("status")
                .code,
            RpcCode::Ok as i32
        );
        drop(resp);
        assert_eq!(budget.available(), capacity);

        let mut oversized = update(Bytes::from_static(b"second payload"));
        oversized.requests.push(oversized.requests[0].clone());
        let err = svc
            .batch_update_blobs(Request::new(oversized))
            .await
            .expect_err("exceeds budget capacity");
        assert_eq!(err.code(), Code::FailedPrecondition);
        assert_eq!(
            store.write_calls(),
            1,
            "no writes before reserving response space"
        );
    }

    #[tokio::test]
    async fn large_byte_waiter_is_not_overtaken_by_smaller_reservations() {
        let budget = InflightBlobBudget::new(NonZeroBytes::new(10_u64.into()).expect("budget"));
        let held = budget.acquire(8).await.expect("initial reservation");
        let large = budget.acquire(10);
        tokio::pin!(large);
        assert!(futures::poll!(&mut large).is_pending());

        let mut small = (0..4)
            .map(|_| Box::pin(budget.acquire(1)))
            .collect::<Vec<_>>();
        for waiter in &mut small {
            assert!(futures::poll!(waiter.as_mut()).is_pending());
        }
        assert!(budget.try_acquire(1).expect("fits budget").is_none());
        drop(held);
        for waiter in &mut small {
            assert!(futures::poll!(waiter.as_mut()).is_pending());
        }
        let large = large.await.expect("first waiter");
        assert_eq!(large.bytes(), 10);
        drop(large);
        for waiter in small {
            assert_eq!(waiter.await.expect("small waiter").bytes(), 1);
        }
        assert_eq!(budget.available(), budget.capacity());
    }

    #[tokio::test]
    async fn intake_preserves_fifo_without_joining_the_work_queue() {
        let budget = InflightBlobBudget::new(NonZeroBytes::new(10.into()).expect("budget"));
        let held = budget.acquire(8).await.expect("initial reservation");
        let mut large = Box::pin(budget.acquire_intake(10));
        assert!(futures::poll!(large.as_mut()).is_pending());
        let mut small = Box::pin(budget.acquire_intake(1));
        assert!(futures::poll!(small.as_mut()).is_pending());
        let work = budget
            .try_acquire(2)
            .expect("fits")
            .expect("working lane can proceed");
        drop(held);
        assert!(futures::poll!(small.as_mut()).is_pending());
        drop(work);
        let std::task::Poll::Ready(Ok(large)) = futures::poll!(large.as_mut()) else {
            panic!("oldest intake gets the available space");
        };
        assert!(futures::poll!(small.as_mut()).is_pending());
        drop(large);
        assert!(matches!(
            futures::poll!(small.as_mut()),
            std::task::Poll::Ready(Ok(_))
        ));
    }

    #[tokio::test]
    async fn cancelled_work_waiter_releases_partial_grant_and_wakes_intake() {
        use std::future::Future as _;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::task::Context;

        struct WakeFlag(AtomicBool);
        impl futures::task::ArcWake for WakeFlag {
            fn wake_by_ref(arc_self: &Arc<Self>) {
                arc_self.0.store(true, Ordering::Relaxed);
            }
        }

        let budget = InflightBlobBudget::new(NonZeroBytes::new(10.into()).expect("budget"));
        let held = budget.acquire(8).await.expect("initial reservation");
        let mut work = Box::pin(budget.acquire(10));
        assert!(futures::poll!(work.as_mut()).is_pending());
        assert_eq!(
            budget.granted(),
            8,
            "a partial grant is not yet held by the RPC"
        );
        let flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let waker = futures::task::waker_ref(&flag);
        let mut context = Context::from_waker(&waker);
        let mut intake = Box::pin(budget.acquire_intake(2));
        assert!(intake.as_mut().poll(&mut context).is_pending());
        drop(work);
        assert!(
            flag.0.load(Ordering::Relaxed),
            "cancellation must wake the intake head"
        );
        assert!(matches!(
            intake.as_mut().poll(&mut context),
            std::task::Poll::Ready(Ok(_))
        ));
        drop(held);
        assert_eq!(budget.granted(), 0);
    }

    #[tokio::test]
    async fn dropping_woken_intake_head_lets_next_waiter_proceed() {
        use std::future::Future as _;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::task::Context;

        struct WakeFlag(AtomicBool);
        impl futures::task::ArcWake for WakeFlag {
            fn wake_by_ref(arc_self: &Arc<Self>) {
                arc_self.0.store(true, Ordering::Relaxed);
            }
        }

        let budget = InflightBlobBudget::new(NonZeroBytes::new(10.into()).expect("budget"));
        let held = budget.acquire(8).await.expect("initial reservation");

        let first_flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let first_waker = futures::task::waker_ref(&first_flag);
        let mut first_cx = Context::from_waker(&first_waker);
        let mut first = Box::pin(budget.acquire_intake(5));
        assert!(first.as_mut().poll(&mut first_cx).is_pending());

        let next_flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let next_waker = futures::task::waker_ref(&next_flag);
        let mut next_cx = Context::from_waker(&next_waker);
        let mut next = Box::pin(budget.acquire_intake(5));
        assert!(next.as_mut().poll(&mut next_cx).is_pending());

        drop(held);
        assert!(
            first_flag.0.load(Ordering::Relaxed),
            "releasing bytes must wake the intake head"
        );
        assert!(
            !next_flag.0.load(Ordering::Relaxed),
            "queued follower must wait while head holds the intake gate"
        );

        // Drop the woken head without polling it; the follower must be woken and acquire.
        drop(first);
        assert!(
            next_flag.0.load(Ordering::Relaxed),
            "dropping a woken intake head must wake the next waiter"
        );
        let std::task::Poll::Ready(Ok(permit)) = next.as_mut().poll(&mut next_cx) else {
            panic!("next intake waiter did not proceed after woken head was dropped");
        };
        assert_eq!(permit.bytes(), 5);
        drop(permit);
        assert_eq!(budget.available(), budget.capacity());
        assert_eq!(budget.granted(), 0);
    }

    #[tokio::test]
    async fn budget_beyond_u32_bytes_rounds_reservations_up_and_capacity_down() {
        let bytes = u64::from(u32::MAX) + 2;
        let budget = InflightBlobBudget::new(NonZeroBytes::new(bytes.into()).expect("budget"));
        assert!(budget.capacity() <= bytes);
        let mut permit = budget.acquire(1025).await.expect("two KiB");
        assert_eq!(budget.capacity() - budget.available(), 2048);
        permit.shrink(1);
        assert_eq!(budget.capacity() - budget.available(), 1024);
        drop(permit);
        assert_eq!(budget.available(), budget.capacity());
    }

    #[tokio::test]
    async fn acquire_pair_accounts_units_and_rejects_oversized_pairs() {
        let budget = InflightBlobBudget::new(NonZeroBytes::new(100.into()).expect("budget"));
        let (first, second) = budget.acquire_pair(60, 40).await.expect("exact pair fit");
        assert_eq!(first.bytes(), 60);
        assert_eq!(second.bytes(), 40);
        assert_eq!(budget.available(), 0);
        assert_eq!(budget.granted(), 100);
        drop(first);
        assert_eq!(budget.available(), 60);
        assert_eq!(budget.granted(), 40);
        drop(second);
        assert_eq!(budget.available(), 100);
        assert_eq!(budget.granted(), 0);

        let err = budget
            .acquire_pair(61, 40)
            .await
            .expect_err("sum exceeding capacity must fail precondition");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);

        // Multi-unit scaling rounds each element independently and checks their unit sum.
        let large = u64::from(u32::MAX) + 2;
        let scaled = InflightBlobBudget::new(NonZeroBytes::new(large.into()).expect("large"));
        let (a, b) = scaled
            .acquire_pair(1025, 1)
            .await
            .expect("pair with KiB units");
        assert_eq!(scaled.granted(), 3072);
        assert_eq!(scaled.capacity() - scaled.available(), 3072);
        drop(a);
        assert_eq!(scaled.granted(), 1024);
        drop(b);
        assert_eq!(scaled.granted(), 0);
        assert_eq!(scaled.available(), scaled.capacity());
    }
}
