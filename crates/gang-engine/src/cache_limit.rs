//! Public cache RPC admission and permit lifetime metrics.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::Response;
use bytes::Bytes;
use gang_clock::{Clock, Sleep, Tick};
use gang_config::{CacheAdmissionWait, DEFAULT_REQUEST_TIMEOUT};
use gang_reapi::google::rpc::{self, RetryInfo};
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use opentelemetry::metrics::{Counter, Histogram, Meter};
use opentelemetry::{KeyValue, global};
use prost::Message as _;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::{Code, Status};

use crate::cache_frame::{self, AfterFirstMessage, CacheFrame};
use crate::config::EngineConfig;
use crate::reapi_cas::{BlobPermit, InflightBlobBudget};

const HOLD_BUCKET_MS: [f64; 10] = [1., 5., 10., 25., 50., 100., 250., 500., 1000., 5000.];
const LIMIT_MESSAGE: &str = "public cache RPC limit reached";
const RETRY_INFO_TYPE: &str = "type.googleapis.com/google.rpc.RetryInfo";
const BYTESTREAM_WRITE: &str = "/google.bytestream.ByteStream/Write";
const UPDATE_ACTION: &str = "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult";

#[derive(Clone, Copy)]
pub(crate) struct PrechargedResponse(pub(crate) u64);

#[derive(Clone, Copy)]
enum WaitResource {
    Slots,
    Bytes,
}

impl WaitResource {
    const fn label(self) -> &'static str {
        match self {
            Self::Slots => "slots",
            Self::Bytes => "bytes",
        }
    }
}

enum RefusalReason {
    QueueFull,
    Expired,
}

impl RefusalReason {
    const fn label(self) -> &'static str {
        match self {
            Self::QueueFull => "queue_full",
            Self::Expired => "expired",
        }
    }
}

pub(crate) struct CacheAdmission {
    unary: Arc<Pool>,
    streaming: Arc<Pool>,
    admitted: Counter<u64>,
    queued: Counter<u64>,
    rejected: Counter<u64>,
    holds: Histogram<f64>,
    waits: Histogram<f64>,
    wait: Duration,
    retry_details: Bytes,
    clock: Arc<dyn Clock>,
    budget: InflightBlobBudget,
    message_limit: usize,
    request_timeout: Duration,
}

impl CacheAdmission {
    pub(crate) fn new(
        config: &EngineConfig,
        clock: Arc<dyn Clock>,
        budget: &InflightBlobBudget,
    ) -> Self {
        Self::with_meter(
            config,
            clock,
            budget,
            &global::meter("gang.cache.admission"),
        )
    }

    fn with_meter(
        config: &EngineConfig,
        clock: Arc<dyn Clock>,
        budget: &InflightBlobBudget,
        meter: &Meter,
    ) -> Self {
        let policy = config.cache_admission;
        let admission = Self {
            unary: Arc::new(Pool::new(policy.max_unary_rpcs.get(), "unary")),
            streaming: Arc::new(Pool::new(policy.max_streaming_rpcs.get(), "streaming")),
            admitted: meter.u64_counter("gang.cache.admission.admitted").build(),
            queued: meter.u64_counter("gang.cache.admission.queued").build(),
            rejected: meter.u64_counter("gang.cache.admission.rejected").build(),
            holds: meter
                .f64_histogram("gang.cache.admission.hold")
                .with_unit("ms")
                .with_boundaries(HOLD_BUCKET_MS.into())
                .build(),
            waits: meter
                .f64_histogram("gang.cache.admission.wait")
                .with_unit("ms")
                .with_boundaries(HOLD_BUCKET_MS.into())
                .build(),
            wait: policy.wait_timeout.get(),
            retry_details: retry_details(policy.wait_timeout),
            clock,
            budget: budget.clone(),
            message_limit: config.http2.max_message_size.get().as_usize(),
            request_timeout: config
                .request_timeout
                .unwrap_or(DEFAULT_REQUEST_TIMEOUT)
                .get(),
        };
        admission.observe(meter, "gang.cache.admission.permit_limit", |pool| {
            pool.capacity as u64
        });
        admission.observe(meter, "gang.cache.admission.waiters", |pool| {
            (pool.capacity - pool.waiters.available_permits()) as u64
        });
        admission.observe(meter, "gang.cache.admission.permits_in_use", |pool| {
            pool.active.load(Ordering::Relaxed)
        });
        admission.observe(meter, "gang.cache.admission.peak_permits_in_use", |pool| {
            pool.peak.load(Ordering::Relaxed)
        });
        let capacity = budget.capacity();
        meter
            .u64_observable_gauge("gang.cache.admission.byte_capacity")
            .with_unit("By")
            .with_callback(move |observer| observer.observe(capacity, &[]))
            .build();
        let budget = budget.clone();
        meter
            .u64_observable_gauge("gang.cache.admission.bytes_in_use")
            .with_unit("By")
            .with_callback(move |observer| {
                observer.observe(budget.granted(), &[]);
            })
            .build();
        admission
    }

    fn pool(&self, class: CacheClass) -> &Pool {
        match class {
            CacheClass::Unary => &self.unary,
            CacheClass::Streaming => &self.streaming,
        }
    }

    fn observe(&self, meter: &Meter, name: &'static str, value: fn(&Pool) -> u64) {
        let pools = [Arc::clone(&self.unary), Arc::clone(&self.streaming)];
        meter
            .u64_observable_gauge(name)
            .with_callback(move |observer| {
                for pool in &pools {
                    observer.observe(value(pool), &pool.attributes);
                }
            })
            .build();
    }

    async fn slot(&self, class: CacheClass) -> Result<OwnedSemaphorePermit, Status> {
        let pool = self.pool(class);
        if let Ok(permit) = Arc::clone(&pool.permits).try_acquire_owned() {
            return Ok(permit);
        }
        let _queued = pool
            .waiters
            .try_acquire()
            .map_err(|_| self.refuse(class, WaitResource::Slots, RefusalReason::QueueFull))?;
        self.bounded_wait(
            class,
            WaitResource::Slots,
            Arc::clone(&pool.permits).acquire_owned(),
        )
        .await
        .ok_or_else(|| self.refuse(class, WaitResource::Slots, RefusalReason::Expired))?
        .map_err(|_| Status::unavailable("public cache slot pool closed"))
    }

    async fn bounded_wait<T>(
        &self,
        class: CacheClass,
        resource: WaitResource,
        future: impl Future<Output = T>,
    ) -> Option<T> {
        let [class] = self.pool(class).attributes.clone();
        let labels = [class, KeyValue::new("resource", resource.label())];
        self.queued.add(1, &labels);
        let started = self.clock.monotonic();
        let result = Clock::timeout(&self.clock, self.wait, future).await;
        let elapsed = self.clock.monotonic().saturating_duration_since(started);
        self.waits.record(elapsed.as_secs_f64() * 1000.0, &labels);
        result.ok()
    }

    pub(crate) async fn wait_for_bytes<T>(
        &self,
        class: CacheClass,
        reservation: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        self.bounded_wait(class, WaitResource::Bytes, reservation)
            .await
            .ok_or_else(|| self.refuse(class, WaitResource::Bytes, RefusalReason::Expired))?
    }

    fn refuse(&self, class: CacheClass, resource: WaitResource, reason: RefusalReason) -> Status {
        let [class] = self.pool(class).attributes.clone();
        self.rejected.add(
            1,
            &[
                class,
                KeyValue::new("resource", resource.label()),
                KeyValue::new("reason", reason.label()),
            ],
        );
        Status::with_details(
            Code::ResourceExhausted,
            LIMIT_MESSAGE,
            self.retry_details.clone(),
        )
    }
}

fn retry_details(delay: CacheAdmissionWait) -> Bytes {
    let retry = RetryInfo {
        retry_delay: delay.get().try_into().ok(),
    };
    let status = rpc::Status {
        code: rpc::Code::ResourceExhausted as i32,
        message: LIMIT_MESSAGE.to_owned(),
        details: vec![prost_types::Any {
            type_url: RETRY_INFO_TYPE.to_owned(),
            value: retry.encode_to_vec(),
        }],
    };
    Bytes::from(status.encode_to_vec())
}

struct Pool {
    capacity: usize,
    permits: Arc<Semaphore>,
    waiters: Semaphore,
    attributes: [KeyValue; 1],
    active: AtomicU64,
    peak: AtomicU64,
}

impl Pool {
    fn new(capacity: usize, class: &'static str) -> Self {
        Self {
            capacity,
            permits: Arc::new(Semaphore::new(capacity)),
            waiters: Semaphore::new(capacity),
            attributes: [KeyValue::new("class", class)],
            active: AtomicU64::new(0),
            peak: AtomicU64::new(0),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum CacheClass {
    Unary,
    Streaming,
}

impl CacheClass {
    fn for_path(path: &str) -> Self {
        match path {
            "/google.bytestream.ByteStream/Read"
            | BYTESTREAM_WRITE
            | "/build.bazel.remote.execution.v2.ContentAddressableStorage/GetTree" => {
                Self::Streaming
            }
            _ => Self::Unary,
        }
    }
}

struct HeldPermit {
    admission: Arc<CacheAdmission>,
    class: CacheClass,
    started: Tick,
    _permit: OwnedSemaphorePermit,
}

impl Drop for HeldPermit {
    fn drop(&mut self) {
        let pool = self.admission.pool(self.class);
        let elapsed = self
            .admission
            .clock
            .monotonic()
            .saturating_duration_since(self.started);
        self.admission
            .holds
            .record(elapsed.as_secs_f64() * 1000.0, &pool.attributes);
        pool.active.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(crate) async fn admit(
    State(admission): State<Arc<CacheAdmission>>,
    request: Request,
    next: Next,
) -> Response {
    let started = admission.clock.monotonic();
    let client_deadline =
        cache_frame::grpc_timeout(request.headers()).map(|timeout| started + timeout);
    let cap = started + admission.request_timeout;
    let mut deadline = Box::pin(
        admission
            .clock
            .sleep_until(client_deadline.map_or(cap, |client| client.min(cap))),
    );
    let class = CacheClass::for_path(request.uri().path());
    let streaming_request = request.uri().path() == BYTESTREAM_WRITE;
    let pool = admission.pool(class);
    let permit = match before_deadline(deadline.as_mut(), admission.slot(class)).await {
        Ok(permit) => permit,
        Err(status) => return status.into_http(),
    };
    let active = pool.active.fetch_add(1, Ordering::Relaxed) + 1;
    pool.peak.fetch_max(active, Ordering::Relaxed);
    let permit = HeldPermit {
        started: admission.clock.monotonic(),
        admission: Arc::clone(&admission),
        class,
        _permit: permit,
    };
    let (parts, frame, request_bytes) = match before_deadline(
        deadline.as_mut(),
        admit_message(&admission, class, streaming_request, request),
    )
    .await
    {
        Ok(parts) => parts,
        Err(status) => return status.into_http(),
    };
    let body = match frame {
        Some(frame) => {
            let after_first = match (streaming_request, client_deadline) {
                (false, _) => AfterFirstMessage::Unary,
                (true, None) => AfterFirstMessage::NoDeadline,
                (true, Some(at)) if at > cap => AfterFirstMessage::ClientDeadline {
                    clock: Arc::clone(&admission.clock),
                    at,
                },
                (true, Some(_)) => AfterFirstMessage::ClientDeadlineUnchanged,
            };
            frame.into_body(deadline, after_first)
        }
        None => Body::empty(),
    };
    let request = Request::from_parts(parts, body);
    admission.admitted.add(1, &pool.attributes);
    retain_response(next.run(request).await, Some(permit), request_bytes)
}

async fn before_deadline<T>(
    deadline: Pin<&mut Sleep>,
    phase: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    tokio::select! {
        biased;
        () = deadline => Err(cache_frame::body_deadline_exceeded()),
        result = phase => result,
    }
}

struct RequestCharge {
    precharged_request_bytes: Option<u64>,
    permit: BlobPermit,
}

async fn admit_message(
    admission: &Arc<CacheAdmission>,
    class: CacheClass,
    streaming_request: bool,
    request: Request,
) -> Result<
    (
        http::request::Parts,
        Option<CacheFrame>,
        Option<RequestCharge>,
    ),
    Status,
> {
    let (mut parts, body) = request.into_parts();
    let Some(frame) = CacheFrame::read_prefix(body, streaming_request).await? else {
        parts.headers.remove("grpc-encoding");
        return Ok((parts, None, None));
    };
    if frame.len() > admission.message_limit {
        return Err(Status::out_of_range(
            "gRPC request exceeds the message size limit",
        ));
    }
    parts.headers.remove("grpc-encoding");
    if streaming_request {
        return Ok((parts, Some(frame), None));
    }
    let budget = admission.budget.with_admission(admission).for_class(class);
    let bytes = frame.len() as u64;
    let working = (parts.uri.path() == UPDATE_ACTION).then(|| cache_frame::framed_len(bytes));
    let permit = budget.acquire_intake(bytes + working.unwrap_or(0)).await?;
    if let Some(working) = working {
        parts.extensions.insert(PrechargedResponse(working));
    }
    Ok((
        parts,
        Some(frame),
        Some(RequestCharge {
            precharged_request_bytes: working.map(|_| bytes),
            permit,
        }),
    ))
}

pub(crate) async fn retain_payload(request: Request, next: Next) -> Response {
    retain_response(next.run(request).await, None, None)
}

#[derive(Clone)]
pub(crate) struct ResponseCharge {
    encoded: bool,
    permit: Option<Arc<BlobPermit>>,
}

pub(crate) fn charged_unary<T>(message: T, permit: Option<BlobPermit>) -> tonic::Response<T> {
    let mut response = tonic::Response::new(message);
    response.extensions_mut().insert(ResponseCharge {
        encoded: false,
        permit: permit.map(Arc::new),
    });
    response
}

fn retain_response(
    mut response: Response,
    slot: Option<HeldPermit>,
    mut request: Option<RequestCharge>,
) -> Response {
    let mut payload = response.extensions_mut().remove::<ResponseCharge>();
    if Status::from_header_map(response.headers()).is_some_and(|status| status.code() != Code::Ok) {
        request = None;
        payload = None;
    }
    if slot.is_none() && request.is_none() && payload.is_none() {
        return response;
    }
    response.map(|body| {
        Body::new(ChargedResponse {
            body,
            _slot: slot,
            request,
            payload,
        })
    })
}

struct ChargedResponse {
    body: Body,
    _slot: Option<HeldPermit>,
    request: Option<RequestCharge>,
    payload: Option<ResponseCharge>,
}

impl HttpBody for ChargedResponse {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let frame = std::task::ready!(Pin::new(&mut self.body).poll_frame(cx));
        if let Some(Ok(frame)) = &frame
            && let Some(data) = frame.data_ref()
        {
            self.encoding_completed(data.len() as u64);
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

impl ChargedResponse {
    fn encoding_completed(&mut self, encoded_bytes: u64) {
        let Some(payload) = &mut self.payload else {
            return;
        };
        if std::mem::replace(&mut payload.encoded, true) {
            return;
        }
        if let Some(permit) = payload.permit.as_mut().and_then(Arc::get_mut) {
            permit.shrink(encoded_bytes);
        }
        if let Some(request) = &mut self.request
            && let Some(request_bytes) = request.precharged_request_bytes
        {
            request.permit.shrink(request_bytes + encoded_bytes);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::convert::Infallible;
    use std::future::{self, Future};
    use std::num::NonZeroUsize;
    use std::task::Poll;

    use axum::Router;
    use axum::body::Body;
    use axum::routing::get;
    use bytes::{BufMut as _, BytesMut};
    use futures::channel::oneshot;
    use futures::{StreamExt as _, poll, stream};
    use gang_clock::TestClock;
    use gang_config::CacheAdmissionConfig;
    use gang_reapi::build::bazel::remote::execution::v2::{
        BatchReadBlobsRequest, BatchReadBlobsResponse, BatchUpdateBlobsRequest,
        BatchUpdateBlobsResponse, FindMissingBlobsRequest, FindMissingBlobsResponse,
        batch_update_blobs_request, compressor,
    };
    use gang_reapi::google::bytestream::{ReadRequest, ReadResponse, WriteRequest, WriteResponse};
    use gang_testkit::{MemoryContentStore, MemoryUploadSessionStore};
    use gang_types::{Digest, NonZeroBytes};
    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry_sdk::error::OTelSdkResult;
    use opentelemetry_sdk::metrics::data::{
        AggregatedMetrics, MetricData, ResourceMetrics, ScopeMetrics,
    };
    use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
    use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
    use parking_lot::Mutex;
    use tonic::service::Routes;
    use tower::ServiceExt as _;

    use super::*;
    use crate::reapi_bytestream::ByteStreamService;
    use crate::reapi_cas::CasService;

    const READ: &str = "/google.bytestream.ByteStream/Read";
    const WRITE_STATUS: &str = "/google.bytestream.ByteStream/QueryWriteStatus";
    const FIND_MISSING: &str =
        "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs";
    const BATCH_UPDATE: &str =
        "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs";

    #[tokio::test]
    async fn progressing_write_outlives_initial_deadline() {
        for client_timeout in [Some("10S"), None] {
            let config = EngineConfig {
                request_timeout: Some(gang_types::NonZeroDuration::from_secs(2)),
                ..Default::default()
            };
            let clock = Arc::new(TestClock::default());
            let store = Arc::new(MemoryContentStore::new());
            let budget = InflightBlobBudget::new(config.max_inflight_blob_bytes);
            let admission = Arc::new(CacheAdmission::new(&config, clock.clone(), &budget));
            let service = ByteStreamService::with_defaults(
                Arc::clone(&store),
                Arc::new(MemoryUploadSessionStore::default()),
                budget.with_admission(&admission).for_streaming(),
            );
            let router = Routes::new(service.into_server())
                .into_axum_router()
                .layer(axum::middleware::from_fn_with_state(admission, admit));
            let digest = Digest::from_bytes(b"chunk-stream");
            let (send, receive) = futures::channel::mpsc::unbounded::<Result<Bytes, Infallible>>();
            let mut request = grpc_request(BYTESTREAM_WRITE, Body::from_stream(receive));
            if let Some(timeout) = client_timeout {
                request
                    .headers_mut()
                    .insert("grpc-timeout", http::HeaderValue::from_static(timeout));
            }
            let mut write = std::pin::pin!(router.oneshot(request));
            for (write_offset, data, finish_write) in [
                (0, b"chunk".as_slice(), false),
                (5, b"-", false),
                (6, b"stream", true),
            ] {
                let resource_name = if write_offset == 0 {
                    format!("uploads/deadline-regression/blobs/{digest}")
                } else {
                    String::new()
                };
                send.unbounded_send(Ok(frame_message(&WriteRequest {
                    resource_name,
                    write_offset,
                    data: Bytes::copy_from_slice(data),
                    finish_write,
                })))
                .expect("client can send a chunk");
                assert!(
                    poll!(write.as_mut()).is_pending(),
                    "upload stopped at offset {write_offset} (client_timeout={client_timeout:?})"
                );
                clock.advance(Duration::from_secs(2));
            }
            drop(send);
            let Poll::Ready(Ok(mut response)) = poll!(write.as_mut()) else {
                panic!("upload did not complete on EOF (client_timeout={client_timeout:?})");
            };
            assert_admitted(&response);
            let uploaded: WriteResponse = expect_message(response.body_mut()).await;
            assert_eq!(uploaded.committed_size, 12);
            assert!(store.contains(digest));
        }
    }

    #[tokio::test]
    async fn write_enforces_initial_and_client_deadlines_and_allows_empty_stream() {
        let config = EngineConfig {
            request_timeout: Some(gang_types::NonZeroDuration::from_secs(2)),
            ..Default::default()
        };
        let clock = Arc::new(TestClock::default());
        let store = Arc::new(MemoryContentStore::new());
        let budget = InflightBlobBudget::new(config.max_inflight_blob_bytes);
        let admission = Arc::new(CacheAdmission::new(&config, clock.clone(), &budget));
        let service = ByteStreamService::with_defaults(
            Arc::clone(&store),
            Arc::new(MemoryUploadSessionStore::default()),
            budget.with_admission(&admission).for_streaming(),
        );
        let router = Routes::new(service.into_server())
            .into_axum_router()
            .layer(axum::middleware::from_fn_with_state(admission, admit));

        // 1. Stalling before the first message completes hits the 2s cap even with a 10S client timeout.
        for prefix in [None, Some(Bytes::from_static(&[0, 0, 0, 0, 16]))] {
            let body = Body::from_stream(
                stream::iter(prefix.map(Ok::<_, Infallible>)).chain(stream::pending()),
            );
            let mut request = grpc_request(BYTESTREAM_WRITE, body);
            request
                .headers_mut()
                .insert("grpc-timeout", http::HeaderValue::from_static("10S"));
            let mut stalled = std::pin::pin!(router.clone().oneshot(request));
            assert!(poll!(stalled.as_mut()).is_pending());
            clock.advance(Duration::from_millis(1999));
            assert!(poll!(stalled.as_mut()).is_pending());
            clock.advance(Duration::from_millis(1));
            let Poll::Ready(Ok(expired)) = poll!(stalled.as_mut()) else {
                panic!("stalled initial ByteStream.Write did not time out at request_timeout");
            };
            assert_eq!(
                Status::from_header_map(expired.headers())
                    .expect("status")
                    .code(),
                Code::DeadlineExceeded
            );
        }

        // 2. After the first message arrives, the propagated 10S client deadline still applies.
        let digest = Digest::from_bytes(b"client-deadline");
        let (send, receive) = futures::channel::mpsc::unbounded::<Result<Bytes, Infallible>>();
        let mut request = grpc_request(BYTESTREAM_WRITE, Body::from_stream(receive));
        request
            .headers_mut()
            .insert("grpc-timeout", http::HeaderValue::from_static("10S"));
        let mut write = std::pin::pin!(router.clone().oneshot(request));
        send.unbounded_send(Ok(frame_message(&WriteRequest {
            resource_name: format!("uploads/client-deadline/blobs/{digest}"),
            write_offset: 0,
            data: Bytes::from_static(b"client"),
            finish_write: false,
        })))
        .expect("send first chunk");
        assert!(poll!(write.as_mut()).is_pending());
        clock.advance(Duration::from_secs(9));
        assert!(poll!(write.as_mut()).is_pending());
        clock.advance(Duration::from_secs(1));
        let Poll::Ready(Ok(expired)) = poll!(write.as_mut()) else {
            panic!("ByteStream.Write did not enforce propagated grpc-timeout after first message");
        };
        assert_eq!(
            Status::from_header_map(expired.headers())
                .expect("status")
                .code(),
            Code::DeadlineExceeded
        );
        drop(send);

        // 3. An empty ByteStream.Write stream still reaches ByteStreamService (INVALID_ARGUMENT).
        let empty = router
            .oneshot(grpc_request(BYTESTREAM_WRITE, Body::empty()))
            .await
            .expect("empty write response");
        assert_eq!(
            Status::from_header_map(empty.headers())
                .expect("status")
                .code(),
            Code::InvalidArgument
        );
    }

    fn probe_zstd_window(digest: Digest, wire: &[u8]) -> u64 {
        let mut probe = gang_cas::ZstdDecoder::new(
            digest.size(),
            NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1),
        )
        .expect("probe decoder");
        let gang_cas::FrameBudget::Ready { required_bytes, .. } =
            probe.prepare_frame(wire).expect("frame header")
        else {
            panic!("complete frame must yield decoder budget");
        };
        required_bytes
    }

    fn zstd_write_fixture(
        capacity: NonZeroBytes,
        wait_ms: u64,
        meter: &Meter,
    ) -> (
        Router,
        Arc<TestClock>,
        Arc<MemoryContentStore>,
        InflightBlobBudget,
    ) {
        let mut config = EngineConfig {
            max_inflight_blob_bytes: capacity,
            ..Default::default()
        };
        config.cache_admission.wait_timeout = CacheAdmissionWait::from_units(wait_ms);
        let clock = Arc::new(TestClock::default());
        let store = Arc::new(MemoryContentStore::new());
        let budget = InflightBlobBudget::new(capacity);
        let admission = Arc::new(CacheAdmission::with_meter(
            &config,
            clock.clone(),
            &budget,
            meter,
        ));
        let service = ByteStreamService::with_defaults(
            Arc::clone(&store),
            Arc::new(MemoryUploadSessionStore::default()),
            budget.with_admission(&admission).for_streaming(),
        );
        let router = Routes::new(service.into_server())
            .into_axum_router()
            .layer(axum::middleware::from_fn_with_state(admission, admit));
        (router, clock, store, budget)
    }

    #[tokio::test]
    async fn compressed_write_reserves_decoder_window_and_refuses_when_budget_full() {
        let payload = Bytes::from_static(b"compressed-window-budget");
        let digest = Digest::from_bytes(&payload);
        let wire = Bytes::from(
            zstd::stream::encode_all(payload.as_ref(), gang_cas::DEFAULT_ZSTD_LEVEL)
                .expect("streaming zstd frame"),
        );
        let window_bytes = probe_zstd_window(digest, &wire);
        assert!(window_bytes > 2 * 1024 * 1024);

        let capacity =
            NonZeroBytes::new((window_bytes + 64 * 1024).into()).expect("nonzero capacity");
        let samples = Samples::default();
        let provider = samples.provider();
        let (router, clock, store, budget) =
            zstd_write_fixture(capacity, 50, &provider.meter("gang.cache.admission"));

        // 1. Start the first compressed Write with the frame header and hold it open.
        let split = 8.min(wire.len());
        let (send_first, recv_first) =
            futures::channel::mpsc::unbounded::<Result<Bytes, Infallible>>();
        send_first
            .unbounded_send(Ok(frame_message(&WriteRequest {
                resource_name: format!("uploads/win-1/compressed-blobs/zstd/{digest}"),
                write_offset: 0,
                data: wire.slice(..split),
                finish_write: false,
            })))
            .expect("send first header");
        let mut first = std::pin::pin!(router.clone().oneshot(grpc_request(
            BYTESTREAM_WRITE,
            Body::from_stream(recv_first)
        )));
        assert!(poll!(first.as_mut()).is_pending());
        assert!(budget.granted() >= window_bytes);

        // 2. A second concurrent compressed Write waits on the admitted lane and expires
        //    at wait_timeout without polling further payload frames.
        let polls = Arc::new(AtomicU64::new(0));
        let polls_ref = Arc::clone(&polls);
        let second_first = frame_message(&WriteRequest {
            resource_name: format!("uploads/win-2/compressed-blobs/zstd/{digest}"),
            write_offset: 0,
            data: wire.slice(..split),
            finish_write: false,
        });
        let second_rest = frame_message(&WriteRequest {
            resource_name: String::new(),
            write_offset: i64::try_from(split).expect("offset"),
            data: wire.slice(split..),
            finish_write: true,
        });
        let second_body = Body::from_stream(
            stream::iter([Ok::<_, Infallible>(second_first)]).chain(stream::once(async move {
                polls_ref.fetch_add(1, Ordering::Relaxed);
                Ok(second_rest)
            })),
        );
        let mut second = std::pin::pin!(
            router
                .clone()
                .oneshot(grpc_request(BYTESTREAM_WRITE, second_body))
        );
        assert!(poll!(second.as_mut()).is_pending());
        clock.advance(Duration::from_millis(49));
        assert!(poll!(second.as_mut()).is_pending());
        clock.advance(Duration::from_millis(1));
        let Poll::Ready(Ok(refused)) = poll!(second.as_mut()) else {
            panic!("second compressed Write did not expire at wait_timeout");
        };
        assert_retry(&refused);
        assert_eq!(polls.load(Ordering::Relaxed), 0);
        provider.force_flush().expect("collect refusal");
        samples.assert_refusal("streaming", "bytes", "expired");

        // 3. Complete the first Write and verify its window bytes are returned.
        send_first
            .unbounded_send(Ok(frame_message(&WriteRequest {
                resource_name: String::new(),
                write_offset: i64::try_from(split).expect("offset"),
                data: wire.slice(split..),
                finish_write: true,
            })))
            .expect("send first remainder");
        drop(send_first);
        let Poll::Ready(Ok(mut response)) = poll!(first.as_mut()) else {
            panic!("first compressed Write did not complete");
        };
        assert_admitted(&response);
        let uploaded: WriteResponse = expect_message(response.body_mut()).await;
        assert_eq!(
            uploaded.committed_size,
            i64::try_from(wire.len()).expect("wire len")
        );
        assert!(store.contains(digest));
        drop(response);
        assert_eq!(budget.granted(), 0);
        assert_eq!(budget.available(), budget.capacity());
    }

    #[tokio::test]
    async fn compressed_write_completes_when_window_fits_and_rejects_oversized_window() {
        let payload = Bytes::from_static(b"second-fits-now");
        let digest = Digest::from_bytes(&payload);
        let wire = Bytes::from(
            zstd::stream::encode_all(payload.as_ref(), gang_cas::DEFAULT_ZSTD_LEVEL)
                .expect("streaming zstd frame"),
        );
        let window_bytes = probe_zstd_window(digest, &wire);
        let capacity =
            NonZeroBytes::new((window_bytes + 64 * 1024).into()).expect("nonzero capacity");
        let (router, _, store, budget) =
            zstd_write_fixture(capacity, 50, &global::meter("gang.cache.admission"));

        let fits = router
            .clone()
            .oneshot(grpc_request(
                BYTESTREAM_WRITE,
                Body::from(frame_message(&WriteRequest {
                    resource_name: format!("uploads/win-fit/compressed-blobs/zstd/{digest}"),
                    write_offset: 0,
                    data: wire,
                    finish_write: true,
                })),
            ))
            .await
            .expect("compressed Write that fits");
        assert_admitted(&fits);
        assert!(store.contains(digest));
        drop(fits);
        assert_eq!(budget.granted(), 0);
        assert_eq!(budget.available(), budget.capacity());

        // A frame declaring a window above streaming_window_log (16 MiB on 1-byte blob) is refused.
        let one_digest = Digest::from_bytes(b"x");
        let oversized = Bytes::from_static(&[0x28, 0xb5, 0x2f, 0xfd, 0, 0x70, 9, 0, 0, b'x']);
        let rejected = router
            .oneshot(grpc_request(
                BYTESTREAM_WRITE,
                Body::from(frame_message(&WriteRequest {
                    resource_name: format!("uploads/win-over/compressed-blobs/zstd/{one_digest}"),
                    write_offset: 0,
                    data: oversized,
                    finish_write: true,
                })),
            ))
            .await
            .expect("oversized window response");
        assert_eq!(
            Status::from_header_map(rejected.headers())
                .expect("status")
                .code(),
            Code::InvalidArgument
        );
        assert_eq!(budget.granted(), 0);
    }

    #[tokio::test]
    async fn concurrent_tight_budget_zstd_writes_complete_without_self_deadlock() {
        let make_payload = |mut state: u32| -> Bytes {
            let mut bytes = vec![0_u8; 256 * 1024];
            for chunk in bytes.chunks_mut(4) {
                state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
            }
            Bytes::from(bytes)
        };
        let payload_a = make_payload(29);
        let payload_b = make_payload(31);
        let digest_a = Digest::from_bytes(&payload_a);
        let digest_b = Digest::from_bytes(&payload_b);
        let wire_a =
            gang_cas::compress_zstd(&payload_a, gang_cas::DEFAULT_ZSTD_LEVEL).expect("compress a");
        let wire_b =
            gang_cas::compress_zstd(&payload_b, gang_cas::DEFAULT_ZSTD_LEVEL).expect("compress b");

        let capacity = NonZeroBytes::kib(768);
        let (router, _clock, store, budget) =
            zstd_write_fixture(capacity, 50, &global::meter("gang.cache.admission"));

        let make_frames = |id: &str, digest: Digest, wire: &Bytes| -> Vec<Bytes> {
            let name = format!("uploads/{id}/compressed-blobs/zstd/{digest}");
            let mut frames = Vec::new();
            let mut offset = 0_i64;
            for start in (0..wire.len()).step_by(16 * 1024) {
                let end = (start + 16 * 1024).min(wire.len());
                frames.push(frame_message(&WriteRequest {
                    resource_name: if start == 0 {
                        name.clone()
                    } else {
                        String::new()
                    },
                    write_offset: offset,
                    data: wire.slice(start..end),
                    finish_write: end == wire.len(),
                }));
                offset += i64::try_from(end - start).expect("chunk offset");
            }
            frames
        };

        let frames_a = make_frames("tight-a", digest_a, &wire_a);
        let frames_b = make_frames("tight-b", digest_b, &wire_b);
        assert!(frames_a.len() > 2 && frames_b.len() > 2);

        let (send_a, recv_a) = futures::channel::mpsc::unbounded::<Result<Bytes, Infallible>>();
        let (send_b, recv_b) = futures::channel::mpsc::unbounded::<Result<Bytes, Infallible>>();

        // 1. Stream A sends its first frame, acquires its decoder window, and buffers decoded output.
        send_a
            .unbounded_send(Ok(frames_a[0].clone()))
            .expect("send a[0]");
        let mut write_a = std::pin::pin!(
            router
                .clone()
                .oneshot(grpc_request(BYTESTREAM_WRITE, Body::from_stream(recv_a)))
        );
        assert!(poll!(write_a.as_mut()).is_pending());

        // 2. Stream B sends its first frame and queues on the FIFO byte semaphore while A holds its
        //    decoder window, absorbing all remaining unreserved permits.
        send_b
            .unbounded_send(Ok(frames_b[0].clone()))
            .expect("send b[0]");
        let mut write_b = std::pin::pin!(
            router.oneshot(grpc_request(BYTESTREAM_WRITE, Body::from_stream(recv_b)))
        );
        assert!(poll!(write_b.as_mut()).is_pending());
        assert_eq!(
            budget.available(),
            0,
            "queued stream B must saturate remaining permits to exercise hold-and-wait"
        );

        // 3. Stream A receives the rest of its frames and finishes. Without hold-and-wait, A must
        //    complete immediately without advancing the clock or waiting behind B.
        for frame in &frames_a[1..] {
            send_a.unbounded_send(Ok(frame.clone())).expect("send a");
        }
        drop(send_a);
        let Poll::Ready(Ok(mut resp_a)) = poll!(write_a.as_mut()) else {
            panic!("stream A deadlocked waiting for chunk/replay bytes behind queued stream B");
        };
        assert_admitted(&resp_a);
        let written_a: WriteResponse = expect_message(resp_a.body_mut()).await;
        assert_eq!(
            written_a.committed_size,
            i64::try_from(wire_a.len()).expect("wire a len")
        );
        drop(resp_a);

        // 4. Stream B now owns the tight budget and completes cleanly once its frames arrive.
        for frame in &frames_b[1..] {
            send_b.unbounded_send(Ok(frame.clone())).expect("send b");
        }
        drop(send_b);
        let Poll::Ready(Ok(mut resp_b)) = poll!(write_b.as_mut()) else {
            panic!("stream B did not complete after stream A released the budget");
        };
        assert_admitted(&resp_b);
        let written_b: WriteResponse = expect_message(resp_b.body_mut()).await;
        assert_eq!(
            written_b.committed_size,
            i64::try_from(wire_b.len()).expect("wire b len")
        );
        drop(resp_b);

        assert_eq!(store.get_bytes(digest_a), Some(payload_a));
        assert_eq!(store.get_bytes(digest_b), Some(payload_b));
        assert_eq!(budget.granted(), 0);
        assert_eq!(budget.available(), budget.capacity());
    }

    #[tokio::test]
    async fn multiframe_zstd_window_growth_releases_before_waiting() {
        let frame1_plain = Bytes::from(vec![b'a'; 1024]);
        let frame2_plain = Bytes::from(vec![b'b'; 256 * 1024]);
        let mut full_payload = Vec::with_capacity(frame1_plain.len() + frame2_plain.len());
        full_payload.extend_from_slice(&frame1_plain);
        full_payload.extend_from_slice(&frame2_plain);
        let full_payload = Bytes::from(full_payload);
        let digest = Digest::from_bytes(&full_payload);

        let frame1_wire =
            gang_cas::compress_zstd(&frame1_plain, gang_cas::DEFAULT_ZSTD_LEVEL).expect("f1");
        let frame2_wire =
            gang_cas::compress_zstd(&frame2_plain, gang_cas::DEFAULT_ZSTD_LEVEL).expect("f2");
        let mut combined_wire = Vec::with_capacity(frame1_wire.len() + frame2_wire.len());
        combined_wire.extend_from_slice(&frame1_wire);
        combined_wire.extend_from_slice(&frame2_wire);
        let combined_wire = Bytes::from(combined_wire);

        // Size budget to fit Frame 2's decoder + 64 KiB work chunk, with zero room for a peer.
        let mut probe = gang_cas::ZstdDecoder::new(
            digest.size(),
            NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1),
        )
        .expect("probe");
        let gang_cas::FrameBudget::Ready {
            required_bytes: frame2_bytes,
            ..
        } = probe.prepare_frame(&frame2_wire).expect("f2 header")
        else {
            panic!("complete frame 2");
        };
        let capacity =
            NonZeroBytes::new((frame2_bytes + 64 * 1024).into()).expect("nonzero capacity");
        let (router, _clock, store, budget) =
            zstd_write_fixture(capacity, 50, &global::meter("gang.cache.admission"));

        let (send, recv) = futures::channel::mpsc::unbounded::<Result<Bytes, Infallible>>();
        let name = format!("uploads/multiframe-grow/compressed-blobs/zstd/{digest}");
        // 1. Send Frame 1 (small window) and keep stream open.
        send.unbounded_send(Ok(frame_message(&WriteRequest {
            resource_name: name,
            write_offset: 0,
            data: frame1_wire.clone(),
            finish_write: false,
        })))
        .expect("send frame 1");
        let mut upload =
            std::pin::pin!(router.oneshot(grpc_request(BYTESTREAM_WRITE, Body::from_stream(recv))));
        assert!(poll!(upload.as_mut()).is_pending());
        let after_f1 = budget.granted();
        assert!(after_f1 > 0 && after_f1 < capacity.as_u64());

        // 2. Queue a competing full-capacity waiter on the FIFO semaphore so Frame 2's
        //    `try_acquire_pair` fails and must release all held permits before blocking.
        let mut peer = std::pin::pin!(budget.acquire(capacity.as_u64()));
        assert!(poll!(peer.as_mut()).is_pending());
        assert_eq!(budget.available(), 0);

        // 3. Deliver Frame 2 (larger window). The upload must flush its buffer and release Frame 1's
        //    decoder + work permits before blocking, immediately unblocking `peer`!
        send.unbounded_send(Ok(frame_message(&WriteRequest {
            resource_name: String::new(),
            write_offset: i64::try_from(frame1_wire.len()).expect("f1 offset"),
            data: frame2_wire,
            finish_write: true,
        })))
        .expect("send frame 2");
        drop(send);
        assert!(poll!(upload.as_mut()).is_pending());
        let Poll::Ready(Ok(peer_permit)) = poll!(peer.as_mut()) else {
            panic!("Frame 2 growth did not release Frame 1 permits before waiting");
        };
        assert_eq!(peer_permit.bytes(), capacity.as_u64());

        // 4. Releasing `peer_permit` allows Frame 2 to reserve its larger window and finish.
        drop(peer_permit);
        let Poll::Ready(Ok(mut resp)) = poll!(upload.as_mut()) else {
            panic!("upload did not complete after peer released budget");
        };
        assert_admitted(&resp);
        let written: WriteResponse = expect_message(resp.body_mut()).await;
        assert_eq!(
            written.committed_size,
            i64::try_from(combined_wire.len()).expect("combined len")
        );
        drop(resp);
        assert_eq!(store.get_bytes(digest), Some(full_payload));
        assert_eq!(budget.granted(), 0);
        assert_eq!(budget.available(), budget.capacity());
    }

    #[tokio::test]
    async fn cache_body_deadline_releases_slots_and_bytes_before_and_after_header() {
        for (with_prefix, client, seconds) in [
            (false, None, 4),
            (true, Some("2S"), 2),
            (true, Some("1H"), 4),
        ] {
            let clock = Arc::new(TestClock::default());
            let config = EngineConfig {
                request_timeout: Some(gang_types::NonZeroDuration::from_secs(4)),
                ..Default::default()
            };
            let budget = InflightBlobBudget::new(config.max_inflight_blob_bytes);
            let admission = Arc::new(CacheAdmission::new(&config, clock.clone(), &budget));
            let cas =
                CasService::with_defaults(Arc::new(MemoryContentStore::new()), budget.clone());
            let router = Routes::new(cas.into_server()).into_axum_router().layer(
                axum::middleware::from_fn_with_state(Arc::clone(&admission), admit),
            );
            let prefix =
                with_prefix.then(|| Ok::<_, Infallible>(Bytes::from_static(&[0, 0, 0, 0, 16])));
            let body = Body::from_stream(stream::iter(prefix).chain(stream::pending()));
            let mut request = http::Request::post(FIND_MISSING)
                .header(http::header::CONTENT_TYPE, "application/grpc");
            if let Some(client) = client {
                request = request.header("grpc-timeout", client);
            }
            let mut stalled = Box::pin(router.oneshot(request.body(body).expect("request")));
            assert!(poll!(stalled.as_mut()).is_pending());
            assert_eq!(
                admission
                    .pool(CacheClass::Unary)
                    .active
                    .load(Ordering::Relaxed),
                1
            );
            assert_eq!(budget.available() < budget.capacity(), with_prefix);
            clock.advance(Duration::from_secs(seconds).saturating_sub(Duration::from_millis(1)));
            assert!(poll!(stalled.as_mut()).is_pending());
            clock.advance(Duration::from_millis(1));
            let Poll::Ready(Ok(expired)) = poll!(stalled.as_mut()) else {
                panic!("stalled request did not enforce its body deadline");
            };
            assert_eq!(
                Status::from_header_map(expired.headers())
                    .expect("status")
                    .code(),
                Code::DeadlineExceeded
            );
            assert_eq!(budget.available(), budget.capacity());
            drop(expired);
            assert_eq!(
                admission
                    .pool(CacheClass::Unary)
                    .active
                    .load(Ordering::Relaxed),
                0
            );
        }
    }

    #[tokio::test]
    async fn second_batch_update_is_refused_before_polling_its_payload() {
        let data = Bytes::from(vec![42; 4 * 1024 * 1024 - 128]);
        let request = BatchUpdateBlobsRequest {
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(gang_reapi::to_proto(&Digest::from_bytes(&data)).expect("digest")),
                data,
                ..Default::default()
            }],
            ..Default::default()
        };
        let len = u32::try_from(request.encoded_len()).expect("gRPC length");
        let response_bound = crate::reapi_cas::batch_response_space(1);
        let capacity = NonZeroBytes::new((u64::from(len) + response_bound).into()).expect("budget");
        assert!(
            capacity.as_u64() < u64::from(len) + 1024,
            "a 4 MiB single-blob BatchUpdate should only need its frame plus one response item"
        );
        let mut config = EngineConfig {
            max_inflight_blob_bytes: capacity,
            ..EngineConfig::default()
        };
        config.http2.max_message_size = NonZeroBytes::new(u64::from(len).into()).expect("limit");
        config.cache_admission.wait_timeout = CacheAdmissionWait::from_units(50);
        let clock = Arc::new(TestClock::default());
        let budget = InflightBlobBudget::new(capacity);
        let samples = Samples::default();
        let provider = samples.provider();
        let admission = Arc::new(CacheAdmission::with_meter(
            &config,
            clock.clone(),
            &budget,
            &provider.meter("gang.cache.admission"),
        ));
        let store = Arc::new(MemoryContentStore::new());
        let service =
            CasService::with_defaults(Arc::clone(&store), budget.with_admission(&admission));
        let router = Routes::new(
            service
                .into_server()
                .max_decoding_message_size(len as usize),
        )
        .into_axum_router()
        .layer(axum::middleware::from_fn_with_state(admission, admit));
        let payload = Bytes::from(request.encode_to_vec());
        let reads = Arc::new(AtomicU64::new(0));
        let make_request = || {
            let header = Bytes::copy_from_slice(&len.to_be_bytes());
            let prefix = stream::iter([Ok::<_, Infallible>(Bytes::from_static(&[0])), Ok(header)]);
            let reads = Arc::clone(&reads);
            let payload = payload.clone();
            let body = Body::from_stream(prefix.chain(stream::once(async move {
                reads.fetch_add(1, Ordering::Relaxed);
                Ok(payload)
            })));
            http::Request::post(BATCH_UPDATE)
                .header(http::header::CONTENT_TYPE, "application/grpc")
                .body(body)
                .expect("request")
        };
        let mut first = std::pin::pin!(router.clone().oneshot(make_request()));
        let Poll::Ready(Ok(mut first)) = poll!(first.as_mut()) else {
            panic!("single-blob 4 MiB BatchUpdate must fit in frame plus one response item");
        };
        assert_admitted(&first);
        let before_encoding = budget.granted();
        assert!(
            before_encoding > u64::from(len) && before_encoding <= u64::from(len) + response_bound,
            "unexpected reservation {before_encoding} for frame {len} + bound {response_bound}"
        );
        let mut second = Box::pin(router.oneshot(make_request()));
        assert!(poll!(second.as_mut()).is_pending());
        assert_eq!(
            reads.load(Ordering::Relaxed),
            1,
            "polled the waiting request body"
        );
        clock.advance(Duration::from_millis(50));
        let Poll::Ready(Ok(refused)) = poll!(second.as_mut()) else {
            panic!("byte admission did not expire");
        };
        assert_retry(&refused);
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        assert_eq!(store.write_calls(), 1);
        let decoded: BatchUpdateBlobsResponse = expect_message(first.body_mut()).await;
        assert_eq!(decoded.responses.len(), 1);
        assert_eq!(
            budget.granted(),
            u64::from(len) + cache_frame::framed_len(decoded.encoded_len() as u64)
        );
        drop(first);
        assert_eq!(budget.available(), budget.capacity());
        provider.force_flush().expect("collect byte refusal");
        samples.assert_refusal("unary", "bytes", "expired");
        assert_eq!(
            samples.0.lock().counts["gang.cache.admission.byte_capacity"],
            budget.capacity()
        );
    }

    fn grpc_request(path: &str, body: Body) -> Request {
        http::Request::post(path)
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .body(body)
            .expect("gRPC request")
    }

    fn frame_message(message: &impl prost::Message) -> Bytes {
        let size = u32::try_from(message.encoded_len()).expect("gRPC message length");
        let mut body = BytesMut::new();
        body.put_u8(0);
        body.put_u32(size);
        message.encode(&mut body).expect("gRPC message");
        body.freeze()
    }

    async fn expect_message<T: prost::Message + Default>(body: &mut Body) -> T {
        use http_body_util::BodyExt as _;

        let mut frame = std::pin::pin!(body.frame());
        let Poll::Ready(Some(Ok(frame))) = poll!(frame.as_mut()) else {
            panic!("gRPC response did not produce its message");
        };
        let data = frame.into_data().expect("gRPC data frame");
        T::decode(data.slice(5..)).expect("decode gRPC response")
    }

    #[tokio::test]
    async fn batch_read_holds_both_response_copies_until_encoding() {
        let clock = Arc::new(TestClock::default());
        let config = EngineConfig::default();
        let budget = InflightBlobBudget::new(config.max_inflight_blob_bytes);
        let admission = Arc::new(CacheAdmission::new(&config, clock, &budget));
        let store = Arc::new(MemoryContentStore::new());
        let data = Bytes::from(vec![3; 4096]);
        let digest = store.insert(data.clone());
        let cas = CasService::with_defaults(store, budget.with_admission(&admission));
        let router = Routes::new(cas.into_server())
            .into_axum_router()
            .layer(axum::middleware::from_fn_with_state(admission, admit));
        let request = BatchReadBlobsRequest {
            digests: vec![gang_reapi::to_proto(&digest).expect("digest")],
            ..Default::default()
        };
        let request_bytes = request.encoded_len() as u64;
        let mut response = router
            .oneshot(grpc_request(
                "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
                Body::from(frame_message(&request)),
            ))
            .await
            .expect("batch read");
        assert_admitted(&response);
        let before_encoding = budget.granted();
        let result: BatchReadBlobsResponse = expect_message(response.body_mut()).await;
        assert_eq!(result.responses[0].data, data);
        let result_bytes = result.encoded_len() as u64;
        let on_wire = cache_frame::framed_len(result_bytes);
        assert_eq!(before_encoding, request_bytes + result_bytes + on_wire);
        assert_eq!(budget.granted(), request_bytes + on_wire);
        drop(response);
        assert_eq!(budget.granted(), 0);
    }

    #[tokio::test]
    async fn admitted_zstd_update_gets_workspace_before_queued_intake() {
        let size = NonZeroBytes::mib(4).get().as_usize();
        let decoded = vec![42; size];
        let request = BatchUpdateBlobsRequest {
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(gang_reapi::to_proto(&Digest::from_bytes(&decoded)).expect("digest")),
                data: gang_cas::compress_zstd(&decoded, gang_cas::DEFAULT_ZSTD_LEVEL)
                    .expect("zstd"),
                compressor: compressor::Value::Zstd as i32,
            }],
            ..Default::default()
        };
        let message = frame_message(&request);
        assert!(message.len() < 1024, "test must be a tiny frame");
        let workspace = crate::reapi_cas::batch_response_space(1) + size as u64;
        let capacity = request.encoded_len() as u64 + workspace;
        let budget = InflightBlobBudget::new(NonZeroBytes::new(capacity.into()).expect("budget"));
        let clock = Arc::new(TestClock::default());
        let admission = Arc::new(CacheAdmission::new(
            &EngineConfig::default(),
            clock,
            &budget,
        ));
        let store = Arc::new(MemoryContentStore::new());
        let cas = CasService::with_defaults(Arc::clone(&store), budget.with_admission(&admission));
        let router = Routes::new(cas.into_server())
            .into_axum_router()
            .layer(axum::middleware::from_fn_with_state(admission, admit));

        let held = budget.acquire(workspace).await.expect("hold workspace");
        let (send, receive) = oneshot::channel();
        let body = Body::from_stream(
            stream::iter([Ok::<_, Infallible>(message.slice(..5))]).chain(stream::once(async {
                Ok(receive.await.expect("release request body"))
            })),
        );
        let mut first = std::pin::pin!(router.clone().oneshot(grpc_request(BATCH_UPDATE, body)));
        assert!(poll!(first.as_mut()).is_pending());
        assert_eq!(
            budget.available(),
            0,
            "first request holds its intake charge"
        );
        let mut second =
            std::pin::pin!(router.oneshot(grpc_request(BATCH_UPDATE, Body::from(message.clone()))));
        assert!(poll!(second.as_mut()).is_pending());
        send.send(message.slice(5..)).expect("reader waiting");
        assert!(poll!(first.as_mut()).is_pending());
        assert_eq!(
            store.write_calls(),
            0,
            "no write before workspace is granted"
        );
        drop(held);
        assert!(
            poll!(second.as_mut()).is_pending(),
            "intake must not take granted workspace"
        );
        let Poll::Ready(Ok(mut response)) = poll!(first.as_mut()) else {
            panic!("admitted upload must complete without waiting for new intake");
        };
        assert_admitted(&response);
        let result: BatchUpdateBlobsResponse = expect_message(response.body_mut()).await;
        assert_eq!(result.responses[0].status.as_ref().expect("status").code, 0);
        assert_eq!(store.write_calls(), 1);
    }

    #[tokio::test]
    async fn admitted_bytestream_chunk_is_not_queued_behind_new_intake() {
        use http_body_util::BodyExt as _;

        let store = Arc::new(MemoryContentStore::new());
        let data = Bytes::from(vec![21; 64 * 1024]);
        let digest = store.insert(data.clone());
        let request = ReadRequest {
            resource_name: format!("blobs/{digest}"),
            ..Default::default()
        };
        let capacity = (data.len() + request.encoded_len()) as u64;
        let budget = InflightBlobBudget::new(NonZeroBytes::new(capacity.into()).expect("budget"));
        let clock = Arc::new(TestClock::default());
        let admission = Arc::new(CacheAdmission::new(
            &EngineConfig::default(),
            clock,
            &budget,
        ));
        let cas = CasService::with_defaults(Arc::clone(&store), budget.with_admission(&admission));
        let service = ByteStreamService::with_defaults(
            store,
            Arc::new(MemoryUploadSessionStore::default()),
            budget.with_admission(&admission).for_streaming(),
        );
        let router = Routes::new(service.into_server())
            .add_service(cas.into_server())
            .into_axum_router()
            .layer(axum::middleware::from_fn_with_state(admission, admit));
        let held = budget
            .acquire(data.len() as u64)
            .await
            .expect("hold chunk space");
        let read = grpc_request(READ, Body::from(frame_message(&request)));
        let mut response = router.clone().oneshot(read).await.expect("admitted read");
        assert_admitted(&response);
        let missing = FindMissingBlobsRequest {
            blob_digests: vec![gang_reapi::to_proto(&digest).expect("digest")],
            ..Default::default()
        };
        let mut intake = std::pin::pin!(router.oneshot(grpc_request(
            FIND_MISSING,
            Body::from(frame_message(&missing))
        )));
        assert!(poll!(intake.as_mut()).is_pending());
        let mut chunk = std::pin::pin!(response.body_mut().frame());
        assert!(poll!(chunk.as_mut()).is_pending());
        drop(held);
        let Poll::Ready(Some(Ok(frame))) = poll!(chunk.as_mut()) else {
            panic!("admitted read must yield a chunk without waiting for new intake");
        };
        let encoded = frame.into_data().expect("gRPC data frame");
        let body = ReadResponse::decode(encoded.slice(5..)).expect("read response");
        assert_eq!(body.data, data);
    }

    async fn pending_body() -> Body {
        Body::from_stream(futures::stream::pending::<Result<Bytes, Infallible>>())
    }

    fn fixture(meter: &Meter) -> (Router, Arc<TestClock>) {
        let clock = Arc::new(TestClock::default());
        let config = EngineConfig {
            cache_admission: CacheAdmissionConfig {
                max_unary_rpcs: NonZeroUsize::MIN,
                max_streaming_rpcs: NonZeroUsize::MIN,
                wait_timeout: CacheAdmissionWait::from_units(50),
            },
            ..EngineConfig::default()
        };
        let budget = InflightBlobBudget::new(config.max_inflight_blob_bytes);
        let admission = Arc::new(CacheAdmission::with_meter(
            &config,
            clock.clone(),
            &budget,
            meter,
        ));
        let router = Router::new()
            .route(READ, get(pending_body))
            .route(WRITE_STATUS, get(pending_body))
            .layer(axum::middleware::from_fn_with_state(admission, admit));
        (router, clock)
    }

    fn request(path: &str) -> Request {
        http::Request::get(path)
            .body(Body::from(Bytes::from_static(&[0; 5])))
            .expect("request")
    }

    fn assert_admitted(response: &Response) {
        assert_eq!(response.status(), http::StatusCode::OK);
        assert!(Status::from_header_map(response.headers()).is_none());
    }

    #[tokio::test]
    async fn oversize_frame_is_nonretryable_and_never_polls_payload() {
        let (router, _) = fixture(&global::meter("gang.cache.admission"));
        let len = EngineConfig::default().http2.max_message_size.as_u64() + 1;
        let mut header = BytesMut::new();
        header.put_u8(0);
        header.put_u32(u32::try_from(len).expect("gRPC length"));
        let body = stream::once(future::ready(Ok::<_, Infallible>(header.freeze())))
            .chain(stream::once(async { panic!("polled oversize payload") }));
        let response = router
            .oneshot(request(WRITE_STATUS).map(|_| Body::from_stream(body)))
            .await
            .expect("router");
        let status = Status::from_header_map(response.headers()).expect("gRPC status");
        assert_eq!(status.code(), Code::OutOfRange);
        assert!(status.details().is_empty());
    }

    #[tokio::test]
    async fn grpc_compression_is_rejected_before_polling_the_payload() {
        for encoding in [Some("gzip"), None] {
            let (router, _) = fixture(&global::meter("cache-admission-test"));
            let prefix = Bytes::from_static(&[1, 0, 0, 0, 16]);
            let body = stream::once(future::ready(Ok::<_, Infallible>(prefix)))
                .chain(stream::once(async { panic!("polled compressed payload") }));
            let mut request = request(WRITE_STATUS).map(|_| Body::from_stream(body));
            if let Some(encoding) = encoding {
                request
                    .headers_mut()
                    .insert("grpc-encoding", http::HeaderValue::from_static(encoding));
            }
            let response = router.oneshot(request).await.expect("router");
            let status = Status::from_header_map(response.headers()).expect("gRPC status");
            assert_eq!(status.code(), Code::Unimplemented);
        }

        // Invalid compression flag (> 1) is rejected as INTERNAL before polling payload.
        let (router, _) = fixture(&global::meter("cache-admission-test"));
        let prefix = Bytes::from_static(&[2, 0, 0, 0, 16]);
        let body = stream::once(future::ready(Ok::<_, Infallible>(prefix)))
            .chain(stream::once(async { panic!("polled invalid payload") }));
        let response = router
            .oneshot(request(WRITE_STATUS).map(|_| Body::from_stream(body)))
            .await
            .expect("router");
        assert_eq!(
            Status::from_header_map(response.headers())
                .expect("gRPC status")
                .code(),
            Code::Internal
        );

        // An uncompressed message (flag = 0) with a non-identity grpc-encoding header is admitted.
        let clock = Arc::new(TestClock::default());
        let config = EngineConfig::default();
        let budget = InflightBlobBudget::new(config.max_inflight_blob_bytes);
        let admission = Arc::new(CacheAdmission::new(&config, clock, &budget));
        let cas = CasService::with_defaults(
            Arc::new(MemoryContentStore::new()),
            budget.with_admission(&admission),
        );
        let router = Routes::new(cas.into_server())
            .into_axum_router()
            .layer(axum::middleware::from_fn_with_state(admission, admit));
        let digest = gang_reapi::to_proto(&Digest::from_bytes(b"uncompressed")).expect("digest");
        let req = FindMissingBlobsRequest {
            blob_digests: vec![digest.clone()],
            ..FindMissingBlobsRequest::default()
        };
        let mut http_req = grpc_request(FIND_MISSING, Body::from(frame_message(&req)));
        http_req
            .headers_mut()
            .insert("grpc-encoding", http::HeaderValue::from_static("gzip"));
        let mut response = router.oneshot(http_req).await.expect("admitted response");
        assert_admitted(&response);
        let decoded: FindMissingBlobsResponse = expect_message(response.body_mut()).await;
        assert_eq!(decoded.missing_blob_digests, vec![digest]);
    }

    #[tokio::test]
    async fn tiny_unary_burst_can_exceed_the_previous_count_limit() {
        const BURST: u64 = 257;
        let clock = Arc::new(TestClock::default());
        let config = EngineConfig::default();
        let budget = InflightBlobBudget::new(config.max_inflight_blob_bytes);
        let admission = Arc::new(CacheAdmission::new(&config, clock, &budget));
        let service = CasService::with_defaults(
            Arc::new(MemoryContentStore::new()),
            budget.with_admission(&admission),
        );
        let router = Routes::new(service.into_server())
            .into_axum_router()
            .layer(axum::middleware::from_fn_with_state(admission, admit));
        let missing = gang_reapi::to_proto(&Digest::from_bytes(b"missing")).expect("digest");
        let request = FindMissingBlobsRequest {
            blob_digests: vec![missing.clone()],
            ..FindMissingBlobsRequest::default()
        };
        let response = FindMissingBlobsResponse {
            missing_blob_digests: vec![missing],
        };
        let request_bytes = request.encoded_len() as u64;
        let response_encoded = response.encoded_len() as u64;
        let response_bytes = cache_frame::framed_len(response_encoded);
        let mut body = BytesMut::new();
        body.put_u8(0);
        body.put_u32(u32::try_from(request.encoded_len()).expect("tiny request"));
        request.encode(&mut body).expect("gRPC message");
        let body = body.freeze();
        let mut burst = Box::pin(futures::future::join_all((0..BURST).map(|_| {
            let request = http::Request::post(FIND_MISSING)
                .header(http::header::CONTENT_TYPE, "application/grpc")
                .body(Body::from(body.clone()))
                .expect("request");
            router.clone().oneshot(request)
        })));
        let Poll::Ready(mut responses) = poll!(burst.as_mut()) else {
            panic!("a burst of 257 tiny unary RPCs should not wait for a count permit");
        };
        for response in &responses {
            assert_admitted(response.as_ref().expect("infallible router"));
        }
        assert_eq!(
            budget.capacity() - budget.available(),
            BURST * (request_bytes + response_encoded + response_bytes)
        );
        for completed in &mut responses {
            let decoded: FindMissingBlobsResponse =
                expect_message(completed.as_mut().expect("gRPC response").body_mut()).await;
            assert_eq!(decoded, response);
        }
        assert_eq!(budget.granted(), BURST * (request_bytes + response_bytes));
        drop(responses);
        assert_eq!(budget.available(), budget.capacity());
    }

    fn assert_retry(response: &Response) {
        let status = Status::from_header_map(response.headers()).expect("gRPC status");
        assert_eq!(status.code(), Code::ResourceExhausted);
        let rich = rpc::Status::decode(status.details()).expect("google.rpc.Status details");
        assert_eq!(rich.code, rpc::Code::ResourceExhausted as i32);
        assert_eq!(rich.details.len(), 1);
        let detail = &rich.details[0];
        assert_eq!(detail.type_url, "type.googleapis.com/google.rpc.RetryInfo");
        let retry = RetryInfo::decode(detail.value.as_slice()).expect("RetryInfo");
        assert_eq!(
            retry.retry_delay,
            Some(prost_types::Duration {
                seconds: 0,
                nanos: 50_000_000
            })
        );
    }

    #[tokio::test]
    async fn a_cancelled_response_stream_releases_its_rpc_permit() {
        let metrics = Samples::default();
        let provider = metrics.provider();
        let (router, clock) = fixture(&provider.meter("gang.cache.admission"));
        let first = router
            .clone()
            .oneshot(request(READ))
            .await
            .expect("first request");
        assert_admitted(&first);
        let mut queued = Box::pin(router.clone().oneshot(request(READ)));
        assert!(poll!(queued.as_mut()).is_pending());
        assert_retry(
            &router
                .clone()
                .oneshot(request(READ))
                .await
                .expect("full queue"),
        );
        provider.force_flush().expect("collect active RPCs");
        metrics.assert_refusal("streaming", "slots", "queue_full");
        {
            let samples = metrics.0.lock();
            assert_eq!(samples.counts["gang.cache.admission.permit_limit"], 1);
            assert_eq!(samples.counts["gang.cache.admission.waiters"], 1);
            assert_eq!(samples.counts["gang.cache.admission.permits_in_use"], 1);
            assert_eq!(samples.counts["gang.cache.admission.admitted"], 1);
            assert_eq!(samples.counts["gang.cache.admission.queued"], 1);
        }
        clock.advance(Duration::from_millis(49));
        assert!(poll!(queued.as_mut()).is_pending());
        clock.advance(Duration::from_millis(1));
        let Poll::Ready(Ok(denied)) = poll!(queued.as_mut()) else {
            panic!("admission did not time out after 50ms");
        };
        assert_retry(&denied);
        drop(first);
        provider.force_flush().expect("collect completed RPCs");
        metrics.assert_refusal("streaming", "slots", "expired");
        {
            let samples = metrics.0.lock();
            assert_eq!(samples.counts["gang.cache.admission.waiters"], 0);
            assert_eq!(samples.counts["gang.cache.admission.permits_in_use"], 0);
            assert_eq!(
                samples.counts["gang.cache.admission.peak_permits_in_use"],
                1
            );
            assert_eq!(samples.counts["gang.cache.admission.rejected"], 1);
            for metric in ["gang.cache.admission.hold", "gang.cache.admission.wait"] {
                assert_eq!(
                    samples.bucket_counts[metric],
                    [0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0]
                );
            }
        }
        let mut next = Box::pin(router.oneshot(request(READ)));
        let Poll::Ready(Ok(admitted)) = poll!(next.as_mut()) else {
            panic!("dropping the streaming response did not release its permit");
        };
        assert_admitted(&admitted);
    }

    #[derive(Clone, Default)]
    struct Samples(Arc<Mutex<AdmissionSamples>>);

    impl Samples {
        fn provider(&self) -> SdkMeterProvider {
            SdkMeterProvider::builder()
                .with_reader(
                    PeriodicReader::builder(self.clone())
                        .with_interval(Duration::from_hours(1))
                        .build(),
                )
                .build()
        }

        fn assert_refusal(
            &self,
            class: &'static str,
            resource: &'static str,
            reason: &'static str,
        ) {
            let samples = self.0.lock();
            let [(labels, count)] = samples.refusals.as_slice() else {
                panic!("expected exactly one refusal series");
            };
            assert_eq!(*count, 1);
            assert_eq!(labels.len(), 3);
            assert!(labels.contains(&KeyValue::new("class", class)));
            assert!(labels.contains(&KeyValue::new("resource", resource)));
            assert!(labels.contains(&KeyValue::new("reason", reason)));
        }
    }

    #[derive(Default)]
    struct AdmissionSamples {
        counts: BTreeMap<String, u64>,
        bucket_counts: BTreeMap<String, Vec<u64>>,
        refusals: Vec<(Vec<KeyValue>, u64)>,
    }

    fn streaming<'a>(mut attributes: impl Iterator<Item = &'a KeyValue>) -> bool {
        attributes.any(|attr| attr == &KeyValue::new("class", "streaming"))
    }

    impl PushMetricExporter for Samples {
        fn export(&self, metrics: &ResourceMetrics) -> impl Future<Output = OTelSdkResult> + Send {
            let mut samples = self.0.lock();
            for metric in metrics.scope_metrics().flat_map(ScopeMetrics::metrics) {
                let value = match metric.data() {
                    AggregatedMetrics::U64(MetricData::Gauge(gauge)) => gauge
                        .data_points()
                        .find(|point| {
                            metric.name() == "gang.cache.admission.byte_capacity"
                                || streaming(point.attributes())
                        })
                        .map(opentelemetry_sdk::metrics::data::GaugeDataPoint::value),
                    AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                        if metric.name() == "gang.cache.admission.rejected" {
                            samples.refusals = sum
                                .data_points()
                                .map(|point| (point.attributes().cloned().collect(), point.value()))
                                .collect();
                        }
                        sum.data_points()
                            .find(|point| streaming(point.attributes()))
                            .map(opentelemetry_sdk::metrics::data::SumDataPoint::value)
                    }
                    AggregatedMetrics::F64(MetricData::Histogram(hist)) => {
                        if let Some(point) = hist
                            .data_points()
                            .find(|point| streaming(point.attributes()))
                        {
                            samples
                                .bucket_counts
                                .insert(metric.name().to_owned(), point.bucket_counts().collect());
                        }
                        None
                    }
                    _ => None,
                };
                if let Some(value) = value {
                    samples.counts.insert(metric.name().to_owned(), value);
                }
            }
            future::ready(Ok(()))
        }

        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }

        fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
            Ok(())
        }

        fn temporality(&self) -> Temporality {
            Temporality::Delta
        }
    }

    #[tokio::test]
    async fn each_class_recovers_waiters_and_admits_before_the_deadline() {
        for path in [READ, WRITE_STATUS] {
            let (router, clock) = fixture(&global::meter("gang.cache.admission"));
            let first = router
                .clone()
                .oneshot(request(path))
                .await
                .expect("first request");
            let mut cancelled = Box::pin(router.clone().oneshot(request(path)));
            assert!(poll!(cancelled.as_mut()).is_pending());
            let mut overflow = Box::pin(router.clone().oneshot(request(path)));
            let Poll::Ready(Ok(rejected)) = poll!(overflow.as_mut()) else {
                panic!("wait queue in {path} is not bounded");
            };
            assert_retry(&rejected);
            drop(cancelled);
            let mut waiting = Box::pin(router.oneshot(request(path)));
            assert!(
                poll!(waiting.as_mut()).is_pending(),
                "the cancelled waiter did not free its place in {path}"
            );
            clock.advance(Duration::from_millis(25));
            drop(first);
            let Poll::Ready(Ok(next)) = poll!(waiting.as_mut()) else {
                panic!("the released {path} permit did not admit its waiter");
            };
            assert_admitted(&next);
        }
    }

    #[test]
    fn only_streaming_cache_methods_use_streaming_permits() {
        for path in [
            READ,
            "/google.bytestream.ByteStream/Write",
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/GetTree",
        ] {
            assert!(
                matches!(CacheClass::for_path(path), CacheClass::Streaming),
                "{path}"
            );
        }
        for path in [
            WRITE_STATUS,
            "/build.bazel.remote.execution.v2.ActionCache/GetActionResult",
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs",
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
        ] {
            assert!(
                matches!(CacheClass::for_path(path), CacheClass::Unary),
                "{path}"
            );
        }
    }
}
