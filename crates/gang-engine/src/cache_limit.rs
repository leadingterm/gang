//! Public cache RPC admission and permit lifetime metrics.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::Response;
use bytes::Bytes;
use gang_clock::{Clock, Tick};
use gang_config::CacheAdmissionWait;
use gang_reapi::google::rpc::{self, RetryInfo};
use opentelemetry::metrics::{Counter, Histogram, Meter};
use opentelemetry::{KeyValue, global};
use prost::Message as _;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::{Code, Status};

use crate::config::EngineConfig;
use crate::reapi_cas::{BlobPermit, InflightBlobBudget};
use crate::standing::hold;

const HOLD_BUCKET_MS: [f64; 10] = [1., 5., 10., 25., 50., 100., 250., 500., 1000., 5000.];
const LIMIT_MESSAGE: &str = "public cache RPC limit reached";
const RETRY_INFO_TYPE: &str = "type.googleapis.com/google.rpc.RetryInfo";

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
        let budget = budget.clone();
        meter
            .u64_observable_gauge("gang.cache.admission.bytes_in_use")
            .with_unit("By")
            .with_callback(move |observer| {
                observer.observe(budget.capacity() - budget.available(), &[]);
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

    async fn slot(&self, class: CacheClass) -> Option<OwnedSemaphorePermit> {
        let pool = self.pool(class);
        if let Ok(permit) = Arc::clone(&pool.permits).try_acquire_owned() {
            return Some(permit);
        }
        let _queued = pool.waiters.try_acquire().ok()?;
        self.bounded_wait(class, "slots", Arc::clone(&pool.permits).acquire_owned())
            .await?
            .ok()
    }

    async fn bounded_wait<T>(
        &self,
        class: CacheClass,
        resource: &'static str,
        future: impl Future<Output = T>,
    ) -> Option<T> {
        let [class] = self.pool(class).attributes.clone();
        let labels = [class, KeyValue::new("resource", resource)];
        self.queued.add(1, &labels);
        let started = self.clock.monotonic();
        let result = Clock::timeout(&self.clock, self.wait, future).await;
        let elapsed = self.clock.monotonic().saturating_duration_since(started);
        self.waits.record(elapsed.as_secs_f64() * 1000.0, &labels);
        result.ok()
    }

    pub(crate) async fn wait_for_bytes(
        &self,
        class: CacheClass,
        reservation: impl Future<Output = BlobPermit>,
    ) -> Result<BlobPermit, Status> {
        self.bounded_wait(class, "bytes", reservation)
            .await
            .ok_or_else(|| self.refuse(class))
    }

    pub(crate) fn refuse(&self, class: CacheClass) -> Status {
        self.rejected.add(1, &self.pool(class).attributes);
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
            | "/google.bytestream.ByteStream/Write"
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
    let class = CacheClass::for_path(request.uri().path());
    let pool = admission.pool(class);
    let Some(permit) = admission.slot(class).await else {
        return admission.refuse(class).into_http();
    };
    admission.admitted.add(1, &pool.attributes);
    let active = pool.active.fetch_add(1, Ordering::Relaxed) + 1;
    pool.peak.fetch_max(active, Ordering::Relaxed);
    let permit = HeldPermit {
        started: admission.clock.monotonic(),
        admission,
        class,
        _permit: permit,
    };
    let mut response = next.run(request).await;
    let payload = response.extensions_mut().remove::<Arc<BlobPermit>>();
    hold(response, (permit, payload))
}

pub(crate) async fn retain_payload(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    match response.extensions_mut().remove::<Arc<BlobPermit>>() {
        Some(payload) => hold(response, payload),
        None => response,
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
    use futures::poll;
    use gang_clock::TestClock;
    use gang_config::CacheAdmissionConfig;
    use gang_reapi::build::bazel::remote::execution::v2::{
        FindMissingBlobsRequest, FindMissingBlobsResponse,
    };
    use gang_testkit::MemoryContentStore;
    use gang_types::Digest;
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
    use crate::reapi_cas::CasService;

    const READ: &str = "/google.bytestream.ByteStream/Read";
    const WRITE_STATUS: &str = "/google.bytestream.ByteStream/QueryWriteStatus";
    const FIND_MISSING: &str =
        "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs";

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
            .body(Body::empty())
            .expect("request")
    }

    fn assert_admitted(response: &Response) {
        assert_eq!(response.status(), http::StatusCode::OK);
        assert!(Status::from_header_map(response.headers()).is_none());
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
        let response_bytes = response.encoded_len() as u64;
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
        let Poll::Ready(responses) = poll!(burst.as_mut()) else {
            panic!("a burst of 257 tiny unary RPCs should not wait for a count permit");
        };
        for response in &responses {
            assert_admitted(response.as_ref().expect("infallible router"));
        }
        assert_eq!(
            budget.capacity() - budget.available(),
            BURST * response_bytes
        );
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
        let provider = SdkMeterProvider::builder()
            .with_reader(
                PeriodicReader::builder(metrics.clone())
                    .with_interval(Duration::from_hours(1))
                    .build(),
            )
            .build();
        let (router, clock) = fixture(&provider.meter("gang.cache.admission"));
        let first = router
            .clone()
            .oneshot(request(READ))
            .await
            .expect("first request");
        assert_admitted(&first);
        let mut queued = Box::pin(router.clone().oneshot(request(READ)));
        assert!(poll!(queued.as_mut()).is_pending());
        provider.force_flush().expect("collect active RPCs");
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
    struct Samples(Arc<Mutex<StreamingSamples>>);

    #[derive(Default)]
    struct StreamingSamples {
        counts: BTreeMap<String, u64>,
        bucket_counts: BTreeMap<String, Vec<u64>>,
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
                        .find(|point| streaming(point.attributes()))
                        .map(opentelemetry_sdk::metrics::data::GaugeDataPoint::value),
                    AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
                        .data_points()
                        .find(|point| streaming(point.attributes()))
                        .map(opentelemetry_sdk::metrics::data::SumDataPoint::value),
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
