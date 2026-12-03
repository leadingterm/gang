//! Public cache RPC admission and permit lifetime metrics.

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
use crate::standing::hold;

const HOLD_BUCKET_MS: [f64; 10] = [1., 5., 10., 25., 50., 100., 250., 500., 1000., 5000.];
const LIMIT_MESSAGE: &str = "public cache RPC limit reached";
const RETRY_INFO_TYPE: &str = "type.googleapis.com/google.rpc.RetryInfo";

pub(crate) struct CacheAdmission {
    unary: Arc<Pool>,
    streaming: Arc<Pool>,
    rejected: Counter<u64>,
    holds: Histogram<f64>,
    wait: Duration,
    retry_details: Bytes,
    clock: Arc<dyn Clock>,
}

impl CacheAdmission {
    pub(crate) fn new(config: &EngineConfig, clock: Arc<dyn Clock>) -> Self {
        Self::with_meter(config, clock, &global::meter("gang.cache.admission"))
    }

    fn with_meter(config: &EngineConfig, clock: Arc<dyn Clock>, meter: &Meter) -> Self {
        let limits = config.cache_rpc_limits();
        let wait = config.cache_admission.wait_timeout;
        let admission = Self {
            unary: Arc::new(Pool::new(limits.unary, "unary")),
            streaming: Arc::new(Pool::new(limits.streaming, "streaming")),
            rejected: meter.u64_counter("gang.cache.admission.rejected").build(),
            holds: meter
                .f64_histogram("gang.cache.admission.hold")
                .with_unit("ms")
                .with_boundaries(HOLD_BUCKET_MS.into())
                .build(),
            wait: wait.get(),
            retry_details: retry_details(wait),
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

    async fn acquire(&self, clock: &dyn Clock, wait: Duration) -> Option<OwnedSemaphorePermit> {
        if let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() {
            return Some(permit);
        }
        let _queued = self.waiters.try_acquire().ok()?;
        Clock::timeout(&clock, wait, Arc::clone(&self.permits).acquire_owned())
            .await
            .ok()?
            .ok()
    }
}

#[derive(Clone, Copy)]
enum CacheClass {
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
    let Some(permit) = pool.acquire(admission.clock.as_ref(), admission.wait).await else {
        admission.rejected.add(1, &pool.attributes);
        return Status::with_details(
            Code::ResourceExhausted,
            LIMIT_MESSAGE,
            admission.retry_details.clone(),
        )
        .into_http();
    };
    let active = pool.active.fetch_add(1, Ordering::Relaxed) + 1;
    pool.peak.fetch_max(active, Ordering::Relaxed);
    let permit = HeldPermit {
        started: admission.clock.monotonic(),
        admission,
        class,
        _permit: permit,
    };
    hold(next.run(request).await, permit)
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
    use futures::poll;
    use gang_clock::TestClock;
    use gang_config::CacheAdmissionConfig;
    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry_sdk::error::OTelSdkResult;
    use opentelemetry_sdk::metrics::data::{
        AggregatedMetrics, MetricData, ResourceMetrics, ScopeMetrics,
    };
    use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
    use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
    use parking_lot::Mutex;
    use tower::ServiceExt as _;

    use super::*;

    const READ: &str = "/google.bytestream.ByteStream/Read";
    const WRITE_STATUS: &str = "/google.bytestream.ByteStream/QueryWriteStatus";

    async fn pending_body() -> Body {
        Body::from_stream(futures::stream::pending::<Result<Bytes, Infallible>>())
    }

    fn fixture(meter: &Meter) -> (Router, Arc<TestClock>) {
        let clock = Arc::new(TestClock::default());
        let config = EngineConfig {
            cache_admission: CacheAdmissionConfig {
                max_unary_rpcs: Some(NonZeroUsize::MIN),
                max_streaming_rpcs: Some(NonZeroUsize::MIN),
                ..CacheAdmissionConfig::default()
            },
            ..EngineConfig::default()
        };
        let admission = Arc::new(CacheAdmission::with_meter(&config, clock.clone(), meter));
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
            assert_eq!(samples.hold_buckets, [0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0]);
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
        hold_buckets: Vec<u64>,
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
                            samples.hold_buckets = point.bucket_counts().collect();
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
