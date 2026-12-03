//! Public cache RPC admission and permit lifetime metrics.

use std::convert::Infallible;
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
use prost::Message as _;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::{Code, Status};

use crate::config::EngineConfig;
use crate::standing::hold;

const REPORT_INTERVAL: Duration = Duration::from_secs(10);
const HOLD_BUCKET_MS: [u64; 10] = [1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000];
const LIMIT_MESSAGE: &str = "public cache RPC limit reached";
const RETRY_INFO_TYPE: &str = "type.googleapis.com/google.rpc.RetryInfo";

pub(crate) struct CacheAdmission {
    unary: Pool,
    streaming: Pool,
    wait: Duration,
    retry_details: Bytes,
    clock: Arc<dyn Clock>,
}

impl CacheAdmission {
    pub(crate) fn new(config: &EngineConfig, clock: Arc<dyn Clock>) -> Self {
        let limits = config.cache_rpc_limits();
        let wait = config.cache_admission.wait_timeout;
        Self {
            unary: Pool::new(limits.unary),
            streaming: Pool::new(limits.streaming),
            wait: wait.get(),
            retry_details: retry_details(wait),
            clock,
        }
    }

    fn pool(&self, class: CacheClass) -> &Pool {
        match class {
            CacheClass::Unary => &self.unary,
            CacheClass::Streaming => &self.streaming,
        }
    }

    fn report(&self) {
        for (class, pool) in [("unary", &self.unary), ("streaming", &self.streaming)] {
            let metrics = &pool.metrics;
            tracing::info!(
                class,
                permit_limit = pool.capacity,
                waiters = pool.capacity - pool.waiters.available_permits(),
                permits_in_use = metrics.active.load(Ordering::Relaxed),
                peak_permits_in_use = metrics.peak.load(Ordering::Relaxed),
                rejected_total = metrics.rejected.load(Ordering::Relaxed),
                hold_bucket_upper_ms = ?HOLD_BUCKET_MS,
                hold_bucket_counts = ?metrics.holds.each_ref().map(|count| count.load(Ordering::Relaxed)),
                "public cache admission metrics"
            );
        }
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
    metrics: ClassMetrics,
}

impl Pool {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            permits: Arc::new(Semaphore::new(capacity)),
            waiters: Semaphore::new(capacity),
            metrics: ClassMetrics::default(),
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

#[derive(Default)]
struct ClassMetrics {
    active: AtomicU64,
    peak: AtomicU64,
    rejected: AtomicU64,
    holds: [AtomicU64; HOLD_BUCKET_MS.len() + 1],
}

struct HeldPermit {
    admission: Arc<CacheAdmission>,
    class: CacheClass,
    started: Tick,
    _permit: OwnedSemaphorePermit,
}

impl Drop for HeldPermit {
    fn drop(&mut self) {
        let metrics = &self.admission.pool(self.class).metrics;
        let elapsed = self
            .admission
            .clock
            .monotonic()
            .saturating_duration_since(self.started);
        let bucket =
            HOLD_BUCKET_MS.partition_point(|&limit| elapsed > Duration::from_millis(limit));
        metrics.holds[bucket].fetch_add(1, Ordering::Relaxed);
        metrics.active.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(crate) async fn observe<F: Future>(
    admission: Option<&CacheAdmission>,
    serving: F,
) -> F::Output {
    let Some(admission) = admission else {
        return serving.await;
    };
    let result = tokio::select! {
        result = serving => result,
        never = report_periodically(admission) => match never {},
    };
    admission.report();
    result
}

async fn report_periodically(admission: &CacheAdmission) -> Infallible {
    loop {
        admission.clock.sleep(REPORT_INTERVAL).await;
        admission.report();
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
        pool.metrics.rejected.fetch_add(1, Ordering::Relaxed);
        return Status::with_details(
            Code::ResourceExhausted,
            LIMIT_MESSAGE,
            admission.retry_details.clone(),
        )
        .into_http();
    };
    let active = pool.metrics.active.fetch_add(1, Ordering::Relaxed) + 1;
    pool.metrics.peak.fetch_max(active, Ordering::Relaxed);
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
    use std::num::NonZeroUsize;
    use std::task::Poll;

    use axum::Router;
    use axum::body::Body;
    use axum::routing::get;
    use futures::poll;
    use gang_clock::TestClock;
    use gang_config::CacheAdmissionConfig;
    use tower::ServiceExt as _;

    use super::*;

    const READ: &str = "/google.bytestream.ByteStream/Read";
    const WRITE_STATUS: &str = "/google.bytestream.ByteStream/QueryWriteStatus";

    async fn pending_body() -> Body {
        Body::from_stream(futures::stream::pending::<Result<Bytes, Infallible>>())
    }

    fn fixture() -> (Router, Arc<TestClock>, Arc<CacheAdmission>) {
        let clock = Arc::new(TestClock::default());
        let config = EngineConfig {
            cache_admission: CacheAdmissionConfig {
                max_unary_rpcs: Some(NonZeroUsize::MIN),
                max_streaming_rpcs: Some(NonZeroUsize::MIN),
                ..CacheAdmissionConfig::default()
            },
            ..EngineConfig::default()
        };
        let admission = Arc::new(CacheAdmission::new(&config, clock.clone()));
        let router = Router::new()
            .route(READ, get(pending_body))
            .route(WRITE_STATUS, get(pending_body))
            .layer(axum::middleware::from_fn_with_state(
                admission.clone(),
                admit,
            ));
        (router, clock, admission)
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
        let (router, clock, admission) = fixture();
        let first = router
            .clone()
            .oneshot(request(READ))
            .await
            .expect("first request");
        assert_admitted(&first);
        let mut queued = Box::pin(router.clone().oneshot(request(READ)));
        assert!(poll!(queued.as_mut()).is_pending());
        clock.advance(Duration::from_millis(49));
        assert!(poll!(queued.as_mut()).is_pending());
        clock.advance(Duration::from_millis(1));
        let Poll::Ready(Ok(denied)) = poll!(queued.as_mut()) else {
            panic!("admission did not time out after 50ms");
        };
        assert_retry(&denied);
        let metrics = &admission.streaming.metrics;
        assert_eq!(metrics.active.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.rejected.load(Ordering::Relaxed), 1);
        drop(first);
        assert_eq!(metrics.active.load(Ordering::Relaxed), 0);
        let bucket = HOLD_BUCKET_MS
            .iter()
            .position(|bound| *bound == 50)
            .expect("50ms bucket");
        assert_eq!(metrics.holds[bucket].load(Ordering::Relaxed), 1);
        let mut next = Box::pin(router.oneshot(request(READ)));
        let Poll::Ready(Ok(admitted)) = poll!(next.as_mut()) else {
            panic!("dropping the streaming response did not release its permit");
        };
        assert_admitted(&admitted);
    }

    #[tokio::test]
    async fn each_class_recovers_waiters_and_admits_before_the_deadline() {
        for path in [READ, WRITE_STATUS] {
            let (router, clock, _) = fixture();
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
