//! End-to-end tests of the embedded controller and worker, in one process over loopback.

use std::cell::Cell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::error::Error;
use std::fmt::Write as _;
use std::net::Ipv4Addr;
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{Request, Response, StatusCode};
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use gang_engine::{Engine, EngineConfig};
use gang_reapi::build::bazel::remote::execution::v2::action_cache_client::ActionCacheClient;
use gang_reapi::build::bazel::remote::execution::v2::capabilities_client::CapabilitiesClient;
use gang_reapi::build::bazel::remote::execution::v2::content_addressable_storage_client::ContentAddressableStorageClient;
use gang_reapi::build::bazel::remote::execution::v2::execution_client::ExecutionClient;
use gang_reapi::build::bazel::remote::execution::v2::{
    Action, ActionResult, BatchUpdateBlobsRequest, Command, Digest, Directory, ExecuteRequest,
    ExecuteResponse, ExecutedActionMetadata, ExecutionPolicy, FileNode, FindMissingBlobsRequest,
    GetActionResultRequest, GetCapabilitiesRequest, Platform, RequestMetadata, ServerCapabilities,
    ToolDetails, UpdateActionResultRequest, batch_update_blobs_request, command, platform,
};
#[cfg(unix)]
use gang_reapi::build::bazel::remote::execution::v2::{BatchReadBlobsRequest, Tree};
use gang_reapi::google::longrunning::Operation;
use gang_reapi::google::longrunning::operation::Result as OperationResult;
use gang_spi::{
    Accepted, ActionStore, Admitted, ApiRequestBody, ApiResponseBody, ApiService, Authenticated,
    BlobStream, ByteRange, ClientTls, ContentStore, ControllerConnections, ControllerReady,
    ControllerSpec, ControllerStores, EngineStore, GateDecision, Listening, ObservationSink, Peer,
    PortError, Rejection, RequestGate, RequestScope, SchedulerPort, SchedulerSnapshot,
    SchedulerWorker, StoreKind, WorkerSpec, WorkerState, WorkerStores, WorkerTls, full_body,
};
use gang_testkit::{
    ChildTest, ExtendedKeyUsagePurpose, MemoryActionStore, MemoryContentStore, TestAuthority,
    TestResult,
};
use gang_tls::{
    AcceptorSettings, Alpn, CertificateRevoked, ClientAuth, IncomingSettings, RevocationSet,
    TlsAcceptor,
};
use gang_types::{
    Bytes, CertSerial, FleetCatalog, FleetName, FleetProperties, FleetSet, Identity, InstanceId,
    Isa, NonZeroDuration, Principal, ProviderName, Resources, WorkerLifetime,
};
use hyper::client::conn::{http1, http2};
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::Mutex;
use prost::Message as _;
use serde_json::json;
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::Code;
use tonic::codec::Streaming;
use tonic::transport::{Channel, Endpoint};

/// How long a flow that names its wait may run. Bazel ends the whole test binary after 60 s (the
/// `small` test size), so a flow must give up well before that for its failure to name the wait.
const FLOW_TIMEOUT: Duration = Duration::from_secs(30);
/// The timeout the controller applies to client actions.
const CLIENT_ACTION_TIMEOUT: Duration = Duration::from_mins(1);
/// The instance the test worker runs on.
const WORKER_INSTANCE: &str = "local-1";
/// Virtual CPUs the test worker registers.
const WORKER_VCPUS: u32 = 4;
/// Bytes in one gibibyte.
const GIB: u64 = 1 << 30;
/// Memory the test worker registers.
const WORKER_MEMORY: u64 = 8 * GIB;
/// Disk every test fleet declares.
const FLEET_DISK: u64 = 100 * GIB;
/// The fast cache budget of the test worker.
const FAST_CAS_BUDGET: u64 = GIB;
const ENTRYPOINT_HELPER: ChildTest = ChildTest::new("entrypoint_helper");
/// The environment variable that makes `entrypoint_helper` do its work.
const ENTRYPOINT_ENV: &str = "GANG_TEST_ENTRYPOINT";
/// Memory the bubblewrap helper holds, in bytes.
#[cfg(target_os = "linux")]
const BWRAP_HELPER_MEMORY: usize = 330 * 1024 * 1024;
/// Memory the bubblewrap action reserves, in KiB: its 20% soft ceiling, 307.2 MiB, is below the
/// helper's footprint, and a live usage report, which needs 100% growth, 512 MiB, is far above it.
#[cfg(target_os = "linux")]
const BWRAP_RESERVED_KB: u64 = 262_144;
/// The address at which an action waits for permission to continue.
const HOLD_ENV: &str = "GANG_TEST_HOLD";
/// Reports `addr|tag` when an action starts, for observing dispatch order.
const REPORT_ENV: &str = "GANG_TEST_REPORT";
/// Reports the action's current working directory to the given TCP address.
const WORKDIR_REPORT_ENV: &str = "GANG_TEST_WORKDIR_REPORT";
/// The address held by both an action's entrypoint and its child.
const GROUP_HOLD_ENV: &str = "GANG_TEST_GROUP_HOLD";
/// The address for a helper that leaves its action group after starting a held child.
#[cfg(target_os = "linux")]
const GROUP_LEAVE_ENV: &str = "GANG_TEST_GROUP_LEAVE";
/// The address for the default-memory-floor helper to report its reservation.
#[cfg(target_os = "linux")]
const MEMORY_ENV: &str = "GANG_TEST_MEMORY";
/// Child helper for the production-path Bubblewrap new-session memory enforcement regression.
#[cfg(target_os = "linux")]
const BWRAP_MEMORY_HELPER: ChildTest = ChildTest::new("bwrap_memory_helper");
/// TCP listener address used by the Bubblewrap memory helper.
#[cfg(target_os = "linux")]
const BWRAP_MEMORY_ENV: &str = "GANG_TEST_BWRAP_MEMORY";
/// Makes the memory output contain a symlink whose target cannot be encoded in REAPI.
#[cfg(target_os = "linux")]
const MEMORY_INVALID_OUTPUT_ENV: &str = "GANG_TEST_MEMORY_INVALID_OUTPUT";
/// The output directory used by the default-memory-floor helper.
#[cfg(target_os = "linux")]
const MEMORY_OUTPUT: &str = "memory-output";
/// Enables the output-directory symlink fixture.
#[cfg(unix)]
const SYMLINK_OUTPUT_ENV: &str = "GANG_TEST_SYMLINK_OUTPUT";
/// The output directory containing the symlink fixture.
#[cfg(unix)]
const SYMLINK_OUTPUT: &str = "symlink-output";
/// The input file of the action, materialised in its working directory.
const INPUT_NAME: &str = "input.txt";
/// The output file of the action, written by `entrypoint_helper`.
const OUTPUT_NAME: &str = "out.txt";
/// The content of the input file.
const HELLO: &[u8] = b"hello";
/// The name of the test worker's fleet.
const DEFAULT_FLEET: &str = "gang-x86";
/// The sandbox of every test fleet.
const SANDBOX: &str = "bwrap";
/// The small fleet of the scaling test.
const SMALL_FLEET: &str = "gang-small";
/// Virtual CPUs of the small fleet.
const SMALL_VCPUS: u32 = 2;
/// Memory of the small fleet.
const SMALL_MEMORY: u64 = 4 * GIB;
/// The large fleet of the scaling test.
const LARGE_FLEET: &str = "gang-large";
/// Virtual CPUs of the large fleet.
const LARGE_VCPUS: u32 = 8;
/// Memory of the large fleet.
const LARGE_MEMORY: u64 = 16 * GIB;

/// In-memory [`ContentStore`] reporting live byte usage against [`FAST_CAS_BUDGET`].
#[derive(Debug, Clone, Default)]
struct TrackedContentStore {
    inner: MemoryContentStore,
    #[cfg(target_os = "linux")]
    fault: Option<Arc<VfsFault>>,
    #[cfg(target_os = "linux")]
    concurrent_reads: Option<Arc<VfsOverlap>>,
    #[cfg(target_os = "linux")]
    pressure: Option<Arc<VfsPressure>>,
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct VfsOverlap {
    markers: [gang_types::Digest; 2],
    arrivals: tokio::sync::watch::Sender<OverlapArrival>,
    inherited: [gang_types::Digest; 3],
    marker_fetches: std::sync::atomic::AtomicUsize,
    inherited_reads: std::sync::atomic::AtomicUsize,
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OverlapArrival {
    Empty,
    Reading(gang_types::Digest),
    Paired,
    Expired,
}

#[cfg(target_os = "linux")]
#[derive(Debug, thiserror::Error)]
#[error("the two distinct VFS marker reads did not overlap")]
struct VfsOverlapTimeout;

#[cfg(target_os = "linux")]
impl VfsOverlap {
    const WAIT: Duration = Duration::from_secs(15);

    fn new(markers: [gang_types::Digest; 2], inherited: [gang_types::Digest; 3]) -> Self {
        Self {
            markers,
            arrivals: tokio::sync::watch::Sender::new(OverlapArrival::Empty),
            inherited,
            marker_fetches: std::sync::atomic::AtomicUsize::new(0),
            inherited_reads: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    async fn wait_for_peer(&self, digest: gang_types::Digest) -> Result<(), VfsOverlapTimeout> {
        if !self.markers.contains(&digest) {
            return Ok(());
        }
        self.marker_fetches
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut arrivals = self.arrivals.subscribe();
        self.arrivals.send_if_modified(|arrival| {
            *arrival = match *arrival {
                OverlapArrival::Empty => OverlapArrival::Reading(digest),
                OverlapArrival::Reading(peer) if peer != digest => OverlapArrival::Paired,
                _ => return false,
            };
            true
        });
        let done = arrivals.wait_for(|arrival| {
            matches!(arrival, OverlapArrival::Paired | OverlapArrival::Expired)
        });
        if tokio::time::timeout(Self::WAIT, done).await.is_err() {
            self.arrivals.send_if_modified(|arrival| {
                if !matches!(arrival, OverlapArrival::Reading(_)) {
                    return false;
                }
                *arrival = OverlapArrival::Expired;
                true
            });
        }
        match *arrivals.borrow() {
            OverlapArrival::Paired => Ok(()),
            _ => Err(VfsOverlapTimeout),
        }
    }

    async fn expired(&self) {
        let _ = self
            .arrivals
            .subscribe()
            .wait_for(|arrival| *arrival == OverlapArrival::Expired)
            .await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(start_paused = true)]
async fn vfs_overlap_distinct_markers_open_the_gate() -> TestResult {
    let [first, second] = [b"first".as_slice(), b"second"].map(gang_types::Digest::from_bytes);
    let gate = VfsOverlap::new([first, second], [first, second, first]);
    let (left, right) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(gate.wait_for_peer(first), gate.wait_for_peer(second))
    })
    .await?;
    left?;
    right?;
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test(start_paused = true)]
async fn vfs_overlap_duplicate_reads_fail_without_the_peer() -> TestResult {
    let [first, second] = [b"first".as_slice(), b"second"].map(gang_types::Digest::from_bytes);
    let gate = VfsOverlap::new([first, second], [first, second, first]);
    let (left, right, ()) =
        tokio::time::timeout(VfsOverlap::WAIT + Duration::from_secs(1), async {
            tokio::join!(
                gate.wait_for_peer(first),
                gate.wait_for_peer(first),
                gate.expired(),
            )
        })
        .await?;
    assert!(matches!(left, Err(VfsOverlapTimeout)));
    assert!(matches!(right, Err(VfsOverlapTimeout)));
    assert!(matches!(
        gate.wait_for_peer(second).await,
        Err(VfsOverlapTimeout)
    ));
    Ok(())
}

/// How long one step of the VFS VM test waits for the store to see a cancelled read.
#[cfg(target_os = "linux")]
const VFS_STEP_LIMIT: Duration = Duration::from_secs(30);

#[cfg(target_os = "linux")]
const VFS_FAULT_PAYLOAD: &[u8] = b"vfs unique fault payload";

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct VfsFault {
    digest: gang_types::Digest,
    requested: tokio::sync::Notify,
    corrupt: tokio::sync::watch::Sender<bool>,
    cancelled: tokio::sync::Notify,
}

#[cfg(target_os = "linux")]
impl VfsFault {
    fn new() -> Self {
        Self {
            digest: gang_types::Digest::from_bytes(VFS_FAULT_PAYLOAD),
            requested: tokio::sync::Notify::new(),
            corrupt: tokio::sync::watch::Sender::new(false),
            cancelled: tokio::sync::Notify::new(),
        }
    }

    /// Waits until the blocked read was dropped, which is how a cancelled call reaches the store,
    /// and names `step` when it is not within [`VFS_STEP_LIMIT`]: without it the only symptom is
    /// the whole test's own timeout.
    async fn dropped(&self, step: &str) -> TestResult {
        tokio::time::timeout(VFS_STEP_LIMIT, self.cancelled.notified())
            .await
            .map_err(|_| {
                format!(
                    "step `{step}`: the store read blocked on the fault was not dropped within {VFS_STEP_LIMIT:?}"
                )
            })?;
        Ok(())
    }

    async fn wait_to_corrupt(&self) {
        let mut corrupt = self.corrupt.subscribe();
        if *corrupt.borrow_and_update() {
            return;
        }
        let mut blocked = BlockedRead(Some(&self.cancelled));
        self.requested.notify_one();
        let _ = corrupt.wait_for(|value| *value).await;
        blocked.0 = None;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(start_paused = true)]
async fn vfs_fault_release_covers_repeat_reads() -> TestResult {
    let fault = Arc::new(VfsFault::new());
    let store = TrackedContentStore {
        fault: Some(Arc::clone(&fault)),
        ..TrackedContentStore::default()
    };
    let read_twice = async {
        for _ in 0..2 {
            let corrupt = store
                .read(fault.digest, ByteRange::FULL)
                .await?
                .ok_or("missing injected fault payload")?
                .collect()
                .await?;
            assert_eq!(corrupt.len(), VFS_FAULT_PAYLOAD.len());
            assert_ne!(corrupt.as_ref(), VFS_FAULT_PAYLOAD);
        }
        Ok::<(), Box<dyn Error>>(())
    };
    let release = async {
        fault.requested.notified().await;
        fault.corrupt.send_replace(true);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::join!(read_twice, release)
    })
    .await?;
    result
}

#[cfg(target_os = "linux")]
struct BlockedRead<'a>(Option<&'a tokio::sync::Notify>);

#[cfg(target_os = "linux")]
impl Drop for BlockedRead<'_> {
    fn drop(&mut self) {
        if let Some(cancelled) = self.0 {
            cancelled.notify_one();
        }
    }
}

#[cfg(target_os = "linux")]
const PRESSURE_FILES: u16 = 2048;

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct VfsPressure {
    digests: std::collections::HashSet<gang_types::Digest>,
    reads: std::sync::atomic::AtomicUsize,
    requested: tokio::sync::Notify,
    release: tokio::sync::watch::Sender<bool>,
}

#[cfg(target_os = "linux")]
impl VfsPressure {
    fn new() -> Self {
        Self {
            digests: (0..PRESSURE_FILES)
                .map(|index| gang_types::Digest::from_bytes(&index.to_le_bytes()))
                .collect(),
            reads: std::sync::atomic::AtomicUsize::new(0),
            requested: tokio::sync::Notify::new(),
            release: tokio::sync::watch::Sender::new(false),
        }
    }
}

#[cfg(target_os = "linux")]
mod vfs;
#[cfg(target_os = "linux")]
use vfs::{
    lifecycle as vfs_lifecycle, reaping as vfs_reaping, resources as vfs_resources,
    status as vfs_status,
};

impl ContentStore for TrackedContentStore {
    async fn find_missing(
        &self,
        digests: &[gang_types::Digest],
        missing: &mut Vec<gang_types::Digest>,
    ) -> Result<(), PortError> {
        self.inner.find_missing(digests, missing).await
    }

    async fn read(
        &self,
        digest: gang_types::Digest,
        range: ByteRange,
    ) -> Result<Option<BlobStream>, PortError> {
        #[cfg(target_os = "linux")]
        if let Some(overlap) = &self.concurrent_reads {
            if overlap.inherited.contains(&digest) {
                overlap
                    .inherited_reads
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            overlap
                .wait_for_peer(digest)
                .await
                .map_err(PortError::backend)?;
        }
        #[cfg(target_os = "linux")]
        if let Some(fault) = &self.fault
            && fault.digest == digest
        {
            fault.wait_to_corrupt().await;
            let corrupt = bytes::Bytes::from(vec![
                0;
                usize::try_from(digest.size())
                    .map_err(PortError::backend)?
            ]);
            return Ok(Some(BlobStream::from_bytes(corrupt)));
        }
        #[cfg(target_os = "linux")]
        if let Some(pressure) = &self.pressure
            && pressure.digests.contains(&digest)
        {
            pressure
                .reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            pressure.requested.notify_one();
            let _ = pressure
                .release
                .subscribe()
                .wait_for(|released| *released)
                .await;
        }
        self.inner.read(digest, range).await
    }

    async fn write(&self, digest: gang_types::Digest, body: BlobStream) -> Result<(), PortError> {
        self.inner.write(digest, body).await
    }

    fn usage(&self) -> Option<EngineStore> {
        Some(self.inner.engine_store(FAST_CAS_BUDGET, 0))
    }
}

/// In-memory [`ActionStore`] reporting live byte usage against [`FAST_CAS_BUDGET`].
#[derive(Debug, Clone, Default)]
struct TrackedActionStore(MemoryActionStore);

impl ActionStore for TrackedActionStore {
    async fn open(
        &self,
        action: gang_types::Digest,
    ) -> Result<Option<gang_spi::ActionRead>, PortError> {
        self.0.open(action).await
    }

    async fn put(&self, action: gang_types::Digest, result: bytes::Bytes) -> Result<(), PortError> {
        self.0.put(action, result).await
    }

    fn usage(&self) -> Option<EngineStore> {
        Some(self.0.engine_store(FAST_CAS_BUDGET, 0))
    }
}

/// Fresh in-memory controller stores with live usage reporting.
fn memory_stores()
-> ControllerStores<TrackedContentStore, TrackedActionStore, gang_testkit::MemoryUploadSessionStore>
{
    ControllerStores {
        uploads: Arc::new(gang_testkit::MemoryUploadSessionStore::default()),
        content: Arc::new(TrackedContentStore::default()),
        actions: Arc::new(TrackedActionStore::default()),
    }
}

/// The configuration of a controller whose worker endpoint dials the given loopback port, with
/// defaults for everything else.
fn config(worker_port: u16) -> Result<EngineConfig, Box<dyn Error>> {
    let server = serde_json::from_value(json!({ "transport": "plaintext" }))?;
    Ok(EngineConfig::for_controller(
        format!("grpc://127.0.0.1:{worker_port}").parse()?,
        &server,
        &gang_config::MetricsConfig::default(),
    ))
}

/// Builds the scheduler adapter from its configuration.
fn build_plugin(config: EngineConfig) -> Result<Engine, Box<dyn Error>> {
    Ok(Engine::try_new(config)?)
}

/// The fleet of the test worker: x86-64 with the size the test worker registers.
fn default_fleet() -> Result<FleetProperties, Box<dyn Error>> {
    fleet(DEFAULT_FLEET, Isa::X86_64, WORKER_VCPUS, WORKER_MEMORY)
}

/// A fleet named `name` with the given ISA and size, in the test sandbox and with no options.
fn fleet(name: &str, isa: Isa, vcpus: u32, memory: u64) -> Result<FleetProperties, Box<dyn Error>> {
    fleet_with_disk(name, isa, vcpus, memory, FLEET_DISK)
}

/// A fleet with an explicitly declared disk capacity.
fn fleet_with_disk(
    name: &str,
    isa: Isa,
    vcpus: u32,
    memory: u64,
    disk: u64,
) -> Result<FleetProperties, Box<dyn Error>> {
    Ok(FleetProperties::new(
        &FleetName::try_new(name)?,
        isa,
        &SANDBOX,
        &"host:test".parse()?,
        Resources {
            vcpus,
            memory: Bytes::new(memory),
            disk: Bytes::new(disk),
        },
        &gang_types::FleetActionPolicy::default(),
        [],
    ))
}

/// The connections accepted on `listener`, as a stream. The `n`th connection carries `peers[n]`,
/// and the default peer once `peers` runs out. The stream ends when accepting fails.
fn accepted(listener: TcpListener, peers: Vec<Peer>) -> BoxStream<'static, Accepted> {
    let peers = VecDeque::from(peers);
    stream::unfold((listener, peers), |(listener, mut peers)| async move {
        let (socket, _) = listener.accept().await.ok()?;
        let accepted = Accepted {
            connection: Box::new(socket),
            peer: peers.pop_front().unwrap_or_default(),
        };
        Some((accepted, (listener, peers)))
    })
    .boxed()
}

/// Sends on `serving` when the controller first polls the stream, which it does once it serves; the stream yields what `connections` yields.
fn announcing(
    connections: BoxStream<'static, Accepted>,
    serving: oneshot::Sender<()>,
) -> BoxStream<'static, Accepted> {
    stream::once(async move {
        let _ = serving.send(());
    })
    .filter_map(|()| std::future::ready(None))
    .chain(connections)
    .boxed()
}

/// Connection streams that never yield a connection, behind gates that admit every request.
fn no_connections() -> ControllerConnections<TestGate, TestGate, TestApi> {
    let listening = || Listening {
        connections: stream::empty::<Accepted>().boxed(),
        gate: TestGate::allow(),
    };
    ControllerConnections {
        public: listening(),
        worker: listening(),
        api: TestApi,
    }
}

fn caller() -> Result<Authenticated, PortError> {
    Ok(Authenticated {
        identity: Arc::new(Identity::new(
            ProviderName::try_new("test").map_err(PortError::unavailable)?,
            Principal::try_new("tester").map_err(PortError::unavailable)?,
        )),
        valid_until: None,
    })
}

#[cfg(target_os = "linux")]
type PlatformCase<'a> = (
    Option<&'a [(&'a str, &'a str)]>,
    &'a [(&'a str, &'a str)],
    &'a str,
    &'a str,
);

/// A gate that refuses every request with `denial`, or admits every request when there is none.
/// It records the peer of each request it sees.
#[derive(Clone)]
struct TestGate {
    denial: Option<Rejection>,
    peers: Arc<Mutex<Vec<Peer>>>,
}

impl TestGate {
    /// A gate that admits every request.
    fn allow() -> Self {
        Self {
            denial: None,
            peers: Arc::default(),
        }
    }

    /// A gate that refuses every request with `rejection`.
    fn deny(rejection: Rejection) -> Self {
        Self {
            denial: Some(rejection),
            ..Self::allow()
        }
    }

    /// The peers of the requests seen so far, in arrival order.
    fn seen(&self) -> Vec<Peer> {
        self.peers.lock().clone()
    }
}

impl RequestGate for TestGate {
    async fn admit(
        &self,
        _scope: RequestScope,
        peer: &Peer,
        _parts: &mut axum::http::request::Parts,
    ) -> Result<GateDecision, PortError> {
        self.peers.lock().push(peer.clone());
        self.denial.map_or_else(
            || caller().map(|caller| GateDecision::Admit(Admitted::Authenticated(caller))),
            |rejection| Err(PortError::refused(rejection)),
        )
    }
}

/// The Gang API of these tests: it answers every request with `api`.
#[derive(Clone)]
struct TestApi;

impl ApiService for TestApi {
    async fn call(&self, _request: Request<ApiRequestBody>) -> Response<ApiResponseBody> {
        Response::new(full_body(axum::body::Bytes::from_static(b"api")))
    }
}

/// The largest body a test reads from the Gang API.
const BODY_LIMIT: usize = 1 << 20;

/// Sends `GET path` over HTTP/2 to the listener on `port`, and returns the status and body.
async fn http_get(
    port: u16,
    path: &str,
) -> Result<(StatusCode, axum::body::Bytes), Box<dyn Error>> {
    let socket = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await?;
    let (mut sender, connection) =
        http2::handshake(TokioExecutor::new(), TokioIo::new(socket)).await?;
    tokio::spawn(connection);
    let request = Request::get(format!("http://127.0.0.1:{port}{path}")).body(Body::empty())?;
    let response = sender.send_request(request).await?;
    let status = response.status();
    let body = to_bytes(Body::new(response.into_body()), BODY_LIMIT).await?;
    Ok((status, body))
}

/// Sends `GET path` over HTTP/1.1 to the listener on `port`, and returns the status and body.
async fn http1_get(
    port: u16,
    path: &str,
) -> Result<(StatusCode, axum::body::Bytes), Box<dyn Error>> {
    let socket = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await?;
    let (mut sender, connection) = http1::handshake(TokioIo::new(socket)).await?;
    tokio::spawn(connection);
    let request = Request::get(format!("http://127.0.0.1:{port}{path}")).body(Body::empty())?;
    let response = sender.send_request(request).await?;
    let status = response.status();
    let body = to_bytes(Body::new(response.into_body()), BODY_LIMIT).await?;
    Ok((status, body))
}

/// The fleet and execution policy owned by one controller fixture.
struct ControllerPolicy {
    fleets: FleetCatalog,
    actions: Arc<gang_config::ActionsConfig>,
    attempt_budget: Duration,
}

/// Starts the controller in a task. The task builds its own specs from owned stores and serves
/// the connections accepted on its listeners, recording into `observations`. The public listener
/// applies `public_gate` and labels its connections with `public_peers`. The readiness receiver
/// resolves when built; the serving receiver resolves once it polls its public connections.
fn spawn_controller(
    plugin: Arc<Engine>,
    policy: ControllerPolicy,
    listeners: (TcpListener, TcpListener),
    public_gate: TestGate,
    public_peers: Vec<Peer>,
    observations: ObservationSink,
    content: Arc<TrackedContentStore>,
) -> (
    JoinHandle<Result<(), PortError>>,
    oneshot::Receiver<()>,
    oneshot::Receiver<()>,
) {
    let (serving_tx, serving_rx) = oneshot::channel();
    let (ready, readiness) = ControllerReady::channel();
    let (public, worker) = listeners;
    let controller = tokio::spawn(async move {
        let ControllerPolicy {
            fleets,
            actions,
            attempt_budget,
        } = policy;
        let spec = ControllerSpec {
            actions,
            scaling: Arc::new(gang_config::ScalingConfig::default()),
            control_acquire_timeout: NonZeroDuration::from_secs(1),
            retirement_fence: None,
            worker_admission: None,
            clock: Arc::new(gang_clock::SystemClock::new()),
            fleets: &fleets,
            max_workers: 8,
            dispatch_limits: &[],
            observations: &observations,
            client_action_timeout: CLIENT_ACTION_TIMEOUT,
            attempt_budget,
        };
        let connections = ControllerConnections {
            public: Listening {
                connections: announcing(accepted(public, public_peers), serving_tx),
                gate: public_gate,
            },
            worker: Listening {
                connections: accepted(worker, Vec::new()),
                gate: TestGate::allow(),
            },
            api: TestApi,
        };
        let mut stores = memory_stores();
        stores.content = content;
        SchedulerPort::run_controller(plugin.as_ref(), &spec, connections, stores, ready).await
    });
    (controller, serving_rx, readiness)
}

/// Directories and paths that one worker uses.
#[derive(Clone)]
struct WorkerPaths {
    work: PathBuf,
    fast: PathBuf,
}

impl WorkerPaths {
    /// The paths of a worker named `name` under `root`.
    fn new(root: &Path, name: &str) -> Self {
        let base = root.join(name);
        Self {
            work: base.join("work"),
            fast: base.join("fast"),
        }
    }

    /// Prepare the private layout normally created by the worker host.
    fn prepare(&self) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.work)?;
        let side_channels = self.work.join(".side_channels");
        if !side_channels.exists() {
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt as _;
                std::fs::DirBuilder::new()
                    .mode(0o700)
                    .create(&side_channels)?;
            }
            #[cfg(not(unix))]
            std::fs::create_dir(&side_channels)?;
        }
        std::fs::create_dir_all(&self.fast)
    }
}

/// Starts a worker in a task. The task builds its own spec from owned data. The worker runs
/// `entrypoint` for every action.
fn spawn_worker(
    plugin: Arc<Engine>,
    actions: Arc<gang_config::ActionsConfig>,
    instance: InstanceId,
    paths: WorkerPaths,
    entrypoint: PathBuf,
    properties: FleetProperties,
    stop: oneshot::Receiver<()>,
) -> JoinHandle<Result<(), PortError>> {
    spawn_worker_with_input(
        plugin,
        actions,
        instance,
        paths,
        entrypoint,
        properties,
        stop,
        gang_config::InputTrees::Bind,
    )
}

#[allow(clippy::too_many_arguments)]
fn spawn_worker_with_input(
    plugin: Arc<Engine>,
    actions: Arc<gang_config::ActionsConfig>,
    instance: InstanceId,
    paths: WorkerPaths,
    entrypoint: PathBuf,
    properties: FleetProperties,
    stop: oneshot::Receiver<()>,
    input_trees: gang_config::InputTrees,
) -> JoinHandle<Result<(), PortError>> {
    tokio::spawn(async move {
        #[cfg(target_os = "linux")]
        let memory_pool = if input_trees == gang_config::InputTrees::Lazy {
            Some(vfs_action_pool(&entrypoint).await?)
        } else {
            None
        };
        #[cfg(not(target_os = "linux"))]
        let memory_pool = None;
        let spec = WorkerSpec {
            actions,
            memory_pool,
            instance,
            instance_type: gang_types::InstanceType::LOCAL,
            properties,
            lifetime: WorkerLifetime::LongLived,
            work_directory: paths.work,
            fast_cas_directory: paths.fast,
            fast_cas_budget: Bytes::new(FAST_CAS_BUDGET),
            input_trees,
            trees_directory: None,
            entrypoint,
            retirement_marker: None,
            evacuation: None,
        };
        let worker = SchedulerPort::open_worker(plugin.as_ref(), &spec, None).await?;
        let worker = worker
            .run(
                WorkerStores::<TrackedContentStore, TrackedActionStore>::ViaController,
                WorkerTls::Plain,
                async {
                    let _ = stop.await;
                },
            )
            .await?;
        worker.close().await;
        Ok(())
    })
}

/// A worker task and its graceful stop signal.
struct RunningWorker {
    /// Requests shutdown of the worker.
    stop: oneshot::Sender<()>,
    /// Runs the worker to completion.
    task: JoinHandle<Result<(), PortError>>,
}

/// A serving controller, and the workers started against it. Dropping it stops everything.
struct Harness {
    plugin: Arc<Engine>,
    actions: Arc<gang_config::ActionsConfig>,
    controller: JoinHandle<Result<(), PortError>>,
    workers: Vec<RunningWorker>,
    public_port: u16,
    worker_port: u16,
    /// The controller's observation sink, whose traffic counters the tests read.
    observations: ObservationSink,
}

impl Harness {
    /// Starts a controller over the default fleet, and waits until it serves.
    async fn start() -> Result<Self, Box<dyn Error>> {
        Self::start_with(vec![default_fleet()?], TestGate::allow(), Vec::new()).await
    }

    /// Binds the two loopback listeners, starts a controller over `fleets` on them, and waits
    /// until it serves. The public listener gates its requests with `public_gate` and labels its
    /// connections with `public_peers`, in accept order.
    async fn start_with(
        fleets: Vec<FleetProperties>,
        public_gate: TestGate,
        public_peers: Vec<Peer>,
    ) -> Result<Self, Box<dyn Error>> {
        Self::start_configured(
            fleets,
            public_gate,
            public_peers,
            gang_config::ActionsConfig::default(),
            gang_config::WorkerConfig::default(),
        )
        .await
    }

    /// Starts the controller and workers with the supplied action policy and worker settings.
    async fn start_configured(
        fleets: Vec<FleetProperties>,
        public_gate: TestGate,
        public_peers: Vec<Peer>,
        actions: gang_config::ActionsConfig,
        worker_config: gang_config::WorkerConfig,
    ) -> Result<Self, Box<dyn Error>> {
        Self::start_with_content(
            fleets,
            public_gate,
            public_peers,
            actions,
            worker_config,
            Arc::new(TrackedContentStore::default()),
        )
        .await
    }

    async fn start_with_content(
        fleets: Vec<FleetProperties>,
        public_gate: TestGate,
        public_peers: Vec<Peer>,
        actions: gang_config::ActionsConfig,
        worker_config: gang_config::WorkerConfig,
        content: Arc<TrackedContentStore>,
    ) -> Result<Self, Box<dyn Error>> {
        let public = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let worker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let public_port = public.local_addr()?.port();
        let worker_port = worker.local_addr()?.port();
        let actions = Arc::new(actions);
        let attempt_budget = worker_config.attempt_budget(actions.timeout);
        let mut config = config(worker_port)?;
        config.worker = worker_config;
        let plugin = Arc::new(build_plugin(config)?);
        let fleets = FleetCatalog::try_new(fleets)?;
        let (observations, _receiver) =
            ObservationSink::channel(NonZeroUsize::MIN, NonZeroUsize::MIN);
        let (mut controller, serving, readiness) = spawn_controller(
            Arc::clone(&plugin),
            ControllerPolicy {
                fleets,
                actions: Arc::clone(&actions),
                attempt_budget,
            },
            (public, worker),
            public_gate,
            public_peers,
            observations.clone(),
            content,
        );
        readiness
            .await
            .map_err(|_| "controller stopped before signalling readiness")?;
        tokio::select! {
            stopped = &mut controller => Err(Box::<dyn Error>::from(format!(
                "controller stopped before serving: {stopped:?}"
            ))),
            serving = serving => serving.map_err(Box::<dyn Error>::from),
        }?;
        Ok(Self {
            plugin,
            actions,
            controller,
            workers: Vec::new(),
            public_port,
            worker_port,
            observations,
        })
    }

    /// Starts a worker on this controller's worker endpoint. The worker runs this test binary
    /// as its entrypoint.
    fn add_worker(
        &mut self,
        paths: WorkerPaths,
        properties: FleetProperties,
    ) -> Result<(), Box<dyn Error>> {
        paths.prepare()?;
        let instance = InstanceId::try_new(WORKER_INSTANCE)?;
        let entrypoint = std::env::current_exe()?;
        let (stop, receiver) = oneshot::channel();
        let handle = spawn_worker(
            Arc::clone(&self.plugin),
            Arc::clone(&self.actions),
            instance,
            paths,
            entrypoint,
            properties,
            receiver,
        );
        self.workers.push(RunningWorker { stop, task: handle });
        Ok(())
    }
}

impl Harness {
    /// Runs `wait`, and fails at once with the outcome of a worker that ends first: nothing the
    /// test waits for can come from a worker that is gone.
    async fn while_workers_run<T>(
        &mut self,
        wait: impl Future<Output = Result<T, Box<dyn Error>>>,
    ) -> Result<T, Box<dyn Error>> {
        tokio::select! {
            result = wait => result,
            ended = self.worker_ended() => Err(ended),
        }
    }

    /// Resolves with the outcome of the first worker to end, and never while there is none.
    async fn worker_ended(&mut self) -> Box<dyn Error> {
        if self.workers.is_empty() {
            return std::future::pending().await;
        }
        let tasks = self.workers.iter_mut().map(|worker| &mut worker.task);
        let (ended, _, _) = futures::future::select_all(tasks).await;
        format!("a worker ended while the test waited for it: {ended:?}").into()
    }
}

impl Drop for Harness {
    /// Requests worker shutdown and aborts the worker and controller tasks.
    fn drop(&mut self) {
        for worker in self.workers.drain(..) {
            let _ = worker.stop.send(());
            worker.task.abort();
        }
        self.controller.abort();
    }
}

/// Runs a small action on a worker of the default fleet, and returns once it completes. A worker
/// takes actions only after it has registered with the scheduler, and an action completes only
/// after a worker took it, so the registration is in the snapshot once this returns.
async fn await_registration(harness: &Harness) -> Result<(), Box<dyn Error>> {
    let channel = public_channel(harness.public_port).await?;
    let action = build_action(&[("ISA", "x86-64")])?;
    upload_blobs(&channel, action.blobs).await?;
    run_action(&channel, &action.digest).await?;
    Ok(())
}

/// Reads the scheduler snapshot of the plugin.
async fn read_snapshot(harness: &Harness) -> Result<SchedulerSnapshot, Box<dyn Error>> {
    let mut snapshot = SchedulerSnapshot::default();
    harness.plugin.snapshot(&mut snapshot).await?;
    Ok(snapshot)
}

/// The only worker of `snapshot`.
fn sole_worker(snapshot: &SchedulerSnapshot) -> Result<&WorkerState, Box<dyn Error>> {
    match snapshot.workers.as_slice() {
        [worker] => Ok(worker),
        workers => Err(format!("expected one worker, found {}", workers.len()).into()),
    }
}

/// Whether the capabilities advertise remote execution.
fn advertises_execution(capabilities: &ServerCapabilities) -> bool {
    capabilities
        .execution_capabilities
        .as_ref()
        .is_some_and(|execution| execution.exec_enabled)
}

/// A channel to the public listener on `port`.
async fn public_channel(port: u16) -> Result<Channel, Box<dyn Error>> {
    Ok(Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?
        .connect()
        .await?)
}

/// A channel to the worker listener on `port`.
async fn worker_channel(port: u16) -> Result<Channel, Box<dyn Error>> {
    Ok(Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?
        .connect()
        .await?)
}

/// Dials the public listener and asks for its capabilities.
async fn plain_capabilities(port: u16) -> Result<ServerCapabilities, Box<dyn Error>> {
    let mut client = CapabilitiesClient::new(public_channel(port).await?);
    Ok(client
        .get_capabilities(GetCapabilitiesRequest {
            instance_name: String::new(),
        })
        .await?
        .into_inner())
}

/// The controller answers capability queries over gRPC on its public listener.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn controller_serves_capabilities_over_grpc() -> TestResult {
    let harness = Harness::start().await?;
    let capabilities = plain_capabilities(harness.public_port).await?;
    assert!(advertises_execution(&capabilities));
    Ok(())
}

/// A worker whose certificate the controller refuses as revoked ends with that cause before it reconnects.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_whose_certificate_is_revoked_ends_instead_of_reconnecting() -> TestResult {
    let ca = TestAuthority::new("test ca")?;
    let server = ca.issue(
        vec!["127.0.0.1".to_owned()],
        vec![ExtendedKeyUsagePurpose::ServerAuth],
        [1; 16],
        "server",
    )?;
    let worker = ca.issue(
        Vec::new(),
        vec![ExtendedKeyUsagePurpose::ClientAuth],
        [2; 16],
        "worker",
    )?;
    let scratch = tempfile::tempdir()?;
    let certificate = scratch.path().join("worker.pem");
    let private_key = scratch.path().join("worker-key.pem");
    let server_ca = scratch.path().join("ca.pem");
    std::fs::write(&certificate, worker.pem.as_str())?;
    std::fs::write(&private_key, worker.key_pem.expose())?;
    std::fs::write(&server_ca, ca.pem.as_str())?;

    let revocations = RevocationSet::default();
    revocations.revoke(worker.serial.clone());
    let acceptor = TlsAcceptor::try_new(&AcceptorSettings {
        certificate: &server.pem,
        private_key: &server.key_pem,
        client_ca: &ca.pem,
        revocations: &revocations,
        handshake_timeout: NonZeroDuration::from_secs(10),
        client_auth: ClientAuth::Required,
        alpn: Alpn::H2,
        clock: Arc::new(gang_clock::SystemClock::default()),
    })?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let port = listener.local_addr()?.port();
    let _incoming = acceptor.incoming(
        listener,
        IncomingSettings {
            max_pending_handshakes: NonZeroUsize::new(8).expect("eight is not zero"),
            accept_error_backoff: NonZeroDuration::from_millis(100),
            refusal_linger: NonZeroDuration::from_secs(2),
        },
        |_| {},
    );

    let mut config = config(port)?;
    config.worker_endpoint = Some(format!("grpcs://127.0.0.1:{port}").parse()?);
    let plugin = build_plugin(config)?;
    let paths = WorkerPaths::new(scratch.path(), "revoked");
    paths.prepare()?;
    let spec = WorkerSpec {
        actions: Arc::new(gang_config::ActionsConfig::default()),
        memory_pool: None,
        instance: InstanceId::try_new(WORKER_INSTANCE)?,
        instance_type: gang_types::InstanceType::LOCAL,
        properties: default_fleet()?,
        lifetime: WorkerLifetime::LongLived,
        work_directory: paths.work,
        fast_cas_directory: paths.fast,
        fast_cas_budget: Bytes::new(FAST_CAS_BUDGET),
        input_trees: gang_config::InputTrees::Bind,
        trees_directory: None,
        entrypoint: std::env::current_exe()?,
        retirement_marker: None,
        evacuation: None,
    };
    let stores = memory_stores();
    let worker = SchedulerPort::open_worker(&plugin, &spec, None).await?;
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        worker.run(
            WorkerStores::Direct {
                content: stores.content,
                actions: stores.actions,
            },
            WorkerTls::Mutual(ClientTls {
                certificate: &certificate,
                private_key: &private_key,
                server_ca: &server_ca,
            }),
            std::future::pending(),
        ),
    )
    .await
    .expect("a revoked worker terminates after receiving the TLS alert");
    let error = result
        .err()
        .expect("a revoked worker ends with an error instead of reconnecting");
    assert!(
        std::iter::successors(Some(&error as &(dyn Error + 'static)), |&e| e.source())
            .any(<dyn Error>::is::<CertificateRevoked>),
        "the worker's error names the revoked certificate"
    );
    Ok(())
}

/// The snapshot is empty until a worker connects, then lists that worker with its registration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_is_empty_then_shows_a_registered_worker() -> TestResult {
    let scratch = tempfile::tempdir()?;
    let mut harness = Harness::start().await?;
    let mut snapshot = SchedulerSnapshot::default();
    harness.plugin.snapshot(&mut snapshot).await?;
    assert!(snapshot.workers.is_empty());
    assert!(snapshot.queued.is_empty());

    harness.add_worker(WorkerPaths::new(scratch.path(), "worker"), default_fleet()?)?;
    await_registration(&harness).await?;
    let snapshot = read_snapshot(&harness).await?;
    let worker = sole_worker(&snapshot)?;

    let instance = InstanceId::try_new(WORKER_INSTANCE)?;
    assert!(worker.id.as_str().starts_with(&instance.worker_name()));
    assert_eq!(worker.fleet, FleetName::try_new(DEFAULT_FLEET)?);
    assert_eq!(worker.max_inflight_actions, None);
    assert!(!worker.draining);
    Ok(())
}

/// A physical controller drain publishes its intent as well as the connection flag.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn draining_a_worker_is_visible_in_the_snapshot() -> TestResult {
    let scratch = tempfile::tempdir()?;
    let mut harness = Harness::start().await?;
    harness.add_worker(WorkerPaths::new(scratch.path(), "worker"), default_fleet()?)?;
    await_registration(&harness).await?;
    let fleet = FleetName::try_new(DEFAULT_FLEET)?;
    let instance = InstanceId::try_new(WORKER_INSTANCE)?;

    harness.plugin.set_draining(&fleet, &instance, true).await?;
    let snapshot = read_snapshot(&harness).await?;
    assert!(sole_worker(&snapshot)?.draining);
    assert_eq!(snapshot.cordons.len(), 1);
    assert_eq!(*snapshot.cordons[0].instance, instance);

    harness
        .plugin
        .set_draining(&fleet, &instance, false)
        .await?;
    let snapshot = read_snapshot(&harness).await?;
    assert!(!sole_worker(&snapshot)?.draining);
    assert!(snapshot.cordons.is_empty());
    Ok(())
}

/// A physical intent with no connection succeeds and is visible until cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn draining_an_unconnected_instance_records_intent() -> TestResult {
    let harness = Harness::start().await?;
    let fleet = FleetName::try_new(DEFAULT_FLEET)?;
    let instance = InstanceId::try_new("local-9")?;
    harness.plugin.set_draining(&fleet, &instance, true).await?;
    let snapshot = read_snapshot(&harness).await?;
    assert!(snapshot.workers.is_empty());
    assert_eq!(snapshot.cordons.len(), 1);
    assert_eq!(*snapshot.cordons[0].instance, instance);
    harness
        .plugin
        .set_draining(&fleet, &instance, false)
        .await?;
    assert!(read_snapshot(&harness).await?.cordons.is_empty());
    Ok(())
}

/// The snapshot is unavailable before the controller serves. Nothing is listening on the
/// endpoints of this plugin, and nothing dials them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_before_serving_is_unavailable() -> TestResult {
    let plugin = build_plugin(config(0)?)?;
    let mut snapshot = SchedulerSnapshot::default();
    let result = plugin.snapshot(&mut snapshot).await;
    assert!(matches!(result, Err(PortError::Unavailable(_))));
    Ok(())
}

/// A second controller on the same plugin is refused while the first one serves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_controller_is_refused() -> TestResult {
    let harness = Harness::start().await?;
    let fleets = FleetCatalog::try_new(vec![default_fleet()?])?;
    let (observations, _receiver) = gang_spi::ObservationSink::channel(
        std::num::NonZeroUsize::MIN,
        std::num::NonZeroUsize::MIN,
    );
    let spec = ControllerSpec {
        actions: Arc::new(gang_config::ActionsConfig::default()),
        scaling: Arc::new(gang_config::ScalingConfig::default()),
        control_acquire_timeout: NonZeroDuration::from_secs(1),
        retirement_fence: None,
        worker_admission: None,
        clock: Arc::new(gang_clock::SystemClock::new()),
        fleets: &fleets,
        max_workers: 8,
        dispatch_limits: &[],
        observations: &observations,
        client_action_timeout: CLIENT_ACTION_TIMEOUT,
        attempt_budget: gang_config::WorkerConfig::default()
            .attempt_budget(gang_config::ActionsConfig::default().timeout),
    };
    let (ready, readiness) = ControllerReady::channel();
    let result = SchedulerPort::run_controller(
        harness.plugin.as_ref(),
        &spec,
        no_connections(),
        memory_stores(),
        ready,
    )
    .await;
    assert!(matches!(result, Err(PortError::Config(_))));
    assert!(readiness.await.is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_original_controller_drains_and_fresh_adapters_republish() -> TestResult {
    let fleets = FleetCatalog::try_new(vec![default_fleet()?])?;
    let (observations, _receiver) = ObservationSink::channel(NonZeroUsize::MIN, NonZeroUsize::MIN);
    let spec = ControllerSpec {
        actions: Arc::new(gang_config::ActionsConfig::default()),
        scaling: Arc::new(gang_config::ScalingConfig::default()),
        control_acquire_timeout: NonZeroDuration::from_secs(1),
        retirement_fence: None,
        worker_admission: None,
        clock: Arc::new(gang_clock::SystemClock::new()),
        fleets: &fleets,
        max_workers: 8,
        dispatch_limits: &[],
        observations: &observations,
        client_action_timeout: CLIENT_ACTION_TIMEOUT,
        attempt_budget: gang_config::WorkerConfig::default()
            .attempt_budget(gang_config::ActionsConfig::default().timeout),
    };
    for _ in 0..2 {
        // A fresh adapter models a fresh host process, never another term on the old engine.
        let plugin = build_plugin(config(0)?)?;
        let (public_tx, public_rx) = futures::channel::mpsc::unbounded::<Accepted>();
        let (worker_tx, worker_rx) = futures::channel::mpsc::unbounded::<Accepted>();
        let connections = ControllerConnections {
            public: Listening {
                connections: public_rx.boxed(),
                gate: TestGate::allow(),
            },
            worker: Listening {
                connections: worker_rx.boxed(),
                gate: TestGate::allow(),
            },
            api: TestApi,
        };
        let (ready, readiness) = ControllerReady::channel();
        let run =
            SchedulerPort::run_controller(&plugin, &spec, connections, memory_stores(), ready);
        tokio::pin!(run);
        tokio::select! {
            result = &mut run => return Err(format!("controller stopped early: {result:?}").into()),
            result = readiness => result?,
        }
        let mut snapshot = SchedulerSnapshot::default();
        plugin.snapshot(&mut snapshot).await?;
        assert!(snapshot.workers.is_empty());
        assert!(snapshot.queued.is_empty());
        assert!(snapshot.executing.is_empty());
        assert_controller_reuse_rejected(&plugin, &spec).await?;
        let mut drain = gang_spi::ControllerDrain::default();
        plugin.hand_off(&mut drain).await?;
        assert!(
            drain.complete,
            "the empty original engine is drained before intake ends"
        );
        drop((public_tx, worker_tx));
        run.await?;
        assert!(matches!(
            plugin.snapshot(&mut SchedulerSnapshot::default()).await,
            Err(PortError::Unavailable(_))
        ));
        assert_controller_reuse_rejected(&plugin, &spec).await?;
    }
    Ok(())
}

async fn assert_controller_reuse_rejected(
    plugin: &Engine,
    spec: &ControllerSpec<'_>,
) -> TestResult {
    let (ready, readiness) = ControllerReady::channel();
    let Err(error) =
        SchedulerPort::run_controller(plugin, spec, no_connections(), memory_stores(), ready).await
    else {
        return Err("an adapter serves exactly one original controller".into());
    };
    assert!(matches!(&error, PortError::Config(_)));
    assert!(
        error
            .to_string()
            .contains("the controller is already serving"),
        "reuse has an unambiguous error: {error:?}"
    );
    assert!(
        readiness.await.is_err(),
        "a rejected second run never republishes readiness"
    );
    Ok(())
}

/// Dropping the controller future stops serving: the snapshot becomes unavailable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_the_controller_future_stops_serving() -> TestResult {
    let mut harness = Harness::start().await?;
    harness.controller.abort();
    let joined = (&mut harness.controller).await;
    assert!(joined.is_err_and(|error| error.is_cancelled()));

    let mut snapshot = SchedulerSnapshot::default();
    let result = harness.plugin.snapshot(&mut snapshot).await;
    assert!(matches!(result, Err(PortError::Unavailable(_))));
    Ok(())
}

/// The helper action of the worker. Ignored by the ordinary run, it returns at once unless
/// `ENTRYPOINT_ENV` is set; when it is, it copies the input file into the output file in the
/// working directory. The hold environment variables keep one or two processes running.
#[ignore = "child process helper of the embedded tests"]
#[test]
fn entrypoint_helper() -> TestResult {
    if std::env::var_os(ENTRYPOINT_ENV).is_none() {
        return Ok(());
    }
    for (expected, actual) in [
        ("GANG_TEST_EXPECT_NETWORK", "GANG_NETWORK"),
        ("GANG_TEST_EXPECT_CPU", "GANG_CPU_COUNT"),
        ("GANG_TEST_EXPECT_MEMORY", "GANG_MEMORY_KB"),
    ] {
        if let Ok(value) = std::env::var(expected) {
            let observed = std::env::var(actual).ok();
            assert_eq!(
                observed.as_deref(),
                (value != "<absent>").then_some(value.as_str()),
                "{actual}",
            );
        }
    }
    if std::env::var_os("GANG_TEST_EXPECT_SIDE_CHANNEL").is_some() {
        assert_ne!(std::env::var("GANG_SIDE_CHANNEL_FILE")?, "spoofed");
    }
    #[cfg(unix)]
    if std::env::var_os(SYMLINK_OUTPUT_ENV).is_some() {
        create_symlink_output()?;
    }
    #[cfg(target_os = "linux")]
    if std::env::var_os(MEMORY_ENV).is_some()
        || std::env::var_os(MEMORY_INVALID_OUTPUT_ENV).is_some()
    {
        use std::os::unix::ffi::OsStringExt as _;
        use std::os::unix::fs::symlink;

        std::fs::create_dir_all(MEMORY_OUTPUT)?;
        let link = Path::new(MEMORY_OUTPUT).join("input-link");
        let target = if std::env::var_os(MEMORY_INVALID_OUTPUT_ENV).is_some() {
            PathBuf::from(std::ffi::OsString::from_vec(vec![0xff]))
        } else {
            std::env::current_dir()?.join(INPUT_NAME)
        };
        symlink(target, link)?;
    }
    #[cfg(target_os = "linux")]
    if let Some(address) = std::env::var_os(MEMORY_ENV) {
        use std::io::Write as _;

        let mib = if std::env::var_os(MEMORY_INVALID_OUTPUT_ENV).is_some() {
            96
        } else {
            50
        };
        let memory = vec![1_u8; mib * 1024 * 1024];
        std::hint::black_box(&memory);
        let mut stream = std::net::TcpStream::connect(address.to_string_lossy().as_ref())?;
        writeln!(stream, "{}", std::env::var("GANG_MEMORY_KB")?)?;
        std::io::copy(&mut stream, &mut std::io::sink())?;
        std::hint::black_box(&memory);
        std::fs::remove_file(Path::new(MEMORY_OUTPUT).join("input-link"))?;
    }
    #[cfg(target_os = "linux")]
    if let Some(address) = std::env::var_os(GROUP_LEAVE_ENV) {
        use std::io::Write as _;
        use std::os::unix::process::ExitStatusExt as _;

        let mut child = ENTRYPOINT_HELPER
            .command()?
            .env_remove(GROUP_LEAVE_ENV)
            .env_remove(gang_spi::SIDE_CHANNEL_FILE_ENV)
            .env(HOLD_ENV, &address)
            .spawn()?;
        gang_os::join_parent_group()?;
        // This connection marks the group transition; the child may connect before or after it.
        std::net::TcpStream::connect(address.to_string_lossy().as_ref())?.write_all(b"r")?;
        if child.wait()?.signal().is_none() {
            return Err("held child did not end by a signal".into());
        }
        std::net::TcpStream::connect(address.to_string_lossy().as_ref())?.write_all(b"k")?;
        return report_fixture_exit(0);
    }
    if let Some(address) = std::env::var_os(GROUP_HOLD_ENV) {
        ENTRYPOINT_HELPER
            .command()?
            .env_remove(GROUP_HOLD_ENV)
            .env_remove(gang_spi::SIDE_CHANNEL_FILE_ENV)
            .env(HOLD_ENV, &address)
            .spawn()?;
        let mut stream = std::net::TcpStream::connect(address.to_string_lossy().as_ref())?;
        std::io::copy(&mut stream, &mut std::io::sink())?;
    }
    run_report_hooks()?;
    if let Some(address) = std::env::var_os(HOLD_ENV) {
        let mut stream = std::net::TcpStream::connect(address.to_string_lossy().as_ref())?;
        std::io::copy(&mut stream, &mut std::io::sink())?;
    }
    let input = std::fs::read(INPUT_NAME)?;
    std::fs::write(OUTPUT_NAME, input)?;
    #[cfg(target_os = "linux")]
    if std::env::var_os(MEMORY_INVALID_OUTPUT_ENV).as_deref() == Some(std::ffi::OsStr::new("7")) {
        report_fixture_exit(7)?;
        std::process::exit(7);
    }
    report_fixture_exit(0)
}

fn report_fixture_exit(code: u8) -> TestResult {
    if let Some(path) = std::env::var_os(gang_spi::SIDE_CHANNEL_FILE_ENV) {
        let report =
            gang_spi::ActionReport::new(gang_spi::ReportedAction::ActionExited { code }, None);
        std::fs::write(path, report.encode()?)?;
    }
    Ok(())
}

/// Optional TCP report hooks used by priority and retry workspace tests.
fn run_report_hooks() -> TestResult {
    use std::io::Write as _;

    if let Some(spec) = std::env::var_os(REPORT_ENV) {
        let spec = spec.to_string_lossy();
        let (address, tag) = spec
            .split_once('|')
            .ok_or("GANG_TEST_REPORT must be `<addr>|<tag>`")?;
        let mut stream = std::net::TcpStream::connect(address)?;
        writeln!(stream, "{tag}")?;
        stream.flush()?;
    }
    if let Some(address) = std::env::var_os(WORKDIR_REPORT_ENV) {
        let mut stream = std::net::TcpStream::connect(address.to_string_lossy().as_ref())?;
        writeln!(stream, "{}", std::env::current_dir()?.display())?;
        stream.flush()?;
    }
    Ok(())
}

/// Creates links without resolving their targets, including dangling and external targets.
#[cfg(unix)]
fn create_symlink_output() -> TestResult {
    use std::os::unix::fs::symlink;

    let root = Path::new(SYMLINK_OUTPUT);
    let nested = root.join("nested");
    std::fs::create_dir_all(&nested)?;
    std::fs::copy(INPUT_NAME, root.join("payload"))?;
    let absolute_root = std::env::current_dir()?.join(root);
    for (name, target) in [
        ("absolute-internal", absolute_root.join("payload")),
        ("absolute-dangling", absolute_root.join("missing")),
        ("relative", PathBuf::from("../payload")),
        ("absolute-external", PathBuf::from("/outside-action-root")),
        ("absolute-lexical", absolute_root.join("nested/../payload")),
    ] {
        symlink(target, nested.join(name))?;
    }
    Ok(())
}

/// The REAPI digest of `bytes`.
fn digest_of(bytes: &[u8]) -> Result<Digest, Box<dyn Error>> {
    let digest = Sha256::digest(bytes);
    let mut hash = String::with_capacity(64);
    for byte in &digest {
        write!(hash, "{byte:02x}")?;
    }
    Ok(Digest {
        hash,
        size_bytes: i64::try_from(bytes.len())?,
    })
}

/// A hand-built REAPI action, and every blob it refers to.
struct TestAction {
    digest: Digest,
    blobs: Vec<(Digest, Vec<u8>)>,
}

/// Builds the action that runs `entrypoint_helper` over an input file holding `HELLO`, with the
/// given platform properties.
fn build_action(platform_properties: &[(&str, &str)]) -> Result<TestAction, Box<dyn Error>> {
    build_action_with(platform_properties, &[])
}

/// Builds an action with additional environment variables.
fn build_action_with(
    platform_properties: &[(&str, &str)],
    env: &[(&str, &str)],
) -> Result<TestAction, Box<dyn Error>> {
    build_action_platforms(Some(platform_properties), platform_properties, env)
}

/// Builds an action with exact platform properties, without inserting a default rootfs pin.
fn build_unpinned_action(
    platform_properties: &[(&str, &str)],
) -> Result<TestAction, Box<dyn Error>> {
    build_action_platforms_inner(Some(platform_properties), platform_properties, &[], false)
}

#[allow(deprecated)]
fn build_action_platforms(
    action_properties: Option<&[(&str, &str)]>,
    command_properties: &[(&str, &str)],
    env: &[(&str, &str)],
) -> Result<TestAction, Box<dyn Error>> {
    build_action_platforms_inner(action_properties, command_properties, env, true)
}

#[allow(deprecated)]
fn build_action_platforms_inner(
    action_properties: Option<&[(&str, &str)]>,
    command_properties: &[(&str, &str)],
    env: &[(&str, &str)],
    default_pin: bool,
) -> Result<TestAction, Box<dyn Error>> {
    let input = HELLO.to_vec();
    let input_digest = digest_of(&input)?;
    let root = Directory {
        files: vec![FileNode {
            name: INPUT_NAME.into(),
            digest: Some(input_digest.clone()),
            is_executable: false,
            ..Default::default()
        }],
        ..Default::default()
    };
    let root_bytes = root.encode_to_vec();
    let root_digest = digest_of(&root_bytes)?;
    let platform = |properties: &[(&str, &str)]| Platform {
        properties: properties
            .iter()
            .copied()
            .chain(
                (default_pin
                    && !properties
                        .iter()
                        .any(|(name, _)| *name == gang_types::property::ACTION_ENVIRONMENT))
                .then_some((gang_types::property::ACTION_ENVIRONMENT, "host:test")),
            )
            .map(|(name, value)| platform::Property {
                name: name.into(),
                value: value.into(),
            })
            .collect(),
    };
    let command = Command {
        arguments: ENTRYPOINT_HELPER
            .arguments()
            .into_iter()
            .map(String::from)
            .collect(),
        environment_variables: std::iter::once(command::EnvironmentVariable {
            name: ENTRYPOINT_ENV.into(),
            value: "1".into(),
        })
        .chain(
            env.iter()
                .map(|(name, value)| command::EnvironmentVariable {
                    name: (*name).into(),
                    value: (*value).into(),
                }),
        )
        .collect(),
        output_files: vec![OUTPUT_NAME.into()],
        #[cfg(unix)]
        output_directories: {
            let mut directories = Vec::new();
            #[cfg(target_os = "linux")]
            if env
                .iter()
                .any(|(name, _)| *name == MEMORY_ENV || *name == MEMORY_INVALID_OUTPUT_ENV)
            {
                directories.push(MEMORY_OUTPUT.into());
            }
            if env.iter().any(|(name, _)| *name == SYMLINK_OUTPUT_ENV) {
                directories.push(SYMLINK_OUTPUT.into());
            }
            directories
        },
        platform: Some(platform(command_properties)),
        ..Default::default()
    };
    let command_bytes = command.encode_to_vec();
    let command_digest = digest_of(&command_bytes)?;
    let action = Action {
        command_digest: Some(command_digest.clone()),
        input_root_digest: Some(root_digest.clone()),
        platform: action_properties.map(|properties| {
            if properties.is_empty() {
                Platform::default()
            } else {
                platform(properties)
            }
        }),
        ..Default::default()
    };
    let action_bytes = action.encode_to_vec();
    let action_digest = digest_of(&action_bytes)?;
    Ok(TestAction {
        digest: action_digest.clone(),
        blobs: vec![
            (input_digest, input),
            (root_digest, root_bytes),
            (command_digest, command_bytes),
            (action_digest, action_bytes),
        ],
    })
}

#[allow(deprecated)]
#[test]
fn empty_action_platform_preserves_command_fallback() -> TestResult {
    let fixture = build_action_platforms(Some(&[]), &[("cpu_count", "3")], &[])?;
    let action_bytes = fixture
        .blobs
        .iter()
        .find(|(digest, _)| *digest == fixture.digest)
        .map(|(_, bytes)| bytes)
        .ok_or("missing action blob")?;
    let action = Action::decode(action_bytes.as_slice())?;
    assert!(
        action
            .platform
            .ok_or("missing action platform")?
            .properties
            .is_empty()
    );
    let command_digest = action.command_digest.ok_or("missing command digest")?;
    let command_bytes = fixture
        .blobs
        .iter()
        .find(|(digest, _)| *digest == command_digest)
        .map(|(_, bytes)| bytes)
        .ok_or("missing command blob")?;
    let command = Command::decode(command_bytes.as_slice())?;
    let properties = command
        .platform
        .ok_or("missing command platform")?
        .properties;
    assert!(properties.iter().any(|property| {
        property.name == gang_types::property::ACTION_ENVIRONMENT && property.value == "host:test"
    }));
    assert!(
        properties
            .iter()
            .any(|property| { property.name == "cpu_count" && property.value == "3" })
    );
    Ok(())
}

/// Uploads `blobs` through the client listener's content-addressable storage.
async fn upload_blobs(
    channel: &Channel,
    blobs: Vec<(Digest, Vec<u8>)>,
) -> Result<(), Box<dyn Error>> {
    let requests: Vec<_> = blobs
        .into_iter()
        .map(|(digest, data)| batch_update_blobs_request::Request {
            digest: Some(digest),
            data: data.into(),
            ..Default::default()
        })
        .collect();
    let response = ContentAddressableStorageClient::new(channel.clone())
        .batch_update_blobs(BatchUpdateBlobsRequest {
            instance_name: String::new(),
            requests,
            ..Default::default()
        })
        .await?
        .into_inner();
    if response
        .responses
        .iter()
        .any(|blob| blob.status.as_ref().is_some_and(|status| status.code != 0))
    {
        return Err("the controller rejected an uploaded blob".into());
    }
    Ok(())
}

/// Runs `flow` for at most [`FLOW_TIMEOUT`]. `waiting_for` is what the flow last said it waits
/// for: a flow that fails, or runs out of time, reports it.
async fn within_flow_timeout<T>(
    waiting_for: &Cell<&'static str>,
    flow: impl Future<Output = Result<T, Box<dyn Error>>>,
) -> Result<T, Box<dyn Error>> {
    match tokio::time::timeout(FLOW_TIMEOUT, flow).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(format!("while waiting for {}: {error}", waiting_for.get()).into()),
        Err(_) => Err(format!("timed out waiting for {}", waiting_for.get()).into()),
    }
}

/// Reads the operation stream until the action is done, and returns its response.
async fn await_response(
    mut operations: Streaming<Operation>,
) -> Result<ExecuteResponse, Box<dyn Error>> {
    while let Some(operation) = operations.message().await? {
        if !operation.done {
            continue;
        }
        return match operation.result {
            Some(OperationResult::Response(response)) => {
                Ok(ExecuteResponse::decode(response.value.as_ref())?)
            }
            Some(OperationResult::Error(status)) => {
                Err(format!("the action failed: {}", status.message).into())
            }
            None => Err("the operation is done without a result".into()),
        };
    }
    Err("the operation stream ended before the action was done".into())
}

/// Executes the action with the cache lookup skipped, and returns the response once it is done.
async fn run_action(channel: &Channel, action: &Digest) -> Result<ExecuteResponse, Box<dyn Error>> {
    let request = ExecuteRequest {
        instance_name: String::new(),
        skip_cache_lookup: true,
        action_digest: Some(action.clone()),
        ..Default::default()
    };
    let operations = ExecutionClient::new(channel.clone())
        .execute(request)
        .await?
        .into_inner();
    await_response(operations).await
}

/// Reads the action result cached for `action` through the public listener's action cache.
async fn cached_result(channel: &Channel, action: &Digest) -> Result<ActionResult, Box<dyn Error>> {
    let request = GetActionResultRequest {
        instance_name: String::new(),
        action_digest: Some(action.clone()),
        ..Default::default()
    };
    Ok(ActionCacheClient::new(channel.clone())
        .get_action_result(request)
        .await?
        .into_inner())
}

/// The output file `OUTPUT_NAME` of `result`, or an error when it is not listed.
fn output_digest(result: &ActionResult) -> Result<Option<&Digest>, Box<dyn Error>> {
    let output = result
        .output_files
        .iter()
        .find(|file| file.path == OUTPUT_NAME)
        .ok_or("the result does not list out.txt")?;
    Ok(output.digest.as_ref())
}

/// An action runs on the worker with this test binary as its entrypoint, and its result is cached.
///
/// This covers scheduling, input fetch through the worker listener's gRPC stores, execution
/// through the entrypoint, the upload of the result to the action cache, and the cache traffic
/// and store usage the controller reports: client calls only, never the worker's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_action_runs_and_its_result_is_cached() -> TestResult {
    let scratch = tempfile::tempdir()?;
    let mut harness = Harness::start().await?;
    harness.add_worker(WorkerPaths::new(scratch.path(), "worker"), default_fleet()?)?;

    let channel = public_channel(harness.public_port).await?;
    let action = build_action(&[("ISA", "x86-64")])?;
    upload_blobs(&channel, action.blobs).await?;
    let uploaded = harness.observations.traffic();
    assert!(uploaded.uploaded > 0, "the client's blob upload is counted");

    let response = run_action(&channel, &action.digest).await?;
    // The worker fetched inputs and uploaded the result over the unobserved worker listener, and
    // `Execute` carries no counted bytes.
    assert_eq!(harness.observations.traffic(), uploaded);
    let result = response
        .result
        .ok_or("the response carries no action result")?;
    assert_eq!(result.exit_code, 0);
    let expected = digest_of(HELLO)?;
    assert_eq!(output_digest(&result)?, Some(&expected));

    // The scheduler does no cache lookup, so a second `Execute` would run the action again.
    // The result is checked through the action cache instead, where the worker uploaded it.
    let cached = cached_result(&channel, &action.digest).await?;
    assert_eq!(cached.exit_code, 0);
    assert_eq!(output_digest(&cached)?, Some(&expected));
    let looked_up = harness.observations.traffic();
    assert_eq!((looked_up.lookups, looked_up.hits), (1, 1));
    assert!(looked_up.downloaded > uploaded.downloaded);

    // Both memory stores hold what the client and the worker uploaded.
    let snapshot = read_snapshot(&harness).await?;
    let stores: Vec<StoreKind> = snapshot.stores.iter().map(|row| row.store).collect();
    assert_eq!(stores, [StoreKind::Content, StoreKind::Action]);
    assert!(snapshot.stores.iter().all(|row| row.used > 0));

    // The worker uploaded the output blob to the shared CAS, so the client finds it present.
    let output = output_digest(&cached)?
        .cloned()
        .ok_or("the cached result does not list out.txt's digest")?;
    let missing = ContentAddressableStorageClient::new(channel.clone())
        .find_missing_blobs(FindMissingBlobsRequest {
            instance_name: String::new(),
            blob_digests: vec![output],
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(missing.missing_blob_digests.len(), 0);
    Ok(())
}

/// A result of a rootfs-pinned action comes only from a worker of that rootfs: a client may not
/// write it, and a request whose action and command disagree on the pin is refused, so a pin can
/// not be dropped on the way to the scheduler.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_results_come_only_from_workers_and_the_pin_cannot_be_dropped() -> TestResult {
    let scratch = tempfile::tempdir()?;
    let mut harness = Harness::start().await?;
    harness.add_worker(WorkerPaths::new(scratch.path(), "worker"), default_fleet()?)?;
    let channel = public_channel(harness.public_port).await?;
    let pinned = build_action(&[("ISA", "x86-64")])?;
    let pinned_digest = pinned.digest.clone();
    upload_blobs(&channel, pinned.blobs).await?;
    assert_eq!(
        run_action(&channel, &pinned_digest)
            .await?
            .result
            .ok_or("no result")?
            .exit_code,
        0
    );
    assert_eq!(cached_result(&channel, &pinned_digest).await?.exit_code, 0);

    let forged = ActionCacheClient::new(channel.clone())
        .update_action_result(UpdateActionResultRequest {
            action_digest: Some(pinned_digest.clone()),
            action_result: Some(ActionResult::default()),
            ..Default::default()
        })
        .await
        .expect_err("a client must not write the result of a pinned action");
    assert_eq!(forged.code(), Code::PermissionDenied);

    let dropped = build_action_platforms(
        Some(&[
            ("ISA", "x86-64"),
            (gang_types::property::ACTION_ENVIRONMENT, "host:other"),
        ]),
        &[("ISA", "x86-64")],
        &[],
    )?;
    let dropped_digest = dropped.digest.clone();
    upload_blobs(&channel, dropped.blobs).await?;
    let status = ExecutionClient::new(channel)
        .execute(ExecuteRequest {
            instance_name: String::new(),
            skip_cache_lookup: true,
            action_digest: Some(dropped_digest),
            ..Default::default()
        })
        .await
        .expect_err("an action and a command that disagree on the pin are refused");
    assert_eq!(status.code(), Code::InvalidArgument);
    Ok(())
}

/// A pin on a rootfs nothing serves is refused with a precondition naming what is served and
/// the fix, never queued; missing pins and the retired v0.4.10 label are invalid arguments; and
/// valid pinned actions execute and disallow client `ActionCache` writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pin_nothing_serves_is_a_precondition_and_unpinned_or_legacy_actions_are_refused()
-> TestResult {
    let scratch = tempfile::tempdir()?;
    let mut harness = Harness::start().await?;
    harness.add_worker(WorkerPaths::new(scratch.path(), "worker"), default_fleet()?)?;
    let channel = public_channel(harness.public_port).await?;

    let retired = build_action(&[
        ("ISA", "x86-64"),
        (gang_types::property::ACTION_ENVIRONMENT, "host:retired"),
    ])?;
    upload_blobs(&channel, retired.blobs).await?;
    let status = ExecutionClient::new(channel.clone())
        .execute(ExecuteRequest {
            skip_cache_lookup: true,
            action_digest: Some(retired.digest),
            ..Default::default()
        })
        .await
        .expect_err("a retired rootfs is refused");
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(status.message().contains("gang setup"), "{status}");
    let detail = gang_reapi::google::rpc::Status::decode(status.details())?;
    assert!(
        detail
            .details
            .iter()
            .any(|any| any.type_url
                == <gang_reapi::google::rpc::ErrorInfo as prost::Name>::type_url())
    );

    for action in [
        build_unpinned_action(&[("ISA", "x86-64")])?,
        build_action(&[
            ("ISA", "x86-64"),
            (
                gang_types::property::ACTION_ENVIRONMENT,
                "identity-roots-v1",
            ),
        ])?,
    ] {
        upload_blobs(&channel, action.blobs).await?;
        let exec = ExecutionClient::new(channel.clone())
            .execute(ExecuteRequest {
                skip_cache_lookup: true,
                action_digest: Some(action.digest.clone()),
                ..Default::default()
            })
            .await
            .expect_err("unpinned or legacy-labeled action is refused");
        assert_eq!(exec.code(), Code::InvalidArgument);
        assert!(exec.message().contains("gang setup"), "{exec}");
        let ac = ActionCacheClient::new(channel.clone())
            .update_action_result(UpdateActionResultRequest {
                action_digest: Some(action.digest),
                action_result: Some(ActionResult::default()),
                ..Default::default()
            })
            .await
            .expect_err("ActionCache write guard rejects missing or legacy pins");
        assert_eq!(ac.code(), Code::InvalidArgument);
        assert!(ac.message().contains("gang setup"), "{ac}");
    }

    let pinned = build_action(&[
        ("ISA", "x86-64"),
        (gang_types::property::ACTION_ENVIRONMENT, "host:test"),
    ])?;
    upload_blobs(&channel, pinned.blobs).await?;
    let result = run_action(&channel, &pinned.digest).await?.result;
    assert_eq!(result.ok_or("no result")?.exit_code, 0);
    let ac = ActionCacheClient::new(channel)
        .update_action_result(UpdateActionResultRequest {
            action_digest: Some(pinned.digest),
            action_result: Some(ActionResult::default()),
            ..Default::default()
        })
        .await
        .expect_err("clients cannot write results for pinned actions");
    assert_eq!(ac.code(), Code::PermissionDenied);
    Ok(())
}

/// Reads one blob through the client listener.
#[cfg(unix)]
async fn read_blob(channel: &Channel, digest: Digest) -> Result<Vec<u8>, Box<dyn Error>> {
    let response = ContentAddressableStorageClient::new(channel.clone())
        .batch_read_blobs(BatchReadBlobsRequest {
            instance_name: String::new(),
            digests: vec![digest],
            ..Default::default()
        })
        .await?
        .into_inner();
    let blob = response
        .responses
        .into_iter()
        .next()
        .ok_or("missing blob response")?;
    let status = blob.status.ok_or("missing blob status")?;
    assert_eq!(status.code, 0, "blob read failed: {status:?}");
    Ok(blob.data.to_vec())
}

/// Verifies the serialized tree and reads the copied payload from CAS.
#[cfg(unix)]
async fn assert_symlink_tree(channel: &Channel, tree_digest: Digest) -> TestResult {
    let tree = Tree::decode(read_blob(channel, tree_digest).await?.as_slice())?;
    let root = tree.root.ok_or("tree has no root")?;
    assert_eq!(root.files.len(), 1);
    assert_eq!(root.files[0].name, "payload");
    let payload = root.files[0]
        .digest
        .clone()
        .ok_or("payload has no digest")?;
    assert_eq!(payload, digest_of(HELLO)?);
    assert_eq!(read_blob(channel, payload).await?, HELLO);
    assert!(root.symlinks.is_empty());
    assert_eq!(root.directories.len(), 1);
    assert_eq!(root.directories[0].name, "nested");
    let nested_digest = root.directories[0]
        .digest
        .as_ref()
        .ok_or("nested has no digest")?;
    let nested = tree
        .children
        .iter()
        .find(|child| {
            digest_of(&child.encode_to_vec()).is_ok_and(|digest| &digest == nested_digest)
        })
        .ok_or("the tree does not hold the nested directory")?;
    assert!(nested.files.is_empty());
    assert!(nested.directories.is_empty());
    let targets: std::collections::BTreeMap<_, _> = nested
        .symlinks
        .iter()
        .map(|link| (link.name.as_str(), link.target.as_str()))
        .collect();
    assert_eq!(nested.symlinks.len(), 5);
    assert_eq!(
        targets,
        [
            ("absolute-dangling", "../missing"),
            ("absolute-external", "/outside-action-root"),
            ("absolute-internal", "../payload"),
            ("absolute-lexical", "../payload"),
            ("relative", "../payload"),
        ]
        .into_iter()
        .collect()
    );
    Ok(())
}

#[cfg(unix)]
async fn assert_absolute_internal_output_symlinks_are_rebased(paths: WorkerPaths) -> TestResult {
    let flow: Result<TestResult, _> = tokio::time::timeout(FLOW_TIMEOUT, async {
        let mut harness = Harness::start().await?;
        harness.add_worker(paths, default_fleet()?)?;
        let channel = public_channel(harness.public_port).await?;
        let action = build_action_with(&[("ISA", "x86-64")], &[(SYMLINK_OUTPUT_ENV, "1")])?;
        upload_blobs(&channel, action.blobs).await?;
        let response = run_action(&channel, &action.digest).await?;
        let status = response.status.ok_or("the response carries no status")?;
        assert_eq!(status.code, 0, "action failed: {status:?}");
        let result = response
            .result
            .ok_or("the response carries no action result")?;
        assert_eq!(result.exit_code, 0);
        assert_eq!(output_digest(&result)?, Some(&digest_of(HELLO)?));
        assert_eq!(result.output_directories.len(), 1);
        let output = &result.output_directories[0];
        assert_eq!(output.path, SYMLINK_OUTPUT);
        let tree_digest = output
            .tree_digest
            .clone()
            .ok_or("output has no tree digest")?;
        assert_symlink_tree(&channel, tree_digest).await
    })
    .await;
    flow.map_err(|_| "timed out waiting for the symlink output action")?
}

/// Internal absolute links are rebased relative to their containing output directory.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn absolute_internal_output_symlinks_are_rebased_from_their_parent() -> TestResult {
    let scratch = tempfile::tempdir()?;
    assert_absolute_internal_output_symlinks_are_rebased(WorkerPaths::new(scratch.path(), "worker"))
        .await
}

/// A symlinked work root does not prevent internal absolute links from being rebased.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn absolute_internal_output_symlinks_are_rebased_through_a_symlinked_work_root() -> TestResult
{
    let scratch = tempfile::tempdir()?;
    let physical = scratch.path().join("physical");
    std::fs::create_dir(&physical)?;
    let alias = scratch.path().join("alias");
    std::os::unix::fs::symlink(physical.canonicalize()?, &alias)?;
    assert_absolute_internal_output_symlinks_are_rebased(WorkerPaths::new(&alias, "worker")).await
}

/// A worker-marked action still runs the ordinary entrypoint and produces its output.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_persistent_worker_marked_action_runs_the_entrypoint() -> TestResult {
    let flow: Result<TestResult, _> = tokio::time::timeout(FLOW_TIMEOUT, async {
        let scratch = tempfile::tempdir()?;
        let mut harness = Harness::start().await?;
        harness.add_worker(WorkerPaths::new(scratch.path(), "worker"), default_fleet()?)?;
        let channel = public_channel(harness.public_port).await?;
        let action = build_action(&[("ISA", "x86-64"), ("supports-workers", "1")])?;
        upload_blobs(&channel, action.blobs).await?;

        let response = run_action(&channel, &action.digest).await?;
        let result = response
            .result
            .ok_or("the response carries no action result")?;
        assert_eq!(result.exit_code, 0);
        assert_eq!(output_digest(&result)?, Some(&digest_of(HELLO)?));
        Ok(())
    })
    .await;
    flow.map_err(|_| "timed out waiting for the worker-marked action")?
}

/// Stopping a worker kills the complete action process group and removes its directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopping_a_worker_ends_every_process_of_a_running_action() -> TestResult {
    let scratch = tempfile::tempdir()?;
    let paths = WorkerPaths::new(scratch.path(), "worker");
    let mut harness = Harness::start().await?;
    harness.add_worker(paths.clone(), default_fleet()?)?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let address = listener.local_addr()?.to_string();
    let action = build_action_with(&[("ISA", "x86-64")], &[(GROUP_HOLD_ENV, &address)])?;
    let channel = public_channel(harness.public_port).await?;
    upload_blobs(&channel, action.blobs).await?;
    let _operations = ExecutionClient::new(channel)
        .execute(ExecuteRequest {
            instance_name: String::new(),
            skip_cache_lookup: true,
            action_digest: Some(action.digest),
            ..Default::default()
        })
        .await?
        .into_inner();
    let (mut first, _) = tokio::time::timeout(Duration::from_secs(20), listener.accept()).await??;
    let (mut second, _) =
        tokio::time::timeout(Duration::from_secs(20), listener.accept()).await??;
    let worker = harness.workers.pop().ok_or("missing worker")?;
    worker
        .stop
        .send(())
        .map_err(|()| "worker stopped before shutdown")?;
    worker.task.await??;
    for stream in [&mut first, &mut second] {
        let mut byte = [0];
        match stream.read(&mut byte).await {
            Ok(0) => {}
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            result => return Err(format!("action process still sent data: {result:?}").into()),
        }
    }
    assert_work_directory_drained(&paths.work)?;
    Ok(())
}

/// Asserts that `work` holds no attempt directories and that reserved directories
/// (`.graveyard`, `.side_channels`) are empty once the worker stops.
fn assert_work_directory_drained(work: &Path) -> TestResult {
    for entry in std::fs::read_dir(work)? {
        let entry = entry?;
        let name = entry.file_name();
        assert!(
            name == ".side_channels" || name == ".graveyard",
            "unexpected leftover entry in work directory: {}",
            name.display()
        );
        assert_eq!(
            std::fs::read_dir(entry.path())?.count(),
            0,
            "reserved directory {} is not empty after worker stop",
            name.display()
        );
    }
    Ok(())
}

/// The native engine excludes its worker's process group when signalling action members.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_kill_never_reaches_the_workers_process_group() -> TestResult {
    let scratch = tempfile::tempdir()?;
    let paths = WorkerPaths::new(scratch.path(), "worker");
    let mut harness = Harness::start().await?;
    harness.add_worker(paths, default_fleet()?)?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let address = listener.local_addr()?.to_string();
    let action = build_action_with(&[("ISA", "x86-64")], &[(GROUP_LEAVE_ENV, &address)])?;
    let channel = public_channel(harness.public_port).await?;
    upload_blobs(&channel, action.blobs).await?;
    let _operations = ExecutionClient::new(channel)
        .execute(ExecuteRequest {
            instance_name: String::new(),
            skip_cache_lookup: true,
            action_digest: Some(action.digest),
            ..Default::default()
        })
        .await?
        .into_inner();
    // Both the child's hold connection and the helper's transition acknowledgement must arrive.
    let (_first, _) = tokio::time::timeout(Duration::from_secs(20), listener.accept()).await??;
    let (_second, _) = tokio::time::timeout(Duration::from_secs(20), listener.accept()).await??;
    let worker = harness.workers.pop().ok_or("missing worker")?;
    worker
        .stop
        .send(())
        .map_err(|()| "worker stopped before shutdown")?;
    let (mut result, _) =
        tokio::time::timeout(Duration::from_secs(20), listener.accept()).await??;
    let mut byte = [0];
    result.read_exact(&mut byte).await?;
    assert_eq!(&byte, b"k", "helper did not report a signalled child");
    worker.task.await??;
    Ok(())
}

/// A client-requested 26,864 KiB reservation is raised to the default memory floor before dispatch.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subfloor_request_runs_with_the_default_memory_floor() -> TestResult {
    tokio::time::timeout(Duration::from_secs(30), async {
        let scratch = tempfile::tempdir()?;
        let mut harness = Harness::start().await?;
        harness.add_worker(WorkerPaths::new(scratch.path(), "worker"), default_fleet()?)?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?.to_string();
        let action = build_action_with(
            &[("ISA", "x86-64"), ("memory_kb", "26864")],
            &[(MEMORY_ENV, &address)],
        )?;
        let channel = public_channel(harness.public_port).await?;
        upload_blobs(&channel, action.blobs).await?;
        let execution = run_action(&channel, &action.digest);
        tokio::pin!(execution);

        let (stream, _) = tokio::select! {
            accepted = listener.accept() => accepted?,
            response = &mut execution => {
                response?;
                return Err("action completed before the memory helper connected".into());
            }
        };
        let mut stream = BufReader::new(stream);
        let mut reservation = String::new();
        stream.read_line(&mut reservation).await?;
        assert_eq!(reservation.trim(), "65536");
        drop(stream);

        let response = execution.await?;
        let result = response
            .result
            .ok_or("the response carries no action result")?;
        assert_eq!(result.exit_code, 0);
        assert_eq!(output_digest(&result)?, Some(&digest_of(HELLO)?));
        Ok::<(), Box<dyn Error>>(())
    })
    .await?
}

/// An upload error after a memory kill must not hide the kill from the retry scheduler.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_memory_kill_survives_an_output_upload_error() -> TestResult {
    tokio::time::timeout(Duration::from_secs(30), async {
        let scratch = tempfile::tempdir()?;
        let mut harness = Harness::start_configured(
            vec![default_fleet()?],
            TestGate::allow(),
            Vec::new(),
            gang_config::ActionsConfig {
                memory: gang_config::MemoryTuning {
                    enforcement: gang_config::MemoryEnforcement::Soft,
                    ..Default::default()
                },
                ..Default::default()
            },
            gang_config::WorkerConfig::default(),
        )
        .await?;
        harness.add_worker(WorkerPaths::new(scratch.path(), "worker"), default_fleet()?)?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?.to_string();
        let action = build_action_with(
            &[("ISA", "x86-64"), ("memory_kb", "65536")],
            &[(MEMORY_ENV, &address), (MEMORY_INVALID_OUTPUT_ENV, "1")],
        )?;
        let channel = public_channel(harness.public_port).await?;
        upload_blobs(&channel, action.blobs).await?;
        let execution = run_action(&channel, &action.digest);
        tokio::pin!(execution);

        let (first, _) = tokio::select! {
            accepted = listener.accept() => accepted?,
            response = &mut execution => {
                response?;
                return Err("action completed before the first helper connected".into());
            }
        };
        let mut first = BufReader::new(first);
        let mut reservation = String::new();
        tokio::select! {
            read = first.read_line(&mut reservation) => { read?; }
            response = &mut execution => {
                response?;
                return Err("action completed before the first reservation".into());
            }
        }
        assert_eq!(reservation.trim(), "65536");
        let mut byte = [0];
        let closed = tokio::select! {
            read = first.read(&mut byte) => read,
            response = &mut execution => {
                response?;
                return Err("action completed before the first helper was killed".into());
            }
        };
        match closed {
            Ok(0) => {}
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            result => {
                return Err(
                    format!("first helper did not close its connection: {result:?}").into(),
                );
            }
        }

        let (second, _) = tokio::select! {
            accepted = listener.accept() => accepted?,
            response = &mut execution => {
                response?;
                return Err("action completed before the retry connected".into());
            }
        };
        let mut second = BufReader::new(second);
        reservation.clear();
        tokio::select! {
            read = second.read_line(&mut reservation) => { read?; }
            response = &mut execution => {
                response?;
                return Err("action completed before the retry reservation".into());
            }
        }
        assert_eq!(reservation.trim(), "131072");
        drop(second);

        let response = execution.await?;
        let result = response
            .result
            .ok_or("the response carries no action result")?;
        assert_eq!(result.exit_code, 0);
        assert_eq!(output_digest(&result)?, Some(&digest_of(HELLO)?));
        Ok::<(), Box<dyn Error>>(())
    })
    .await?
}

/// Upload failures from normally completed actions remain errors.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_upload_error_is_not_a_successful_action() -> TestResult {
    tokio::time::timeout(Duration::from_secs(30), async {
        let scratch = tempfile::tempdir()?;
        let mut harness = Harness::start_configured(
            vec![default_fleet()?],
            TestGate::allow(),
            Vec::new(),
            gang_config::ActionsConfig {
                max_job_retries: NonZeroU32::MIN,
                ..Default::default()
            },
            gang_config::WorkerConfig::default(),
        )
        .await?;
        harness.add_worker(WorkerPaths::new(scratch.path(), "worker"), default_fleet()?)?;
        let channel = public_channel(harness.public_port).await?;
        for exit in ["0", "7"] {
            let action =
                build_action_with(&[("ISA", "x86-64")], &[(MEMORY_INVALID_OUTPUT_ENV, exit)])?;
            upload_blobs(&channel, action.blobs).await?;
            let response = run_action(&channel, &action.digest).await?;
            let status = response.status.ok_or("upload failure has no status")?;
            assert_ne!(status.code, 0, "exit {exit}: upload failure returned OK");
            let message = status.message;
            assert!(
                message.contains("invalid symlink target") || message.contains("not valid UTF-8"),
                "exit {exit}: expected an invalid symlink upload error, got {message}"
            );
            assert!(
                response.result.as_ref().is_none_or(|result| {
                    !result
                        .output_files
                        .iter()
                        .any(|file| file.path == OUTPUT_NAME)
                }),
                "exit {exit}: upload failure returned the output file"
            );
        }
        Ok::<(), Box<dyn Error>>(())
    })
    .await?
}

/// A worker's disk refusal holds it until its next keepalive and requeues the action, which is
/// then offered again however often it was refused: a refusal spends none of the retry allowance.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_disk_refusal_requeues_without_spending_an_attempt() -> TestResult {
    let waiting_for = Cell::new("server promotion");
    Box::pin(within_flow_timeout(&waiting_for, async {
        let server = WorkerServer::start().await?;
        let channel = server.channel().await?;
        waiting_for.set("worker registration");
        let mut connection = WorkerConnection::connect(&server.worker).await?;
        let (mut worker, id) = register_worker(
            &mut connection,
            worker_registration(&server.properties, "disk-refusal-worker", 1)?,
        )
        .await?;
        let (digest, response) =
            submit_wire_action(&channel, build_action(&[("ISA", "x86-64")])?).await?;
        // One refusal more than the retries an action has, so that a refusal counted as a retry
        // fails the action instead of offering it again.
        let refusals = gang_config::ActionsConfig::default().max_job_retries.get() + 1;
        let mut offered = HashSet::new();
        for _ in 0..refusals {
            waiting_for.set("the action to be offered");
            let assign = wire_dispatch(&mut worker, &digest).await?;
            assert!(
                offered.insert(assign.attempt.clone()),
                "attempt {} was offered twice",
                assign.attempt
            );
            worker.send(worker_wire::worker_message::Kind::Decline(
                worker_wire::Decline {
                    attempt: assign.attempt,
                    reason: worker_wire::DeclineReason::DiskShortage as i32,
                    free_bytes: 0,
                },
            ))?;
            waiting_for.set("the scheduler to hold the worker and requeue the refused action");
            await_disk_hold(&server, &id).await?;
            wire_keepalive(&mut worker, None)?;
        }
        waiting_for.set("the action to be offered after its last refusal");
        let assign = wire_dispatch(&mut worker, &digest).await?;
        wire_accept(&mut worker, &assign.attempt)?;
        wire_complete(&mut worker, &id, &assign)?;
        waiting_for.set("the action's result");
        let response = await_response(response).await?;
        assert_eq!(response.status.as_ref().map(|status| status.code), Some(0));
        assert_eq!(
            response
                .result
                .ok_or("the action has no result after its refusals")?
                .exit_code,
            0
        );
        Ok(())
    }))
    .await
}

/// An action exceeding every fleet's disk declaration is rejected without waiting for a worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_action_no_fleet_accepts_is_refused_when_submitted() -> TestResult {
    let harness = Harness::start().await?;
    let channel = public_channel(harness.public_port).await?;
    let disk_kb = (FLEET_DISK / 1024 + 1).to_string();
    let action = build_action(&[("disk_kb", &disk_kb)])?;
    upload_blobs(&channel, action.blobs).await?;

    let status = ExecutionClient::new(channel)
        .execute(ExecuteRequest {
            instance_name: String::new(),
            skip_cache_lookup: true,
            action_digest: Some(action.digest),
            ..Default::default()
        })
        .await
        .expect_err("an unplaceable action must be refused");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(status.message().contains("no fleet accepts this action"));
    assert!(status.message().contains("disk_kb"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn network_grant_is_required_and_unknown_properties_are_refused() -> TestResult {
    let harness = Harness::start().await?;
    let channel = public_channel(harness.public_port).await?;
    for (key, value) in [("network", "requested"), ("unknown-property", "value")] {
        let action = build_action(&[(key, value)])?;
        upload_blobs(&channel, action.blobs).await?;
        let status = ExecutionClient::new(channel.clone())
            .execute(ExecuteRequest {
                skip_cache_lookup: true,
                action_digest: Some(action.digest),
                ..Default::default()
            })
            .await
            .expect_err("ungranted or unknown property must be refused");
        assert_eq!(status.code(), Code::InvalidArgument);
        assert!(status.message().contains(key), "{}", status.message());
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn network_request_runs_on_granted_fleet() -> TestResult {
    let scratch = tempfile::tempdir()?;
    let mut policy = gang_types::FleetActionPolicy::default();
    policy.grants.insert(gang_types::Capability::Network);
    let fleet = FleetProperties::new(
        &FleetName::try_new(DEFAULT_FLEET)?,
        Isa::X86_64,
        &SANDBOX,
        &"host:test".parse()?,
        Resources {
            vcpus: WORKER_VCPUS,
            memory: Bytes::new(WORKER_MEMORY),
            disk: Bytes::new(FLEET_DISK),
        },
        &policy,
        [],
    );
    let mut harness =
        Harness::start_with(vec![fleet.clone()], TestGate::allow(), Vec::new()).await?;
    harness.add_worker(WorkerPaths::new(scratch.path(), "worker"), fleet)?;
    let channel = public_channel(harness.public_port).await?;
    let action = build_action(&[("network", "requested")])?;
    upload_blobs(&channel, action.blobs).await?;
    let response = tokio::time::timeout(
        Duration::from_secs(30),
        run_action(&channel, &action.digest),
    )
    .await??;
    assert_eq!(response.result.ok_or("missing result")?.exit_code, 0);
    Ok(())
}

#[cfg(target_os = "linux")]
fn spoofed_platform_cases() -> [PlatformCase<'static>; 4] {
    [
        (
            Some(&[
                ("cpu_count", "2"),
                ("memory_kb", "16384"),
                ("network", "requested"),
            ]),
            &[("cpu_count", "3")],
            "2",
            "requested",
        ),
        (
            None,
            &[
                ("cpu_count", "3"),
                ("memory_kb", "16384"),
                ("network", "not-requested"),
            ],
            "3",
            "<absent>",
        ),
        (
            Some(&[]),
            &[("cpu_count", "3"), ("memory_kb", "16384")],
            "3",
            "<absent>",
        ),
        (
            Some(&[
                ("cpu_count", "2"),
                ("memory_kb", "16384"),
                ("network", "requested"),
                ("gang_action_environment", "host:test"),
            ]),
            &[("gang_action_environment", "host:test")],
            "2",
            "requested",
        ),
    ]
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reserved_environment_and_platform_authority_survive_client_spoofing() -> TestResult {
    for actions in [
        gang_config::ActionsConfig::default(),
        gang_config::ActionsConfig {
            memory: gang_config::MemoryTuning {
                enforcement: gang_config::MemoryEnforcement::Soft,
                ..Default::default()
            },
            ..Default::default()
        },
    ] {
        let scratch = tempfile::tempdir()?;
        let mut policy = gang_types::FleetActionPolicy::default();
        policy.grants.insert(gang_types::Capability::Network);
        let fleet = FleetProperties::new(
            &FleetName::try_new(DEFAULT_FLEET)?,
            Isa::X86_64,
            &SANDBOX,
            &"host:test".parse()?,
            Resources {
                vcpus: WORKER_VCPUS,
                memory: Bytes::new(WORKER_MEMORY),
                disk: Bytes::new(FLEET_DISK),
            },
            &policy,
            [],
        );
        let mut harness = Harness::start_configured(
            vec![fleet.clone()],
            TestGate::allow(),
            Vec::new(),
            actions,
            gang_config::WorkerConfig::default(),
        )
        .await?;
        harness.add_worker(WorkerPaths::new(scratch.path(), "worker"), fleet)?;
        let channel = public_channel(harness.public_port).await?;
        // The 16 MiB request is raised to the configured minimum before dispatch.
        let memory = harness
            .actions
            .memory
            .min_reservation
            .as_units()
            .to_string();
        for (action_platform, command_platform, cpu, network) in spoofed_platform_cases() {
            let env = [
                ("GANG_NETWORK", "spoofed"),
                ("GANG_CPU_COUNT", "spoofed"),
                ("GANG_MEMORY_KB", "spoofed"),
                ("GANG_TEST_EXPECT_MEMORY", memory.as_str()),
                ("GANG_SIDE_CHANNEL_FILE", "spoofed"),
                ("GANG_TEST_EXPECT_NETWORK", network),
                ("GANG_TEST_EXPECT_CPU", cpu),
                ("GANG_TEST_EXPECT_SIDE_CHANNEL", "1"),
            ];
            let action = build_action_platforms(action_platform, command_platform, &env)?;
            upload_blobs(&channel, action.blobs).await?;
            let result = tokio::time::timeout(
                Duration::from_secs(30),
                run_action(&channel, &action.digest),
            )
            .await??;
            assert_eq!(
                result.result.ok_or("missing result")?.exit_code,
                0,
                "action platform {action_platform:?}, command platform {command_platform:?}",
            );
        }
    }
    Ok(())
}

/// A queued action is a candidate of exactly the fleets that fit it, and a worker of one of those
/// fleets registers under that fleet's name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_action_is_queued_for_the_fleets_that_fit_it() -> TestResult {
    let scratch = tempfile::tempdir()?;
    let small = fleet(SMALL_FLEET, Isa::X86_64, SMALL_VCPUS, SMALL_MEMORY)?;
    let large = fleet(LARGE_FLEET, Isa::X86_64, LARGE_VCPUS, LARGE_MEMORY)?;
    let large_name = FleetName::try_new(LARGE_FLEET)?;
    let mut harness =
        Harness::start_with(vec![small, large.clone()], TestGate::allow(), Vec::new()).await?;

    let channel = public_channel(harness.public_port).await?;
    let action = build_action(&[("cpu_count", "4")])?;
    upload_blobs(&channel, action.blobs).await?;
    let mut operations = ExecutionClient::new(channel)
        .execute(ExecuteRequest {
            instance_name: String::new(),
            skip_cache_lookup: true,
            action_digest: Some(action.digest),
            ..Default::default()
        })
        .await?
        .into_inner();
    // The first operation is the action's state once the scheduler has queued it, so the
    // snapshot lists the action after it.
    let first = operations
        .message()
        .await?
        .ok_or("the operation stream ended before the action was queued")?;
    assert!(!first.done);
    // Only the large fleet has the four vCPUs the action asks for.
    let snapshot = read_snapshot(&harness).await?;
    let queued = snapshot
        .queued
        .first()
        .ok_or("the snapshot lists no queued action")?;
    assert_eq!(queued.candidates, FleetSet::try_from_indices([1])?);

    harness.add_worker(WorkerPaths::new(scratch.path(), "worker"), large)?;
    // The action completes on the large fleet's worker, so that worker has registered.
    await_response(operations).await?;
    let snapshot = read_snapshot(&harness).await?;
    assert_eq!(sole_worker(&snapshot)?.fleet, large_name);
    Ok(())
}

/// The controller applies its configured minimum to a smaller requested reservation, end to end
/// from the configuration to the queued action.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reservation_below_the_minimum_is_queued_at_the_minimum() -> TestResult {
    let harness = Harness::start_configured(
        vec![default_fleet()?],
        TestGate::allow(),
        Vec::new(),
        gang_config::ActionsConfig {
            memory: gang_config::MemoryTuning {
                min_reservation: gang_config::MinReservation::from_units(16 * 1024),
                ..Default::default()
            },
            ..Default::default()
        },
        gang_config::WorkerConfig::default(),
    )
    .await?;
    let channel = public_channel(harness.public_port).await?;
    let action = build_action(&[("memory_kb", "252")])?;
    upload_blobs(&channel, action.blobs).await?;
    let mut operations = ExecutionClient::new(channel)
        .execute(ExecuteRequest {
            instance_name: String::new(),
            skip_cache_lookup: true,
            action_digest: Some(action.digest),
            ..Default::default()
        })
        .await?
        .into_inner();
    let first = operations
        .message()
        .await?
        .ok_or("the operation stream ended before the action was queued")?;
    assert!(!first.done);
    let snapshot = read_snapshot(&harness).await?;
    let queued = snapshot
        .queued
        .first()
        .ok_or("the snapshot lists no queued action")?;
    assert_eq!(queued.resources.memory, Bytes::mib(16));
    Ok(())
}

/// The Gang API answers on the public listener only. The worker router has no API fallback; tonic
/// answers its unmatched paths with an empty gRPC UNIMPLEMENTED response, so the API body is absent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_gang_api_is_served_on_the_public_listener_only() -> TestResult {
    let harness = Harness::start().await?;
    let (status, body) = http_get(harness.public_port, "/v1/server-info").await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], b"api");
    let (status, body) = http_get(harness.worker_port, "/v1/server-info").await?;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.is_empty(),
        "the worker listener must not serve the Gang API"
    );
    Ok(())
}

/// The public listener negotiates HTTP/1.1 as well as HTTP/2, and the Gang API answers HTTP/1.1
/// requests there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_gang_api_answers_http1_requests_on_the_public_listener() -> TestResult {
    let harness = Harness::start().await?;
    let (status, body) = http1_get(harness.public_port, "/v1/server-info").await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], b"api");
    Ok(())
}

/// The worker listener serves HTTP/2 only, so an HTTP/1.1 request to it fails or gets no
/// successful response.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_worker_listener_does_not_answer_http1_requests() -> TestResult {
    let harness = Harness::start().await?;
    let result = http1_get(harness.worker_port, "/v1/server-info").await;
    assert!(
        !matches!(result, Ok((status, _)) if status.is_success()),
        "the worker listener must not answer HTTP/1.1 requests successfully"
    );
    Ok(())
}

/// The worker listener does not serve `Execute`: a call to it fails as unimplemented, and no action
/// is queued or completed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_worker_listener_does_not_serve_execute() -> TestResult {
    let harness = Harness::start().await?;
    let status = ExecutionClient::new(worker_channel(harness.worker_port).await?)
        .execute(ExecuteRequest {
            instance_name: String::new(),
            ..Default::default()
        })
        .await
        .err()
        .ok_or("the worker listener served Execute")?;
    assert_eq!(status.code(), Code::Unimplemented);

    let snapshot = read_snapshot(&harness).await?;
    assert!(snapshot.queued.is_empty());
    assert_eq!(snapshot.completed, 0);
    Ok(())
}

/// A gate that refuses a request fails the call with the status its rejection maps to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusing_gate_fails_grpc_calls_on_the_public_listener() -> TestResult {
    let refusals = [
        (Rejection::InvalidProof, Code::Unauthenticated),
        (Rejection::PolicyDenied, Code::PermissionDenied),
        (Rejection::PrincipalRevoked, Code::PermissionDenied),
    ];
    for (rejection, code) in refusals {
        let harness = Harness::start_with(
            vec![default_fleet()?],
            TestGate::deny(rejection),
            Vec::new(),
        )
        .await?;
        let status = CapabilitiesClient::new(public_channel(harness.public_port).await?)
            .get_capabilities(GetCapabilitiesRequest {
                instance_name: String::new(),
            })
            .await
            .err()
            .ok_or("the refused call succeeded")?;
        assert_eq!(status.code(), code);
    }
    Ok(())
}

/// The gate sees the peer of the connection each request arrived on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_gate_sees_the_peer_of_each_connection() -> TestResult {
    let first = Peer {
        certificate: Some(CertSerial::try_new("01")?),
        ..Peer::default()
    };
    let second = Peer {
        certificate: Some(CertSerial::try_new("02")?),
        ..Peer::default()
    };
    let gate = TestGate::allow();
    let harness = Harness::start_with(
        vec![default_fleet()?],
        gate.clone(),
        vec![first.clone(), second.clone()],
    )
    .await?;
    // Each call opens its own connection and completes before the next one starts, so the
    // connections are accepted, and their peers assigned, in this order.
    plain_capabilities(harness.public_port).await?;
    plain_capabilities(harness.public_port).await?;
    assert_eq!(gate.seen(), vec![first, second]);
    Ok(())
}

struct WorkerDeployment;

impl gang_server::Stack for WorkerDeployment {
    type Signer = gang_testkit::TestSigner;
    type Clock = gang_clock::TestClock;
    type Repository = gang_testkit::FakeRepository;
    type Identity = UnusedWorkerIdentity;
    type Clients = WorkerAnonymous;
    type Workers = WorkerAnonymous;
}

impl gang_server::Deployment for WorkerDeployment {
    type Provisioner = gang_testkit::FakeProvisioner;
    type Cache = gang_testkit::FakeCache;
    type Scheduler = Arc<Engine>;
    type Listener = WorkerMemoryListener;
    type Plugins = gang_testkit::TestPlugins;
}

struct UnusedWorkerIdentity;

impl gang_spi::ProofVerifierPort for UnusedWorkerIdentity {
    async fn verify(&self, _: &gang_types::Proof) -> Result<Principal, PortError> {
        Err(PortError::Unsupported {
            operation: "verify",
        })
    }
}

impl gang_spi::LoginPort for UnusedWorkerIdentity {
    fn login(&self) -> gang_spi::LoginSupport {
        gang_spi::LoginSupport::Unsupported
    }
}

struct WorkerAnonymous(Arc<Identity>);

impl gang_spi::AuthenticationPort for WorkerAnonymous {
    fn scheme(&self) -> gang_spi::Scheme {
        gang_spi::Scheme::None
    }

    fn capabilities(&self) -> gang_spi::Capabilities {
        gang_spi::Capabilities::default()
    }

    fn client_certificates(&self) -> gang_spi::ClientCertificates {
        gang_spi::ClientCertificates::Never
    }

    async fn authenticate<H: gang_spi::AuthenticationVerifier>(
        &self,
        _: &H,
        _: &gang_spi::Evidence<'_>,
    ) -> Result<Option<Authenticated>, PortError> {
        Ok(Some(Authenticated {
            identity: Arc::clone(&self.0),
            valid_until: None,
        }))
    }
}

impl gang_spi::CredentialLifecyclePort for WorkerAnonymous {}

fn worker_server_settings(
    port: u16,
    worker: &gang_config::WorkerConfig,
) -> Result<gang_server::ServerSettings, Box<dyn Error>> {
    let actions = Arc::new(gang_config::ActionsConfig {
        kill_grace: NonZeroDuration::from_secs(7),
        ..gang_config::ActionsConfig::default()
    });
    let attempt_budget = worker.attempt_budget(actions.timeout);
    Ok(gang_server::ServerSettings {
        actions,
        scaling: Arc::new(gang_config::ScalingConfig::default()),
        proxy_protocol: None,
        leadership: gang_config::LeadershipConfig::default(),
        worker_lifecycle: gang_config::WorkerLifecycleConfig::default(),
        attempt_budget,
        stop_timeout: NonZeroDuration::from_secs(2460),
        revocation_refresh_interval: NonZeroDuration::from_secs(1),
        poll_interval: NonZeroDuration::from_secs(1),
        client_action_timeout: NonZeroDuration::from_mins(1),
        default_isa: Isa::X86_64,
        endpoint: gang_server::PublicEndpoint::try_new(
            format!("http://127.0.0.1:{port}").parse()?,
        )?,
        transport: gang_server::TransportSettings::Plaintext,
        roles: Vec::new(),
        limits: gang_server::RequestLimits {
            max_request_size: 64 * 1024,
            request_timeout: NonZeroDuration::from_secs(30),
        },
        rate_limit: gang_config::RateLimitConfig::default(),
        principal_seen_interval: NonZeroDuration::from_mins(1),
        max_tracked_principals: NonZeroUsize::new(10_000).ok_or("nonzero principal limit")?,
        accept_error_backoff: NonZeroDuration::from_millis(100),
        health_max_connections: NonZeroUsize::new(64).ok_or("nonzero health limit")?,
        health_max_header_size: 8 * 1024,
        dashboard: gang_config::DashboardConfig::default(),
        builds: gang_config::BuildsConfig::default(),
        login: None,
        provisioner: "test".into(),
    })
}

struct WorkerMemoryListener {
    dials: tokio::sync::mpsc::UnboundedReceiver<tokio::io::DuplexStream>,
    accepted: u32,
}

impl gang_tls::Listener for WorkerMemoryListener {
    type Io = tokio::io::DuplexStream;
    type Addr = u32;

    async fn accept(&mut self) -> std::io::Result<(Self::Io, Self::Addr)> {
        match self.dials.recv().await {
            Some(stream) => {
                self.accepted += 1;
                Ok((stream, self.accepted))
            }
            None => std::future::pending().await,
        }
    }
}

#[derive(Clone)]
struct WorkerMemoryDialer(tokio::sync::mpsc::UnboundedSender<tokio::io::DuplexStream>);

impl WorkerMemoryDialer {
    fn dial(&self) -> tokio::io::DuplexStream {
        let (client, server) = tokio::io::duplex(64 * 1024);
        let _ = self.0.send(server);
        client
    }
}

fn worker_memory_listener() -> (WorkerMemoryListener, WorkerMemoryDialer) {
    let (sender, dials) = tokio::sync::mpsc::unbounded_channel();
    (
        WorkerMemoryListener { dials, accepted: 0 },
        WorkerMemoryDialer(sender),
    )
}

struct WorkerServer {
    plugin: Arc<Engine>,
    repository: gang_testkit::FakeRepository,
    clock: Arc<gang_clock::TestClock>,
    renew_interval: Duration,
    properties: FleetProperties,
    worker_config: gang_config::WorkerConfig,
    public: WorkerMemoryDialer,
    worker: WorkerMemoryDialer,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<(), gang_server::ServerError>>,
}

fn worker_fleets() -> Result<gang_config::Fleets<gang_testkit::TestPlugins>, Box<dyn Error>> {
    Ok(gang_config::Fleets::try_new(vec![
        gang_config::FleetMember {
            policy: gang_config::FleetPolicy {
                name: FleetName::try_new(DEFAULT_FLEET)?,
                isa: Isa::X86_64,
                action_environment: "host:test".parse()?,
                instances: gang_config::InstanceBounds::up_to(
                    NonZeroU32::new(4).ok_or("nonzero instance limit")?,
                ),
                vcpus_per_instance: NonZeroU32::new(4).ok_or("nonzero vCPU count")?,
                memory_per_instance: gang_types::NonZeroBytes::gib(8),
                disk_per_instance: gang_types::NonZeroBytes::gib(100),
                idle_timeout: Duration::from_secs(15),
                max_drain_wait: Duration::from_mins(1),
                boot_grace: Duration::from_secs(30),
                instance_types: [].into(),
                actions: gang_types::FleetActionPolicy::default(),
            },
            sandbox: gang_testkit::SandboxKey::Noop,
            options: gang_testkit::Opaque::default(),
        },
    ])?)
}

impl WorkerServer {
    async fn start() -> Result<Self, Box<dyn Error>> {
        Self::start_with_role(gang_config::ServerRole::Combined).await
    }

    async fn start_with_role(role: gang_config::ServerRole) -> Result<Self, Box<dyn Error>> {
        let (public_listener, public) = worker_memory_listener();
        let (worker_listener, worker) = worker_memory_listener();
        let fleets = worker_fleets()?;
        let properties = fleets.catalog().fleets()[0].clone();
        let mut native_config = config(9001)?;
        native_config.role = role;
        native_config.worker.connect_timeout = gang_config::WholeSeconds::from_units(2);
        let worker_config = native_config.worker.clone();
        let plugin = Arc::new(build_plugin(native_config)?);
        let provisioner = gang_testkit::FakeProvisioner::default();
        let convergences = gang_testkit::CallCount::new();
        let observed = convergences.clone();
        provisioner.on_converge(move || {
            observed.bump();
            Ok(())
        });
        let repository = gang_testkit::FakeRepository::default();
        let clock = Arc::new(gang_clock::TestClock::new(
            gang_clock::Timestamp::from_unix_millis(1_767_225_600_000),
        ));
        let identity = Arc::new(Identity::new(ProviderName::ANONYMOUS, Principal::ANONYMOUS));
        let parts = gang_server::Parts::<WorkerDeployment> {
            provisioner,
            fleets,
            cache: gang_testkit::FakeCache,
            signer: gang_testkit::TestSigner::authority()?,
            scheduler: Arc::clone(&plugin),
            repository: repository.clone(),
            providers: std::collections::BTreeMap::default(),
            clock: Arc::clone(&clock),
            listeners: gang_server::Listeners {
                public: public_listener,
                worker: worker_listener,
            },
            controller: gang_spi::ControllerId::new("worker-drain-controller"),
            clients: WorkerAnonymous(Arc::clone(&identity)),
            workers: WorkerAnonymous(identity),
        };
        let settings = worker_server_settings(9000, &worker_config)?;
        let renew_interval = settings.leadership.renew_interval.get();
        let server = gang_server::Server::prepare(parts, settings).await?;
        let (stop, stopped) = oneshot::channel();
        let (ready, prepared) = ControllerReady::channel();
        let task = tokio::spawn(server.run(
            async {
                let _ = stopped.await;
            },
            ready,
        ));
        let fixture = Self {
            plugin,
            repository,
            clock,
            renew_interval,
            properties,
            worker_config,
            public,
            worker,
            stop: Some(stop),
            task,
        };
        prepared.await?;
        convergences.reached(1).await;
        Ok(fixture)
    }

    fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }

    async fn channel(&self) -> Result<Channel, Box<dyn Error>> {
        let dialer = self.public.clone();
        Ok(Endpoint::from_static("http://127.0.0.1:9000")
            .connect_with_connector(tower::service_fn(move |_: http::Uri| {
                let io = dialer.dial();
                async move { Ok::<_, std::io::Error>(TokioIo::new(io)) }
            }))
            .await?)
    }
}

impl Drop for WorkerServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

use gang_reapi::leadingterm::gang::worker::v1 as worker_wire;

struct WorkerTask<T>(JoinHandle<T>);

impl<T> Drop for WorkerTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct WorkerConnection {
    sender: h2::client::SendRequest<bytes::Bytes>,
    driver: WorkerTask<Result<(), h2::Error>>,
    upstream: WorkerTask<()>,
    downstream: WorkerTask<()>,
}

struct WorkerStream {
    send: h2::SendStream<bytes::Bytes>,
    recv: h2::RecvStream,
    buffered: bytes::BytesMut,
}

impl WorkerConnection {
    async fn connect(dialer: &WorkerMemoryDialer) -> Result<Self, Box<dyn Error>> {
        let server = dialer.dial();
        let (client, proxy) = tokio::io::duplex(64 * 1024);
        let (mut server_read, mut server_write) = tokio::io::split(server);
        let (mut proxy_read, mut proxy_write) = tokio::io::split(proxy);
        let upstream = WorkerTask(tokio::spawn(async move {
            let _ = tokio::io::copy(&mut proxy_read, &mut server_write).await;
        }));
        let downstream = WorkerTask(tokio::spawn(async move {
            let _ = tokio::io::copy(&mut server_read, &mut proxy_write).await;
            std::future::pending::<()>().await;
            drop(proxy_write);
        }));
        let (sender, connection) = h2::client::handshake(client).await?;
        Ok(Self {
            sender,
            driver: WorkerTask(tokio::spawn(connection)),
            upstream,
            downstream,
        })
    }

    async fn request(
        &mut self,
        registration: worker_wire::Register,
        finish_request: bool,
    ) -> Result<(http::Response<h2::RecvStream>, h2::SendStream<bytes::Bytes>), Box<dyn Error>>
    {
        self.sender.clone().ready().await?;
        let request =
            Request::post("http://127.0.0.1:9001/leadingterm.gang.worker.v1.WorkerService/Connect")
                .header("content-type", "application/grpc")
                .header("te", "trailers")
                .body(())?;
        let (response, mut send) = self.sender.send_request(request, false)?;
        send_worker_message(
            &mut send,
            worker_wire::worker_message::Kind::Register(registration),
        )?;
        if finish_request {
            send.send_data(bytes::Bytes::new(), true)?;
        }
        Ok((response.await?, send))
    }

    async fn finish_witness(&mut self) {
        self.upstream.0.abort();
        self.downstream.0.abort();
        let _ = (&mut self.upstream.0).await;
        let _ = (&mut self.downstream.0).await;
    }
}

fn send_worker_message(
    stream: &mut h2::SendStream<bytes::Bytes>,
    kind: worker_wire::worker_message::Kind,
) -> Result<(), Box<dyn Error>> {
    use bytes::BufMut as _;
    let message = worker_wire::WorkerMessage {
        effective_max_inflight: None,
        kind: Some(kind),
    };
    let mut frame = bytes::BytesMut::with_capacity(5 + message.encoded_len());
    frame.put_u8(0);
    frame.put_u32(u32::try_from(message.encoded_len())?);
    message.encode(&mut frame)?;
    stream.send_data(frame.freeze(), false)?;
    Ok(())
}

impl WorkerStream {
    fn send(&mut self, kind: worker_wire::worker_message::Kind) -> Result<(), Box<dyn Error>> {
        send_worker_message(&mut self.send, kind)
    }

    async fn next(
        &mut self,
    ) -> Result<Option<worker_wire::controller_message::Kind>, Box<dyn Error>> {
        use bytes::Buf as _;
        loop {
            if self.buffered.len() >= 5 {
                if self.buffered[0] != 0 {
                    return Err("compressed worker response".into());
                }
                let length = u32::from_be_bytes(self.buffered[1..5].try_into()?) as usize;
                if self.buffered.len() >= 5 + length {
                    self.buffered.advance(5);
                    let frame = self.buffered.split_to(length);
                    return Ok(Some(
                        worker_wire::ControllerMessage::decode(frame.freeze())?
                            .kind
                            .ok_or("empty worker response")?,
                    ));
                }
            }
            if let Some(data) = self.recv.data().await {
                let data = data?;
                self.recv.flow_control().release_capacity(data.len())?;
                self.buffered.extend_from_slice(&data);
            } else {
                if !self.buffered.is_empty() {
                    return Err("truncated worker response".into());
                }
                let trailers = self
                    .recv
                    .trailers()
                    .await?
                    .ok_or("missing worker trailers")?;
                if trailers
                    .get("grpc-status")
                    .and_then(|value| value.to_str().ok())
                    != Some("0")
                {
                    return Err(format!("worker stream ended with {trailers:?}").into());
                }
                return Ok(None);
            }
        }
    }

    async fn directive(&mut self) -> Result<worker_wire::controller_message::Kind, Box<dyn Error>> {
        loop {
            match self
                .next()
                .await?
                .ok_or("worker stream ended unexpectedly")?
            {
                worker_wire::controller_message::Kind::SetDraining(_) => {}
                directive => return Ok(directive),
            }
        }
    }

    async fn disconnect(mut self) -> TestResult {
        assert!(matches!(
            self.directive().await?,
            worker_wire::controller_message::Kind::Rehome(_)
        ));
        let _ = self.send.send_data(bytes::Bytes::new(), true);
        assert!(self.next().await?.is_none());
        Ok(())
    }
}

fn worker_registration(
    properties: &FleetProperties,
    instance: &str,
    max: u32,
) -> Result<worker_wire::Register, Box<dyn Error>> {
    use gang_types::property;

    let cpu_millicores = properties.capacity(property::CPU_MILLICORES).unwrap_or(0);
    let memory_bytes = properties
        .capacity(property::MEMORY_KB)
        .unwrap_or(0)
        .saturating_mul(1024);
    let disk_bytes = properties
        .capacity(property::DISK_KB)
        .unwrap_or(0)
        .saturating_mul(1024);
    let ceilings = &properties.actions().resources;
    let ceiling_cpu = ceilings.cpu_count.map_or(cpu_millicores, |count| {
        u64::from(count.get()).saturating_mul(property::MILLICORES_PER_CORE)
    });
    let ceiling_mem = ceilings
        .memory
        .map_or(memory_bytes, gang_types::NonZeroBytes::as_u64);
    let ceiling_disk = ceilings
        .disk
        .map_or(disk_bytes, gang_types::NonZeroBytes::as_u64);
    let wire_properties: HashMap<String, String> = properties
        .worker_properties()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
    let environment = properties
        .get(property::ACTION_ENVIRONMENT)
        .map(|identity| worker_wire::ActionEnvironment {
            identity: identity.to_owned(),
        });

    Ok(worker_wire::Register {
        instance: InstanceId::try_new(instance)?.as_str().to_owned(),
        fleet: properties.name().to_owned(),
        gang_version: env!("CARGO_PKG_VERSION").to_owned(),
        properties: wire_properties,
        capacity: Some(worker_wire::Resources {
            cpu_millicores,
            memory_bytes,
            disk_bytes,
        }),
        ceilings: Some(worker_wire::Resources {
            cpu_millicores: ceiling_cpu,
            memory_bytes: ceiling_mem,
            disk_bytes: ceiling_disk,
        }),
        max_inflight: max,
        single_use: false,
        environment,
        retirement: false,
        admission: None,
        instance_type: gang_types::InstanceType::LOCAL.as_str().to_owned(),
    })
}

async fn register_worker(
    connection: &mut WorkerConnection,
    registration: worker_wire::Register,
) -> Result<(WorkerStream, String), Box<dyn Error>> {
    let (response, send) = connection.request(registration, false).await?;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = WorkerStream {
        send,
        recv: response.into_body(),
        buffered: bytes::BytesMut::new(),
    };
    let worker_wire::controller_message::Kind::Registered(registered) = stream.directive().await?
    else {
        return Err("first worker response was not Registered".into());
    };
    Ok((stream, registered.worker_id))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduler_role_promotes_dispatches_and_omits_public_cache() -> TestResult {
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut server = WorkerServer::start_with_role(gang_config::ServerRole::Scheduler).await?;
        let channel = server.channel().await?;
        let caps = CapabilitiesClient::new(channel.clone())
            .get_capabilities(GetCapabilitiesRequest::default())
            .await?
            .into_inner();
        assert!(advertises_execution(&caps));
        assert_eq!(
            ContentAddressableStorageClient::new(channel.clone())
                .find_missing_blobs(FindMissingBlobsRequest::default())
                .await
                .expect_err("scheduler CAS")
                .code(),
            Code::Unimplemented
        );
        assert_eq!(
            ActionCacheClient::new(channel.clone())
                .get_action_result(GetActionResultRequest::default())
                .await
                .expect_err("scheduler AC")
                .code(),
            Code::Unimplemented
        );
        assert_eq!(
            gang_reapi::google::bytestream::byte_stream_client::ByteStreamClient::new(
                channel.clone()
            )
            .read(gang_reapi::google::bytestream::ReadRequest::default())
            .await
            .expect_err("scheduler ByteStream")
            .code(),
            Code::Unimplemented
        );
        let dialer = server.worker.clone();
        let cache = Endpoint::from_static("http://127.0.0.1:9001")
            .connect_with_connector(tower::service_fn(move |_: http::Uri| {
                let io = dialer.dial();
                async move { Ok::<_, std::io::Error>(TokioIo::new(io)) }
            }))
            .await?;
        let mut connection = WorkerConnection::connect(&server.worker).await?;
        let (mut worker, id) = register_worker(
            &mut connection,
            worker_registration(&server.properties, "scheduler-role-worker", 1)?,
        )
        .await?;
        let action = build_action(&[("ISA", "x86-64")])?;
        upload_blobs(&cache, action.blobs).await?;
        let operation = ExecutionClient::new(channel.clone())
            .execute(ExecuteRequest {
                action_digest: Some(action.digest.clone()),
                skip_cache_lookup: true,
                ..Default::default()
            })
            .await?
            .into_inner();
        let assigned = wire_dispatch(&mut worker, &action.digest).await?;
        wire_accept(&mut worker, &assigned.attempt)?;
        wire_complete(&mut worker, &id, &assigned)?;
        let result = await_response(operation).await?;
        assert_eq!(result.result.ok_or("execution result")?.exit_code, 0);
        drop(channel);
        drop(cache);
        server.stop();
        worker.disconnect().await?;
        drop(connection);
        // Runtime drain refreshes use the injected owner clock, not Tokio's wall clock.
        let finish = async {
            loop {
                server.clock.advance(server.renew_interval);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            stopped = &mut server.task => stopped??,
            () = finish => unreachable!("the owner clock driver runs until server shutdown"),
        }
        Ok::<(), Box<dyn Error>>(())
    })
    .await?
}

async fn submit_wire_action(
    channel: &Channel,
    action: TestAction,
) -> Result<(Digest, Streaming<Operation>), Box<dyn Error>> {
    upload_blobs(channel, action.blobs).await?;
    let digest = action.digest;
    let stream = ExecutionClient::new(channel.clone())
        .execute(ExecuteRequest {
            instance_name: String::new(),
            skip_cache_lookup: true,
            action_digest: Some(digest.clone()),
            ..Default::default()
        })
        .await?
        .into_inner();
    Ok((digest, stream))
}

async fn wire_dispatch(
    stream: &mut WorkerStream,
    digest: &Digest,
) -> Result<worker_wire::Assign, Box<dyn Error>> {
    let worker_wire::controller_message::Kind::Assign(assign) = stream.directive().await? else {
        return Err("expected Assign".into());
    };
    assert_eq!(assign.action_digest.as_ref(), Some(digest));
    Ok(assign)
}

fn wire_accept(stream: &mut WorkerStream, attempt: &str) -> TestResult {
    stream.send(worker_wire::worker_message::Kind::Accept(
        worker_wire::Accept {
            attempt: attempt.into(),
        },
    ))
}

fn wire_complete(
    stream: &mut WorkerStream,
    worker_id: &str,
    action: &worker_wire::Assign,
) -> TestResult {
    stream.send(worker_wire::worker_message::Kind::Executed(
        worker_wire::Executed {
            attempt: action.attempt.clone(),
            exit_code: 0,
            ..Default::default()
        },
    ))?;
    stream.send(worker_wire::worker_message::Kind::Completed(
        worker_wire::Completed {
            input_fetch: None,
            attempt: action.attempt.clone(),
            outcome: Some(worker_wire::completed::Outcome::Result(ActionResult {
                exit_code: 0,
                execution_metadata: Some(ExecutedActionMetadata {
                    worker: worker_id.to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        },
    ))
}

/// Sends a keepalive that reports `memory_capacity` and nothing else.
fn wire_keepalive(stream: &mut WorkerStream, memory_capacity: Option<u64>) -> TestResult {
    stream.send(worker_wire::worker_message::Kind::KeepAlive(
        worker_wire::KeepAlive {
            cache: None,
            memory_capacity,
            load: None,
            inflight: Vec::new(),
            evacuation: worker_wire::EvacuationReason::Unspecified as i32,
            admission: None,
        },
    ))
}

/// Waits until the scheduler holds `worker_id` after a disk refusal, with the action queued again.
async fn await_disk_hold(server: &WorkerServer, worker_id: &str) -> TestResult {
    loop {
        let mut snapshot = SchedulerSnapshot::default();
        server.plugin.snapshot(&mut snapshot).await?;
        let held = snapshot
            .workers
            .iter()
            .any(|worker| worker.id.to_string() == worker_id && worker.paused);
        if held && snapshot.queued.len() == 1 {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
}

async fn wire_snapshot(
    server: &WorkerServer,
    worker_id: &str,
    paused: bool,
    draining: bool,
    completed: u64,
) -> TestResult {
    let mut snapshot = SchedulerSnapshot::default();
    server.plugin.snapshot(&mut snapshot).await?;
    let index = snapshot
        .workers
        .iter()
        .position(|worker| worker.id.to_string() == worker_id)
        .ok_or("held worker missing from snapshot")?;
    let worker = &snapshot.workers[index];
    assert_eq!(worker.running_actions, 1);
    assert_eq!(worker.paused, paused);
    assert_eq!(worker.draining, draining);
    assert_eq!(snapshot.completed, completed);
    assert!(
        snapshot
            .executing
            .iter()
            .any(|action| action.worker == index)
    );
    assert!(!server.task.is_finished());
    Ok(())
}

#[derive(Clone, Copy)]
enum DrainCause {
    Voluntary,
    Shutdown,
}

struct HeldWorker {
    connection: WorkerConnection,
    stream: Option<WorkerStream>,
    response: Option<Streaming<Operation>>,
    id: String,
    action: worker_wire::Assign,
}

impl HeldWorker {
    async fn register(
        server: &WorkerServer,
        channel: &Channel,
        instance: &str,
        max: u32,
        action_tag: &str,
        waiting_for: &mut &'static str,
        dispatch_stage: &'static str,
    ) -> Result<Self, Box<dyn Error>> {
        let mut connection = WorkerConnection::connect(&server.worker).await?;
        let (mut stream, id) = register_worker(
            &mut connection,
            worker_registration(&server.properties, instance, max)?,
        )
        .await?;
        *waiting_for = dispatch_stage;
        let action = build_action_with(&[("ISA", "x86-64")], &[("WIRE_ACTION", action_tag)])?;
        let (digest, response) = submit_wire_action(channel, action).await?;
        let action = wire_dispatch(&mut stream, &digest).await?;
        wire_accept(&mut stream, &action.attempt)?;
        Ok(Self {
            connection,
            stream: Some(stream),
            response: Some(response),
            id,
            action,
        })
    }

    fn stream(&mut self) -> Result<&mut WorkerStream, Box<dyn Error>> {
        self.stream
            .as_mut()
            .ok_or_else(|| "worker stream already completed".into())
    }

    async fn complete(&mut self) -> TestResult {
        let mut stream = self
            .stream
            .take()
            .ok_or("worker stream already completed")?;
        wire_complete(&mut stream, &self.id, &self.action)?;
        let result = await_response(
            self.response
                .take()
                .ok_or("worker response already consumed")?,
        )
        .await?;
        assert_eq!(result.status.as_ref().map(|status| status.code), Some(0));
        assert_eq!(
            result.result.ok_or("held action missing result")?.exit_code,
            0
        );
        stream.disconnect().await
    }
}

struct PressureProbe {
    response: Streaming<Operation>,
}

impl PressureProbe {
    async fn pause(
        server: &WorkerServer,
        channel: &Channel,
        worker: &mut HeldWorker,
    ) -> Result<Self, Box<dyn Error>> {
        let action = build_action_with(
            &[("ISA", "x86-64"), ("memory_kb", "1024")],
            &[("WIRE_ACTION", "pressure")],
        )?;
        let (digest, response) = submit_wire_action(channel, action).await?;
        let stream = worker.stream()?;
        let pressure = wire_dispatch(stream, &digest).await?;
        assert!(
            pressure
                .platform
                .contains_key(gang_types::property::MEMORY_KB),
            "pressure dispatch missing memory reservation"
        );
        stream.send(worker_wire::worker_message::Kind::Decline(
            worker_wire::Decline {
                attempt: pressure.attempt.clone(),
                reason: worker_wire::DeclineReason::DiskShortage as i32,
                free_bytes: 0,
            },
        ))?;
        loop {
            let mut snapshot = SchedulerSnapshot::default();
            server.plugin.snapshot(&mut snapshot).await?;
            if snapshot
                .workers
                .iter()
                .any(|entry| entry.id.to_string() == worker.id && entry.paused)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        wire_snapshot(server, &worker.id, true, false, 0).await?;
        Ok(Self { response })
    }

    async fn retryable_handoff(&mut self) -> TestResult {
        loop {
            match self.response.message().await {
                Ok(Some(operation)) => {
                    assert!(!operation.done, "declined action must not complete");
                }
                Ok(None) => return Err("declined action ended without retryable status".into()),
                Err(status) => {
                    assert_eq!(status.code(), Code::Unavailable);
                    return Ok(());
                }
            }
        }
    }
}

async fn trigger_worker_drain(server: &mut WorkerServer, cause: DrainCause) -> TestResult {
    use gang_clock::Clock as _;
    use gang_spi::LeaderLeasePort as _;
    match cause {
        DrainCause::Voluntary => {
            let candidate = server
                .repository
                .register_candidate(
                    &gang_spi::ControllerId::new("worker-drain-successor"),
                    &gang_spi::ControllerHostIdentity::Persistent(InstanceId::try_new(
                        "worker-drain-successor-host",
                    )?),
                )
                .await?;
            let settings = worker_server_settings(9000, &server.worker_config)?;
            let now = server.clock.wall();
            let outcome = server
                .repository
                .acquire(
                    &candidate,
                    now,
                    gang_clock::Timestamp::UNIX_EPOCH,
                    now + settings.leadership.ttl.get(),
                    gang_spi::Takeover::Request,
                )
                .await?;
            match outcome {
                gang_spi::Acquisition::Contending(lease) => assert_eq!(
                    lease.holder,
                    gang_spi::ControllerId::new("worker-drain-controller")
                ),
                other => return Err(format!("expected contending lease, got {other:?}").into()),
            }
            server
                .clock
                .advance(settings.leadership.renew_interval.get());
        }
        DrainCause::Shutdown => server.stop(),
    }
    Ok(())
}

async fn refuse_worker_reconnect(server: &WorkerServer, worker: &mut HeldWorker) -> TestResult {
    tokio::time::timeout(Duration::from_secs(1), async {
        let (response, _send) = worker
            .connection
            .request(
                worker_registration(&server.properties, "wire-worker-1", 1)?,
                true,
            )
            .await?;
        assert_eq!(
            response
                .headers()
                .get("grpc-status")
                .and_then(|value| value.to_str().ok()),
            Some("14")
        );
        assert_eq!(
            response
                .headers()
                .get(gang_types::handover::REQUEST_NOT_STARTED_HEADER)
                .and_then(|value| value.to_str().ok()),
            Some("true")
        );
        let mut body = response.into_body();
        while let Some(data) = body.data().await {
            let data = data?;
            body.flow_control().release_capacity(data.len())?;
            assert!(data.is_empty(), "refused registration sent worker messages");
        }
        let _ = body.trailers().await?;
        (&mut worker.connection.driver.0).await??;
        Ok::<(), Box<dyn Error>>(())
    })
    .await
    .map_err(|_| "timed out waiting for reconnect refusal and GOAWAY")??;
    worker.connection.finish_witness().await;
    Ok(())
}

async fn observe_worker_keepalives(server: &WorkerServer, worker: &mut HeldWorker) -> TestResult {
    use gang_clock::Clock as _;

    let memory_capacity = server
        .properties
        .capacity(gang_types::property::MEMORY_KB)
        .map(|kb| kb.saturating_mul(1024));
    for _ in 0..3 {
        server.clock.advance(Duration::from_secs(1));
        tokio::time::advance(Duration::from_secs(1)).await;
        let expected_seen = server.clock.wall();
        wire_keepalive(worker.stream()?, memory_capacity)?;
        loop {
            let mut snapshot = SchedulerSnapshot::default();
            server.plugin.snapshot(&mut snapshot).await?;
            if snapshot
                .workers
                .iter()
                .any(|entry| entry.id.to_string() == worker.id && entry.last_seen >= expected_seen)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        wire_snapshot(server, &worker.id, false, true, 1).await?;
    }
    Ok(())
}

async fn worker_wire_drain(cause: DrainCause) -> TestResult {
    let mut waiting_for = "server promotion";
    let flow: Result<TestResult, _> = tokio::time::timeout(Duration::from_mins(2), async {
        let mut server = WorkerServer::start().await?;
        let channel = server.channel().await?;
        waiting_for = "W1 registration";
        let mut w1 = HeldWorker::register(
            &server,
            &channel,
            "wire-worker-1",
            1,
            "one",
            &mut waiting_for,
            "H1 dispatch",
        )
        .await?;
        waiting_for = "W2 registration";
        let mut w2 = HeldWorker::register(
            &server,
            &channel,
            "wire-worker-2",
            2,
            "two",
            &mut waiting_for,
            "H2 dispatch",
        )
        .await?;
        waiting_for = "pressure dispatch and pause barrier";
        let mut pressure = PressureProbe::pause(&server, &channel, &mut w2).await?;
        waiting_for = "leader drain initiation";
        trigger_worker_drain(&mut server, cause).await?;
        waiting_for = "H1 success and disconnect";
        w1.complete().await?;
        loop {
            let mut snapshot = SchedulerSnapshot::default();
            server.plugin.snapshot(&mut snapshot).await?;
            if !snapshot
                .workers
                .iter()
                .any(|worker| worker.id.to_string() == w1.id)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        wire_snapshot(&server, &w2.id, true, true, 1).await?;
        waiting_for = "declined pressure action retryable handoff";
        pressure.retryable_handoff().await?;
        waiting_for = "same-H2 reconnect refusal and GOAWAY";
        refuse_worker_reconnect(&server, &mut w1).await?;
        wire_snapshot(&server, &w2.id, true, true, 1).await?;
        waiting_for = "three keepalive receipt barriers";
        observe_worker_keepalives(&server, &mut w2).await?;
        waiting_for = "H2 success and disconnect";
        w2.complete().await?;
        if matches!(cause, DrainCause::Voluntary) {
            server.stop();
        }
        waiting_for = "server shutdown after the original engine completes";
        // Runtime drain refreshes use the injected owner clock, not Tokio's clock.
        // Keep driving that existing cadence until the real server ends its feeds.
        let finish = async {
            loop {
                server.clock.advance(server.renew_interval);
                tokio::time::advance(server.renew_interval).await;
            }
        };
        tokio::select! {
            stopped = &mut server.task => stopped??,
            () = finish => unreachable!("the owner clock driver runs until server shutdown"),
        }
        waiting_for = "W2 in-band GOAWAY after server shutdown";
        (&mut w2.connection.driver.0).await??;
        w2.connection.finish_witness().await;
        Ok(())
    })
    .await;
    match flow {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(format!("while waiting for {waiting_for}: {error}").into()),
        Err(_) => Err(format!("timed out waiting for {waiting_for}").into()),
    }
}

#[tokio::test(start_paused = true)]
async fn voluntary_drain_keeps_admitted_worker_bidi_alive() -> TestResult {
    worker_wire_drain(DrainCause::Voluntary).await
}

#[tokio::test(start_paused = true)]
async fn shutdown_drain_keeps_admitted_worker_bidi_alive() -> TestResult {
    worker_wire_drain(DrainCause::Shutdown).await
}

/// Higher numeric `ExecutionPolicy.priority` dispatches first (`200 > 100 > 0 > -10`) through
/// [`Engine`] (§10.3).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn higher_priority_actions_dispatch_first_through_engine() -> TestResult {
    tokio::time::timeout(Duration::from_secs(30), async {
        let scratch = tempfile::tempdir()?;
        let single_slot = fleet(DEFAULT_FLEET, Isa::X86_64, 1, WORKER_MEMORY)?;
        let mut harness = Harness::start_configured(
            vec![single_slot.clone()],
            TestGate::allow(),
            Vec::new(),
            gang_config::ActionsConfig::default(),
            gang_config::WorkerConfig::default(),
        )
        .await?;
        let channel = public_channel(harness.public_port).await?;

        let report_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let report_addr = report_listener.local_addr()?.to_string();

        // Submit in scrambled order before any worker connects so all four queue up.
        let submitted = [0_i32, -10, 200, 100];
        let mut streams = Vec::with_capacity(submitted.len());
        for priority in submitted {
            let report_value = format!("{report_addr}|{priority}");
            let action = build_action_with(
                &[("ISA", "x86-64"), ("cpu_count", "1")],
                &[(REPORT_ENV, &report_value)],
            )?;
            upload_blobs(&channel, action.blobs).await?;
            let mut ops = ExecutionClient::new(channel.clone())
                .execute(ExecuteRequest {
                    instance_name: String::new(),
                    skip_cache_lookup: true,
                    action_digest: Some(action.digest),
                    execution_policy: Some(ExecutionPolicy { priority }),
                    ..Default::default()
                })
                .await?
                .into_inner();
            let first = ops
                .message()
                .await?
                .ok_or("operation stream ended before queuing")?;
            assert!(!first.done);
            streams.push(ops);
        }

        let snapshot = read_snapshot(&harness).await?;
        assert_eq!(snapshot.queued.len(), 4);

        harness.add_worker(WorkerPaths::new(scratch.path(), "worker"), single_slot)?;

        let mut observed = Vec::with_capacity(submitted.len());
        for _ in 0..submitted.len() {
            let (stream, _) = report_listener.accept().await?;
            let mut line = String::new();
            BufReader::new(stream).read_line(&mut line).await?;
            observed.push(line.trim().parse::<i32>()?);
        }
        for stream in streams {
            let response = await_response(stream).await?;
            assert_eq!(response.result.ok_or("missing result")?.exit_code, 0);
        }
        assert_eq!(observed, vec![200, 100, 0, -10]);
        Ok::<(), Box<dyn Error>>(())
    })
    .await?
}

/// Retrying the same operation (and re-executing the same action digest) runs in a fresh
/// `AttemptId` workspace without waiting on cleanup (§10.3).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_uses_fresh_attempt_workspace_without_waiting_on_cleanup() -> TestResult {
    let waiting_for = Cell::new("the worker to register");
    within_flow_timeout(&waiting_for, async {
        let scratch = tempfile::tempdir()?;
        let paths = WorkerPaths::new(scratch.path(), "worker");
        let mut harness = Harness::start().await?;
        harness.add_worker(paths.clone(), default_fleet()?)?;
        let channel = public_channel(harness.public_port).await?;

        let workdir_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let workdir_addr = workdir_listener.local_addr()?.to_string();
        let hold_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let hold_addr = hold_listener.local_addr()?.to_string();

        let action = build_action_with(
            &[("ISA", "x86-64")],
            &[(WORKDIR_REPORT_ENV, &workdir_addr), (HOLD_ENV, &hold_addr)],
        )?;
        upload_blobs(&channel, action.blobs).await?;

        let operations = ExecutionClient::new(channel)
            .execute(ExecuteRequest {
                instance_name: String::new(),
                skip_cache_lookup: true,
                action_digest: Some(action.digest),
                ..Default::default()
            })
            .await?
            .into_inner();

        waiting_for.set("the first attempt to report its work directory");
        let (dir_stream_1, _) = harness
            .while_workers_run(async { Ok(workdir_listener.accept().await?) })
            .await?;
        let mut dir_1 = String::new();
        BufReader::new(dir_stream_1).read_line(&mut dir_1).await?;
        let dir_1 = PathBuf::from(dir_1.trim());
        waiting_for.set("the first attempt to hold");
        let (hold_1, _) = harness
            .while_workers_run(async { Ok(hold_listener.accept().await?) })
            .await?;

        // Stop the first worker mid-attempt so the scheduler retries the exact same operation.
        let first_worker = harness.workers.pop().ok_or("missing first worker")?;
        first_worker
            .stop
            .send(())
            .map_err(|()| "first worker already stopped")?;
        waiting_for.set("the first worker to stop");
        first_worker.task.await??;
        drop(hold_1);

        // The replacement keeps the work directory, whose attempt directories are the subject
        // here, but not the fast cache. That cache's lock is an open file description, which a
        // child forked by any other test of this process holds until it execs, so reopening the
        // cache in that moment is refused.
        let replacement = WorkerPaths {
            fast: scratch.path().join("replacement-fast"),
            ..paths.clone()
        };
        harness.add_worker(replacement, default_fleet()?)?;
        waiting_for.set("the retry to report its work directory");
        let (dir_stream_2, _) = harness
            .while_workers_run(async { Ok(workdir_listener.accept().await?) })
            .await?;
        let mut dir_2 = String::new();
        BufReader::new(dir_stream_2).read_line(&mut dir_2).await?;
        let dir_2 = PathBuf::from(dir_2.trim());
        waiting_for.set("the retry to hold");
        let (hold_2, _) = harness
            .while_workers_run(async { Ok(hold_listener.accept().await?) })
            .await?;
        drop(hold_2);

        waiting_for.set("the retried action's response");
        let response = harness
            .while_workers_run(await_response(operations))
            .await?;
        assert_eq!(response.result.ok_or("missing result")?.exit_code, 0);
        assert_ne!(
            dir_1, dir_2,
            "retry must run in a fresh AttemptId workspace, not reuse the previous attempt dir"
        );
        let canonical_work = std::fs::canonicalize(&paths.work)?;
        assert!(dir_1.starts_with(&canonical_work) || dir_1.starts_with(&paths.work));
        assert!(dir_2.starts_with(&canonical_work) || dir_2.starts_with(&paths.work));
        Ok(())
    })
    .await
}

/// Stopping a worker drains its graveyard and returns with an empty `work_directory` (§10.3).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopping_a_worker_drains_its_work_directory_and_graveyard() -> TestResult {
    tokio::time::timeout(Duration::from_secs(30), async {
        let scratch = tempfile::tempdir()?;
        let paths = WorkerPaths::new(scratch.path(), "worker");
        let mut harness = Harness::start().await?;
        harness.add_worker(paths.clone(), default_fleet()?)?;
        let channel = public_channel(harness.public_port).await?;

        // Run a completed action first so its attempt directory is retired into `.graveyard`.
        let completed = build_action(&[("ISA", "x86-64")])?;
        upload_blobs(&channel, completed.blobs).await?;
        let response = run_action(&channel, &completed.digest).await?;
        assert_eq!(response.result.ok_or("missing result")?.exit_code, 0);

        let worker = harness.workers.pop().ok_or("missing worker")?;
        worker
            .stop
            .send(())
            .map_err(|()| "worker stopped before shutdown")?;
        worker.task.await??;

        assert_work_directory_drained(&paths.work)?;
        Ok::<(), Box<dyn Error>>(())
    })
    .await?
}

/// Executes one action with `RequestMetadata` so the scheduler records learned duration history.
async fn execute_with_metadata(channel: &Channel, action: TestAction) -> TestResult {
    upload_blobs(channel, action.blobs).await?;
    let mut request = tonic::Request::new(ExecuteRequest {
        instance_name: String::new(),
        skip_cache_lookup: true,
        action_digest: Some(action.digest),
        ..Default::default()
    });
    let metadata = RequestMetadata {
        tool_details: Some(ToolDetails {
            tool_name: "bazel".into(),
            tool_version: "7.0.0".into(),
        }),
        action_id: "act-learned".into(),
        tool_invocation_id: "inv-learned".into(),
        correlated_invocations_id: "corr-learned".into(),
        action_mnemonic: "Rustc".into(),
        target_id: "//pkg:learned_target".into(),
        configuration_id: "cfg-1".into(),
    };
    request.metadata_mut().insert_bin(
        "build.bazel.remote.execution.v2.requestmetadata-bin",
        tonic::metadata::MetadataValue::from_bytes(&metadata.encode_to_vec()),
    );
    let operations = ExecutionClient::new(channel.clone())
        .execute(request)
        .await?
        .into_inner();
    let response = await_response(operations).await?;
    assert_eq!(response.result.ok_or("missing result")?.exit_code, 0);
    Ok(())
}

/// Wraps a `TcpListener` into an `Accepted` stream that closes when `close` fires.
fn closable_accepted(
    listener: TcpListener,
    close: oneshot::Receiver<()>,
) -> BoxStream<'static, Accepted> {
    accepted(listener, Vec::new())
        .take_until(async move {
            let _ = close.await;
        })
        .boxed()
}

/// Runs an action that holds its public response stream open, hands the controller off while it
/// does, and returns the drain once the action has finished.
async fn hand_off_while_a_stream_is_open(
    plugin: &Engine,
    channel: &Channel,
    waiting_for: &Cell<&'static str>,
) -> Result<gang_spi::ControllerDrain, Box<dyn Error>> {
    let hold_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let hold_address = hold_listener.local_addr()?.to_string();
    let held = build_action_with(&[("ISA", "x86-64")], &[(HOLD_ENV, &hold_address)])?;
    let execution = tokio::spawn({
        let channel = channel.clone();
        async move {
            execute_with_metadata(&channel, held)
                .await
                .map_err(|error| error.to_string())
        }
    });
    waiting_for.set("the action to hold");
    let (release, _) = hold_listener.accept().await?;

    // A public response stream that began before the handoff is still open, so the drain cannot be
    // complete.
    let mut drain = gang_spi::ControllerDrain::default();
    plugin.hand_off(&mut drain).await?;
    assert!(
        !drain.complete,
        "the drain completed with a public stream open"
    );
    drop(release);
    waiting_for.set("the action's response");
    execution.await??;
    Ok(drain)
}

/// After cooperative drain and `run_controller` exit, `learned_history_changes()` still hands over the
/// retained observations while `snapshot()` returns `Unavailable` (§10.3).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn learned_history_flushes_after_controller_drain_and_exit() -> TestResult {
    let waiting_for = Cell::new("the controller to serve");
    Box::pin(within_flow_timeout(&waiting_for, async {
        let scratch = tempfile::tempdir()?;
        let public_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let worker_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let public_port = public_listener.local_addr()?.port();
        let worker_port = worker_listener.local_addr()?.port();

        let plugin = Arc::new(build_plugin(config(worker_port)?)?);
        let fleets = FleetCatalog::try_new(vec![default_fleet()?])?;
        let actions = Arc::new(gang_config::ActionsConfig::default());
        let attempt_budget = gang_config::WorkerConfig::default().attempt_budget(actions.timeout);
        let (observations, _rx) = ObservationSink::channel(NonZeroUsize::MIN, NonZeroUsize::MIN);

        let (public_close_tx, public_close_rx) = oneshot::channel::<()>();
        let (worker_close_tx, worker_close_rx) = oneshot::channel::<()>();
        let (serving_tx, serving_rx) = oneshot::channel::<()>();
        let (ready, readiness) = ControllerReady::channel();

        let controller_plugin = Arc::clone(&plugin);
        let controller_actions = Arc::clone(&actions);
        let controller = tokio::spawn(async move {
            let spec = ControllerSpec {
                actions: controller_actions,
                scaling: Arc::new(gang_config::ScalingConfig::default()),
                control_acquire_timeout: NonZeroDuration::from_secs(1),
                retirement_fence: None,
                worker_admission: None,
                clock: Arc::new(gang_clock::SystemClock::new()),
                fleets: &fleets,
                max_workers: 8,
                dispatch_limits: &[],
                observations: &observations,
                client_action_timeout: CLIENT_ACTION_TIMEOUT,
                attempt_budget,
            };
            let connections = ControllerConnections {
                public: Listening {
                    connections: announcing(
                        closable_accepted(public_listener, public_close_rx),
                        serving_tx,
                    ),
                    gate: TestGate::allow(),
                },
                worker: Listening {
                    connections: closable_accepted(worker_listener, worker_close_rx),
                    gate: TestGate::allow(),
                },
                api: TestApi,
            };
            SchedulerPort::run_controller(
                controller_plugin.as_ref(),
                &spec,
                connections,
                memory_stores(),
                ready,
            )
            .await
        });
        readiness.await?;
        serving_rx.await?;

        let paths = WorkerPaths::new(scratch.path(), "worker");
        paths.prepare()?;
        let (worker_stop_tx, worker_stop_rx) = oneshot::channel();
        let worker_task = spawn_worker(
            Arc::clone(&plugin),
            Arc::clone(&actions),
            InstanceId::try_new(WORKER_INSTANCE)?,
            paths,
            std::env::current_exe()?,
            default_fleet()?,
            worker_stop_rx,
        );

        let channel = public_channel(public_port).await?;
        let mut drain = hand_off_while_a_stream_is_open(&plugin, &channel, &waiting_for).await?;
        drop(channel);

        waiting_for.set("the worker to stop");
        let _ = worker_stop_tx.send(());
        worker_task.await??;
        // The server notices that the last stream has ended after the client sees its response, so
        // a drain that is not yet complete is asked again, as the server's own hand-off loop does.
        waiting_for.set("the handoff to complete");
        while !drain.complete {
            plugin.hand_off(&mut drain).await?;
            tokio::task::yield_now().await;
        }
        let _ = public_close_tx.send(());
        let _ = worker_close_tx.send(());
        waiting_for.set("the controller to exit");
        controller.await??;

        assert!(matches!(
            plugin.snapshot(&mut SchedulerSnapshot::default()).await,
            Err(PortError::Unavailable(_))
        ));
        assert!(plugin.learned_history_byte_limit()?.get() > 0);
        let now = gang_clock::Clock::wall(&gang_clock::SystemClock::new());
        let mut changes = Vec::new();
        plugin.learned_history_changes(now, &mut changes).await?;
        assert!(
            !changes.is_empty(),
            "post-drain learned_history_changes() empty"
        );
        Ok(())
    }))
    .await
}

/// Child helper for [`bwrap_new_session_memory_is_enforced_via_report_pid_without_cgroups`].
#[cfg(target_os = "linux")]
#[ignore = "child process helper of the embedded bwrap memory enforcement test"]
#[test]
fn bwrap_memory_helper() -> TestResult {
    use std::io::Write as _;

    let Some(address) = std::env::var_os(BWRAP_MEMORY_ENV) else {
        return Ok(());
    };
    let pid = rustix::process::getpid();
    let parent = rustix::process::getppid().ok_or("missing parent pid")?;
    let session = rustix::process::getsid(None)?;
    assert_eq!(
        session, parent,
        "bwrap action must run inside bwrap's new session"
    );
    assert_eq!(
        rustix::process::getpgrp(),
        session,
        "bwrap action must share bwrap's session process group"
    );
    let reservation = std::env::var("GANG_MEMORY_KB")?;
    let mut stream = std::net::TcpStream::connect(address.to_string_lossy().as_ref())?;
    writeln!(
        stream,
        "{reservation} {} {}",
        pid.as_raw_nonzero(),
        session.as_raw_nonzero()
    )?;
    stream.flush()?;
    let mut memory = vec![0x3C_u8; BWRAP_HELPER_MEMORY];
    for page in memory.chunks_mut(4096) {
        page[0] = 0x5A;
    }
    std::hint::black_box(&memory);
    std::io::copy(&mut stream, &mut std::io::sink())?;
    std::hint::black_box(&memory);
    let input = std::fs::read(INPUT_NAME)?;
    std::fs::write(OUTPUT_NAME, input)?;
    Ok(())
}

/// Prepares pinned `gang-exec` + `sandbox.toml` (`selected = "bwrap"`, no `[limits]`) and rootfs.
#[cfg(target_os = "linux")]
fn prepare_bwrap_memory_fixture(
    scratch: &Path,
) -> Result<(WorkerPaths, PathBuf, String, FleetProperties), Box<dyn Error>> {
    let runfiles = std::env::current_dir()?;
    let gang_bin = runfiles.join(std::env::var_os("GANG_E2E_GANG").ok_or("missing GANG_E2E_GANG")?);
    let fake_bwrap = runfiles.join(std::env::var_os("FAKE_BWRAP").ok_or("missing FAKE_BWRAP")?);
    assert!(
        gang_bin.is_file(),
        "missing pinned gang binary at {}",
        gang_bin.display()
    );
    assert!(
        fake_bwrap.is_file(),
        "missing pinned fake_bwrap binary at {}",
        fake_bwrap.display()
    );

    let mut paths = WorkerPaths::new(scratch, "worker");
    paths.prepare()?;
    paths.work = std::fs::canonicalize(&paths.work)?;

    let rootfs = scratch.join("rootfs");
    std::fs::create_dir_all(rootfs.join("root"))?;
    let rootfs_id = "a".repeat(64);
    std::fs::write(rootfs.join("identity"), format!("{rootfs_id}\n"))?;
    let rootfs = std::fs::canonicalize(&rootfs)?;

    let bin_dir = scratch.join("bin");
    std::fs::create_dir_all(&bin_dir)?;
    let entrypoint = bin_dir.join("gang-exec");
    std::os::unix::fs::symlink(&gang_bin, &entrypoint)?;

    let mut bwrap_table = toml::Table::new();
    bwrap_table.insert(
        "root".to_owned(),
        toml::Value::String(rootfs.to_string_lossy().into_owned()),
    );
    bwrap_table.insert(
        "program".to_owned(),
        toml::Value::String(fake_bwrap.to_string_lossy().into_owned()),
    );
    let mut sandbox_table = toml::Table::new();
    sandbox_table.insert("bwrap".to_owned(), toml::Value::Table(bwrap_table));
    let mut doc = toml::Table::new();
    doc.insert(
        "work_directory".to_owned(),
        toml::Value::String(paths.work.to_string_lossy().into_owned()),
    );
    doc.insert(
        "selected".to_owned(),
        toml::Value::String("bwrap".to_owned()),
    );
    doc.insert("sandbox".to_owned(), toml::Value::Table(sandbox_table));
    let sandbox_toml = toml::to_string(&doc)?;
    let _validated: gang_config::SandboxFile<gang_main::plugins::Plugins> = sandbox_toml.parse()?;
    std::fs::write(
        gang_config::SandboxFile::<gang_main::plugins::Plugins>::beside(&entrypoint),
        sandbox_toml,
    )?;

    let fleet = FleetProperties::new(
        &FleetName::try_new(DEFAULT_FLEET)?,
        Isa::X86_64,
        &SANDBOX,
        &rootfs_id.parse()?,
        Resources {
            vcpus: WORKER_VCPUS,
            memory: Bytes::new(WORKER_MEMORY),
            disk: Bytes::new(FLEET_DISK),
        },
        &gang_types::FleetActionPolicy::default(),
        [],
    );
    Ok((paths, entrypoint, rootfs_id, fleet))
}

/// Builds a REAPI action invoking `bwrap_memory_helper` via `fake_bwrap`'s `exec-session` mode.
#[cfg(target_os = "linux")]
fn build_bwrap_memory_action(rootfs_id: &str, address: &str) -> Result<TestAction, Box<dyn Error>> {
    let input = HELLO.to_vec();
    let input_digest = digest_of(&input)?;
    let root = Directory {
        files: vec![FileNode {
            name: INPUT_NAME.into(),
            digest: Some(input_digest.clone()),
            is_executable: false,
            ..Default::default()
        }],
        ..Default::default()
    };
    let root_bytes = root.encode_to_vec();
    let root_digest = digest_of(&root_bytes)?;
    let platform = Platform {
        properties: vec![
            platform::Property {
                name: "ISA".into(),
                value: "x86-64".into(),
            },
            platform::Property {
                name: "memory_kb".into(),
                value: BWRAP_RESERVED_KB.to_string(),
            },
            platform::Property {
                name: gang_types::property::ACTION_ENVIRONMENT.into(),
                value: rootfs_id.to_owned(),
            },
        ],
    };
    let mut arguments = vec![
        "exec-session".to_owned(),
        std::env::current_exe()?.to_string_lossy().into_owned(),
    ];
    arguments.extend(
        BWRAP_MEMORY_HELPER
            .arguments()
            .into_iter()
            .map(String::from),
    );
    #[allow(deprecated)]
    let command = Command {
        arguments,
        environment_variables: vec![command::EnvironmentVariable {
            name: BWRAP_MEMORY_ENV.into(),
            value: address.to_owned(),
        }],
        output_files: vec![OUTPUT_NAME.into()],
        platform: Some(platform.clone()),
        ..Default::default()
    };
    let command_bytes = command.encode_to_vec();
    let command_digest = digest_of(&command_bytes)?;
    let action = Action {
        command_digest: Some(command_digest.clone()),
        input_root_digest: Some(root_digest.clone()),
        platform: Some(platform),
        ..Default::default()
    };
    let action_bytes = action.encode_to_vec();
    let action_digest = digest_of(&action_bytes)?;
    Ok(TestAction {
        digest: action_digest.clone(),
        blobs: vec![
            (input_digest, input),
            (root_digest, root_bytes),
            (command_digest, command_bytes),
            (action_digest, action_bytes),
        ],
    })
}

/// Reads `<reservation> <pid> <session>` from one helper connection while ensuring `execution` has
/// not already completed.
#[cfg(target_os = "linux")]
async fn accept_bwrap_attempt<F>(
    listener: &TcpListener,
    execution: &mut std::pin::Pin<&mut F>,
    stage: &str,
) -> Result<(BufReader<TcpStream>, String, u32, u32), Box<dyn Error>>
where
    F: Future<Output = Result<ExecuteResponse, Box<dyn Error>>>,
{
    let (stream, _) = tokio::select! {
        accepted = listener.accept() => accepted?,
        response = execution.as_mut() => {
            let response = response?;
            return Err(format!("bwrap action completed before {stage} connected: {response:?}").into());
        }
    };
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    tokio::select! {
        read = reader.read_line(&mut line) => { read?; }
        response = execution.as_mut() => {
            let response = response?;
            return Err(format!("bwrap action completed before {stage} reported pid: {response:?}").into());
        }
    }
    let mut parts = line.split_whitespace();
    let reservation = parts.next().ok_or("missing reservation")?.to_owned();
    let pid: u32 = parts.next().ok_or("missing pid")?.parse()?;
    let session: u32 = parts.next().ok_or("missing session")?.parse()?;
    Ok((reader, reservation, pid, session))
}

/// Runs the Bubblewrap memory action under `actions` and returns the memory reservation, in KiB,
/// that the escalated retry ran under.
///
/// Real `gang-exec` + `Bwrap` (`--new-session`, `--info-fd`) publishes `report.pid`,
/// `WorkerSampler` measures `/proc/<pid>/smaps_rollup` PSS across the new session boundary,
/// enforces the soft limit, and the scheduler retries at the escalated tier. The helper's
/// footprint, and when the sampler sees it, differ between hosts, so the peak measured at the kill
/// does too (about 100 MiB on a bare host, 130 MiB on a CI runner); the escalated reservation is
/// `max(peak * (100 + headroom) / 100, reservation * escalation_percent / 100)` of the first.
#[cfg(target_os = "linux")]
async fn bwrap_memory_escalation(
    actions: gang_config::ActionsConfig,
) -> Result<u64, Box<dyn Error>> {
    let waiting_for = Cell::new("the worker to register");
    within_flow_timeout(&waiting_for, async {
        let scratch = tempfile::tempdir()?;
        let (paths, entrypoint, rootfs_id, fleet) = prepare_bwrap_memory_fixture(scratch.path())?;
        let mut harness = Harness::start_configured(
            vec![fleet.clone()],
            TestGate::allow(),
            Vec::new(),
            actions,
            gang_config::WorkerConfig::default(),
        )
        .await?;
        let (stop, receiver) = oneshot::channel();
        let worker_task = spawn_worker(
            Arc::clone(&harness.plugin),
            Arc::clone(&harness.actions),
            InstanceId::try_new(WORKER_INSTANCE)?,
            paths,
            entrypoint,
            fleet,
            receiver,
        );
        harness.workers.push(RunningWorker {
            stop,
            task: worker_task,
        });

        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?.to_string();
        let action = build_bwrap_memory_action(&rootfs_id, &address)?;

        let channel = public_channel(harness.public_port).await?;
        upload_blobs(&channel, action.blobs).await?;
        let execution = run_action(&channel, &action.digest);
        tokio::pin!(execution);

        waiting_for.set("attempt 1 to report its process");
        let (mut first, first_res, first_pid, first_session) =
            accept_bwrap_attempt(&listener, &mut execution, "attempt 1").await?;
        assert_eq!(first_res, BWRAP_RESERVED_KB.to_string());
        assert_ne!(first_session, first_pid);
        waiting_for.set("attempt 1 to be killed");
        let mut byte = [0];
        let closed = tokio::select! {
            read = first.read(&mut byte) => read,
            response = &mut execution => {
                let response = response?;
                return Err(format!("bwrap action completed before attempt 1 was killed: {response:?}").into());
            }
        };
        match closed {
            Ok(0) => {}
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            result => {
                return Err(format!(
                    "attempt 1 helper did not terminate on memory kill: {result:?}"
                )
                .into());
            }
        }

        waiting_for.set("the escalated retry to report its process");
        let (second, second_res, second_pid, second_session) =
            accept_bwrap_attempt(&listener, &mut execution, "escalated retry").await?;
        assert_ne!(second_session, second_pid);
        assert_ne!(second_session, first_session);
        tokio::time::sleep(Duration::from_millis(150)).await;
        drop(second);

        waiting_for.set("the retried action's response");
        let response = execution.await?;
        let result = response
            .result
            .ok_or("the response carries no action result")?;
        assert_eq!(result.exit_code, 0);
        assert_eq!(output_digest(&result)?, Some(&digest_of(HELLO)?));
        Ok::<u64, Box<dyn Error>>(second_res.parse()?)
    })
    .await
}

/// Soft enforcement sampled every 50 ms, with the memory kill escalating by `escalation_percent`
/// and the reservation growing `headroom_percent` over a measured peak.
#[cfg(target_os = "linux")]
fn bwrap_memory_actions(
    escalation_percent: u32,
    headroom_percent: u16,
) -> Result<gang_config::ActionsConfig, Box<dyn Error>> {
    Ok(gang_config::ActionsConfig {
        // A live usage report raises the reservation the kill is judged against, and the multiplier
        // is applied to that. Reporting only after 100% growth keeps the reservation the assigned
        // one: the helper stays far below twice it.
        cpu: gang_config::CpuTuning {
            inflight_report_delta_percent: gang_types::Percent::from_percent(100),
            ..Default::default()
        },
        memory: gang_config::MemoryTuning {
            enforcement: gang_config::MemoryEnforcement::Soft,
            sample_interval: NonZeroDuration::from_millis(50),
            soft_samples: NonZeroU32::MIN,
            escalation_percent: gang_config::EscalationPercent::try_new(escalation_percent)?,
            ..Default::default()
        },
        reservation_headroom_percent: gang_types::HeadroomPercent::from_percent(headroom_percent),
        ..Default::default()
    })
}

/// Production-path Bubblewrap regression without cgroups: the memory kill of the first attempt is
/// measured through `report.pid`, and the retry runs at the escalated tier.
///
/// The multiplier is 400%, so it sets the escalated reservation whatever the host measured: a peak
/// of up to 853 MiB, 500 MiB more than the helper holds, still has its 120% headroom below the
/// 1 GiB the multiplier gives.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bwrap_new_session_memory_is_enforced_via_report_pid_without_cgroups() -> TestResult {
    let escalated = bwrap_memory_escalation(bwrap_memory_actions(400, 20)?).await?;
    assert_eq!(escalated, 4 * BWRAP_RESERVED_KB);
    Ok(())
}

/// The kill sets the retry's reservation to the measured peak plus headroom when that exceeds the
/// multiplier. A 100% headroom puts the measured peak, which is at least the 256 MiB reservation
/// plus its 20% soft ceiling for the kill to happen, above the doubling on any host.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bwrap_memory_kill_escalates_to_the_measured_peak_when_it_exceeds_the_multiplier()
-> TestResult {
    let escalated = bwrap_memory_escalation(bwrap_memory_actions(200, 100)?).await?;
    assert!(
        escalated > 2 * BWRAP_RESERVED_KB,
        "the retry ran at {escalated} KiB, not above the doubling"
    );
    Ok(())
}

#[cfg(target_os = "linux")]
fn vfs_worker_config() -> gang_config::WorkerConfig {
    let mut worker = gang_config::WorkerConfig::default();
    worker.runtime.worker_threads =
        NonZeroUsize::new(tokio::runtime::Handle::current().metrics().num_workers());
    worker
}

#[cfg(target_os = "linux")]
fn assert_vfs_worker_task_ceiling() -> TestResult {
    let config = vfs_worker_config();
    let workers = config
        .runtime
        .worker_threads
        .ok_or("missing runtime thread count")?
        .get();
    let worker = gang_os::cgroup::of_process(std::process::id())?.ok_or("missing worker cgroup")?;
    let ceiling: usize = std::fs::read_to_string(worker.join("pids.max"))?
        .trim()
        .parse()?;
    let peak: usize = std::fs::read_to_string(worker.join("pids.peak"))?
        .trim()
        .parse()?;
    let guardian_and_waiter = 3;
    let helpers_per_attempt = 6 + 2 + 1;
    assert_eq!(
        ceiling,
        1 + workers
            + config.runtime.max_blocking_threads.get()
            + config.graveyard_workers.get()
            + guardian_and_waiter
            + WORKER_VCPUS as usize * helpers_per_attempt
    );
    assert!(
        peak < ceiling,
        "probe hit the task ceiling: peak {peak}, ceiling {ceiling}"
    );
    Ok(())
}

#[cfg(target_os = "linux")]
async fn vfs_action_pool(entrypoint: &Path) -> Result<gang_spi::ActionMemoryPool, PortError> {
    use gang_spi::ActionLimitsPort as _;

    type Sandbox = gang_config::SandboxFile<gang_main::plugins::Plugins>;
    let config_path = Sandbox::beside(entrypoint);
    let config: Sandbox = std::fs::read_to_string(&config_path)
        .map_err(PortError::backend)?
        .parse()
        .map_err(PortError::backend)?;
    let limits = config
        .limits
        .ok_or_else(|| PortError::backend("missing VFS fixture cgroup limits"))?;
    let plugin = gang_main::plugins::Limits::build(
        limits,
        &gang_spi::PluginContext {
            config_path: &config_path,
        },
    )
    .map_err(|error| error.source)?;
    plugin
        .prepare(Bytes::new(0))
        .await?
        .ok_or_else(|| PortError::backend("missing VFS fixture action pool"))
}

#[cfg(target_os = "linux")]
struct VfsFixture {
    scratch: tempfile::TempDir,
    probe: Vec<u8>,
    rootfs_id: String,
    paths: WorkerPaths,
    work: PathBuf,
    fast: PathBuf,
    entrypoint: PathBuf,
    fleet: FleetProperties,
}

#[cfg(target_os = "linux")]
fn vfs_fleet(rootfs_id: &str, work: &Path) -> Result<FleetProperties, Box<dyn Error>> {
    let disk = gang_os::fs::space(work)?.available;
    let actions = gang_config::ActionsConfig::default();
    let cold_disk_kib = actions
        .cold_start
        .disk
        .as_units()
        .max(actions.disk.min_reservation.as_units());
    let required = Bytes::kib(cold_disk_kib.saturating_mul(2));
    assert!(
        disk >= required,
        "VFS VM scratch at {} has {disk} available; two concurrent cold actions require {required}",
        work.display(),
    );
    Ok(FleetProperties::new(
        &FleetName::try_new(DEFAULT_FLEET)?,
        Isa::X86_64,
        &SANDBOX,
        &rootfs_id.parse()?,
        Resources {
            vcpus: WORKER_VCPUS,
            memory: gang_os::physical_memory()?,
            disk,
        },
        &gang_types::FleetActionPolicy::default(),
        [],
    ))
}

#[cfg(target_os = "linux")]
impl VfsFixture {
    fn new() -> Result<Self, Box<dyn Error>> {
        let env_path = |name: &str| -> Result<PathBuf, Box<dyn Error>> {
            let path = std::env::var_os(name).ok_or_else(|| format!("missing {name}"))?;
            Ok(std::fs::canonicalize(path)?)
        };
        let gang = env_path("VFS_GANG")?;
        let probe = std::fs::read(env_path("VFS_PROBE")?)?;
        let rootfs = env_path("VFS_ROOTFS")?;
        let bwrap = env_path("VFS_BWRAP")?;
        let rootfs_id = std::fs::read_to_string(rootfs.join("identity"))?
            .trim()
            .to_owned();
        let scratch = tempfile::tempdir()?;
        let paths = WorkerPaths::new(scratch.path(), "worker");
        paths.prepare()?;
        let work = std::fs::canonicalize(&paths.work)?;
        let fast = std::fs::canonicalize(&paths.fast)?;
        let bin = scratch.path().join("bin");
        std::fs::create_dir(&bin)?;
        let entrypoint = bin.join("gang-exec");
        std::os::unix::fs::symlink(&gang, &entrypoint)?;
        for helper in [gang_spi::JOIN_LINK_NAME, gang_spi::GUARD_LINK_NAME] {
            std::os::unix::fs::symlink(&gang, bin.join(helper))?;
        }
        let mut bwrap_config = toml::Table::new();
        bwrap_config.insert(
            "root".into(),
            toml::Value::String(rootfs.to_string_lossy().into_owned()),
        );
        bwrap_config.insert(
            "program".into(),
            toml::Value::String(bwrap.to_string_lossy().into_owned()),
        );
        let mut sandboxes = toml::Table::new();
        sandboxes.insert("bwrap".into(), toml::Value::Table(bwrap_config));
        let mut config = toml::Table::new();
        config.insert(
            "work_directory".into(),
            toml::Value::String(work.to_string_lossy().into_owned()),
        );
        config.insert("selected".into(), toml::Value::String("bwrap".into()));
        config.insert("sandbox".into(), toml::Value::Table(sandboxes));
        let mut sandbox = toml::to_string(&config)?;
        sandbox.push_str("\n[limits.cgroup]\ndelegation = 'trusted'\n");
        let _: gang_config::SandboxFile<gang_main::plugins::Plugins> = sandbox.parse()?;
        std::fs::write(
            gang_config::SandboxFile::<gang_main::plugins::Plugins>::beside(&entrypoint),
            sandbox,
        )?;
        let fleet = vfs_fleet(&rootfs_id, &work)?;
        Ok(Self {
            scratch,
            probe,
            rootfs_id,
            paths,
            work,
            fast,
            entrypoint,
            fleet,
        })
    }
}

/// Exercises lazy input mounts through the real worker and sandbox in the privileged VM.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the VFS VM and VFS_GANG, VFS_PROBE, VFS_ROOTFS, VFS_BWRAP"]
async fn lazy_vfs_vm_outputs_and_eio() -> TestResult {
    tokio::time::timeout(Duration::from_mins(3), run_vfs_vm()).await?
}

#[cfg(target_os = "linux")]
async fn start_vfs_worker(
    paths: WorkerPaths,
    entrypoint: PathBuf,
    fleet: FleetProperties,
    store: Arc<TrackedContentStore>,
) -> Result<Harness, Box<dyn Error>> {
    let mut harness = Harness::start_with_content(
        vec![fleet.clone()],
        TestGate::allow(),
        Vec::new(),
        gang_config::ActionsConfig::default(),
        vfs_worker_config(),
        store,
    )
    .await?;
    let (stop, receiver) = oneshot::channel();
    let task = spawn_worker_with_input(
        Arc::clone(&harness.plugin),
        Arc::clone(&harness.actions),
        InstanceId::try_new(WORKER_INSTANCE)?,
        paths,
        entrypoint,
        fleet,
        receiver,
        gang_config::InputTrees::Lazy,
    );
    harness.workers.push(RunningWorker { stop, task });
    Ok(harness)
}

#[cfg(target_os = "linux")]
async fn run_vfs_vm() -> TestResult {
    use vfs_resources::{ResourceProof, Resources};

    let (mut receipts, mut events) = vfs_status::subscribe()?;
    let VfsFixture {
        scratch: _scratch,
        probe,
        rootfs_id,
        paths,
        work,
        fast,
        entrypoint,
        fleet,
    } = VfsFixture::new()?;
    let fault = Arc::new(VfsFault::new());
    let markers = ["first-marker", "second-marker"];
    let inherited = [
        b"inherited:first-marker".as_slice(),
        b"inherited:second-marker".as_slice(),
        b"nonempty".as_slice(),
    ];
    let overlap = Arc::new(VfsOverlap::new(
        markers.map(|marker| gang_types::Digest::from_bytes(marker.as_bytes())),
        inherited.map(gang_types::Digest::from_bytes),
    ));
    let pressure = Arc::new(VfsPressure::new());
    let store = Arc::new(TrackedContentStore {
        inner: MemoryContentStore::default(),
        fault: Some(Arc::clone(&fault)),
        concurrent_reads: Some(Arc::clone(&overlap)),
        pressure: Some(Arc::clone(&pressure)),
    });
    let harness = start_vfs_worker(paths, entrypoint, fleet, store).await?;
    let baseline = events.startup().await?.resources;
    assert_eq!(
        baseline,
        Resources::default(),
        "fresh worker already owns resources"
    );
    assert_vfs_worker_task_ceiling()?;
    let channel = public_channel(harness.public_port).await?;
    let mountinfo = std::fs::read("/proc/self/mountinfo")?;
    let action =
        |marker, faulted| build_vfs_vm_action(&probe, &rootfs_id, marker, &work, &fast, faulted);
    let cold = assert_vfs_overlap(
        &channel,
        &overlap,
        &mut events,
        baseline,
        [action(markers[0], false)?, action(markers[1], false)?],
    )
    .await?;
    let mut resources = ResourceProof {
        events: &mut events,
        baseline,
    };
    assert_vfs_warm(&channel, &overlap, &mut resources, &cold[0].digest).await?;
    assert_eq!(std::fs::read("/proc/self/mountinfo")?, mountinfo);
    for (ColdVfsOutput { digest, response }, marker) in cold.into_iter().zip(markers) {
        assert_vfs_outputs(&channel, &digest, marker, response).await?;
    }
    assert_vfs_eio(
        &channel,
        &work,
        &fault,
        &mut resources,
        &mut receipts,
        action("fault", true)?,
    )
    .await?;
    assert_eq!(std::fs::read("/proc/self/mountinfo")?, mountinfo);
    vfs_lifecycle::run(
        &channel,
        &work,
        &fault,
        &mut receipts,
        &mut resources,
        harness.actions.max_job_retries.get() + 1,
        [
            action("supervisor-kill", true)?,
            action("cancel-operation", true)?,
        ],
    )
    .await?;
    assert_vfs_pressure(
        &channel,
        &work,
        &pressure,
        &mut resources,
        build_vfs_pressure_action(&probe, &rootfs_id)?,
    )
    .await?;
    assert_eq!(std::fs::read("/proc/self/mountinfo")?, mountinfo);
    Ok(())
}

#[cfg(target_os = "linux")]
struct ColdVfsOutput {
    digest: Digest,
    response: ExecuteResponse,
}

#[cfg(target_os = "linux")]
async fn assert_vfs_overlap(
    channel: &Channel,
    overlap: &VfsOverlap,
    events: &mut vfs_resources::ResourceEvents,
    baseline: vfs_resources::Resources,
    [first, second]: [TestAction; 2],
) -> Result<[ColdVfsOutput; 2], Box<dyn Error>> {
    use std::sync::atomic::Ordering;

    assert_ne!(
        first.digest, second.digest,
        "overlap requires distinct actions"
    );
    upload_blobs(channel, first.blobs).await?;
    upload_blobs(channel, second.blobs).await?;
    let (first_result, second_result) = tokio::select! {
        biased;
        () = overlap.expired() => return Err(VfsOverlapTimeout.into()),
        result = async { tokio::try_join!(run_action(channel, &first.digest), run_action(channel, &second.digest)) } => result?,
    };
    assert_eq!(
        overlap.inherited_reads.load(Ordering::Relaxed),
        0,
        "upload read unchanged input content"
    );
    vfs_resources::after_overlap(events, baseline).await?;
    assert_eq!(
        overlap.marker_fetches.load(Ordering::Relaxed),
        2,
        "expected one upstream fetch for each cold marker"
    );
    Ok([
        ColdVfsOutput {
            digest: first.digest,
            response: first_result,
        },
        ColdVfsOutput {
            digest: second.digest,
            response: second_result,
        },
    ])
}

#[cfg(target_os = "linux")]
async fn assert_vfs_warm(
    channel: &Channel,
    overlap: &VfsOverlap,
    resources: &mut vfs_resources::ResourceProof<'_>,
    digest: &Digest,
) -> TestResult {
    use std::sync::atomic::Ordering;

    let worker_descriptors = vfs_resources::DescriptorSnapshot::capture()?;
    let warm = run_action(channel, digest).await?;
    assert_eq!(
        warm.result.as_ref().map(|result| result.exit_code),
        Some(0),
        "warm execution: {warm:?}"
    );
    resources.settled().await?;
    assert_eq!(
        overlap.marker_fetches.load(Ordering::Relaxed),
        2,
        "warm execution fetched its marker again"
    );
    vfs_resources::DescriptorSnapshot::capture()?.assert_no_new(&worker_descriptors);
    assert_eq!(
        overlap.inherited_reads.load(Ordering::Relaxed),
        0,
        "warm upload read unchanged input content"
    );
    Ok(())
}

#[cfg(target_os = "linux")]
async fn assert_vfs_eio(
    channel: &Channel,
    work: &Path,
    fault: &VfsFault,
    resources: &mut vfs_resources::ResourceProof<'_>,
    receipts: &mut tokio::sync::mpsc::Receiver<vfs_status::Receipt>,
    action: TestAction,
) -> TestResult {
    upload_blobs(channel, action.blobs).await?;
    let execution = run_action(channel, &action.digest);
    tokio::pin!(execution);
    tokio::select! {
        () = fault.requested.notified() => {},
        result = &mut execution => return Err(format!("fault read was not reached: {result:?}").into()),
    }
    tokio::select! {
        biased;
        proof = assert_caught_eio(work, fault) => proof?,
        result = &mut execution => return Err(format!("action finished before acknowledging EIO: {result:?}").into()),
    }
    resources.settled().await?;
    let response = execution.await?;
    fault.corrupt.send_replace(false);
    assert!(
        response.result.is_none(),
        "fault published a result: {response:?}"
    );
    assert_eq!(
        response.status.as_ref().map(|status| status.code),
        Some(Code::DataLoss as i32),
        "{response:?}"
    );
    vfs_status::assert_codes(receipts, Code::DataLoss, 1, Some(0))?;
    assert!(
        matches!(cached_result(channel, &action.digest).await, Err(error) if error.downcast_ref::<tonic::Status>().is_some_and(|status| status.code() == Code::NotFound))
    );
    Ok(())
}

#[cfg(target_os = "linux")]
async fn assert_vfs_outputs(
    channel: &Channel,
    action: &Digest,
    marker: &str,
    response: ExecuteResponse,
) -> TestResult {
    assert_eq!(
        response.status.as_ref().map_or(0, |status| status.code),
        0,
        "{response:?}"
    );
    let result = response.result.ok_or("missing action result")?;
    assert_eq!(result.exit_code, 0, "{result:?}");
    let inherited = format!("inherited:{marker}");
    for (name, bytes) in [
        ("renamed", b"lower!".as_slice()),
        ("inherited", inherited.as_bytes()),
        ("empty", b"".as_slice()),
    ] {
        let file = result
            .output_files
            .iter()
            .find(|file| file.path == name)
            .ok_or_else(|| format!("missing {name}"))?;
        let digest = file.digest.clone().ok_or("missing digest")?;
        assert_eq!(digest, digest_of(bytes)?);
        assert_eq!(read_blob(channel, digest).await?, bytes);
    }
    assert!(
        !result
            .output_files
            .iter()
            .any(|file| file.path == "whiteout")
    );
    for (name, bytes) in [
        ("directory", marker.as_bytes()),
        ("input-dir", b"nonempty".as_slice()),
    ] {
        let output = result
            .output_directories
            .iter()
            .find(|dir| dir.path == name)
            .ok_or_else(|| format!("missing {name}"))?;
        let tree = Tree::decode(
            read_blob(
                channel,
                output.tree_digest.clone().ok_or("missing tree digest")?,
            )
            .await?
            .as_slice(),
        )?;
        let root = tree.root.ok_or("missing tree root")?;
        let [child] = root.files.as_slice() else {
            return Err(format!("unexpected files in {name}: {:?}", root.files).into());
        };
        assert_eq!(child.name, "child");
        assert_eq!(child.digest.as_ref(), Some(&digest_of(bytes)?));
    }
    assert_eq!(cached_result(channel, action).await?.exit_code, 0);
    Ok(())
}

#[cfg(target_os = "linux")]
fn active_attempt_tmp(work: &Path) -> Result<PathBuf, Box<dyn Error>> {
    let attempts: Vec<_> = std::fs::read_dir(work)?
        .map(|entry| entry.map(|entry| entry.path().join("tmp")))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .filter(|path| path.is_dir())
        .collect();
    let [attempt] = attempts.as_slice() else {
        return Err(format!("expected one active attempt: {attempts:?}").into());
    };
    Ok(attempt.clone())
}

#[cfg(target_os = "linux")]
async fn assert_caught_eio(work: &Path, fault: &VfsFault) -> TestResult {
    use tokio::io::AsyncWriteExt as _;

    let socket = active_attempt_tmp(work)?.join("vfs-proof.sock");
    let listener = tokio::net::UnixListener::bind(&socket)?;
    fault.corrupt.send_replace(true);
    let (mut stream, _) = listener.accept().await?;
    let mut proof = [0_u8; 10];
    stream.read_exact(&mut proof).await?;
    assert_eq!(&proof, b"caught EIO");
    stream.write_all(b"x").await?;
    Ok(())
}

#[cfg(target_os = "linux")]
async fn assert_vfs_pressure(
    channel: &Channel,
    work: &Path,
    pressure: &VfsPressure,
    resources: &mut vfs_resources::ResourceProof<'_>,
    action: TestAction,
) -> TestResult {
    use std::sync::atomic::Ordering;
    use tokio::io::AsyncWriteExt as _;
    use vfs_resources::{DescriptorSnapshot, descriptor_count};

    upload_blobs(channel, action.blobs).await?;
    let worker = std::process::id();
    let worker_descriptors = DescriptorSnapshot::capture()?;
    let worker_baseline = descriptor_count(worker)?;
    let execution = run_action(channel, &action.digest);
    tokio::pin!(execution);
    tokio::select! {
        () = pressure.requested.notified() => {},
        result = &mut execution => return Err(format!("mmap pressure did not reach a cold read: {result:?}").into()),
    }
    let supervisor_pid = vfs_lifecycle::supervisor(work)?;
    let supervisor = supervisor_pid.as_raw_nonzero().get().cast_unsigned();
    let listener =
        tokio::net::UnixListener::bind(active_attempt_tmp(work)?.join("vfs-pressure.sock"))?;
    pressure.release.send_replace(true);
    let (mut stream, _) = tokio::select! {
        result = listener.accept() => result?,
        result = &mut execution => return Err(format!("mmap pressure ended before reporting success: {result:?}").into()),
    };
    let mut proof = [0_u8; 6];
    stream.read_exact(&mut proof).await?;
    assert_eq!(&proof, b"mapped");
    assert_eq!(
        pressure.reads.load(Ordering::Relaxed),
        usize::from(PRESSURE_FILES),
        "expected one cold fetch per mapped file"
    );
    let lease_descriptors = 2 * usize::from(PRESSURE_FILES);
    let worker_peak = descriptor_count(worker)?
        .checked_sub(worker_baseline)
        .ok_or("worker descriptor count fell during mmap pressure")?;
    let supervisor_peak = descriptor_count(supervisor)?;
    assert!(
        (lease_descriptors..=lease_descriptors + 64).contains(&worker_peak)
            && (lease_descriptors..=lease_descriptors + 64).contains(&supervisor_peak),
        "4096 live mappings should use about {lease_descriptors} lease descriptors per process; worker delta {worker_peak}, supervisor {supervisor_peak}"
    );
    drop(listener);
    stream.write_all(b"x").await?;
    drop(stream);
    let response = execution.await?;
    assert_eq!(
        response.result.as_ref().map(|result| result.exit_code),
        Some(0),
        "mmap pressure: {response:?}"
    );
    resources.settled().await?;
    DescriptorSnapshot::capture()?.assert_no_new(&worker_descriptors);
    vfs_reaping::wait_reaped(
        supervisor_pid,
        "mmap pressure supervisor",
        vfs_reaping::limit(),
    )
    .await?;
    Ok(())
}

#[cfg(target_os = "linux")]
fn build_vfs_pressure_action(probe: &[u8], rootfs_id: &str) -> Result<TestAction, Box<dyn Error>> {
    let mut blobs = Vec::new();
    let mut files = Vec::new();
    for index in 0..PRESSURE_FILES {
        let body = index.to_le_bytes();
        let digest = digest_of(&body)?;
        blobs.push((digest.clone(), body.to_vec()));
        files.push(FileNode {
            name: format!("mmap-{index:04}"),
            digest: Some(digest),
            ..Default::default()
        });
    }
    let probe_digest = digest_of(probe)?;
    files.push(FileNode {
        name: "probe".into(),
        digest: Some(probe_digest.clone()),
        is_executable: true,
        ..Default::default()
    });
    blobs.push((probe_digest, probe.to_vec()));
    let root = Directory {
        files,
        ..Default::default()
    }
    .encode_to_vec();
    let root_digest = digest_of(&root)?;
    blobs.push((root_digest.clone(), root));
    finish_vfs_action(
        blobs,
        root_digest,
        rootfs_id,
        &Command {
            arguments: vec!["./probe".into(), "pressure".into()],
            ..Default::default()
        },
    )
}

#[cfg(target_os = "linux")]
fn build_vfs_vm_action(
    probe: &[u8],
    rootfs_id: &str,
    marker: &str,
    work: &Path,
    fast: &Path,
    fault: bool,
) -> Result<TestAction, Box<dyn Error>> {
    use gang_reapi::build::bazel::remote::execution::v2::DirectoryNode;
    let mut blobs = Vec::new();
    let mut files = Vec::new();
    let inherited = format!("inherited:{marker}");
    for (name, data, executable) in [
        ("copyup", b"lower".as_slice(), false),
        ("fault", VFS_FAULT_PAYLOAD, false),
        ("inherited", inherited.as_bytes(), false),
        ("marker", marker.as_bytes(), false),
        ("probe", probe, true),
        ("whiteout", b"remove".as_slice(), false),
    ] {
        let digest = digest_of(data)?;
        blobs.push((digest.clone(), data.to_vec()));
        files.push(FileNode {
            name: name.into(),
            digest: Some(digest),
            is_executable: executable,
            ..Default::default()
        });
    }
    let nested_data = b"nonempty";
    let nested_digest = digest_of(nested_data)?;
    blobs.push((nested_digest.clone(), nested_data.to_vec()));
    let nested = Directory {
        files: vec![FileNode {
            name: "child".into(),
            digest: Some(nested_digest),
            ..Default::default()
        }],
        ..Default::default()
    };
    let empty = Directory::default();
    let mut directories = Vec::new();
    for (name, directory) in [("directory", empty), ("input-dir", nested)] {
        let data = directory.encode_to_vec();
        let digest = digest_of(&data)?;
        blobs.push((digest.clone(), data));
        directories.push(DirectoryNode {
            name: name.into(),
            digest: Some(digest),
        });
    }
    let root = Directory {
        files,
        directories,
        ..Default::default()
    }
    .encode_to_vec();
    let root_digest = digest_of(&root)?;
    blobs.push((root_digest.clone(), root));
    finish_vfs_vm_action(blobs, root_digest, rootfs_id, marker, work, fast, fault)
}

#[cfg(target_os = "linux")]
fn finish_vfs_vm_action(
    blobs: Vec<(Digest, Vec<u8>)>,
    root_digest: Digest,
    rootfs_id: &str,
    marker: &str,
    work: &Path,
    fast: &Path,
    fault: bool,
) -> Result<TestAction, Box<dyn Error>> {
    let arguments = if fault {
        vec!["./probe".into(), "fault".into()]
    } else {
        vec![
            "./probe".into(),
            "normal".into(),
            marker.into(),
            work.to_string_lossy().into_owned(),
            fast.to_string_lossy().into_owned(),
        ]
    };
    finish_vfs_action(
        blobs,
        root_digest,
        rootfs_id,
        &Command {
            arguments,
            output_paths: vec![
                "directory".into(),
                "empty".into(),
                "inherited".into(),
                "input-dir".into(),
                "renamed".into(),
                "whiteout".into(),
            ],
            ..Default::default()
        },
    )
}

#[cfg(target_os = "linux")]
fn vfs_action_platform(rootfs_id: &str) -> Platform {
    const PROBE_MEMORY: Bytes = Bytes::gib(1);

    Platform {
        properties: vec![
            platform::Property {
                name: "ISA".into(),
                value: "x86-64".into(),
            },
            platform::Property {
                name: "cpu_count".into(),
                value: "1".into(),
            },
            platform::Property {
                name: gang_types::property::ACTION_ENVIRONMENT.into(),
                value: rootfs_id.into(),
            },
            platform::Property {
                name: gang_types::property::MEMORY_KB.into(),
                value: (PROBE_MEMORY.get() / 1024).to_string(),
            },
        ],
    }
}

#[cfg(target_os = "linux")]
fn finish_vfs_action(
    mut blobs: Vec<(Digest, Vec<u8>)>,
    root_digest: Digest,
    rootfs_id: &str,
    command: &Command,
) -> Result<TestAction, Box<dyn Error>> {
    let command_bytes = command.encode_to_vec();
    let command_digest = digest_of(&command_bytes)?;
    blobs.push((command_digest.clone(), command_bytes));
    let action = Action {
        command_digest: Some(command_digest),
        input_root_digest: Some(root_digest),
        platform: Some(vfs_action_platform(rootfs_id)),
        ..Default::default()
    }
    .encode_to_vec();
    let digest = digest_of(&action)?;
    blobs.push((digest.clone(), action));
    Ok(TestAction { digest, blobs })
}
