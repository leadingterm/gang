//! Small blobs from the controller, raced against the store.
//!
//! A directory tree is read one level at a time, each level a trip to the store (about 25 ms to
//! S3). The controller keeps small blobs in memory and answers in one in-VPC round trip, so a
//! worker with direct store access asks it first for every blob up to the size the controller
//! advertises in `Registered`. The store read starts when the controller has not answered after
//! [`RELAY_HEDGE_DELAY`], or at once when it answers with an error, a miss or the wrong bytes; the
//! first correct answer wins. Every read is therefore bounded by the store read plus the hedge
//! delay, whatever the controller does.
//!
//! A relayed read the store overtakes is not cancelled: cancelling resets its HTTP/2 stream, and a
//! controller that is slow to accept streams counts every reset against its rapid-reset limit and
//! closes the connection when that limit is reached. The read keeps its slot until the controller
//! answers, so a stalled controller fills the slots and the worker stops asking it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use gang_clock::{Clock, Tick};
use gang_reapi::build::bazel::remote::execution::v2 as reapi;
use gang_reapi::leadingterm::gang::worker::v1 as worker_proto;
use gang_reapi::leadingterm::gang::worker::v1::worker_cache_service_client::WorkerCacheServiceClient;
use gang_reapi::{from_proto, to_proto};
use gang_spi::{BlobStream, ByteRange, ContentStore, PortError};
use gang_types::Digest;
use parking_lot::Mutex;
use prost::Message as _;
use tonic::transport::Channel;

use crate::codec::Compression;
use crate::remote::{RemoteCas, RemoteCasConfig};

/// How long a relayed read waits for the controller before the store read starts beside it. The
/// 90th percentile of a worker round trip to the controller in production (dispatch to
/// acceptance, 10 ms), so most relayed reads finish before any store read begins.
pub const RELAY_HEDGE_DELAY: Duration = Duration::from_millis(10);

/// The most relayed reads one worker has in flight at once; a read beyond it goes to the store at
/// once. It bounds the controller to this many concurrent relayed reads per connected worker.
pub const RELAY_MAX_IN_FLIGHT: usize = 16;

/// Maximum concurrent `ResolveInputTree` RPCs per worker, drawn from [`RELAY_MAX_IN_FLIGHT`] so
/// tree prefetching cannot starve single-blob reads and abandoned streams remain bounded.
pub const TREE_RESOLVE_MAX_IN_FLIGHT: usize = 4;

/// Maximum number of directories requested or returned in one `ResolveInputTree` RPC.
pub const MAX_TREE_RESOLVE_DIRECTORIES: usize = 64;

/// Maximum raw directory bytes requested or returned in one `ResolveInputTree` RPC.
pub const MAX_TREE_RESOLVE_BYTES: u32 = 1024 * 1024;

/// How long an overtaken relayed read may wait for the controller before it is cancelled. Far
/// beyond the stalls seen in production (a few hundred milliseconds), so the slot is held through
/// them. A controller that accepts nothing for longer is lost to this connection anyway: the
/// resets of the abandoned reads add up while it accepts nothing (16 after one period, 32 after
/// two), it closes the connection at 20, and the reads come from S3.
pub const RELAY_ABANDON_AFTER: Duration = Duration::from_secs(5);

/// Which side delivered a hedged read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Route {
    /// The controller answered first with a correct blob.
    Relay,
    /// The store read answered, or the controller could not.
    Store,
}

/// What became of a read of a small blob.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayResult {
    /// The controller's answer was the one used.
    Served,
    /// The controller did not have the blob.
    Missed,
    /// The controller refused, failed or sent bytes that do not match the digest.
    Failed,
    /// The store answered first, or the controller did not answer within the hedge delay of the
    /// store's failure.
    Overtaken,
    /// The blob was read from the store without asking the controller: every slot was taken, or
    /// the attempt had already asked about as many blobs as it may.
    Direct,
}

impl RelayResult {
    /// The value of the `result` attribute that names this outcome in metrics.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Served => "served",
            Self::Missed => "missed",
            Self::Failed => "failed",
            Self::Overtaken => "overtaken",
            Self::Direct => "direct",
        }
    }
}

type Observer = Arc<dyn Fn(RelayResult, Duration) + Send + Sync>;
type TreeObserver = Arc<dyn Fn(TreeResolveResult) + Send + Sync>;

/// What became of a `ResolveInputTree` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TreeResolveResult {
    /// The controller answered with a non-truncated, valid tree.
    Served,
    /// The controller answered with at least one valid reachable directory and `truncated = true`.
    Partial,
    /// The controller answered with zero directories.
    Empty,
    /// The controller refused, failed, timed out, or returned invalid/unreachable blobs.
    Failed,
    /// The controller did not answer within [`RELAY_HEDGE_DELAY`]; the worker fell back to BFS
    /// without resetting the HTTP/2 stream.
    Overtaken,
}

impl TreeResolveResult {
    /// The value of the `result` attribute that names this outcome in metrics.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Served => "served",
            Self::Partial => "partial",
            Self::Empty => "empty",
            Self::Failed => "failed",
            Self::Overtaken => "overtaken",
        }
    }
}

/// Result returned by [`Relay::resolve_input_tree`] whenever an RPC was attempted.
#[derive(Debug, Clone, PartialEq)]
pub struct TreeResolveOutcome {
    /// Verified, decoded REAPI `Directory` entries reachable from the requested `root`.
    /// Empty when overtaken, errored, empty, or when zero valid reachable directories were returned.
    pub directories: Vec<(Digest, reapi::Directory)>,
    /// True when traversal stopped early on the controller or fell back without completing.
    pub truncated: bool,
    /// Time waited for the controller's answer (or until [`RELAY_HEDGE_DELAY`] fired).
    pub elapsed: Duration,
}

/// Reads small blobs from the controller of the current session.
pub struct Relay {
    instance_name: String,
    clock: Arc<dyn Clock>,
    /// A connection of its own: relayed bodies must not queue behind the session's keepalives and
    /// assignments, or fill its streams and flow-control window. It reaches the worker endpoint
    /// like the session does; behind a balancer it may reach another replica, whose cache is
    /// colder, which costs a miss and no more.
    channel: Mutex<Option<Channel>>,
    /// Largest blob to ask the controller for; zero until a session advertises one.
    limit: AtomicU64,
    /// Largest `ResolveInputTree` response payload to ask for; zero until advertised.
    tree_limit: AtomicU32,
    in_flight: AtomicUsize,
    tree_in_flight: AtomicUsize,
    /// Told once for every read of a small blob, as it is decided.
    observer: Option<Observer>,
    /// Told once for every `ResolveInputTree` call attempted, as it is decided.
    tree_observer: Option<TreeObserver>,
}

impl fmt::Debug for Relay {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Relay")
            .field("limit", &self.limit)
            .field("tree_limit", &self.tree_limit)
            .field("in_flight", &self.in_flight)
            .field("tree_in_flight", &self.tree_in_flight)
            .finish_non_exhaustive()
    }
}

impl Relay {
    /// A relay that asks nobody until [`Self::set_channel`] and [`Self::adopt`] are called.
    #[must_use]
    pub fn new(instance_name: String, clock: Arc<dyn Clock>) -> Self {
        Self {
            instance_name,
            clock,
            channel: Mutex::new(None),
            limit: AtomicU64::new(0),
            tree_limit: AtomicU32::new(0),
            in_flight: AtomicUsize::new(0),
            tree_in_flight: AtomicUsize::new(0),
            observer: None,
            tree_observer: None,
        }
    }

    /// Calls `observer` once for every read of a small blob, with what became of it and how long
    /// the caller waited for the read's stream (the whole blob for the controller's answer, the
    /// first of it for the store's).
    #[must_use]
    pub fn observing(
        mut self,
        observer: impl Fn(RelayResult, Duration) + Send + Sync + 'static,
    ) -> Self {
        self.observer = Some(Arc::new(observer));
        self
    }

    /// Calls `observer` once for every `ResolveInputTree` call attempted, with what became of it
    /// after SHA-256, protobuf decode, and reachability verification.
    #[must_use]
    pub fn observing_tree(
        mut self,
        observer: impl Fn(TreeResolveResult) + Send + Sync + 'static,
    ) -> Self {
        self.tree_observer = Some(Arc::new(observer));
        self
    }

    /// Replaces the connection relayed reads use; `None` while the session has none. The
    /// connection may be one that dials on first use.
    pub fn set_channel(&self, channel: Option<Channel>) {
        *self.channel.lock() = channel;
    }

    /// Adopts the limit the registered controller advertised; zero turns the relay off.
    pub fn adopt(&self, small_blob_max_bytes: u64) {
        self.limit.store(small_blob_max_bytes, Ordering::Release);
    }

    /// Adopts the `ResolveInputTree` response limit the registered controller advertised; zero
    /// disables `ResolveInputTree`.
    pub fn adopt_tree_limit(&self, tree_resolve_max_bytes: u32) {
        self.tree_limit
            .store(tree_resolve_max_bytes, Ordering::Release);
    }

    /// The limit in force: what the registered controller advertised, zero between sessions.
    #[must_use]
    pub fn limit(&self) -> u64 {
        self.limit.load(Ordering::Acquire)
    }

    /// The `ResolveInputTree` limit in force; zero when unsupported or between sessions.
    #[must_use]
    pub fn tree_limit(&self) -> u32 {
        self.tree_limit.load(Ordering::Acquire)
    }

    /// Takes one of the in-flight slots for `digest`, or `None` when the blob is empty or above the
    /// controller's limit or every slot is taken.
    pub(crate) fn slot(self: &Arc<Self>, digest: Digest) -> Option<Slot> {
        let limit = self.limit();
        if digest.is_empty() || digest.size() > limit {
            return None;
        }
        if self.in_flight.fetch_add(1, Ordering::AcqRel) >= RELAY_MAX_IN_FLIGHT {
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        Some(Slot {
            relay: Arc::clone(self),
            limit,
        })
    }

    /// Reads `digest` from the controller, hedged against `store`, the same read from the store.
    ///
    /// `store` is polled only when the hedge delay ends or the controller cannot answer. When the
    /// store fails the controller gets one more hedge delay to answer, so no read outlasts the
    /// store's own time by more than two hedge delays. The controller's read is not cancelled when
    /// the store wins: it keeps `slot` until the controller answers or [`RELAY_ABANDON_AFTER`].
    pub(crate) async fn read(
        &self,
        slot: Slot,
        digest: Digest,
        store: impl Future<Output = Result<Option<BlobStream>, PortError>>,
    ) -> (Result<Option<BlobStream>, PortError>, Route) {
        let started = self.clock.monotonic();
        let (answer, route, result) = self.hedged(slot, digest, store).await;
        self.observe(result, started);
        (answer, route)
    }

    /// Reads the small blob `digest` from the store without asking the controller, for a read
    /// that got no slot or whose attempt has asked enough; times it as such. A blob the controller
    /// would not be asked about, whatever the slots, is read untimed.
    pub(crate) async fn direct<T>(&self, digest: Digest, store: impl Future<Output = T>) -> T {
        if digest.is_empty() || digest.size() > self.limit() {
            return store.await;
        }
        let started = self.clock.monotonic();
        let answer = store.await;
        self.observe(RelayResult::Direct, started);
        answer
    }

    async fn hedged(
        &self,
        slot: Slot,
        digest: Digest,
        store: impl Future<Output = Result<Option<BlobStream>, PortError>>,
    ) -> (Result<Option<BlobStream>, PortError>, Route, RelayResult) {
        let mut relayed = self.fetch(slot, digest);
        tokio::pin!(store);
        let hedge = self.clock.sleep(RELAY_HEDGE_DELAY);
        tokio::pin!(hedge);
        let controller_first = tokio::select! {
            biased;
            answer = &mut relayed => Some(answer),
            () = &mut hedge => None,
        };
        let answer = if let Some(answer) = controller_first {
            answer
        } else {
            let raced = tokio::select! {
                biased;
                answer = &mut relayed => Ok(answer),
                answer = &mut store => Err(answer),
            };
            match raced {
                Ok(answer) => answer,
                Err(Ok(found)) => return (Ok(found), Route::Store, RelayResult::Overtaken),
                // The store failed while the controller is still answering: it may succeed, for
                // one more hedge delay.
                Err(Err(failure)) => {
                    let grace = Clock::timeout(&self.clock, RELAY_HEDGE_DELAY, &mut relayed).await;
                    return match grace {
                        Ok(answer) => match Self::judge(digest, answer) {
                            Ok(stream) => (Ok(Some(stream)), Route::Relay, RelayResult::Served),
                            Err(result) => (Err(failure), Route::Store, result),
                        },
                        Err(_elapsed) => (Err(failure), Route::Store, RelayResult::Overtaken),
                    };
                }
            }
        };
        match Self::judge(digest, answer) {
            Ok(stream) => (Ok(Some(stream)), Route::Relay, RelayResult::Served),
            Err(result) => (store.await, Route::Store, result),
        }
    }

    fn observe(&self, result: RelayResult, started: Tick) {
        if let Some(observer) = &self.observer {
            observer(
                result,
                self.clock.monotonic().saturating_duration_since(started),
            );
        }
    }

    fn observe_tree(&self, result: TreeResolveResult) {
        if let Some(observer) = &self.tree_observer {
            observer(result);
        }
    }

    /// Takes a slot for a `ResolveInputTree` RPC from both [`TREE_RESOLVE_MAX_IN_FLIGHT`] and
    /// [`RELAY_MAX_IN_FLIGHT`].
    fn tree_slot(self: &Arc<Self>) -> Option<TreeSlot> {
        if self.tree_in_flight.fetch_add(1, Ordering::AcqRel) >= TREE_RESOLVE_MAX_IN_FLIGHT {
            self.tree_in_flight.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        if self.in_flight.fetch_add(1, Ordering::AcqRel) >= RELAY_MAX_IN_FLIGHT {
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
            self.tree_in_flight.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        Some(TreeSlot {
            relay: Arc::clone(self),
        })
    }

    /// Issues a single cache-only `ResolveInputTree` RPC hedged at [`RELAY_HEDGE_DELAY`].
    ///
    /// Returns `None` only when no RPC was attempted (unsupported, unconfigured, empty root, or
    /// saturated). Otherwise verifies SHA-256, protobuf decoding, and `root` reachability before
    /// reporting [`TreeResolveResult`] to the observer and returns `Some(outcome)` carrying any
    /// accepted directories plus `elapsed` so the caller can account for wait time even on fallback.
    /// An overtaken RPC is NOT cancelled so its HTTP/2 stream is never reset against the
    /// controller's rapid-reset limit; it keeps its slot until the controller answers or
    /// [`RELAY_ABANDON_AFTER`].
    pub async fn resolve_input_tree(
        self: &Arc<Self>,
        root: Digest,
        base_roots: &[Digest],
        max_directories: u32,
        max_bytes: u32,
    ) -> Option<TreeResolveOutcome> {
        let tree_limit = self.tree_limit();
        if tree_limit == 0 || root.is_empty() {
            return None;
        }
        let max_bytes = max_bytes.min(tree_limit).min(MAX_TREE_RESOLVE_BYTES);
        if max_directories == 0 || max_bytes == 0 {
            return None;
        }
        let channel = self.channel.lock().clone()?;
        let slot = self.tree_slot()?;
        let root_proto = to_proto(&root).ok()?;
        let base_protos = base_roots
            .iter()
            .filter(|digest| !digest.is_empty() && **digest != root)
            .filter_map(|digest| to_proto(digest).ok())
            .collect();
        let request = worker_proto::ResolveInputTreeRequest {
            instance_name: self.instance_name.clone(),
            root_digest: Some(root_proto),
            base_roots: base_protos,
            max_directories,
            max_bytes,
        };
        let max_decode = (max_bytes as usize).saturating_add(64 * 1024);
        let clock = Arc::clone(&self.clock);
        let started = self.clock.monotonic();
        let task = tokio::spawn(async move {
            let _slot = slot;
            let mut client =
                WorkerCacheServiceClient::new(channel).max_decoding_message_size(max_decode);
            Clock::timeout(
                &clock,
                RELAY_ABANDON_AFTER,
                client.resolve_input_tree(request),
            )
            .await
            .map_err(|_elapsed| tonic::Status::deadline_exceeded("ResolveInputTree abandoned"))?
            .map(tonic::Response::into_inner)
        });
        let mut rpc = Box::pin(async move {
            task.await
                .map_err(|error| tonic::Status::internal(error.to_string()))?
        });
        let hedge = self.clock.sleep(RELAY_HEDGE_DELAY);
        tokio::pin!(hedge);
        let outcome = tokio::select! {
            biased;
            answer = &mut rpc => Some(answer),
            () = &mut hedge => None,
        };
        let elapsed = self.clock.monotonic().saturating_duration_since(started);
        match outcome {
            Some(Ok(response)) => {
                let (directories, result) =
                    verify_tree_response(root, response.directories, response.truncated);
                self.observe_tree(result);
                Some(TreeResolveOutcome {
                    directories,
                    truncated: response.truncated || result == TreeResolveResult::Failed,
                    elapsed,
                })
            }
            Some(Err(status)) => {
                tracing::debug!(%root, %status, "ResolveInputTree failed");
                self.observe_tree(TreeResolveResult::Failed);
                Some(TreeResolveOutcome {
                    directories: Vec::new(),
                    truncated: true,
                    elapsed,
                })
            }
            None => {
                self.observe_tree(TreeResolveResult::Overtaken);
                Some(TreeResolveOutcome {
                    directories: Vec::new(),
                    truncated: true,
                    elapsed,
                })
            }
        }
    }

    /// The controller's blob, or what became of the read when the store's answer is the one to
    /// use.
    fn judge(
        digest: Digest,
        answer: Result<Option<BlobStream>, PortError>,
    ) -> Result<BlobStream, RelayResult> {
        match answer {
            Ok(Some(stream)) => Ok(stream),
            Ok(None) => Err(RelayResult::Missed),
            Err(error) => {
                tracing::debug!(%digest, %error, "the controller could not serve a relayed read");
                Err(RelayResult::Failed)
            }
        }
    }

    /// One `BatchReadBlobs` for `digest` in a task of its own that holds `slot` until the
    /// controller answers or [`RELAY_ABANDON_AFTER`]; [`RemoteCas`] verifies the bytes against the
    /// digest.
    fn fetch(
        &self,
        slot: Slot,
        digest: Digest,
    ) -> impl Future<Output = Result<Option<BlobStream>, PortError>> + Unpin + use<> {
        let channel = self.channel.lock().clone();
        let config = RemoteCasConfig {
            instance_name: self.instance_name.clone(),
            // A few hundred KiB inside the VPC: compressing only costs the controller CPU.
            compression: Compression::Identity,
            max_batch_bytes: usize::try_from(slot.limit).unwrap_or(usize::MAX),
            ..RemoteCasConfig::default()
        };
        let clock = Arc::clone(&self.clock);
        let task = tokio::spawn(async move {
            let _slot = slot;
            let Some(channel) = channel else {
                return Err(PortError::unavailable(io::Error::other(
                    "no relay connection",
                )));
            };
            let cas = RemoteCas::with_config(channel, config);
            Clock::timeout(
                &clock,
                RELAY_ABANDON_AFTER,
                cas.read(digest, ByteRange::FULL),
            )
            .await
            .unwrap_or_else(|_elapsed| {
                Err(PortError::unavailable(io::Error::other(
                    "the controller did not answer a relayed read",
                )))
            })
        });
        Box::pin(async move {
            task.await.unwrap_or_else(|error| {
                Err(PortError::unavailable(io::Error::other(error.to_string())))
            })
        })
    }
}

/// One of the [`RELAY_MAX_IN_FLIGHT`] relayed reads a worker may have in flight, returned on drop,
/// with the limit in force when it was taken.
pub(crate) struct Slot {
    relay: Arc<Relay>,
    limit: u64,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.relay.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

struct TreeSlot {
    relay: Arc<Relay>,
}

impl Drop for TreeSlot {
    fn drop(&mut self) {
        self.relay.in_flight.fetch_sub(1, Ordering::AcqRel);
        self.relay.tree_in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Indexes returned directory blobs by computed SHA-256, rejects malformed or empty blobs,
/// keeps only those reachable from `root`, and classifies the outcome for `observe_tree`.
fn verify_tree_response(
    root: Digest,
    raw_dirs: Vec<Bytes>,
    truncated: bool,
) -> (Vec<(Digest, reapi::Directory)>, TreeResolveResult) {
    if raw_dirs.is_empty() {
        return (Vec::new(), TreeResolveResult::Empty);
    }
    let mut candidates: HashMap<Digest, reapi::Directory> = HashMap::with_capacity(raw_dirs.len());
    let mut any_invalid = false;
    for raw in raw_dirs {
        let digest = Digest::from_bytes(&raw);
        if digest.is_empty() {
            any_invalid = true;
            continue;
        }
        let Ok(dir) = reapi::Directory::decode(raw) else {
            tracing::debug!(%digest, "ignoring malformed Directory from ResolveInputTree");
            any_invalid = true;
            continue;
        };
        candidates.entry(digest).or_insert(dir);
    }

    let mut queue = VecDeque::new();
    let mut visited = HashSet::new();
    if candidates.contains_key(&root) {
        visited.insert(root);
        queue.push_back(root);
    }
    let mut accepted = Vec::with_capacity(candidates.len());
    while let Some(digest) = queue.pop_front() {
        let Some(dir) = candidates.remove(&digest) else {
            continue;
        };
        for child in &dir.directories {
            if let Some(child_proto) = child.digest.as_ref()
                && let Ok(child_digest) = from_proto(child_proto)
                && !child_digest.is_empty()
                && candidates.contains_key(&child_digest)
                && visited.insert(child_digest)
            {
                queue.push_back(child_digest);
            }
        }
        accepted.push((digest, dir));
    }

    let result = if any_invalid || accepted.is_empty() || !candidates.is_empty() {
        TreeResolveResult::Failed
    } else if truncated {
        TreeResolveResult::Partial
    } else {
        TreeResolveResult::Served
    };
    (accepted, result)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    use std::future::poll_fn;
    use std::io;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use bytes::Bytes;
    use gang_clock::TestClock;
    use gang_testkit::TestResult;
    use parking_lot::Mutex;
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::watch;
    use tokio::task::JoinHandle;
    use tonic::transport::{Channel, Endpoint};

    use crate::testing::{BlobServer, BlobServerMode};
    use tokio::sync::Notify;

    use super::*;

    const LIMIT: u64 = 256 * 1024;
    const HANG_GUARD: Duration = Duration::from_secs(30);

    struct Rig {
        server: BlobServer,
        relay: Arc<Relay>,
        clock: Arc<TestClock>,
        store_polled: AtomicBool,
        results: Arc<Mutex<Vec<(RelayResult, Duration)>>>,
    }

    impl Rig {
        async fn new() -> TestResult<Self> {
            let server = BlobServer::start().await?;
            let clock = Arc::new(TestClock::default());
            let results = Arc::new(Mutex::new(Vec::new()));
            let relay = Relay::new(String::new(), clock.clone()).observing({
                let results = Arc::clone(&results);
                move |result, elapsed| results.lock().push((result, elapsed))
            });
            relay.set_channel(Some(server.channel()));
            relay.adopt(LIMIT);
            Ok(Self {
                server,
                relay: Arc::new(relay),
                clock,
                store_polled: AtomicBool::new(false),
                results,
            })
        }

        /// What became of the reads so far, in the order it was decided.
        fn results(&self) -> Vec<RelayResult> {
            self.results
                .lock()
                .iter()
                .map(|(result, _)| *result)
                .collect()
        }

        /// How long each read took, in the same order.
        fn elapsed(&self) -> Vec<Duration> {
            self.results
                .lock()
                .iter()
                .map(|(_, elapsed)| *elapsed)
                .collect()
        }

        /// A blob the controller and the store both have.
        fn blob(&self, bytes: &[u8]) -> Digest {
            self.server.insert(Bytes::copy_from_slice(bytes))
        }

        /// The store's read of `bytes`, or of nothing: a closure to be polled at most once.
        fn store(
            &self,
            answer: Result<Option<Bytes>, &'static str>,
        ) -> impl Future<Output = Result<Option<BlobStream>, PortError>> {
            let polled = &self.store_polled;
            async move {
                polled.store(true, Ordering::SeqCst);
                answer
                    .map(|found| found.map(BlobStream::from_bytes))
                    .map_err(PortError::backend)
            }
        }

        fn store_was_polled(&self) -> bool {
            self.store_polled.load(Ordering::SeqCst)
        }

        async fn read(
            &self,
            digest: Digest,
            store: impl Future<Output = Result<Option<BlobStream>, PortError>>,
        ) -> TestResult<(Option<Bytes>, Route)> {
            let slot = self.relay.slot(digest).ok_or("no relay slot")?;
            let (answer, route) =
                tokio::time::timeout(HANG_GUARD, self.relay.read(slot, digest, store)).await?;
            let bytes = match answer? {
                Some(stream) => Some(stream.collect().await?),
                None => None,
            };
            Ok((bytes, route))
        }
    }

    /// The client connection preface that opens every HTTP/2 connection.
    const PREFACE_LEN: usize = 24;
    const FRAME_HEADER_LEN: usize = 9;
    const FRAME_TYPE_HEADERS: u8 = 0x1;

    /// A socket that counts the HEADERS frames read from it, so a test knows when a request has
    /// reached the controller.
    struct CountingIo {
        socket: TcpStream,
        seen: Vec<u8>,
        parsed: usize,
        requests: watch::Sender<usize>,
    }

    impl CountingIo {
        fn count(&mut self, fresh: &[u8]) {
            self.seen.extend_from_slice(fresh);
            if self.parsed == 0 && self.seen.len() >= PREFACE_LEN {
                self.parsed = PREFACE_LEN;
            }
            while self.parsed > 0 && self.seen.len() >= self.parsed + FRAME_HEADER_LEN {
                let header = &self.seen[self.parsed..self.parsed + FRAME_HEADER_LEN];
                let length = usize::from(header[0]) << 16
                    | usize::from(header[1]) << 8
                    | usize::from(header[2]);
                let end = self.parsed + FRAME_HEADER_LEN + length;
                if self.seen.len() < end {
                    break;
                }
                if header[3] == FRAME_TYPE_HEADERS {
                    self.requests.send_modify(|requests| *requests += 1);
                }
                self.parsed = end;
            }
        }
    }

    impl AsyncRead for CountingIo {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let before = buf.filled().len();
            let polled = Pin::new(&mut self.socket).poll_read(cx, buf);
            if matches!(polled, Poll::Ready(Ok(()))) {
                let fresh = buf.filled()[before..].to_vec();
                self.count(&fresh);
            }
            polled
        }
    }

    impl AsyncWrite for CountingIo {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.socket).poll_write(cx, bytes)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.socket).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.socket).poll_shutdown(cx)
        }
    }

    /// A controller whose runtime is behind: its HTTP/2 connection takes every frame in, but no
    /// stream is ever accepted. h2 closes the connection of a peer that resets 20 such streams.
    struct StalledController {
        endpoint: Endpoint,
        requests: watch::Receiver<usize>,
        /// Why the connection ended, once it has.
        ended: Arc<Mutex<Option<String>>>,
        task: JoinHandle<()>,
    }

    impl StalledController {
        async fn start() -> TestResult<Self> {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let endpoint = Endpoint::from_shared(format!("http://{}", listener.local_addr()?))?;
            let (requests, seen) = watch::channel(0);
            let ended = Arc::new(Mutex::new(None));
            let task = tokio::spawn({
                let ended = Arc::clone(&ended);
                async move {
                    let Ok((socket, _)) = listener.accept().await else {
                        return;
                    };
                    let io = CountingIo {
                        socket,
                        seen: Vec::new(),
                        parsed: 0,
                        requests,
                    };
                    let Ok(mut connection) = h2::server::handshake(io).await else {
                        return;
                    };
                    let outcome = poll_fn(|cx| connection.poll_closed(cx)).await;
                    *ended.lock() = Some(format!("{outcome:?}"));
                }
            });
            Ok(Self {
                endpoint,
                requests: seen,
                ended,
                task,
            })
        }

        fn channel(&self) -> Channel {
            self.endpoint.connect_lazy()
        }

        /// Completes when `count` requests have reached the connection.
        async fn requests_reach(&mut self, count: usize) -> TestResult {
            let reached =
                tokio::time::timeout(HANG_GUARD, self.requests.wait_for(|seen| *seen >= count))
                    .await?
                    .is_ok();
            if !reached {
                return Err(format!(
                    "the controller closed the connection ({:?}) before request {count}",
                    self.ended()
                )
                .into());
            }
            Ok(())
        }

        fn ended(&self) -> Option<String> {
            self.ended.lock().clone()
        }
    }

    impl Drop for StalledController {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    /// Asks the controller for `count` small blobs one after another, each overtaken by a store
    /// that answers once the controller has the request; returns how many the controller was asked
    /// for. A read that finds no slot is not asked.
    async fn overtake(
        rig: &Rig,
        controller: &mut StalledController,
        count: usize,
    ) -> TestResult<usize> {
        let digest = Digest::from_bytes(b"small");
        let mut asked = 0;
        for _ in 0..count {
            let Some(slot) = rig.relay.slot(digest) else {
                continue;
            };
            asked += 1;
            let arrived = controller.requests_reach(asked);
            let store = async {
                arrived
                    .await
                    .map_err(|error| PortError::backend(io::Error::other(error.to_string())))?;
                Ok(Some(BlobStream::from_bytes(Bytes::from_static(
                    b"from the store",
                ))))
            };
            let finished = AtomicBool::new(false);
            let read = async {
                let read = rig.relay.read(slot, digest, store).await;
                finished.store(true, Ordering::SeqCst);
                read
            };
            let hedge = async {
                while !finished.load(Ordering::SeqCst) {
                    rig.clock.advance(RELAY_HEDGE_DELAY);
                    tokio::task::yield_now().await;
                }
            };
            let ((answer, route), ()) =
                tokio::time::timeout(HANG_GUARD, async { tokio::join!(read, hedge) }).await?;
            assert_eq!(route, Route::Store);
            answer?;
        }
        Ok(asked)
    }

    #[tokio::test]
    async fn overtaken_reads_never_reset_streams_the_controller_has_not_accepted() -> TestResult {
        let rig = Rig::new().await?;
        let mut controller = StalledController::start().await?;
        rig.relay.set_channel(Some(controller.channel()));

        let asked = overtake(&rig, &mut controller, 40).await?;

        assert_eq!(asked, RELAY_MAX_IN_FLIGHT, "the rest went to the store");
        assert_eq!(
            controller.ended(),
            None,
            "the controller kept the connection: no stream was reset"
        );
        assert_eq!(rig.results(), [RelayResult::Overtaken; RELAY_MAX_IN_FLIGHT]);
        Ok(())
    }

    #[tokio::test]
    async fn an_overtaken_read_holds_its_slot_until_the_controller_answers_or_the_bound()
    -> TestResult {
        let rig = Rig::new().await?;
        let mut controller = StalledController::start().await?;
        rig.relay.set_channel(Some(controller.channel()));
        overtake(&rig, &mut controller, RELAY_MAX_IN_FLIGHT).await?;
        let digest = Digest::from_bytes(b"small");
        assert!(
            rig.relay.slot(digest).is_none(),
            "a stalled controller fills the slots: nothing more is asked of it"
        );

        rig.clock.advance(RELAY_ABANDON_AFTER);
        let freed = tokio::time::timeout(HANG_GUARD, async {
            loop {
                if let Some(slot) = rig.relay.slot(digest) {
                    break slot;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;

        assert!(freed.is_ok(), "the bound gives the slots back");
        assert_eq!(
            controller.ended(),
            None,
            "abandoning at most the slots' worth of reads stays under the controller's limit"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_controller_answer_wins_and_the_store_is_never_read() -> TestResult {
        let rig = Rig::new().await?;
        let digest = rig.blob(b"held by the controller");

        let (bytes, route) = rig.read(digest, rig.store(Ok(None))).await?;

        assert_eq!(bytes, Some(Bytes::from_static(b"held by the controller")));
        assert_eq!(route, Route::Relay);
        assert!(!rig.store_was_polled(), "the store read never started");
        Ok(())
    }

    #[tokio::test]
    async fn a_miss_an_error_and_wrong_bytes_start_the_store_read_at_once() -> TestResult {
        let rig = Rig::new().await?;
        let held = rig.blob(b"the right bytes");
        let absent = Digest::from_bytes(b"not on the controller");
        let answer = || Ok(Some(Bytes::from_static(b"from the store")));

        // None of these advances the clock: the store read starts without waiting for the hedge.
        let (bytes, route) = rig.read(absent, rig.store(answer())).await?;
        assert_eq!(
            (bytes, route),
            (Some(Bytes::from_static(b"from the store")), Route::Store)
        );

        rig.server.set_mode(BlobServerMode::Refuse);
        let (_, route) = rig.read(held, rig.store(answer())).await?;
        assert_eq!(route, Route::Store, "a refusing controller");

        rig.server.set_mode(BlobServerMode::Corrupt);
        let (bytes, route) = rig.read(held, rig.store(answer())).await?;
        assert_eq!(
            (bytes, route),
            (Some(Bytes::from_static(b"from the store")), Route::Store),
            "wrong bytes are never accepted"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_connection_that_is_not_there_is_read_around() -> TestResult {
        let rig = Rig::new().await?;
        let digest = rig.blob(b"small");
        rig.relay.set_channel(None);

        let (_, route) = rig
            .read(digest, rig.store(Ok(Some(Bytes::from_static(b"small")))))
            .await?;

        assert_eq!(route, Route::Store);
        Ok(())
    }

    #[tokio::test]
    async fn a_slow_controller_is_raced_by_the_store_after_the_hedge_delay() -> TestResult {
        let rig = Rig::new().await?;
        let digest = rig.blob(b"slow to arrive");
        rig.server.set_mode(BlobServerMode::Hold);

        let waiting = async {
            rig.server.reads_reach(1).await;
            assert!(
                !rig.store_was_polled(),
                "the store waits out the hedge delay"
            );
            rig.clock.advance(RELAY_HEDGE_DELAY);
        };
        let (read, steps_done) = tokio::join!(
            rig.read(
                digest,
                rig.store(Ok(Some(Bytes::from_static(b"from the store"))))
            ),
            tokio::time::timeout(HANG_GUARD, waiting),
        );
        steps_done?;

        let (bytes, route) = read?;
        assert_eq!(
            route,
            Route::Store,
            "the store answered while the controller held its answer"
        );
        assert_eq!(rig.results(), [RelayResult::Overtaken]);
        assert_eq!(
            rig.elapsed(),
            [RELAY_HEDGE_DELAY],
            "timed from the start of the read to the store's answer, on the relay's clock"
        );
        assert_eq!(bytes, Some(Bytes::from_static(b"from the store")));
        Ok(())
    }

    #[tokio::test]
    async fn a_controller_that_answers_after_the_hedge_delay_still_wins_a_slower_store()
    -> TestResult {
        let rig = Rig::new().await?;
        let digest = rig.blob(b"slow to arrive");
        rig.server.set_mode(BlobServerMode::Hold);
        let store_gate = Arc::new(Notify::new());
        let store = {
            let gate = Arc::clone(&store_gate);
            async move {
                gate.notified().await;
                Ok(Some(BlobStream::from_bytes(Bytes::from_static(
                    b"from the store",
                ))))
            }
        };

        let steps = async {
            rig.server.reads_reach(1).await;
            rig.clock.advance(RELAY_HEDGE_DELAY);
            // The store read is running beside the controller's; the controller answers first.
            rig.server.release();
        };
        let (read, steps_done) = tokio::join!(
            rig.read(digest, store),
            tokio::time::timeout(HANG_GUARD, steps)
        );
        steps_done?;
        let (bytes, route) = read?;

        assert_eq!(
            route,
            Route::Relay,
            "on a miss the controller still wins, so its cache fills"
        );
        assert_eq!(bytes, Some(Bytes::from_static(b"slow to arrive")));
        Ok(())
    }

    #[tokio::test]
    async fn a_store_failure_waits_for_the_controller_that_is_still_answering() -> TestResult {
        let rig = Rig::new().await?;
        let digest = rig.blob(b"only the controller has it");
        rig.server.set_mode(BlobServerMode::Hold);

        let steps = async {
            rig.server.reads_reach(1).await;
            rig.clock.advance(RELAY_HEDGE_DELAY);
            tokio::time::timeout(HANG_GUARD, async {
                while !rig.store_was_polled() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the store read started");
            rig.server.release();
        };
        let (read, steps_done) = tokio::join!(
            rig.read(digest, rig.store(Err("the store is unavailable"))),
            tokio::time::timeout(HANG_GUARD, steps),
        );
        steps_done?;

        assert_eq!(read?.1, Route::Relay);
        Ok(())
    }

    #[tokio::test]
    async fn a_store_failure_with_a_silent_controller_ends_after_one_more_hedge_delay() -> TestResult
    {
        let rig = Rig::new().await?;
        let digest = rig.blob(b"nobody answers");
        rig.server.set_mode(BlobServerMode::Hold);
        let finished = AtomicBool::new(false);

        let read = async {
            let read = rig
                .read(digest, rig.store(Err("the store is unavailable")))
                .await;
            finished.store(true, Ordering::SeqCst);
            read
        };
        let clock = async {
            rig.server.reads_reach(1).await;
            while !finished.load(Ordering::SeqCst) {
                rig.clock.advance(RELAY_HEDGE_DELAY);
                tokio::task::yield_now().await;
            }
        };
        let (read, ()) =
            tokio::time::timeout(HANG_GUARD, async { tokio::join!(read, clock) }).await?;

        let error = read.expect_err("the store's error is the answer");
        assert!(
            error.to_string().contains("the store is unavailable"),
            "{error}"
        );
        assert_eq!(rig.results(), [RelayResult::Overtaken]);
        Ok(())
    }

    #[tokio::test]
    async fn every_read_asked_of_the_controller_is_counted_by_what_became_of_it() -> TestResult {
        let rig = Rig::new().await?;
        let held = rig.blob(b"held by the controller");
        let absent = Digest::from_bytes(b"not on the controller");
        let answer = || Ok(Some(Bytes::from_static(b"from the store")));

        rig.read(held, rig.store(answer())).await?;
        rig.read(absent, rig.store(answer())).await?;
        rig.server.set_mode(BlobServerMode::Refuse);
        rig.read(held, rig.store(answer())).await?;
        rig.server.set_mode(BlobServerMode::Corrupt);
        rig.read(held, rig.store(answer())).await?;

        assert_eq!(
            rig.results(),
            [
                RelayResult::Served,
                RelayResult::Missed,
                RelayResult::Failed,
                RelayResult::Failed,
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_read_that_asked_nobody_is_timed_as_direct_and_only_when_it_is_small() -> TestResult {
        let rig = Rig::new().await?;
        let small = Digest::from_bytes(b"small");
        let large = Digest::from_bytes(&vec![1_u8; usize::try_from(LIMIT)? + 1]);
        let slow = |clock: Arc<TestClock>| async move {
            clock.advance(Duration::from_millis(7));
        };

        rig.relay.direct(small, slow(rig.clock.clone())).await;
        rig.relay.direct(large, slow(rig.clock.clone())).await;
        rig.relay
            .direct(Digest::EMPTY, slow(rig.clock.clone()))
            .await;
        rig.relay.adopt(0);
        rig.relay.direct(small, slow(rig.clock.clone())).await;

        assert_eq!(rig.results(), [RelayResult::Direct]);
        assert_eq!(
            rig.elapsed(),
            [Duration::from_millis(7)],
            "a blob the controller would not be asked about is not a small read"
        );
        Ok(())
    }

    #[tokio::test]
    async fn only_blobs_up_to_the_advertised_limit_take_a_slot() -> TestResult {
        let rig = Rig::new().await?;
        let at_limit = Digest::from_bytes(&vec![1_u8; usize::try_from(LIMIT)?]);
        let over = Digest::from_bytes(&vec![2_u8; usize::try_from(LIMIT)? + 1]);

        assert!(
            rig.relay.slot(at_limit).is_some(),
            "a blob of exactly the limit"
        );
        assert!(rig.relay.slot(over).is_none(), "one byte over");
        assert!(rig.relay.slot(Digest::EMPTY).is_none(), "the empty blob");
        rig.relay.adopt(0);
        assert!(
            rig.relay.slot(at_limit).is_none(),
            "a controller that keeps no small blobs"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_worker_has_at_most_sixteen_relayed_reads_in_flight() -> TestResult {
        let rig = Rig::new().await?;
        let digest = Digest::from_bytes(b"small");

        let slots: Vec<_> = (0..RELAY_MAX_IN_FLIGHT)
            .filter_map(|_| rig.relay.slot(digest))
            .collect();
        assert_eq!(slots.len(), RELAY_MAX_IN_FLIGHT);
        assert!(
            rig.relay.slot(digest).is_none(),
            "no slot left: go to the store"
        );
        drop(slots);
        assert!(rig.relay.slot(digest).is_some(), "slots come back");
        Ok(())
    }

    #[tokio::test]
    async fn resolve_input_tree_subcap_leaves_slots_for_single_blob_reads() -> TestResult {
        let rig = Rig::new().await?;
        let digest = Digest::from_bytes(b"small");

        let tree_slots: Vec<_> = (0..TREE_RESOLVE_MAX_IN_FLIGHT)
            .filter_map(|_| rig.relay.tree_slot())
            .collect();
        assert_eq!(tree_slots.len(), TREE_RESOLVE_MAX_IN_FLIGHT);
        assert!(rig.relay.tree_slot().is_none(), "tree subcap enforced");

        let blob_slots: Vec<_> = (0..(RELAY_MAX_IN_FLIGHT - TREE_RESOLVE_MAX_IN_FLIGHT))
            .filter_map(|_| rig.relay.slot(digest))
            .collect();
        assert_eq!(
            blob_slots.len(),
            RELAY_MAX_IN_FLIGHT - TREE_RESOLVE_MAX_IN_FLIGHT
        );
        assert!(rig.relay.slot(digest).is_none(), "shared pool exhausted");

        drop(tree_slots);
        assert!(rig.relay.tree_slot().is_some(), "tree slots come back");
        drop(blob_slots);
        Ok(())
    }

    #[tokio::test]
    async fn resolve_input_tree_hedges_without_resetting_stalled_stream() -> TestResult {
        let clock = Arc::new(TestClock::default());
        let results = Arc::new(Mutex::new(Vec::new()));
        let relay = Arc::new(Relay::new(String::new(), clock.clone()).observing_tree({
            let results = Arc::clone(&results);
            move |result| results.lock().push(result)
        }));
        let mut controller = StalledController::start().await?;
        relay.set_channel(Some(controller.channel()));
        relay.adopt_tree_limit(MAX_TREE_RESOLVE_BYTES);

        let root = Digest::from_bytes(b"root");
        let finished = AtomicBool::new(false);
        let call = async {
            let answer = relay
                .resolve_input_tree(root, &[], 64, MAX_TREE_RESOLVE_BYTES)
                .await;
            finished.store(true, Ordering::SeqCst);
            answer
        };
        let hedge = async {
            controller.requests_reach(1).await?;
            while !finished.load(Ordering::SeqCst) {
                clock.advance(RELAY_HEDGE_DELAY);
                tokio::task::yield_now().await;
            }
            TestResult::Ok(())
        };
        let (answer, hedge_res) =
            tokio::time::timeout(HANG_GUARD, async { tokio::join!(call, hedge) }).await?;
        hedge_res?;
        let outcome = answer.expect("overtaken RPC reports waited time");
        assert!(
            outcome.directories.is_empty(),
            "overtaken RPC falls back to BFS"
        );
        assert!(outcome.truncated);
        assert!(outcome.elapsed >= RELAY_HEDGE_DELAY);
        assert_eq!(*results.lock(), [TreeResolveResult::Overtaken]);
        assert_eq!(
            controller.ended(),
            None,
            "stalled connection stays open with zero stream reset"
        );
        // Slot stays held until RELAY_ABANDON_AFTER.
        assert_eq!(relay.tree_in_flight.load(Ordering::Acquire), 1);
        clock.advance(RELAY_ABANDON_AFTER);
        let freed = tokio::time::timeout(HANG_GUARD, async {
            loop {
                if relay.tree_in_flight.load(Ordering::Acquire) == 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(freed.is_ok(), "abandoned tree slot returns after bound");
        assert_eq!(controller.ended(), None);
        Ok(())
    }

    #[tokio::test]
    async fn resolve_input_tree_classifies_leftover_unreachable_blobs_as_failed() -> TestResult {
        struct StubTreeServer {
            directories: Vec<Bytes>,
        }

        #[tonic::async_trait]
        impl worker_proto::worker_cache_service_server::WorkerCacheService for StubTreeServer {
            async fn resolve_input_tree(
                &self,
                _request: tonic::Request<worker_proto::ResolveInputTreeRequest>,
            ) -> Result<tonic::Response<worker_proto::ResolveInputTreeResponse>, tonic::Status>
            {
                Ok(tonic::Response::new(
                    worker_proto::ResolveInputTreeResponse {
                        directories: self.directories.clone(),
                        truncated: false,
                    },
                ))
            }
        }

        let root_dir = reapi::Directory {
            files: vec![reapi::FileNode {
                name: "root.txt".to_owned(),
                digest: Some(to_proto(&Digest::from_bytes(b"root-file"))?),
                ..Default::default()
            }],
            ..Default::default()
        };
        let root_bytes = Bytes::from(root_dir.encode_to_vec());
        let root_digest = Digest::from_bytes(&root_bytes);

        let extra_dir = reapi::Directory {
            files: vec![reapi::FileNode {
                name: "corrupt-or-unrelated.txt".to_owned(),
                digest: Some(to_proto(&Digest::from_bytes(b"extra-file"))?),
                ..Default::default()
            }],
            ..Default::default()
        };
        let extra_bytes = Bytes::from(extra_dir.encode_to_vec());

        let raw_dirs = vec![root_bytes, extra_bytes];
        let (accepted, result) = verify_tree_response(root_digest, raw_dirs.clone(), false);
        assert_eq!(accepted, vec![(root_digest, root_dir.clone())]);
        assert_eq!(result, TreeResolveResult::Failed);

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let incoming = futures::stream::unfold(listener, |listener| async move {
            let (conn, _) = listener.accept().await.ok()?;
            Some((Ok::<_, io::Error>(conn), listener))
        });
        let service = worker_proto::worker_cache_service_server::WorkerCacheServiceServer::new(
            StubTreeServer {
                directories: raw_dirs,
            },
        );
        let server_task = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(incoming)
                .await;
        });
        let channel = Endpoint::from_shared(format!("http://{addr}"))?
            .connect()
            .await?;

        let clock = Arc::new(TestClock::default());
        let results = Arc::new(Mutex::new(Vec::new()));
        let relay = Arc::new(Relay::new(String::new(), clock).observing_tree({
            let results = Arc::clone(&results);
            move |result| results.lock().push(result)
        }));
        relay.set_channel(Some(channel));
        relay.adopt_tree_limit(MAX_TREE_RESOLVE_BYTES);

        let outcome = tokio::time::timeout(
            HANG_GUARD,
            relay.resolve_input_tree(root_digest, &[], 64, MAX_TREE_RESOLVE_BYTES),
        )
        .await?
        .expect("RPC attempted");
        server_task.abort();

        assert_eq!(outcome.directories, vec![(root_digest, root_dir)]);
        assert!(outcome.truncated);
        assert_eq!(*results.lock(), [TreeResolveResult::Failed]);
        Ok(())
    }
}
