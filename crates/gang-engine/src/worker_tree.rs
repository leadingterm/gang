//! Cache-only, lockstep Merkle-diff `ResolveInputTree` gRPC service for the worker plane.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gang_cas::{MAX_TREE_RESOLVE_BYTES, MAX_TREE_RESOLVE_DIRECTORIES};
use gang_clock::Clock;
use gang_reapi::build::bazel::remote::execution::v2 as reapi;
use gang_reapi::from_proto;
use gang_reapi::leadingterm::gang::worker::v1 as proto;
use gang_reapi::leadingterm::gang::worker::v1::worker_cache_service_server::{
    WorkerCacheService, WorkerCacheServiceServer,
};
use gang_spi::ContentStore;
use gang_types::Digest;
use prost::Message as _;
use tonic::{Request, Response, Status};

use crate::cache_limit;
use crate::reapi_cas::{BlobPermit, InflightBlobBudget, directory_entry_bytes, response_space};

/// Maximum depth descended by `ResolveInputTree` (root is depth 0; 32 covers depths `0..=31`).
pub const MAX_TREE_RESOLVE_DEPTH: usize = 32;

/// Maximum number of `base_roots` accepted from one `ResolveInputTreeRequest`.
pub const MAX_TREE_RESOLVE_BASE_ROOTS: usize = 4;

/// Maximum base-directory cache lookups performed during one `ResolveInputTree` call.
pub const MAX_TREE_RESOLVE_BASE_LOOKUPS: usize = MAX_TREE_RESOLVE_DIRECTORIES * 2;

/// Wall-clock deadline for one `ResolveInputTree` BFS traversal on the controller.
pub const TREE_RESOLVE_DEADLINE: Duration = Duration::from_millis(10);

/// Largest `ResolveInputTree` response payload advertised for a controller with `store_limit`
/// small-blob caching and `max_message_size` gRPC framing.
#[must_use]
pub fn tree_resolve_limit(store_limit: u64, max_message_size: u64) -> u32 {
    const FRAMING: u64 = 64 * 1024;
    const CLIENT_DECODE_LIMIT: u64 = 4 * 1024 * 1024;
    if store_limit == 0 {
        return 0;
    }
    let grpc_cap = max_message_size
        .min(CLIENT_DECODE_LIMIT)
        .saturating_sub(FRAMING);
    let cap = u64::from(MAX_TREE_RESOLVE_BYTES).min(grpc_cap);
    u32::try_from(cap).unwrap_or(MAX_TREE_RESOLVE_BYTES)
}

/// Stateless `leadingterm.gang.worker.v1.WorkerCacheService` server backed solely by the store's
/// in-memory small-blob cache and the existing [`InflightBlobBudget`].
pub struct WorkerTreeService<C> {
    store: Arc<C>,
    budget: InflightBlobBudget,
    clock: Arc<dyn Clock>,
    max_response_bytes: u32,
    data_plane: Option<tokio::runtime::Handle>,
}

impl<C> Clone for WorkerTreeService<C> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            budget: self.budget.clone(),
            clock: Arc::clone(&self.clock),
            max_response_bytes: self.max_response_bytes,
            data_plane: self.data_plane.clone(),
        }
    }
}

impl<C: fmt::Debug> fmt::Debug for WorkerTreeService<C> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WorkerTreeService")
            .field("store", &self.store)
            .field("max_response_bytes", &self.max_response_bytes)
            .finish_non_exhaustive()
    }
}

impl<C: ContentStore> WorkerTreeService<C> {
    /// Creates a [`WorkerTreeService`] that serves cache-only tree resolution bounded by
    /// `budget`, `clock`, and `max_response_bytes` (clamped to [`MAX_TREE_RESOLVE_BYTES`]).
    #[must_use]
    pub fn new(
        store: Arc<C>,
        budget: InflightBlobBudget,
        clock: Arc<dyn Clock>,
        max_response_bytes: u32,
    ) -> Self {
        Self {
            store,
            budget,
            clock,
            max_response_bytes: max_response_bytes.min(MAX_TREE_RESOLVE_BYTES),
            data_plane: None,
        }
    }

    /// Runs `ResolveInputTree` traversals on `handle` (the data-plane runtime) instead of the
    /// listener's executor thread.
    #[must_use]
    pub fn with_data_plane(mut self, handle: tokio::runtime::Handle) -> Self {
        self.data_plane = Some(handle);
        self
    }

    /// Wraps this service in a tonic [`WorkerCacheServiceServer`].
    #[must_use]
    pub fn into_server(self) -> WorkerCacheServiceServer<Self> {
        WorkerCacheServiceServer::new(self)
    }

    fn resolve(
        &self,
        request: &proto::ResolveInputTreeRequest,
    ) -> Result<(proto::ResolveInputTreeResponse, Option<BlobPermit>), Status> {
        let root_proto = request
            .root_digest
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing root_digest"))?;
        let root_digest = from_proto(root_proto)
            .map_err(|error| Status::invalid_argument(format!("invalid root_digest: {error}")))?;
        if root_digest.is_empty() {
            return Ok((
                proto::ResolveInputTreeResponse {
                    directories: Vec::new(),
                    truncated: false,
                },
                None,
            ));
        }

        let single_dir_max = self.store.small_blob_limit();
        let max_dirs = (request.max_directories as usize).min(MAX_TREE_RESOLVE_DIRECTORIES);
        let max_bytes = u64::from(
            request
                .max_bytes
                .min(self.max_response_bytes)
                .min(MAX_TREE_RESOLVE_BYTES),
        );
        if single_dir_max == 0 || max_dirs == 0 || max_bytes == 0 {
            return Ok((
                proto::ResolveInputTreeResponse {
                    directories: Vec::new(),
                    truncated: true,
                },
                None,
            ));
        }

        let base_roots = parse_base_roots(&request.base_roots, root_digest)?;
        let deadline = self.clock.monotonic() + TREE_RESOLVE_DEADLINE;
        let mut state = TraverseState::new(root_digest, base_roots, max_dirs, max_bytes);

        while let Some((digest, depth, base_digests)) = state.queue.pop_front() {
            if self.clock.monotonic() >= deadline || state.directories.len() >= state.max_dirs {
                state.truncated = true;
                break;
            }
            if digest.size() > single_dir_max {
                state.truncated = true;
                continue;
            }
            if state.total_bytes.saturating_add(digest.size()) > state.max_bytes {
                state.truncated = true;
                if state.total_bytes == state.max_bytes {
                    break;
                }
                continue;
            }
            let Some(raw) = self.store.cached_blob(&digest) else {
                state.truncated = true;
                continue;
            };
            let raw_len = u64::try_from(raw.len()).unwrap_or(u64::MAX);
            if raw_len != digest.size() {
                state.truncated = true;
                continue;
            }
            let Some(children) = decode_child_dirs(raw.clone()) else {
                state.truncated = true;
                continue;
            };
            let Some(permit) = self.try_reserve_dir(raw_len, state.total_permit.is_none()) else {
                state.truncated = true;
                break;
            };
            state.push_dir(raw, raw_len, permit);

            if children.is_empty() {
                continue;
            }
            if depth + 1 >= MAX_TREE_RESOLVE_DEPTH {
                state.truncated = true;
                continue;
            }

            let base_maps = self.load_base_maps(
                base_digests.as_slice(),
                single_dir_max,
                deadline,
                &mut state,
            );
            if self.clock.monotonic() >= deadline {
                state.truncated = true;
                break;
            }
            state.enqueue_children(children, depth + 1, &base_maps);
        }

        let response = proto::ResolveInputTreeResponse {
            directories: state.directories,
            truncated: state.truncated,
        };
        if let Some(permit) = state.total_permit.as_mut() {
            permit.shrink(response_space(response.encoded_len() as u64));
        }
        Ok((response, state.total_permit))
    }

    fn try_reserve_dir(&self, raw_len: u64, first: bool) -> Option<BlobPermit> {
        let entry_bytes = directory_entry_bytes(raw_len);
        // Match CasService: reserve both the decoded response and the encoded gRPC frame.
        // On the first directory, also reserve `response_space(2)` for `truncated = true` plus
        // the 5-byte gRPC frame header so the total stays >= response_space(encoded_len).
        let framing = if first { response_space(2) } else { 0 };
        self.try_reserve(entry_bytes.saturating_mul(2).saturating_add(framing))
    }

    fn try_reserve(&self, bytes: u64) -> Option<BlobPermit> {
        self.budget.try_acquire(bytes).unwrap_or_default()
    }

    fn load_base_maps(
        &self,
        base_digests: &[Digest],
        single_dir_max: u64,
        deadline: gang_clock::Tick,
        state: &mut TraverseState,
    ) -> Vec<HashMap<String, Digest>> {
        let mut base_maps = Vec::with_capacity(base_digests.len());
        for &base_digest in base_digests {
            if state.base_lookups >= MAX_TREE_RESOLVE_BASE_LOOKUPS {
                break;
            }
            if self.clock.monotonic() >= deadline {
                state.truncated = true;
                break;
            }
            if base_digest.size() > single_dir_max {
                continue;
            }
            state.base_lookups += 1;
            let Some(raw) = self.store.peek_cached_blob(&base_digest) else {
                continue;
            };
            if u64::try_from(raw.len()).unwrap_or(u64::MAX) != base_digest.size() {
                continue;
            }
            let Some(children) = decode_child_dirs(raw) else {
                continue;
            };
            base_maps.push(children.into_iter().collect());
        }
        base_maps
    }
}

#[derive(Clone, Copy)]
struct BaseSet {
    entries: [Digest; MAX_TREE_RESOLVE_BASE_ROOTS],
    len: u8,
}

impl BaseSet {
    const fn empty() -> Self {
        Self {
            entries: [Digest::EMPTY; MAX_TREE_RESOLVE_BASE_ROOTS],
            len: 0,
        }
    }

    fn as_slice(&self) -> &[Digest] {
        &self.entries[..usize::from(self.len)]
    }

    fn push(&mut self, digest: Digest) {
        let len = usize::from(self.len);
        if len < MAX_TREE_RESOLVE_BASE_ROOTS && !self.as_slice().contains(&digest) {
            self.entries[len] = digest;
            self.len += 1;
        }
    }
}

struct TraverseState {
    queue: VecDeque<(Digest, usize, BaseSet)>,
    visited: HashSet<Digest>,
    directories: Vec<Bytes>,
    total_bytes: u64,
    total_permit: Option<BlobPermit>,
    base_lookups: usize,
    max_dirs: usize,
    max_bytes: u64,
    truncated: bool,
}

impl TraverseState {
    fn new(root_digest: Digest, base_roots: BaseSet, max_dirs: usize, max_bytes: u64) -> Self {
        let mut visited = HashSet::new();
        visited.insert(root_digest);
        let mut queue = VecDeque::new();
        queue.push_back((root_digest, 0, base_roots));
        Self {
            queue,
            visited,
            directories: Vec::new(),
            total_bytes: 0,
            total_permit: None,
            base_lookups: 0,
            max_dirs,
            max_bytes,
            truncated: false,
        }
    }

    fn push_dir(&mut self, raw: Bytes, raw_len: u64, permit: BlobPermit) {
        if let Some(existing) = self.total_permit.as_mut() {
            existing.merge(permit);
        } else {
            self.total_permit = Some(permit);
        }
        self.total_bytes = self.total_bytes.saturating_add(raw_len);
        self.directories.push(raw);
    }

    fn enqueue_children(
        &mut self,
        children: Vec<(String, Digest)>,
        next_depth: usize,
        base_maps: &[HashMap<String, Digest>],
    ) {
        let remaining = self.max_dirs.saturating_sub(self.directories.len());
        for (name, child_digest) in children {
            if child_digest.is_empty() {
                continue;
            }
            if base_maps
                .iter()
                .any(|base| base.get(&name) == Some(&child_digest))
            {
                continue;
            }
            if self.visited.contains(&child_digest) {
                continue;
            }
            if self.queue.len() >= remaining || self.visited.len() >= self.max_dirs {
                self.truncated = true;
                return;
            }
            self.visited.insert(child_digest);
            let mut next_bases = BaseSet::empty();
            for base in base_maps {
                if let Some(&base_child) = base.get(&name)
                    && !base_child.is_empty()
                {
                    next_bases.push(base_child);
                }
            }
            self.queue.push_back((child_digest, next_depth, next_bases));
        }
    }
}

fn parse_base_roots(raw: &[reapi::Digest], root_digest: Digest) -> Result<BaseSet, Status> {
    let mut bases = BaseSet::empty();
    for proto in raw.iter().take(MAX_TREE_RESOLVE_BASE_ROOTS) {
        let digest = from_proto(proto).map_err(|error| {
            Status::invalid_argument(format!("invalid base_roots entry: {error}"))
        })?;
        if !digest.is_empty() && digest != root_digest {
            bases.push(digest);
        }
    }
    Ok(bases)
}

/// Decodes `raw` as a REAPI `Directory`, extracts `(name, digest)` pairs for its child directories,
/// and drops the decoded message immediately.
fn decode_child_dirs(raw: Bytes) -> Option<Vec<(String, Digest)>> {
    let dir = reapi::Directory::decode(raw).ok()?;
    let mut children = Vec::with_capacity(dir.directories.len());
    for node in dir.directories {
        let digest = node.digest.as_ref().and_then(|d| from_proto(d).ok())?;
        children.push((node.name, digest));
    }
    Some(children)
}

#[tonic::async_trait]
impl<C: ContentStore> WorkerCacheService for WorkerTreeService<C> {
    async fn resolve_input_tree(
        &self,
        request: Request<proto::ResolveInputTreeRequest>,
    ) -> Result<Response<proto::ResolveInputTreeResponse>, Status> {
        let (response, permit) = match &self.data_plane {
            Some(handle) => {
                let svc = self.clone();
                let req = request.into_inner();
                handle
                    .spawn(async move { svc.resolve(&req) })
                    .await
                    .map_err(|error| {
                        Status::internal(format!("tree resolve task failed: {error}"))
                    })??
            }
            None => self.resolve(request.get_ref())?,
        };
        Ok(cache_limit::charged_unary(response, permit))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use gang_clock::TestClock;
    use gang_reapi::to_proto;
    use gang_spi::{BlobStream, ByteRange, EngineStore, PortError};
    use gang_testkit::{MemoryContentStore, TestResult};
    use gang_types::NonZeroBytes;
    use tonic::Code;

    use super::*;

    fn put_dir(
        store: &MemoryContentStore,
        dirs: &[(&str, Digest)],
        files: &[(&str, Digest)],
    ) -> (Digest, Bytes) {
        let dir = reapi::Directory {
            directories: dirs
                .iter()
                .map(|(name, digest)| reapi::DirectoryNode {
                    name: (*name).to_owned(),
                    digest: Some(to_proto(digest).expect("valid digest")),
                })
                .collect(),
            files: files
                .iter()
                .map(|(name, digest)| reapi::FileNode {
                    name: (*name).to_owned(),
                    digest: Some(to_proto(digest).expect("valid digest")),
                    is_executable: false,
                    node_properties: None,
                })
                .collect(),
            ..Default::default()
        };
        let bytes = Bytes::from(dir.encode_to_vec());
        let digest = Digest::from_bytes(&bytes);
        store.cache_blob(digest, bytes.clone());
        (digest, bytes)
    }

    fn req(root: Digest, bases: &[Digest]) -> proto::ResolveInputTreeRequest {
        proto::ResolveInputTreeRequest {
            instance_name: String::new(),
            root_digest: Some(to_proto(&root).expect("valid root")),
            base_roots: bases
                .iter()
                .map(|d| to_proto(d).expect("valid base"))
                .collect(),
            max_directories: 64,
            max_bytes: MAX_TREE_RESOLVE_BYTES,
        }
    }

    fn make_service(
        store: Arc<MemoryContentStore>,
        budget: InflightBlobBudget,
        clock: Arc<dyn Clock>,
    ) -> WorkerTreeService<MemoryContentStore> {
        WorkerTreeService::new(store, budget, clock, MAX_TREE_RESOLVE_BYTES)
    }

    fn default_budget() -> InflightBlobBudget {
        InflightBlobBudget::new(NonZeroBytes::mib(4))
    }

    #[test]
    fn tree_resolve_limit_respects_store_and_grpc_caps() {
        assert_eq!(tree_resolve_limit(0, 4 * 1024 * 1024), 0);
        assert_eq!(
            tree_resolve_limit(256 * 1024, 4 * 1024 * 1024),
            MAX_TREE_RESOLVE_BYTES
        );
        assert_eq!(tree_resolve_limit(256 * 1024, 512 * 1024), 448 * 1024);
    }

    #[test]
    fn full_dirty_spine_resolves_in_one_call_without_store_reads() -> TestResult {
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let file = Digest::from_bytes(b"payload");
        let (mut cur, _) = put_dir(&store, &[], &[("f", file)]);
        let mut expected = vec![cur];
        for level in 0..7 {
            let name = format!("d{level}");
            let (parent, _) = put_dir(&store, &[(&name, cur)], &[]);
            cur = parent;
            expected.push(cur);
        }

        let svc = make_service(
            Arc::clone(&store),
            default_budget(),
            Arc::new(TestClock::default()),
        );
        let (resp, permit) = svc.resolve(&req(cur, &[]))?;
        assert!(!resp.truncated);
        assert_eq!(resp.directories.len(), 8);
        assert_eq!(store.read_calls(), 0);
        let got: HashSet<Digest> = resp
            .directories
            .iter()
            .map(|b| Digest::from_bytes(b))
            .collect();
        for d in expected {
            assert!(got.contains(&d), "missing dir {d}");
        }
        assert!(permit.is_some());
        Ok(())
    }

    #[test]
    fn lockstep_merkle_diff_prunes_unchanged_subtrees_at_depth_8() -> TestResult {
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let f_old = Digest::from_bytes(b"old");
        let f_new = Digest::from_bytes(b"new");

        // Build wide unchanged sibling subtrees (each 3 levels deep).
        let mut siblings = Vec::new();
        for i in 0..4 {
            let (leaf, _) = put_dir(
                &store,
                &[],
                &[("s", Digest::from_bytes(format!("sib-{i}").as_bytes()))],
            );
            let (mid, _) = put_dir(&store, &[("inner", leaf)], &[]);
            let (top, _) = put_dir(&store, &[("sub", mid)], &[]);
            siblings.push((format!("sib_{i}"), top));
        }

        // Build base and new 8-level spines differing only in leaf file at depth 7.
        let (mut base_cur, _) = put_dir(&store, &[], &[("target.rs", f_old)]);
        let (mut new_cur, _) = put_dir(&store, &[], &[("target.rs", f_new)]);
        let mut dirty_spine = HashSet::from([new_cur]);
        for level in 0..7 {
            let mut base_children: Vec<(&str, Digest)> =
                siblings.iter().map(|(n, d)| (n.as_str(), *d)).collect();
            let mut new_children = base_children.clone();
            let spine_name = format!("spine_{level}");
            base_children.push((&spine_name, base_cur));
            new_children.push((&spine_name, new_cur));
            let (b_parent, _) = put_dir(&store, &base_children, &[]);
            let (n_parent, _) = put_dir(&store, &new_children, &[]);
            base_cur = b_parent;
            new_cur = n_parent;
            dirty_spine.insert(new_cur);
        }

        let svc = make_service(
            Arc::clone(&store),
            default_budget(),
            Arc::new(TestClock::default()),
        );
        let (resp, _permit) = svc.resolve(&req(new_cur, &[base_cur]))?;
        assert!(!resp.truncated);
        assert_eq!(store.read_calls(), 0);
        let got: HashSet<Digest> = resp
            .directories
            .iter()
            .map(|b| Digest::from_bytes(b))
            .collect();
        assert_eq!(
            got, dirty_spine,
            "only the 8 dirty spine dirs should be returned"
        );
        Ok(())
    }

    #[test]
    fn cache_miss_stops_branch_with_truncated_and_zero_store_reads() -> TestResult {
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let (missing_child, missing_bytes) =
            put_dir(&store, &[], &[("x", Digest::from_bytes(b"x"))]);
        // Plant in backing store only, evict from small-blob cache.
        store.plant(missing_child, missing_bytes);
        store.evict_cached(&missing_child);
        let (present_child, _) = put_dir(&store, &[], &[("y", Digest::from_bytes(b"y"))]);
        let (root, _) = put_dir(
            &store,
            &[("miss", missing_child), ("hit", present_child)],
            &[],
        );

        let svc = make_service(
            Arc::clone(&store),
            default_budget(),
            Arc::new(TestClock::default()),
        );
        let (resp, _) = svc.resolve(&req(root, &[]))?;
        assert!(resp.truncated);
        assert_eq!(store.read_calls(), 0);
        let got: HashSet<Digest> = resp
            .directories
            .iter()
            .map(|b| Digest::from_bytes(b))
            .collect();
        assert!(got.contains(&root));
        assert!(got.contains(&present_child));
        assert!(!got.contains(&missing_child));
        Ok(())
    }

    #[test]
    fn max_directories_cap_truncates_at_64() -> TestResult {
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let mut children = Vec::new();
        for i in 0..70 {
            let (d, _) = put_dir(
                &store,
                &[],
                &[("f", Digest::from_bytes(format!("{i}").as_bytes()))],
            );
            children.push((format!("d{i}"), d));
        }
        let child_refs: Vec<(&str, Digest)> =
            children.iter().map(|(n, d)| (n.as_str(), *d)).collect();
        let (root, _) = put_dir(&store, &child_refs, &[]);

        let svc = make_service(
            Arc::clone(&store),
            default_budget(),
            Arc::new(TestClock::default()),
        );
        let mut request = req(root, &[]);
        request.max_directories = 1000; // must be clamped server-side to 64
        let (resp, _) = svc.resolve(&request)?;
        assert!(resp.truncated);
        assert_eq!(resp.directories.len(), MAX_TREE_RESOLVE_DIRECTORIES);
        Ok(())
    }

    #[test]
    fn max_bytes_and_single_dir_caps_truncate_cleanly() -> TestResult {
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let (child, child_bytes) = put_dir(&store, &[], &[("f", Digest::from_bytes(b"child"))]);
        let (root, root_bytes) = put_dir(&store, &[("c", child)], &[]);

        let svc = make_service(
            Arc::clone(&store),
            default_budget(),
            Arc::new(TestClock::default()),
        );
        let mut request = req(root, &[]);
        request.max_bytes = u32::try_from(root_bytes.len())?;
        assert!(!child_bytes.is_empty());
        let (resp, _) = svc.resolve(&request)?;
        assert!(resp.truncated);
        assert_eq!(resp.directories.len(), 1);
        assert_eq!(Digest::from_bytes(&resp.directories[0]), root);

        // Smaller small_blob_limit skips oversized root directory.
        let tiny_store = Arc::new(MemoryContentStore::new().with_small_blob_limit(4));
        tiny_store.cache_blob(root, root_bytes);
        let tiny_svc = make_service(tiny_store, default_budget(), Arc::new(TestClock::default()));
        let (resp, _) = tiny_svc.resolve(&req(root, &[]))?;
        assert!(resp.truncated);
        assert!(resp.directories.is_empty());
        Ok(())
    }

    #[test]
    fn depth_limit_truncates_chain_deeper_than_32() -> TestResult {
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let (mut cur, _) = put_dir(&store, &[], &[("f", Digest::from_bytes(b"leaf"))]);
        for i in 0..35 {
            let name = format!("l{i}");
            let (parent, _) = put_dir(&store, &[(&name, cur)], &[]);
            cur = parent;
        }

        let svc = make_service(
            Arc::clone(&store),
            default_budget(),
            Arc::new(TestClock::default()),
        );
        let (resp, _) = svc.resolve(&req(cur, &[]))?;
        assert!(resp.truncated);
        assert_eq!(resp.directories.len(), MAX_TREE_RESOLVE_DEPTH);
        Ok(())
    }

    #[test]
    fn max_base_roots_ignores_entries_after_fourth_and_never_prunes_root() -> TestResult {
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let mut children = Vec::new();
        let mut bases = Vec::new();
        for i in 0..5 {
            let (leaf, _) = put_dir(
                &store,
                &[],
                &[("f", Digest::from_bytes(format!("b{i}").as_bytes()))],
            );
            let name = format!("d{i}");
            let (base_root, _) = put_dir(&store, &[(&name, leaf)], &[]);
            children.push((name, leaf));
            bases.push(base_root);
        }
        let child_refs: Vec<(&str, Digest)> =
            children.iter().map(|(n, d)| (n.as_str(), *d)).collect();
        let (root, _) = put_dir(&store, &child_refs, &[]);

        let svc = make_service(
            Arc::clone(&store),
            default_budget(),
            Arc::new(TestClock::default()),
        );
        let (resp, _) = svc.resolve(&req(root, &bases))?;
        assert!(!resp.truncated);
        let got: HashSet<Digest> = resp
            .directories
            .iter()
            .map(|b| Digest::from_bytes(b))
            .collect();
        assert!(got.contains(&root));
        for (_, leaf) in children.iter().take(4) {
            assert!(!got.contains(leaf), "first 4 base roots must prune");
        }
        assert!(
            got.contains(&children[4].1),
            "5th base root must be ignored"
        );

        // Passing root itself as a base must NOT prune root.
        let (resp, _) = svc.resolve(&req(root, &[root]))?;
        assert!(
            resp.directories
                .iter()
                .any(|b| Digest::from_bytes(b) == root)
        );
        Ok(())
    }

    #[test]
    fn budget_exhaustion_returns_truncated_without_blocking() -> TestResult {
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let (child, _) = put_dir(&store, &[], &[("f", Digest::from_bytes(b"child"))]);
        let (root, _) = put_dir(&store, &[("c", child)], &[]);

        let budget = InflightBlobBudget::new(NonZeroBytes::kib(1));
        let held = budget.try_acquire(1024)?.ok_or("budget should acquire")?;
        let svc = make_service(store, budget, Arc::new(TestClock::default()));
        let (resp, permit) = svc.resolve(&req(root, &[]))?;
        assert!(resp.truncated);
        assert!(resp.directories.is_empty());
        assert!(permit.is_none());
        drop(held);
        Ok(())
    }

    #[test]
    fn dag_diamond_and_cycle_deduplicate_without_looping() -> TestResult {
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let (shared, _) = put_dir(&store, &[], &[("s", Digest::from_bytes(b"shared"))]);
        let (left, _) = put_dir(
            &store,
            &[("sub", shared)],
            &[("side", Digest::from_bytes(b"left"))],
        );
        let (right, _) = put_dir(
            &store,
            &[("sub", shared)],
            &[("side", Digest::from_bytes(b"right"))],
        );
        let (root, _) = put_dir(&store, &[("l", left), ("r", right)], &[]);

        let svc = make_service(
            Arc::clone(&store),
            default_budget(),
            Arc::new(TestClock::default()),
        );
        let (resp, _) = svc.resolve(&req(root, &[]))?;
        assert!(!resp.truncated);
        assert_eq!(
            resp.directories.len(),
            4,
            "shared diamond node emitted once"
        );

        // Self-cycle via planted digest.
        let mut fake = [0_u8; 32];
        fake[0] = 0xab;
        let cycle_digest = Digest::new(fake, 10);
        let cycle_dir = reapi::Directory {
            directories: vec![reapi::DirectoryNode {
                name: "self".to_owned(),
                digest: Some(to_proto(&cycle_digest)?),
            }],
            ..Default::default()
        };
        let encoded = Bytes::from(cycle_dir.encode_to_vec());
        let cycle_id = Digest::new(fake, encoded.len() as u64);
        let cycle_dir2 = reapi::Directory {
            directories: vec![reapi::DirectoryNode {
                name: "self".to_owned(),
                digest: Some(to_proto(&cycle_id)?),
            }],
            ..Default::default()
        };
        let enc2 = Bytes::from(cycle_dir2.encode_to_vec());
        let cycle_id = Digest::new(fake, enc2.len() as u64);
        let (resp, _) = {
            let cyc_store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
            cyc_store.cache_blob(cycle_id, enc2);
            make_service(cyc_store, default_budget(), Arc::new(TestClock::default()))
                .resolve(&req(cycle_id, &[]))?
        };
        assert!(!resp.truncated);
        assert_eq!(resp.directories.len(), 1);
        Ok(())
    }

    #[derive(Debug)]
    struct AdvancingCacheStore {
        blobs: HashMap<Digest, Bytes>,
        clock: Arc<TestClock>,
        advance_after: usize,
        lookups: AtomicUsize,
    }

    impl ContentStore for AdvancingCacheStore {
        fn small_blob_limit(&self) -> u64 {
            64 * 1024
        }

        fn cached_blob(&self, digest: &Digest) -> Option<Bytes> {
            let n = self.lookups.fetch_add(1, Ordering::Relaxed) + 1;
            if n == self.advance_after {
                self.clock.advance(TREE_RESOLVE_DEADLINE);
            }
            self.blobs.get(digest).cloned()
        }

        fn peek_cached_blob(&self, digest: &Digest) -> Option<Bytes> {
            self.cached_blob(digest)
        }

        async fn find_missing(&self, _: &[Digest], _: &mut Vec<Digest>) -> Result<(), PortError> {
            panic!("never called")
        }

        async fn read(&self, _: Digest, _: ByteRange) -> Result<Option<BlobStream>, PortError> {
            panic!("never called")
        }

        async fn write(&self, _: Digest, _: BlobStream) -> Result<(), PortError> {
            panic!("never called")
        }

        fn usage(&self) -> Option<EngineStore> {
            None
        }
    }

    #[test]
    fn wall_clock_deadline_truncates_traversal() -> TestResult {
        let clock = Arc::new(TestClock::default());
        let tmp = MemoryContentStore::new().with_small_blob_limit(64 * 1024);
        let (c2, b2) = put_dir(&tmp, &[], &[("f", Digest::from_bytes(b"2"))]);
        let (c1, b1) = put_dir(&tmp, &[("c2", c2)], &[]);
        let (root, br) = put_dir(&tmp, &[("c1", c1)], &[]);
        let mut blobs = HashMap::new();
        blobs.insert(c2, b2);
        blobs.insert(c1, b1);
        blobs.insert(root, br);

        let store = Arc::new(AdvancingCacheStore {
            blobs,
            clock: Arc::clone(&clock),
            advance_after: 1,
            lookups: AtomicUsize::new(0),
        });
        let svc = WorkerTreeService::new(store, default_budget(), clock, MAX_TREE_RESOLVE_BYTES);
        let (resp, _) = svc.resolve(&req(root, &[]))?;
        assert!(resp.truncated);
        assert_eq!(resp.directories.len(), 1);
        Ok(())
    }

    #[test]
    fn validates_root_digest_and_handles_empty_root() -> TestResult {
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let svc = make_service(store, default_budget(), Arc::new(TestClock::default()));

        let missing = proto::ResolveInputTreeRequest {
            instance_name: String::new(),
            root_digest: None,
            base_roots: Vec::new(),
            max_directories: 64,
            max_bytes: MAX_TREE_RESOLVE_BYTES,
        };
        assert_eq!(
            svc.resolve(&missing).expect_err("missing").code(),
            Code::InvalidArgument
        );

        let (empty_resp, permit) = svc.resolve(&req(Digest::EMPTY, &[]))?;
        assert!(!empty_resp.truncated);
        assert!(empty_resp.directories.is_empty());
        assert!(permit.is_none());
        Ok(())
    }

    #[test]
    fn resolve_offloads_to_data_plane_runtime_when_configured() -> TestResult {
        use parking_lot::Mutex;

        #[derive(Debug)]
        struct ThreadRecordingStore {
            blobs: HashMap<Digest, Bytes>,
            threads: Mutex<Vec<Option<String>>>,
        }

        impl ContentStore for ThreadRecordingStore {
            fn small_blob_limit(&self) -> u64 {
                64 * 1024
            }

            fn cached_blob(&self, digest: &Digest) -> Option<Bytes> {
                self.threads
                    .lock()
                    .push(std::thread::current().name().map(str::to_owned));
                self.blobs.get(digest).cloned()
            }

            async fn find_missing(
                &self,
                _: &[Digest],
                _: &mut Vec<Digest>,
            ) -> Result<(), PortError> {
                panic!("never called")
            }

            async fn read(&self, _: Digest, _: ByteRange) -> Result<Option<BlobStream>, PortError> {
                panic!("never called")
            }

            async fn write(&self, _: Digest, _: BlobStream) -> Result<(), PortError> {
                panic!("never called")
            }

            fn usage(&self) -> Option<EngineStore> {
                None
            }
        }

        let tmp = MemoryContentStore::new().with_small_blob_limit(64 * 1024);
        let (root, bytes) = put_dir(&tmp, &[], &[("f", Digest::from_bytes(b"payload"))]);
        let mut blobs = HashMap::new();
        blobs.insert(root, bytes);
        let store = Arc::new(ThreadRecordingStore {
            blobs,
            threads: Mutex::new(Vec::new()),
        });

        let caller_rt = tokio::runtime::Builder::new_current_thread()
            .thread_name("test-control")
            .enable_all()
            .build()?;
        let data_plane_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("test-data-plane")
            .enable_all()
            .build()?;

        let svc = WorkerTreeService::new(
            Arc::clone(&store),
            default_budget(),
            Arc::new(TestClock::default()),
            MAX_TREE_RESOLVE_BYTES,
        )
        .with_data_plane(data_plane_rt.handle().clone());

        let resp = caller_rt.block_on(svc.resolve_input_tree(Request::new(req(root, &[]))))?;
        assert_eq!(resp.get_ref().directories.len(), 1);
        let recorded = store.threads.lock().clone();
        assert_eq!(recorded.len(), 1);
        assert!(
            recorded[0]
                .as_deref()
                .is_some_and(|name| name.starts_with("test-data-plane")),
            "expected resolve on data-plane thread, got {recorded:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn retain_payload_holds_response_space_until_body_is_dropped() -> TestResult {
        use bytes::{BufMut as _, BytesMut};
        use futures::poll;
        use http_body_util::BodyExt as _;
        use std::task::Poll;
        use tonic::service::Routes;
        use tower::ServiceExt as _;

        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let (child, _) = put_dir(&store, &[], &[("c", Digest::from_bytes(b"child-payload"))]);
        let (root, _) = put_dir(&store, &[("child", child)], &[]);
        let budget = default_budget();
        let svc = make_service(store, budget.clone(), Arc::new(TestClock::default()));
        let router = Routes::new(svc.into_server())
            .into_axum_router()
            .layer(axum::middleware::from_fn(cache_limit::retain_payload));

        let request = req(root, &[]);
        let len = u32::try_from(request.encoded_len())?;
        let mut framed = BytesMut::new();
        framed.put_u8(0);
        framed.put_u32(len);
        request.encode(&mut framed)?;
        let http_req =
            http::Request::post("/leadingterm.gang.worker.v1.WorkerCacheService/ResolveInputTree")
                .header(http::header::CONTENT_TYPE, "application/grpc")
                .body(axum::body::Body::from(framed.freeze()))?;

        let mut response = router.oneshot(http_req).await?;
        let reserved_before_poll = budget.capacity() - budget.available();
        assert!(
            reserved_before_poll > 0,
            "permit must stay held before response body is polled"
        );

        let mut frame_fut = std::pin::pin!(response.body_mut().frame());
        let Poll::Ready(Some(Ok(frame))) = poll!(frame_fut.as_mut()) else {
            panic!("expected gRPC data frame");
        };
        let data = frame.into_data().expect("data frame");
        let encoded_frame_len = data.len() as u64;
        let decoded = proto::ResolveInputTreeResponse::decode(data.slice(5..))?;
        assert_eq!(decoded.directories.len(), 2);
        assert_eq!(
            reserved_before_poll,
            response_space(decoded.encoded_len() as u64),
            "initial permit must equal response_space(encoded_len)"
        );
        assert_eq!(
            budget.capacity() - budget.available(),
            encoded_frame_len,
            "permit must shrink to encoded frame size after encoding and stay held"
        );

        drop(response);
        assert_eq!(
            budget.available(),
            budget.capacity(),
            "dropping response body must return full budget capacity"
        );
        Ok(())
    }

    #[test]
    fn budget_reserves_double_encoded_plus_framing_per_directory() -> TestResult {
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let (root, root_bytes) = put_dir(&store, &[], &[("f", Digest::from_bytes(b"payload"))]);
        let raw_len = root_bytes.len() as u64;
        let needed = directory_entry_bytes(raw_len).saturating_mul(2) + response_space(2);

        let tight = InflightBlobBudget::new(
            NonZeroBytes::new((needed - 1).into()).ok_or("nonzero budget")?,
        );
        let svc = make_service(Arc::clone(&store), tight, Arc::new(TestClock::default()));
        let (resp, permit) = svc.resolve(&req(root, &[]))?;
        assert!(resp.truncated);
        assert!(resp.directories.is_empty());
        assert!(permit.is_none());

        let exact =
            InflightBlobBudget::new(NonZeroBytes::new(needed.into()).ok_or("nonzero budget")?);
        let svc = make_service(store, exact, Arc::new(TestClock::default()));
        let (resp, permit) = svc.resolve(&req(root, &[]))?;
        assert!(!resp.truncated);
        assert_eq!(resp.directories.len(), 1);
        assert_eq!(
            permit.expect("permit").bytes(),
            response_space(resp.encoded_len() as u64)
        );
        Ok(())
    }

    #[test]
    fn base_roots_peek_neither_meters_lookups_nor_promotes_lru() -> TestResult {
        use gang_cas::{SmallBlobCache, SmallBlobEvent};
        use gang_clock::Timestamp;
        use parking_lot::Mutex;

        #[derive(Debug)]
        struct SmallCacheStore {
            cache: SmallBlobCache,
            now: Timestamp,
        }

        impl ContentStore for SmallCacheStore {
            fn small_blob_limit(&self) -> u64 {
                self.cache.largest_admitted()
            }

            fn cached_blob(&self, digest: &Digest) -> Option<Bytes> {
                self.cache.get(digest, self.now)
            }

            fn peek_cached_blob(&self, digest: &Digest) -> Option<Bytes> {
                self.cache.peek(digest, self.now)
            }

            async fn find_missing(
                &self,
                _: &[Digest],
                _: &mut Vec<Digest>,
            ) -> Result<(), PortError> {
                panic!("never called")
            }

            async fn read(&self, _: Digest, _: ByteRange) -> Result<Option<BlobStream>, PortError> {
                panic!("never called")
            }

            async fn write(&self, _: Digest, _: BlobStream) -> Result<(), PortError> {
                panic!("never called")
            }

            fn usage(&self) -> Option<EngineStore> {
                None
            }
        }

        let tmp = MemoryContentStore::new().with_small_blob_limit(64 * 1024);
        let (same_child, _) = put_dir(&tmp, &[], &[("s", Digest::from_bytes(b"same"))]);
        let (base_dir, base_bytes) = put_dir(&tmp, &[("same", same_child)], &[]);
        let (hot_dir, hot_bytes) = put_dir(&tmp, &[], &[("h", Digest::from_bytes(b"hot"))]);
        let (root_dir, root_bytes) = put_dir(
            &tmp,
            &[("same", same_child)],
            &[("r", Digest::from_bytes(b"root"))],
        );
        let (extra_dir, extra_bytes) = put_dir(&tmp, &[], &[("e", Digest::from_bytes(b"extra"))]);

        // Fit exactly 3 entries: base_dir (oldest), hot_dir, root_dir (newest).
        let entry_charge = |len: usize| len as u64 + 640;
        let capacity = entry_charge(base_bytes.len())
            + entry_charge(hot_bytes.len())
            + entry_charge(root_bytes.len());
        let events = Arc::new(Mutex::new(Vec::new()));
        let cache = SmallBlobCache::new(capacity, 64 * 1024).observing({
            let events = Arc::clone(&events);
            move |event| events.lock().push(event)
        });
        let now = Timestamp::from_unix_millis(1);
        let expiry = Timestamp::from_unix_millis(10);
        cache.insert(base_dir, &base_bytes, expiry, now);
        cache.insert(hot_dir, &hot_bytes, expiry, now);
        cache.insert(root_dir, &root_bytes, expiry, now);

        let store = Arc::new(SmallCacheStore { cache, now });
        let svc = WorkerTreeService::new(
            Arc::clone(&store),
            default_budget(),
            Arc::new(TestClock::default()),
            MAX_TREE_RESOLVE_BYTES,
        );
        let (resp, _) = svc.resolve(&req(root_dir, &[base_dir]))?;
        assert!(!resp.truncated);
        assert_eq!(resp.directories.len(), 1);
        assert_eq!(
            *events.lock(),
            [SmallBlobEvent::Hit],
            "only the target root lookup may be metered, never the base_roots peek"
        );

        // Inserting extra_dir must evict base_dir (still LRU) rather than hot_dir.
        store.cache.insert(extra_dir, &extra_bytes, expiry, now);
        assert!(
            store.cache.peek(&base_dir, now).is_none(),
            "base_dir must stay LRU and be evicted first"
        );
        assert!(
            store.cache.peek(&hot_dir, now).is_some(),
            "hot_dir must remain cached"
        );
        Ok(())
    }

    #[test]
    fn deadline_during_base_lookup_skips_enqueue_children() -> TestResult {
        let clock = Arc::new(TestClock::default());
        let tmp = MemoryContentStore::new().with_small_blob_limit(64 * 1024);
        let (child, child_bytes) = put_dir(&tmp, &[], &[("c", Digest::from_bytes(b"child"))]);
        let (base, base_bytes) = put_dir(&tmp, &[], &[("b", Digest::from_bytes(b"base"))]);
        let (root, root_bytes) = put_dir(&tmp, &[("child", child)], &[]);
        let mut blobs = HashMap::new();
        blobs.insert(child, child_bytes);
        blobs.insert(base, base_bytes);
        blobs.insert(root, root_bytes);

        let store = Arc::new(AdvancingCacheStore {
            blobs,
            clock: Arc::clone(&clock),
            advance_after: 2,
            lookups: AtomicUsize::new(0),
        });
        let svc = WorkerTreeService::new(store, default_budget(), clock, MAX_TREE_RESOLVE_BYTES);
        let (resp, _) = svc.resolve(&req(root, &[base]))?;
        assert!(resp.truncated);
        assert_eq!(resp.directories.len(), 1);
        Ok(())
    }

    #[test]
    fn enqueue_children_caps_queue_and_visited_at_max_dirs() {
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let mut children = Vec::new();
        for i in 0..200 {
            let (d, _) = put_dir(
                &store,
                &[],
                &[("f", Digest::from_bytes(format!("kid-{i}").as_bytes()))],
            );
            children.push((format!("d{i}"), d));
        }
        let child_refs: Vec<(&str, Digest)> =
            children.iter().map(|(n, d)| (n.as_str(), *d)).collect();
        let (root, _) = put_dir(&store, &child_refs, &[]);

        let mut state = TraverseState::new(root, BaseSet::empty(), 8, u64::MAX);
        state.directories.push(Bytes::new());
        state.enqueue_children(children, 1, &[]);
        assert!(state.truncated);
        assert!(state.queue.len() <= 7);
        assert!(state.visited.len() <= 8);
    }
}
