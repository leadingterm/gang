//! Input staging pipeline for native worker attempts (`WP E2`).
//!
//! Resolves `Action`, `Command`, and the REAPI `Directory` Merkle tree (via controller `GetTree`
//! or breadth-first `Tiered` reads through a byte-bounded LRU [`DirectoryCache`]), selects up to
//! [`MAX_RO_BINDS`] eligible non-overlapping read-only input subtrees from [`TreeCache`], fetches
//! remaining input blobs with bounded concurrency, materializes files via
//! [`Tiered::materialize_input`] (or [`Tiered::fetch_direct_to`] on bypass), creates
//! `<work>/<attempt_id>/work/<cwd>` and `<work>/<attempt_id>/tmp`, and retains [`TreeLease`] and
//! [`CasPin`] guards inside [`StagedAttempt`] until execution completes.

use std::borrow::Borrow;
use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt;
use std::fs;
use std::io;
use std::num::NonZeroUsize;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::StreamExt as _;
use gang_cas::{
    BlobMode, CacheKey, CasPin, DiskCas, DownloadWindow, FetchOutcome, MAX_TREE_RESOLVE_BYTES,
    MAX_TREE_RESOLVE_DIRECTORIES, OwnedInput, ReadSource, Tiered, TreeCache, TreeLease,
};
use gang_config::WorkerConfig;
#[cfg(target_os = "linux")]
use gang_config::WorkerVfsConfig;
use gang_reapi::build::bazel::remote::execution::v2 as reapi;
use gang_reapi::build::bazel::remote::execution::v2::content_addressable_storage_client::ContentAddressableStorageClient;
use gang_reapi::from_proto;
use gang_reapi::leadingterm::gang::worker::v1 as worker_proto;
#[cfg(test)]
use gang_spi::Rejection;
use gang_spi::{ByteRange, ContentStore, MAX_RO_BINDS, PortError};
use gang_types::{AttemptId, AttemptIdError, Digest, NonZeroBytes};
use lru::LruCache;
use parking_lot::Mutex;
use prost::Message as _;
use tonic::transport::Channel;

use vfs_store::{BlockingScope, FileLease};

#[cfg(target_os = "linux")]
use crate::vfs_attempt::{MountAttempt, spawn_supervisor};
#[cfg(target_os = "linux")]
use crate::vfs_broker::AttemptLeases;
#[cfg(target_os = "linux")]
use crate::vfs_manifest;
#[cfg(target_os = "linux")]
use crate::vfs_message::MountSettings;

/// Maximum REAPI directory tree nesting depth accepted during staging.
const MAX_TREE_DEPTH: usize = 256;

/// Reserved worker subdirectories that must never be targeted by attempt or action paths.
const RESERVED_WORK_DIRS: [&str; 2] = [".graveyard", ".side_channels"];

/// Configuration governing input staging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StageConfig {
    /// Maximum concurrent blob downloads and directory fetches.
    pub download_concurrency: NonZeroUsize,
    /// Maximum expanded input nodes, including the root.
    pub max_input_tree_nodes: NonZeroUsize,
    /// Minimum recursive file count for an input subtree to be bound via [`TreeCache`].
    pub tree_cache_min_files: NonZeroUsize,
    /// Byte budget for decoded REAPI `Directory` entries in [`DirectoryCache`].
    pub directory_cache_budget: NonZeroBytes,
}

impl Default for StageConfig {
    fn default() -> Self {
        Self::from_worker_config(&WorkerConfig::default())
    }
}

impl StageConfig {
    /// Builds a [`StageConfig`] from [`WorkerConfig`].
    #[must_use]
    pub const fn from_worker_config(config: &WorkerConfig) -> Self {
        Self {
            download_concurrency: config.download_concurrency,
            max_input_tree_nodes: config.max_input_tree_nodes(),
            tree_cache_min_files: config.tree_cache_min_files,
            directory_cache_budget: config.directory_cache_budget,
        }
    }
}

/// Optional controller `ContentAddressableStorage` endpoint for `GetTree` resolution.
#[derive(Debug, Clone)]
pub struct RemoteTreeSource {
    /// Connected `gRPC` channel to the controller's worker listener.
    pub channel: Channel,
    /// REAPI `instance_name` sent on `GetTreeRequest`.
    pub instance_name: String,
    /// Maximum encoded `gRPC` message size allowed on `GetTree` responses.
    pub max_message_size: NonZeroBytes,
}

/// A read-only input subtree bound from [`TreeCache`] into an attempt's `work` directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundTree {
    /// Absolute host path to the immutable directory in [`TreeCache`].
    pub source: PathBuf,
    /// Relative target path under `<attempt_dir>` (for example `work/external/toolchain`).
    pub relative_target: PathBuf,
    /// Absolute target mountpoint path `<attempt_dir>/work/<rel_tree>`.
    pub target: PathBuf,
    /// Root `Directory` digest of the bound subtree.
    pub digest: Digest,
}

/// Materialized workspace, retained leases, and CAS pins for one action attempt.
///
/// Holds [`TreeLease`] and [`CasPin`] guards across execution so bound trees and staged blobs
/// cannot be evicted before `Executed`. Call [`Self::release_for_upload`] once action execution
/// finishes (or drop `StagedAttempt` on failure/cancellation).
#[derive(Debug)]
pub struct StagedAttempt {
    attempt_id: AttemptId,
    attempt_dir: PathBuf,
    work_dir: PathBuf,
    working_dir: PathBuf,
    tmp_dir: PathBuf,
    action: reapi::Action,
    command: reapi::Command,
    read_only_trees: Vec<BoundTree>,
    tree_leases: Vec<TreeLease>,
    blob_pins: Vec<CasPin>,
    _owned_inputs: Vec<OwnedInput>,
    #[cfg(target_os = "linux")]
    lazy: Option<LazyTree>,
}

#[cfg(target_os = "linux")]
pub(crate) struct LazyTree {
    pub(crate) mount: MountAttempt,
    pub(crate) root: Digest,
    pub(crate) directories: HashMap<Digest, reapi::Directory>,
}

#[cfg(target_os = "linux")]
impl fmt::Debug for LazyTree {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LazyTree").finish_non_exhaustive()
    }
}

impl StagedAttempt {
    #[cfg(target_os = "linux")]
    pub(crate) fn lazy(&self) -> Option<&LazyTree> {
        self.lazy.as_ref()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn take_lazy(&mut self) -> Option<LazyTree> {
        self.lazy.take()
    }

    /// Returns the attempt identifier.
    #[must_use]
    pub const fn attempt_id(&self) -> &AttemptId {
        &self.attempt_id
    }

    /// Returns `<work>/<attempt_id>`.
    #[must_use]
    pub fn attempt_dir(&self) -> &Path {
        &self.attempt_dir
    }

    /// Returns `<work>/<attempt_id>/work` (the action input/output root).
    #[must_use]
    pub fn work_dir(&self) -> &Path {
        &self.work_dir
    }

    /// Returns `<work>/<attempt_id>/work/<working_directory>`.
    #[must_use]
    pub fn working_dir(&self) -> &Path {
        &self.working_dir
    }

    /// Returns `<work>/<attempt_id>/tmp` (the action's private `TMPDIR`).
    #[must_use]
    pub fn tmp_dir(&self) -> &Path {
        &self.tmp_dir
    }

    /// Returns the decoded REAPI `Action`.
    #[must_use]
    pub const fn action(&self) -> &reapi::Action {
        &self.action
    }

    /// Returns the decoded REAPI `Command`.
    #[must_use]
    pub const fn command(&self) -> &reapi::Command {
        &self.command
    }

    /// Returns the read-only input trees to bind-mount inside the sandbox.
    #[must_use]
    pub fn read_only_trees(&self) -> &[BoundTree] {
        &self.read_only_trees
    }

    /// Returns the number of active [`TreeLease`] guards held by this attempt.
    #[must_use]
    pub fn leased_tree_count(&self) -> usize {
        self.tree_leases.len()
    }

    /// Returns the number of active [`CasPin`] guards held by this attempt.
    #[must_use]
    pub fn pin_count(&self) -> usize {
        self.blob_pins.len()
    }

    /// Releases all retained [`TreeLease`] and [`CasPin`] guards after `Executed` so caches can
    /// reclaim space before output upload completes.
    pub fn release_for_upload(&mut self) {
        self.tree_leases.clear();
        self.blob_pins.clear();
    }
}

/// Errors produced while staging an attempt's inputs.
#[derive(Debug, thiserror::Error)]
pub enum StagingError {
    /// The assigned attempt identifier is invalid or unsafe as a directory name.
    #[error("invalid attempt id: {0}")]
    InvalidAttemptId(#[from] AttemptIdError),
    /// A required field was missing from `Assign`, `Action`, or `Directory`.
    #[error("missing required field `{field}`")]
    MissingField {
        /// Name of the missing field.
        field: &'static str,
    },
    /// A REAPI digest failed validation.
    #[error("invalid digest in `{field}`: {source}")]
    InvalidDigest {
        /// Field carrying the invalid digest.
        field: &'static str,
        /// Underlying digest conversion error.
        #[source]
        source: gang_reapi::DigestConversionError,
    },
    /// A protobuf message failed to decode.
    #[error("malformed {kind} protobuf: {source}")]
    MalformedProto {
        /// Protobuf message kind (`Action`, `Command`, or `Directory`).
        kind: &'static str,
        /// Underlying prost decode error.
        #[source]
        source: prost::DecodeError,
    },
    /// A path in the command or directory tree attempted traversal or used a reserved name.
    #[error("invalid path `{path}`: {reason}")]
    InvalidPath {
        /// The rejected path text.
        path: String,
        /// Explanation of why the path was rejected.
        reason: &'static str,
    },
    /// The REAPI directory Merkle graph was invalid (missing child, cycle, depth, duplicate).
    #[error("invalid REAPI directory tree: {reason}")]
    InvalidTree {
        /// Explanation of the tree validation failure.
        reason: String,
    },
    /// A required CAS object was missing from both fast and slow stores.
    #[error("missing {kind} blobs")]
    MissingBlobs {
        /// Kind of missing object (`Action`, `Command`, `Directory`, `input file`).
        kind: &'static str,
        /// Missing blob digests.
        digests: Vec<Digest>,
    },
    /// A filesystem operation failed while materializing the attempt directory.
    #[error("filesystem error at `{}`: {source}", path.display())]
    Io {
        /// Path associated with the I/O failure.
        path: PathBuf,
        /// Underlying OS error.
        #[source]
        source: io::Error,
    },
    /// A store or transport operation failed.
    #[error("store failure: {0}")]
    Store(#[from] PortError),
    /// Staging was cancelled cooperatively before completing.
    #[error("input staging cancelled")]
    Cancelled,
}

#[derive(Debug)]
struct CachedDir {
    dir: Arc<reapi::Directory>,
    bytes: u64,
    stamp: u64,
}

#[derive(Debug, Default)]
struct DirectoryCacheInner {
    budget: u64,
    used: u64,
    clock: u64,
    entries: HashMap<Digest, CachedDir>,
    lru: BTreeSet<(u64, Digest)>,
}

/// Maximum number of `base_roots` sent on `ResolveInputTreeRequest`.
const MAX_BASE_ROOTS: usize = 4;

/// Maximum per-`(target, mnemonic)` entries tracked by [`RecentRoots`].
const MAX_RECENT_KEYED_ROOTS: usize = 256;

#[derive(Debug)]
struct RecentRootsInner {
    by_key: LruCache<(String, String), Digest>,
    global: VecDeque<Digest>,
}

impl Default for RecentRootsInner {
    fn default() -> Self {
        Self {
            by_key: LruCache::new(
                NonZeroUsize::new(MAX_RECENT_KEYED_ROOTS).unwrap_or(NonZeroUsize::MIN),
            ),
            global: VecDeque::new(),
        }
    }
}

/// Bounded ring/map of recently resolved `input_root_digest`s on a worker, used as `base_roots`
/// hints for `ResolveInputTree` lockstep Merkle-diff pruning.
#[derive(Debug, Clone, Default)]
pub struct RecentRoots {
    inner: Arc<Mutex<RecentRootsInner>>,
}

impl RecentRoots {
    /// Returns up to four deduplicated recent input root digests (excluding `exclude`), preferring
    /// the last root resolved for `(target, mnemonic)` followed by the most recent global roots.
    #[must_use]
    pub fn bases_for(&self, target: &str, mnemonic: &str, exclude: Digest) -> Vec<Digest> {
        let mut inner = self.inner.lock();
        let mut bases = Vec::with_capacity(MAX_BASE_ROOTS);
        if (!target.is_empty() || !mnemonic.is_empty())
            && let Some(&keyed) = inner.by_key.get(&(target.to_owned(), mnemonic.to_owned()))
            && !keyed.is_empty()
            && keyed != exclude
        {
            bases.push(keyed);
        }
        for &digest in &inner.global {
            if bases.len() >= MAX_BASE_ROOTS {
                break;
            }
            if !digest.is_empty() && digest != exclude && !bases.contains(&digest) {
                bases.push(digest);
            }
        }
        bases
    }

    /// Records a successfully resolved and validated `root` for `(target, mnemonic)`.
    pub fn record(&self, target: &str, mnemonic: &str, root: Digest) {
        if root.is_empty() {
            return;
        }
        let mut inner = self.inner.lock();
        if !target.is_empty() || !mnemonic.is_empty() {
            inner
                .by_key
                .put((target.to_owned(), mnemonic.to_owned()), root);
        }
        inner.global.retain(|existing| *existing != root);
        inner.global.push_front(root);
        // Keep one extra entry so excluding the most recent global root still leaves four bases.
        inner.global.truncate(MAX_BASE_ROOTS + 1);
    }
}

/// Byte-bounded thread-safe LRU cache for decoded REAPI `Directory` messages.
#[derive(Debug, Clone)]
pub struct DirectoryCache {
    inner: Arc<Mutex<DirectoryCacheInner>>,
}

impl DirectoryCache {
    /// Creates an empty [`DirectoryCache`] bounded to `budget` bytes.
    #[must_use]
    pub fn new(budget: NonZeroBytes) -> Self {
        Self {
            inner: Arc::new(Mutex::new(DirectoryCacheInner {
                budget: budget.get().get(),
                ..DirectoryCacheInner::default()
            })),
        }
    }

    /// Looks up `digest`, promoting it to most-recently-used on hit.
    #[must_use]
    pub fn get(&self, digest: &Digest) -> Option<Arc<reapi::Directory>> {
        let mut inner = self.inner.lock();
        let new_stamp = inner.clock.saturating_add(1);
        let (old_stamp, dir) = {
            let entry = inner.entries.get_mut(digest)?;
            let old = entry.stamp;
            entry.stamp = new_stamp;
            (old, Arc::clone(&entry.dir))
        };
        inner.clock = new_stamp;
        inner.lru.remove(&(old_stamp, *digest));
        inner.lru.insert((new_stamp, *digest));
        Some(dir)
    }

    /// Inserts `dir` under `digest`, evicting least-recently-used entries to stay within budget.
    pub fn insert(&self, digest: Digest, dir: Arc<reapi::Directory>) {
        let byte_cost = estimate_directory_bytes(&digest, &dir);
        let mut inner = self.inner.lock();
        if byte_cost > inner.budget {
            return;
        }
        let new_stamp = inner.clock.saturating_add(1);
        if let Some(existing) = inner.entries.get_mut(&digest) {
            let old_stamp = existing.stamp;
            existing.stamp = new_stamp;
            existing.dir = dir;
            inner.clock = new_stamp;
            inner.lru.remove(&(old_stamp, digest));
            inner.lru.insert((new_stamp, digest));
            return;
        }

        while inner.used.saturating_add(byte_cost) > inner.budget {
            let Some(oldest_key) = inner.lru.pop_first() else {
                break;
            };
            if let Some(removed) = inner.entries.remove(&oldest_key.1) {
                inner.used = inner.used.saturating_sub(removed.bytes);
            }
        }

        if inner.used.saturating_add(byte_cost) <= inner.budget {
            inner.clock = inner.clock.saturating_add(1);
            let stamp = inner.clock;
            inner.used = inner.used.saturating_add(byte_cost);
            inner.entries.insert(
                digest,
                CachedDir {
                    dir,
                    bytes: byte_cost,
                    stamp,
                },
            );
            inner.lru.insert((stamp, digest));
        }
    }

    /// Returns `true` if `digest` is currently cached without updating recency.
    #[must_use]
    pub fn contains(&self, digest: &Digest) -> bool {
        self.inner.lock().entries.contains_key(digest)
    }

    /// Returns the number of directories currently cached.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.lock().entries.len()
    }

    /// Returns `true` when no directories are cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the currently tracked byte occupancy.
    #[must_use]
    pub fn used_bytes(&self) -> u64 {
        self.inner.lock().used
    }

    /// Returns the configured byte budget.
    #[must_use]
    pub fn budget_bytes(&self) -> u64 {
        self.inner.lock().budget
    }
}

fn estimate_directory_bytes(digest: &Digest, dir: &reapi::Directory) -> u64 {
    let encoded = u64::try_from(dir.encoded_len()).unwrap_or(u64::MAX);
    digest.size().max(encoded).max(1)
}

struct AttemptDirGuard {
    path: PathBuf,
    armed: bool,
}

impl AttemptDirGuard {
    const fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for AttemptDirGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = gang_os::fs::remove_dir_optional(&self.path);
        }
    }
}

#[derive(Debug, Clone)]
struct TreeSubtree {
    rel_path: PathBuf,
    digest: Digest,
    file_count: usize,
}

#[derive(Debug, Clone)]
struct InputFile {
    rel_path: PathBuf,
    digest: Digest,
    executable: bool,
}

#[derive(Debug, Clone)]
struct InputSymlink {
    rel_path: PathBuf,
    target: String,
}

#[derive(Debug, Default)]
struct TreeInventory {
    subtrees: Vec<TreeSubtree>,
    dirs: Vec<PathBuf>,
    files: Vec<InputFile>,
    symlinks: Vec<InputSymlink>,
}

pub(crate) struct AttemptInputs {
    pub(crate) attempt_id: AttemptId,
    pub(crate) action: reapi::Action,
    pub(crate) command: reapi::Command,
    pub(crate) cwd_rel: PathBuf,
    pub(crate) output_paths_rel: Vec<PathBuf>,
    pub(crate) directories: HashMap<Digest, reapi::Directory>,
    pub(crate) root: Digest,
    inventory: TreeInventory,
}

/// Stages an assigned action attempt into `<work_root>/<attempt_id>`.
///
/// # Errors
///
/// Returns [`StagingError`] if `assign`, `Action`, `Command`, or the REAPI `Directory` tree is
/// malformed, any path attempts traversal or targets a reserved directory, a required CAS object is
/// missing, or filesystem/store operations fail.
#[cfg(test)]
async fn stage_attempt<F, S>(
    assign: &worker_proto::Assign,
    work_root: &Path,
    tiered: &Tiered<F, S>,
    tree_cache: Option<&TreeCache>,
    dir_cache: &DirectoryCache,
    remote_tree: Option<&RemoteTreeSource>,
    config: &StageConfig,
) -> Result<StagedAttempt, StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    create_dir(work_root)?;
    let reservation = tiered
        .scratch()
        .try_admit(assign.reservation.as_ref().map_or(0, |r| r.disk_bytes))
        .map_err(|_| PortError::refused(Rejection::ResourceExhausted))?;
    let tiered = tiered.for_attempt(reservation.quota());
    stage_attempt_with_scope(
        assign,
        work_root,
        &tiered,
        tree_cache,
        dir_cache,
        remote_tree,
        None,
        config,
        None,
        true,
        #[cfg(test)]
        None,
    )
    .await
}

/// Worker-owned staging entry point: tracks blocking materialization in `blocking` and leaves
/// `<work_root>/<attempt_id>` retirement solely to the worker's graveyard after blocking tasks join.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn stage_attempt_in_worker<F, S>(
    assign: &worker_proto::Assign,
    work_root: &Path,
    tiered: &Tiered<F, S>,
    tree_cache: Option<&TreeCache>,
    dir_cache: &DirectoryCache,
    remote_tree: Option<&RemoteTreeSource>,
    recent_roots: Option<&RecentRoots>,
    config: &StageConfig,
    blocking: &BlockingScope,
) -> Result<StagedAttempt, StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    stage_attempt_with_scope(
        assign,
        work_root,
        tiered,
        tree_cache,
        dir_cache,
        remote_tree,
        recent_roots,
        config,
        Some(blocking),
        false,
        #[cfg(test)]
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn stage_attempt_with_scope<F, S>(
    assign: &worker_proto::Assign,
    work_root: &Path,
    tiered: &Tiered<F, S>,
    tree_cache: Option<&TreeCache>,
    dir_cache: &DirectoryCache,
    remote_tree: Option<&RemoteTreeSource>,
    recent_roots: Option<&RecentRoots>,
    config: &StageConfig,
    blocking: Option<&BlockingScope>,
    cleanup_dir_on_drop: bool,
    #[cfg(test)] before_materialize: Option<Arc<dyn Fn() + Send + Sync>>,
) -> Result<StagedAttempt, StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    let AttemptInputs {
        attempt_id,
        action,
        command,
        cwd_rel,
        output_paths_rel,
        directories: dir_map,
        root: root_digest,
        inventory,
    } = preflight_attempt(assign, tiered, dir_cache, remote_tree, recent_roots, config).await?;

    match stage_attempt_inventory(
        attempt_id,
        action,
        command,
        &cwd_rel,
        &output_paths_rel,
        &dir_map,
        inventory,
        work_root,
        tiered,
        tree_cache,
        config,
        blocking,
        cleanup_dir_on_drop,
        #[cfg(test)]
        before_materialize,
    )
    .await
    {
        Ok(staged) => Ok(staged),
        Err(StagingError::MissingBlobs {
            kind: "input file",
            digests,
        }) => {
            let digests =
                expand_missing_input_blobs(digests, root_digest, &dir_map, tiered, blocking)
                    .await?;
            Err(StagingError::MissingBlobs {
                kind: "input file",
                digests,
            })
        }
        Err(error) => Err(error),
    }
}

pub(crate) async fn preflight_attempt<F, S>(
    assign: &worker_proto::Assign,
    tiered: &Tiered<F, S>,
    dir_cache: &DirectoryCache,
    remote_tree: Option<&RemoteTreeSource>,
    recent_roots: Option<&RecentRoots>,
    config: &StageConfig,
) -> Result<AttemptInputs, StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    let attempt_id = AttemptId::try_from(assign.attempt.as_str())?;
    let action = resolve_action(assign, tiered).await?;
    let command = resolve_command(assign, &action, tiered).await?;

    let cwd_rel = validate_relative_path(&command.working_directory, true)?;
    let output_paths_rel = collect_and_validate_outputs(&command, &cwd_rel)?;

    let root_hint = action
        .input_root_digest
        .as_ref()
        .and_then(|proto| from_proto(proto).ok())
        .unwrap_or(Digest::EMPTY);
    let base_roots = recent_roots
        .filter(|_| !root_hint.is_empty())
        .map(|roots| roots.bases_for(&assign.target, &assign.mnemonic, root_hint))
        .unwrap_or_default();

    let (dir_map, root_digest) = resolve_input_tree(
        action.input_root_digest.as_ref(),
        tiered,
        dir_cache,
        remote_tree,
        &base_roots,
        config.download_concurrency,
    )
    .await?;

    let inventory = build_inventory(root_digest, &dir_map, config.max_input_tree_nodes.get())?;

    if let Some(roots) = recent_roots {
        roots.record(&assign.target, &assign.mnemonic, root_digest);
    }

    Ok(AttemptInputs {
        attempt_id,
        action,
        command,
        cwd_rel,
        output_paths_rel,
        directories: dir_map,
        root: root_digest,
        inventory,
    })
}

#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn stage_lazy_in_worker<F, S, K>(
    assign: &worker_proto::Assign,
    work_root: &Path,
    entrypoint: &Path,
    tiered: &Tiered<F, S>,
    dir_cache: &DirectoryCache,
    remote_tree: Option<&RemoteTreeSource>,
    recent_roots: Option<&RecentRoots>,
    config: &StageConfig,
    blocking: &BlockingScope,
    leases: AttemptLeases,
    vfs: &WorkerVfsConfig,
    clock: K,
    deadline: gang_clock::Timestamp,
    starting: &mut Option<crate::vfs_attempt::StartingMount>,
) -> Result<StagedAttempt, StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
    K: gang_clock::Clock + 'static,
{
    let AttemptInputs {
        attempt_id,
        action,
        command,
        cwd_rel,
        directories,
        root,
        inventory,
        ..
    } = preflight_attempt(assign, tiered, dir_cache, remote_tree, recent_roots, config).await?;
    let mount_settings =
        MountSettings::new(vfs, config.max_input_tree_nodes, leases.caller_tasks());
    let authorized = inventory
        .files
        .iter()
        .map(|file| (file.digest, file.executable))
        .collect();
    let mut work_dirs = output_parent_dirs(&cwd_rel, &command)?;
    work_dirs.push(cwd_rel.clone());
    let work_root = work_root.to_path_buf();
    let error_path = work_root.clone();
    let attempt_name = attempt_id.as_str().to_owned();
    let (attempt_dir, directories, manifest) = blocking
        .run(move |cancelled| {
            let attempt_dir = prepare_lazy_directory(work_root, &attempt_name, cancelled)?;
            check_cancelled(cancelled)?;
            let manifest = vfs_manifest::encode(
                root,
                &directories,
                &work_dirs,
                mount_settings.manifest_entries(),
            )
            .map_err(|source| StagingError::Io {
                path: attempt_dir.join("vfs-manifest"),
                source,
            })?;
            check_cancelled(cancelled)?;
            Ok::<_, StagingError>((attempt_dir, directories, manifest))
        })
        .await
        .map_err(|source| StagingError::Io {
            path: error_path,
            source,
        })??;
    if blocking.is_cancelled() {
        return Err(StagingError::Cancelled);
    }
    let started = start_mount(
        entrypoint,
        &attempt_dir,
        manifest,
        mount_settings,
        leases.clone(),
        starting,
    )
    .await?;
    let mount = MountAttempt::new(started, tiered.clone(), authorized, leases, clock, deadline);
    if blocking.is_cancelled() {
        mount.cancel().await;
        return Err(StagingError::Cancelled);
    }
    let work_dir = attempt_dir.join("work");
    let working_dir = work_dir.join(cwd_rel);
    let tmp_dir = attempt_dir.join("tmp");
    Ok(StagedAttempt {
        attempt_id,
        attempt_dir,
        work_dir,
        working_dir,
        tmp_dir,
        action,
        command,
        read_only_trees: Vec::new(),
        tree_leases: Vec::new(),
        blob_pins: Vec::new(),
        _owned_inputs: Vec::new(),
        lazy: Some(LazyTree {
            mount,
            root,
            directories,
        }),
    })
}

#[cfg(target_os = "linux")]
fn prepare_lazy_directory(
    work_root: PathBuf,
    attempt_name: &str,
    cancelled: &AtomicBool,
) -> Result<PathBuf, StagingError> {
    check_cancelled(cancelled)?;
    let canonical_root = fs::canonicalize(&work_root).map_err(|source| StagingError::Io {
        path: work_root,
        source,
    })?;
    let attempt_dir = canonical_root.join(attempt_name);
    fs::create_dir(&attempt_dir).map_err(|source| StagingError::Io {
        path: attempt_dir.clone(),
        source,
    })?;
    for name in ["work", "tmp", "vfs-lower", "vfs-upper", "vfs-work"] {
        check_cancelled(cancelled)?;
        let path = attempt_dir.join(name);
        fs::create_dir(&path).map_err(|source| StagingError::Io { path, source })?;
    }
    Ok(attempt_dir)
}

#[cfg(target_os = "linux")]
async fn start_mount(
    entrypoint: &Path,
    attempt_dir: &Path,
    manifest: std::os::fd::OwnedFd,
    settings: MountSettings,
    admission: AttemptLeases,
    starting: &mut Option<crate::vfs_attempt::StartingMount>,
) -> Result<crate::vfs_attempt::StartedMount, StagingError> {
    let guard = spawn_supervisor(entrypoint, attempt_dir, admission).map_err(|source| {
        StagingError::Io {
            path: entrypoint.to_path_buf(),
            source,
        }
    })?;
    let ready = starting
        .insert(guard)
        .ready(manifest, settings)
        .await
        .map_err(|source| StagingError::Io {
            path: entrypoint.to_path_buf(),
            source,
        })?;
    Ok(starting
        .take()
        .ok_or(StagingError::Cancelled)?
        .into_started(ready))
}

const MISSING_SCAN_BATCH_SIZE: usize = 256;

#[allow(clippy::too_many_arguments)]
async fn stage_attempt_inventory<F, S>(
    attempt_id: AttemptId,
    action: reapi::Action,
    command: reapi::Command,
    cwd_rel: &Path,
    output_paths_rel: &[PathBuf],
    dir_map: &HashMap<Digest, reapi::Directory>,
    inventory: TreeInventory,
    work_root: &Path,
    tiered: &Tiered<F, S>,
    tree_cache: Option<&TreeCache>,
    config: &StageConfig,
    blocking: Option<&BlockingScope>,
    cleanup_dir_on_drop: bool,
    #[cfg(test)] before_materialize: Option<Arc<dyn Fn() + Send + Sync>>,
) -> Result<StagedAttempt, StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    let attempt_dir = work_root.join(attempt_id.as_str());
    let work_dir = attempt_dir.join("work");
    let working_dir = if cwd_rel.as_os_str().is_empty() {
        work_dir.clone()
    } else {
        work_dir.join(cwd_rel)
    };
    let tmp_dir = attempt_dir.join("tmp");

    let guard = cleanup_dir_on_drop.then(|| AttemptDirGuard::new(attempt_dir.clone()));
    let result = async {
        let (read_only_trees, tree_leases, bound_prefixes) = bind_read_only_trees(
            &inventory,
            dir_map,
            &work_dir,
            cwd_rel,
            output_paths_rel,
            tree_cache,
            tiered,
            config,
        )
        .await?;

        let (unbound_files, unbound_dirs, unbound_symlinks) =
            partition_unbound(inventory, &bound_prefixes);

        let FetchedBlobs {
            pins: blob_pins,
            owned,
        } = fetch_unbound_blobs(&unbound_files, tiered, config.download_concurrency).await?;

        let output_parents = output_parent_dirs(&working_dir, &command)?;
        let mount_points: Vec<PathBuf> = read_only_trees
            .iter()
            .map(|bound| bound.target.clone())
            .collect();

        let Materialized {
            owned: mut owned_inputs,
            evicted,
        } = materialize_workspace(
            &work_dir,
            &working_dir,
            &tmp_dir,
            &unbound_dirs,
            &mount_points,
            &output_parents,
            &unbound_files,
            &unbound_symlinks,
            owned.keys().copied().collect(),
            tiered.clone(),
            blocking,
            #[cfg(test)]
            before_materialize,
        )
        .await?;

        if blocking.is_some_and(BlockingScope::is_cancelled) {
            return Err(StagingError::Cancelled);
        }

        owned_inputs.extend(
            stream_direct_files(
                &unbound_files,
                &owned,
                &evicted,
                &work_dir,
                tiered,
                config.download_concurrency,
                blocking,
            )
            .await?,
        );

        Ok(StagedAttempt {
            attempt_id,
            attempt_dir,
            work_dir,
            working_dir,
            tmp_dir,
            action,
            command,
            read_only_trees,
            tree_leases,
            blob_pins,
            _owned_inputs: owned_inputs,
            #[cfg(target_os = "linux")]
            lazy: None,
        })
    }
    .await;
    if result.is_err() {
        tiered.drain_attempt().await;
    } else if let Some(guard) = guard {
        guard.disarm();
    }
    result
}

pub(crate) async fn expand_missing_input_blobs<F, S>(
    initial: Vec<Digest>,
    root_digest: Digest,
    dir_map: &HashMap<Digest, reapi::Directory>,
    tiered: &Tiered<F, S>,
    blocking: Option<&BlockingScope>,
) -> Result<Vec<Digest>, StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    if blocking.is_some_and(BlockingScope::is_cancelled) {
        return Err(StagingError::Cancelled);
    }
    let mut missing_set: HashSet<Digest> = initial
        .into_iter()
        .filter(|digest| !digest.is_empty())
        .collect();
    if missing_set.len() < gang_reapi::MAX_REPORTED_MISSING_BLOBS {
        let mut candidates = collect_input_file_digests(root_digest, dir_map, &missing_set);
        candidates.sort_unstable();
        let mut batch_missing = Vec::new();
        for chunk in candidates.chunks(MISSING_SCAN_BATCH_SIZE) {
            if blocking.is_some_and(BlockingScope::is_cancelled) {
                return Err(StagingError::Cancelled);
            }
            if missing_set.len() >= gang_reapi::MAX_REPORTED_MISSING_BLOBS {
                break;
            }
            match tiered.find_missing(chunk, &mut batch_missing).await {
                Ok(()) => {
                    for digest in batch_missing.drain(..) {
                        if !digest.is_empty() {
                            missing_set.insert(digest);
                            if missing_set.len() >= gang_reapi::MAX_REPORTED_MISSING_BLOBS {
                                break;
                            }
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        %error,
                        reported = missing_set.len(),
                        "failed to expand missing input blobs; returning partial set"
                    );
                    break;
                }
            }
        }
    }
    let mut digests: Vec<Digest> = missing_set.into_iter().collect();
    digests.sort_unstable();
    digests.truncate(gang_reapi::MAX_REPORTED_MISSING_BLOBS);
    Ok(digests)
}

fn collect_input_file_digests(
    root_digest: Digest,
    dir_map: &HashMap<Digest, reapi::Directory>,
    already_missing: &HashSet<Digest>,
) -> Vec<Digest> {
    let mut visited_dirs = HashSet::new();
    let mut stack = vec![root_digest];
    let mut seen_files = HashSet::new();
    let mut candidates = Vec::new();
    while let Some(dir_digest) = stack.pop() {
        if !visited_dirs.insert(dir_digest) {
            continue;
        }
        let Some(dir) = dir_map.get(&dir_digest) else {
            continue;
        };
        for file in &dir.files {
            if let Some(proto) = file.digest.as_ref()
                && let Ok(digest) = from_proto(proto)
                && !digest.is_empty()
                && !already_missing.contains(&digest)
                && seen_files.insert(digest)
            {
                candidates.push(digest);
            }
        }
        for child in &dir.directories {
            if let Some(proto) = child.digest.as_ref()
                && let Ok(child_digest) = from_proto(proto)
            {
                stack.push(child_digest);
            }
        }
    }
    candidates
}

#[allow(clippy::too_many_arguments)]
async fn bind_read_only_trees<F, S>(
    inventory: &TreeInventory,
    dir_map: &HashMap<Digest, reapi::Directory>,
    work_dir: &Path,
    cwd_rel: &Path,
    output_paths_rel: &[PathBuf],
    tree_cache: Option<&TreeCache>,
    tiered: &Tiered<F, S>,
    config: &StageConfig,
) -> Result<(Vec<BoundTree>, Vec<TreeLease>, Vec<PathBuf>), StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    let Some(cache) = tree_cache else {
        return Ok((Vec::new(), Vec::new(), Vec::new()));
    };
    let candidates = select_read_only_candidates(
        inventory,
        cwd_rel,
        output_paths_rel,
        config.tree_cache_min_files.get(),
    );
    // The trees of the attempt draw from one download window.
    let window = DownloadWindow::new(config.download_concurrency);
    let leases = futures::future::join_all(candidates.iter().map(|candidate| {
        cache.get_or_materialize_from(candidate.digest, dir_map, tiered, window.clone())
    }))
    .await;
    let mut read_only_trees = Vec::new();
    let mut tree_leases = Vec::new();
    let mut bound_prefixes = Vec::new();
    for (candidate, lease) in candidates.into_iter().zip(leases) {
        if let Some(lease) = lease.map_err(|error| match error {
            PortError::NotFound(gang_spi::Subject::Blob(digest)) => StagingError::MissingBlobs {
                kind: "input file",
                digests: vec![digest],
            },
            other => StagingError::Store(other),
        })? {
            let relative_target = Path::new("work").join(&candidate.rel_path);
            let target = work_dir.join(&candidate.rel_path);
            read_only_trees.push(BoundTree {
                source: lease.path().to_path_buf(),
                relative_target,
                target,
                digest: candidate.digest,
            });
            tree_leases.push(lease);
            bound_prefixes.push(candidate.rel_path);
        }
    }
    Ok((read_only_trees, tree_leases, bound_prefixes))
}

fn partition_unbound(
    inventory: TreeInventory,
    bound_prefixes: &[PathBuf],
) -> (Vec<InputFile>, Vec<PathBuf>, Vec<InputSymlink>) {
    let files = inventory
        .files
        .into_iter()
        .filter(|file| !is_under_any(&file.rel_path, bound_prefixes))
        .collect();
    let dirs = inventory
        .dirs
        .into_iter()
        .filter(|dir| !is_under_any(dir, bound_prefixes))
        .collect();
    let symlinks = inventory
        .symlinks
        .into_iter()
        .filter(|sym| !is_under_any(&sym.rel_path, bound_prefixes))
        .collect();
    (files, dirs, symlinks)
}

async fn resolve_action<F, S>(
    assign: &worker_proto::Assign,
    tiered: &Tiered<F, S>,
) -> Result<reapi::Action, StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    if let Some(bytes) = &assign.action {
        return reapi::Action::decode(bytes.as_ref()).map_err(|source| {
            StagingError::MalformedProto {
                kind: "Action",
                source,
            }
        });
    }
    let proto_digest = assign
        .action_digest
        .as_ref()
        .ok_or(StagingError::MissingField {
            field: "action_digest",
        })?;
    let digest = from_proto(proto_digest).map_err(|source| StagingError::InvalidDigest {
        field: "action_digest",
        source,
    })?;
    let stream = tiered
        .read(digest, ByteRange::FULL)
        .await?
        .ok_or(StagingError::MissingBlobs {
            kind: "Action",
            digests: vec![digest],
        })?;
    let bytes = stream.collect().await?;
    reapi::Action::decode(bytes).map_err(|source| StagingError::MalformedProto {
        kind: "Action",
        source,
    })
}

async fn resolve_command<F, S>(
    assign: &worker_proto::Assign,
    action: &reapi::Action,
    tiered: &Tiered<F, S>,
) -> Result<reapi::Command, StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    if let Some(bytes) = &assign.command {
        return reapi::Command::decode(bytes.as_ref()).map_err(|source| {
            StagingError::MalformedProto {
                kind: "Command",
                source,
            }
        });
    }
    let proto_digest = action
        .command_digest
        .as_ref()
        .ok_or(StagingError::MissingField {
            field: "command_digest",
        })?;
    let digest = from_proto(proto_digest).map_err(|source| StagingError::InvalidDigest {
        field: "command_digest",
        source,
    })?;
    let stream = tiered
        .read(digest, ByteRange::FULL)
        .await?
        .ok_or(StagingError::MissingBlobs {
            kind: "Command",
            digests: vec![digest],
        })?;
    let bytes = stream.collect().await?;
    reapi::Command::decode(bytes).map_err(|source| StagingError::MalformedProto {
        kind: "Command",
        source,
    })
}

async fn resolve_input_tree<F, S>(
    input_root_proto: Option<&reapi::Digest>,
    tiered: &Tiered<F, S>,
    dir_cache: &DirectoryCache,
    remote_tree: Option<&RemoteTreeSource>,
    base_roots: &[Digest],
    concurrency: NonZeroUsize,
) -> Result<(HashMap<Digest, reapi::Directory>, Digest), StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    let root_digest = match input_root_proto {
        Some(proto) => from_proto(proto).map_err(|source| StagingError::InvalidDigest {
            field: "input_root_digest",
            source,
        })?,
        None => Digest::EMPTY,
    };

    let mut dir_map = HashMap::new();
    if root_digest.is_empty() {
        dir_map.insert(Digest::EMPTY, reapi::Directory::default());
        return Ok((dir_map, Digest::EMPTY));
    }

    if !dir_cache.contains(&root_digest) {
        if let Some(remote) = remote_tree {
            fetch_tree_via_grpc(remote, root_digest, dir_cache, &mut dir_map, |bytes| {
                tiered.record_remote_directory(bytes);
            })
            .await?;
        } else if let Some(relay) = tiered.relay()
            && relay.tree_limit() > 0
        {
            prefetch_tree_via_relay(
                relay,
                root_digest,
                base_roots,
                tiered,
                dir_cache,
                &mut dir_map,
            )
            .await;
        }
    }

    let mut frontier = vec![root_digest];
    let mut queued = HashSet::new();
    queued.insert(root_digest);

    while !frontier.is_empty() {
        let mut to_fetch = Vec::new();
        for &digest in &frontier {
            if dir_map.contains_key(&digest) {
                continue;
            }
            if digest.is_empty() {
                dir_map.insert(Digest::EMPTY, reapi::Directory::default());
                continue;
            }
            if let Some(cached) = dir_cache.get(&digest) {
                tiered.record_dir_cache_hit();
                dir_map.insert(digest, (*cached).clone());
            } else {
                to_fetch.push(digest);
            }
        }

        if !to_fetch.is_empty() {
            fetch_directory_level(tiered, dir_cache, &mut dir_map, to_fetch, concurrency).await?;
        }

        let mut next_frontier = Vec::new();
        for digest in frontier {
            let dir = dir_map
                .get(&digest)
                .ok_or_else(|| StagingError::InvalidTree {
                    reason: format!("resolved directory {digest} missing from map"),
                })?;
            for child in &dir.directories {
                let child_proto = child
                    .digest
                    .as_ref()
                    .ok_or(StagingError::MissingField { field: "digest" })?;
                let child_digest =
                    from_proto(child_proto).map_err(|source| StagingError::InvalidDigest {
                        field: "directory.digest",
                        source,
                    })?;
                if queued.insert(child_digest) {
                    next_frontier.push(child_digest);
                }
            }
        }
        frontier = next_frontier;
    }

    if dir_map.len() != queued.len() {
        dir_map.retain(|digest, _| queued.contains(digest));
    }
    Ok((dir_map, root_digest))
}

async fn prefetch_tree_via_relay<F, S>(
    relay: &Arc<gang_cas::Relay>,
    root_digest: Digest,
    base_roots: &[Digest],
    tiered: &Tiered<F, S>,
    dir_cache: &DirectoryCache,
    dir_map: &mut HashMap<Digest, reapi::Directory>,
) where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    let max_dirs = u32::try_from(MAX_TREE_RESOLVE_DIRECTORIES).unwrap_or(u32::MAX);
    let max_bytes = relay.tree_limit().min(MAX_TREE_RESOLVE_BYTES);
    let Some(outcome) = relay
        .resolve_input_tree(root_digest, base_roots, max_dirs, max_bytes)
        .await
    else {
        return;
    };

    let mut accepted_count = 0_usize;
    let mut accepted_bytes = 0_u64;
    for (digest, dir) in outcome.directories {
        accepted_bytes = accepted_bytes.saturating_add(digest.size());
        dir_cache.insert(digest, Arc::new(dir.clone()));
        dir_map.insert(digest, dir);
        accepted_count += 1;
    }

    tiered.record_tree_resolve(accepted_count, accepted_bytes, outcome.elapsed);
}

async fn fetch_directory_level<F, S>(
    tiered: &Tiered<F, S>,
    dir_cache: &DirectoryCache,
    dir_map: &mut HashMap<Digest, reapi::Directory>,
    to_fetch: Vec<Digest>,
    concurrency: NonZeroUsize,
) -> Result<(), StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    type FetchedDir = Result<(Digest, Option<reapi::Directory>, Option<ReadSource>), StagingError>;
    let fetched = tiered
        .tree_level(
            futures::stream::iter(to_fetch)
                .map(|digest| async move {
                    let (dir, source) = read_directory_blob(tiered, digest).await?;
                    Ok((digest, dir, source))
                })
                .buffer_unordered(concurrency.get())
                .collect::<Vec<FetchedDir>>(),
            |fetched| {
                fetched
                    .iter()
                    .any(|item| !matches!(item, Ok((_, Some(_), Some(ReadSource::Local)))))
            },
        )
        .await;

    let mut missing = Vec::new();
    for item in fetched {
        let (digest, dir, source) = item?;
        let Some(dir) = dir else {
            record_missing(&mut missing, digest);
            continue;
        };
        if let Some(source) = source {
            tiered.record_dir_read(source);
        }
        dir_cache.insert(digest, Arc::new(dir.clone()));
        dir_map.insert(digest, dir);
    }
    if !missing.is_empty() {
        return Err(StagingError::MissingBlobs {
            kind: "Directory",
            digests: missing,
        });
    }
    Ok(())
}

async fn read_directory_blob<F, S>(
    tiered: &Tiered<F, S>,
    digest: Digest,
) -> Result<(Option<reapi::Directory>, Option<ReadSource>), StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    let Some((stream, source)) = tiered.read_with_source(digest, ByteRange::FULL).await? else {
        return Ok((None, None));
    };
    let dir = reapi::Directory::decode(stream.collect().await?).map_err(|source| {
        StagingError::MalformedProto {
            kind: "Directory",
            source,
        }
    })?;
    Ok((Some(dir), Some(source)))
}

async fn fetch_tree_via_grpc(
    remote: &RemoteTreeSource,
    root_digest: Digest,
    dir_cache: &DirectoryCache,
    dir_map: &mut HashMap<Digest, reapi::Directory>,
    mut record_read: impl FnMut(u64) + Send,
) -> Result<(), StagingError> {
    let proto_digest = reapi::Digest {
        hash: root_digest.hex(),
        size_bytes: i64::try_from(root_digest.size()).map_err(|_| StagingError::InvalidTree {
            reason: format!("root digest size {} overflows i64", root_digest.size()),
        })?,
    };
    let max_size = remote.max_message_size.get().as_usize();
    let mut client = ContentAddressableStorageClient::new(remote.channel.clone())
        .max_decoding_message_size(max_size)
        .max_encoding_message_size(max_size);
    let mut page_token = String::new();

    loop {
        let response = client
            .get_tree(reapi::GetTreeRequest {
                instance_name: remote.instance_name.clone(),
                root_digest: Some(proto_digest.clone()),
                page_size: 0,
                page_token: page_token.clone(),
                digest_function: reapi::digest_function::Value::Sha256 as i32,
            })
            .await;
        let mut stream = match response {
            Ok(response) => response.into_inner(),
            Err(status) if status.code() == tonic::Code::NotFound => return Ok(()),
            Err(status) => {
                return Err(PortError::backend(format!("GetTree failed: {status}")).into());
            }
        };

        let mut next_token = String::new();
        loop {
            let resp = match stream.message().await {
                Ok(Some(resp)) => resp,
                Ok(None) => break,
                Err(status) if status.code() == tonic::Code::NotFound => return Ok(()),
                Err(status) => {
                    return Err(
                        PortError::backend(format!("GetTree stream failed: {status}")).into(),
                    );
                }
            };
            for dir in resp.directories {
                let encoded = dir.encode_to_vec();
                let digest = Digest::from_bytes(&encoded);
                if !digest.is_empty() {
                    record_read(digest.size());
                }
                dir_cache.insert(digest, Arc::new(dir.clone()));
                dir_map.insert(digest, dir);
            }
            next_token = resp.next_page_token;
        }
        if next_token.is_empty() {
            break;
        }
        page_token = next_token;
    }

    Ok(())
}

/// Expansion budgets apply to paths, including repeated occurrences of a shared Directory.
const MAX_EXPANDED_PATH_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy)]
struct ExpansionSize {
    nodes: usize,
    path_bytes: usize,
    depth: usize,
}

fn expansion_error() -> StagingError {
    StagingError::InvalidTree {
        reason: "REAPI directory tree exceeds expanded node or path-byte budget".to_owned(),
    }
}

fn measure_expansion(
    digest: Digest,
    directories: &HashMap<Digest, reapi::Directory>,
    measured: &mut HashMap<Digest, ExpansionSize>,
    visiting: &mut HashSet<Digest>,
    max_nodes: usize,
) -> Result<ExpansionSize, StagingError> {
    if let Some(size) = measured.get(&digest) {
        return Ok(*size);
    }
    if visiting.len() >= MAX_TREE_DEPTH || !visiting.insert(digest) {
        return Err(StagingError::InvalidTree {
            reason: "REAPI directory tree contains a cycle or exceeds maximum depth".to_owned(),
        });
    }
    let directory = directories
        .get(&digest)
        .ok_or_else(|| StagingError::InvalidTree {
            reason: format!("missing Directory {digest}"),
        })?;
    let mut size = ExpansionSize {
        nodes: 1,
        path_bytes: 0,
        depth: 1,
    };
    for name in directory
        .files
        .iter()
        .map(|file| file.name.as_str())
        .chain(directory.symlinks.iter().map(|link| link.name.as_str()))
    {
        size.nodes = size.nodes.checked_add(1).ok_or_else(expansion_error)?;
        size.path_bytes = size
            .path_bytes
            .checked_add(name.len())
            .ok_or_else(expansion_error)?;
        if size.nodes > max_nodes || size.path_bytes > MAX_EXPANDED_PATH_BYTES {
            return Err(expansion_error());
        }
    }
    for child in &directory.directories {
        let proto = child
            .digest
            .as_ref()
            .ok_or(StagingError::MissingField { field: "digest" })?;
        let child_digest = from_proto(proto).map_err(|source| StagingError::InvalidDigest {
            field: "directory.digest",
            source,
        })?;
        let child_size =
            measure_expansion(child_digest, directories, measured, visiting, max_nodes)?;
        size.nodes = size
            .nodes
            .checked_add(child_size.nodes)
            .ok_or_else(expansion_error)?;
        // Every descendant receives "name/"; the child root itself has no trailing slash.
        let prefix_bytes = child
            .name
            .len()
            .checked_add(1)
            .and_then(|prefix| prefix.checked_mul(child_size.nodes))
            .and_then(|bytes| bytes.checked_sub(1))
            .ok_or_else(expansion_error)?;
        size.path_bytes = size
            .path_bytes
            .checked_add(child_size.path_bytes)
            .and_then(|bytes| bytes.checked_add(prefix_bytes))
            .ok_or_else(expansion_error)?;
        size.depth = size.depth.max(child_size.depth + 1);
        if size.nodes > max_nodes || size.path_bytes > MAX_EXPANDED_PATH_BYTES {
            return Err(expansion_error());
        }
        if size.depth > MAX_TREE_DEPTH {
            return Err(StagingError::InvalidTree {
                reason: "REAPI directory tree exceeds maximum depth".to_owned(),
            });
        }
    }
    visiting.remove(&digest);
    measured.insert(digest, size);
    Ok(size)
}

fn build_inventory(
    root_digest: Digest,
    dir_map: &HashMap<Digest, reapi::Directory>,
    max_nodes: usize,
) -> Result<TreeInventory, StagingError> {
    struct Frame<'a> {
        digest: Digest,
        rel_path: PathBuf,
        dir: &'a reapi::Directory,
        pending: VecDeque<(PathBuf, Digest)>,
        file_count: usize,
    }

    // Count the DAG with memoization before allocating any expanded paths. A diamond with
    // billions of occurrences is rejected in work proportional to its distinct directories.
    measure_expansion(
        root_digest,
        dir_map,
        &mut HashMap::new(),
        &mut HashSet::new(),
        max_nodes,
    )?;

    let root_dir = dir_map
        .get(&root_digest)
        .ok_or_else(|| StagingError::InvalidTree {
            reason: format!("missing root Directory {root_digest}"),
        })?;

    let mut inventory = TreeInventory::default();
    let mut visiting = HashSet::new();
    visiting.insert(root_digest);
    let mut stack = vec![Frame {
        digest: root_digest,
        rel_path: PathBuf::new(),
        dir: root_dir,
        pending: enter_subdirs(Path::new(""), root_dir)?,
        file_count: root_dir.files.len(),
    }];

    while let Some(top) = stack.last_mut() {
        if let Some((child_rel, child_digest)) = top.pending.pop_front() {
            if stack.len() >= MAX_TREE_DEPTH {
                return Err(StagingError::InvalidTree {
                    reason: "REAPI directory tree exceeds maximum depth".to_owned(),
                });
            }
            if !visiting.insert(child_digest) {
                return Err(StagingError::InvalidTree {
                    reason: format!("cycle detected at Directory {child_digest}"),
                });
            }
            let child_dir =
                dir_map
                    .get(&child_digest)
                    .ok_or_else(|| StagingError::InvalidTree {
                        reason: format!("missing child Directory {child_digest}"),
                    })?;
            inventory.dirs.push(child_rel.clone());
            let pending = enter_subdirs(&child_rel, child_dir)?;
            let file_count = child_dir.files.len();
            stack.push(Frame {
                digest: child_digest,
                rel_path: child_rel,
                dir: child_dir,
                pending,
                file_count,
            });
            continue;
        }

        let Some(finished) = stack.pop() else {
            break;
        };
        visiting.remove(&finished.digest);
        collect_directory_nodes(&finished.rel_path, finished.dir, &mut inventory)?;
        if !finished.rel_path.as_os_str().is_empty() {
            inventory.subtrees.push(TreeSubtree {
                rel_path: finished.rel_path,
                digest: finished.digest,
                file_count: finished.file_count,
            });
        }
        if let Some(parent) = stack.last_mut() {
            parent.file_count = parent.file_count.saturating_add(finished.file_count);
        }
    }

    inventory.dirs.sort_by_key(|path| path.components().count());
    Ok(inventory)
}

fn enter_subdirs(
    parent_rel: &Path,
    dir: &reapi::Directory,
) -> Result<VecDeque<(PathBuf, Digest)>, StagingError> {
    let mut pending = VecDeque::with_capacity(dir.directories.len());
    for child in &dir.directories {
        validate_node_name(&child.name)?;
        let proto_digest = child
            .digest
            .as_ref()
            .ok_or(StagingError::MissingField { field: "digest" })?;
        let digest = from_proto(proto_digest).map_err(|source| StagingError::InvalidDigest {
            field: "directory.digest",
            source,
        })?;
        pending.push_back((parent_rel.join(&child.name), digest));
    }
    Ok(pending)
}

fn collect_directory_nodes(
    dir_rel: &Path,
    dir: &reapi::Directory,
    inventory: &mut TreeInventory,
) -> Result<(), StagingError> {
    let mut seen = HashSet::new();
    for subdir in &dir.directories {
        validate_node_name(&subdir.name)?;
        if !seen.insert(subdir.name.as_str()) {
            return Err(StagingError::InvalidTree {
                reason: format!("duplicate entry `{}`", subdir.name),
            });
        }
    }
    for file in &dir.files {
        validate_node_name(&file.name)?;
        if !seen.insert(file.name.as_str()) {
            return Err(StagingError::InvalidTree {
                reason: format!("duplicate entry `{}`", file.name),
            });
        }
        let proto_digest = file
            .digest
            .as_ref()
            .ok_or(StagingError::MissingField { field: "digest" })?;
        let digest = from_proto(proto_digest).map_err(|source| StagingError::InvalidDigest {
            field: "file.digest",
            source,
        })?;
        inventory.files.push(InputFile {
            rel_path: dir_rel.join(&file.name),
            digest,
            executable: file.is_executable,
        });
    }
    for sym in &dir.symlinks {
        validate_node_name(&sym.name)?;
        if !seen.insert(sym.name.as_str()) {
            return Err(StagingError::InvalidTree {
                reason: format!("duplicate entry `{}`", sym.name),
            });
        }
        if sym.target.is_empty() || sym.target.contains('\0') {
            return Err(StagingError::InvalidPath {
                path: sym.target.clone(),
                reason: "symlink target is empty or contains NUL",
            });
        }
        inventory.symlinks.push(InputSymlink {
            rel_path: dir_rel.join(&sym.name),
            target: sym.target.clone(),
        });
    }
    Ok(())
}

fn validate_node_name(name: &str) -> Result<(), StagingError> {
    if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\0') {
        return Err(StagingError::InvalidPath {
            path: name.to_owned(),
            reason: "invalid REAPI directory entry name",
        });
    }
    if RESERVED_WORK_DIRS.contains(&name) {
        return Err(StagingError::InvalidPath {
            path: name.to_owned(),
            reason: "entry uses reserved worker directory name",
        });
    }
    Ok(())
}

fn validate_relative_path(raw: &str, allow_empty: bool) -> Result<PathBuf, StagingError> {
    if raw.is_empty() {
        if allow_empty {
            return Ok(PathBuf::new());
        }
        return Err(StagingError::InvalidPath {
            path: raw.to_owned(),
            reason: "path must not be empty",
        });
    }
    if raw.starts_with('/') || raw.ends_with('/') || raw.contains('\0') {
        return Err(StagingError::InvalidPath {
            path: raw.to_owned(),
            reason: "path must be relative without leading/trailing '/' or NUL",
        });
    }
    let mut out = PathBuf::new();
    for segment in raw.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(StagingError::InvalidPath {
                path: raw.to_owned(),
                reason: "path contains empty, `.`, or `..` segment",
            });
        }
        if RESERVED_WORK_DIRS.contains(&segment) {
            return Err(StagingError::InvalidPath {
                path: raw.to_owned(),
                reason: "path references reserved worker directory",
            });
        }
        out.push(segment);
    }
    Ok(out)
}

#[allow(deprecated)]
fn collect_and_validate_outputs(
    command: &reapi::Command,
    cwd_rel: &Path,
) -> Result<Vec<PathBuf>, StagingError> {
    let mut out_paths = Vec::new();
    for raw in &command.output_paths {
        let rel = validate_relative_path(raw, false)?;
        out_paths.push(join_rel(cwd_rel, &rel));
    }
    for raw in &command.output_files {
        let rel = validate_relative_path(raw, false)?;
        out_paths.push(join_rel(cwd_rel, &rel));
    }
    for raw in &command.output_directories {
        let rel = validate_relative_path(raw, true)?;
        out_paths.push(join_rel(cwd_rel, &rel));
    }
    Ok(out_paths)
}

fn join_rel(base: &Path, rel: &Path) -> PathBuf {
    if base.as_os_str().is_empty() {
        rel.to_path_buf()
    } else if rel.as_os_str().is_empty() {
        base.to_path_buf()
    } else {
        base.join(rel)
    }
}

/// The input subtrees to bind read-only, at most [`MAX_RO_BINDS`], the largest first, none inside
/// another.
///
/// Starting from the outermost qualifying subtrees, one is bound whole unless fewer than `min_files`
/// of its files lie outside the qualifying subtrees directly inside it: then it gives way to those,
/// which are chosen by the same rule, and its few files are staged beside them. The choice follows
/// from the input, the outputs and the configuration alone.
fn select_read_only_candidates(
    inventory: &TreeInventory,
    cwd_rel: &Path,
    output_paths: &[PathBuf],
    min_files: usize,
) -> Vec<TreeSubtree> {
    let mut eligible: Vec<&TreeSubtree> = inventory
        .subtrees
        .iter()
        .filter(|subtree| {
            subtree.file_count >= min_files
                && !subtree.rel_path.as_os_str().is_empty()
                // One-way check: `cwd` stays writable, while subtrees beneath `cwd` remain eligible.
                && !cwd_rel.starts_with(&subtree.rel_path)
                && !overlaps_any_output(&subtree.rel_path, output_paths)
                && !symlink_escapes_or_overlaps(
                    &subtree.rel_path,
                    &inventory.symlinks,
                    cwd_rel,
                    output_paths,
                )
        })
        .collect();
    // A path sorts directly before the paths beneath it.
    eligible.sort_by(|left, right| left.rel_path.cmp(&right.rel_path));

    let mut inside: Vec<Vec<usize>> = vec![Vec::new(); eligible.len()];
    let mut pending = Vec::new();
    for (index, enclosing) in enclosing_by_path(&eligible).into_iter().enumerate() {
        match enclosing {
            Some(outer) => inside[outer].push(index),
            None => pending.push(index),
        }
    }
    let mut selected: Vec<TreeSubtree> = Vec::new();
    while let Some(index) = pending.pop() {
        let subtree = eligible[index];
        let in_subtrees: usize = inside[index]
            .iter()
            .map(|&inner| eligible[inner].file_count)
            .sum();
        if inside[index].is_empty() || subtree.file_count.saturating_sub(in_subtrees) >= min_files {
            selected.push(subtree.clone());
        } else {
            pending.extend(&inside[index]);
        }
    }

    selected.sort_by(|left, right| {
        Reverse(left.file_count)
            .cmp(&Reverse(right.file_count))
            .then_with(|| {
                left.rel_path
                    .components()
                    .count()
                    .cmp(&right.rel_path.components().count())
            })
            .then_with(|| left.rel_path.cmp(&right.rel_path))
    });
    selected.truncate(MAX_RO_BINDS);
    selected
}

/// For `subtrees` sorted by path: the subtree each one is directly inside, among `subtrees`.
fn enclosing_by_path(subtrees: &[&TreeSubtree]) -> Vec<Option<usize>> {
    let mut enclosing = vec![None; subtrees.len()];
    let mut open: Vec<usize> = Vec::new();
    for (index, subtree) in subtrees.iter().enumerate() {
        while let Some(&outer) = open.last()
            && !subtree.rel_path.starts_with(&subtrees[outer].rel_path)
        {
            open.pop();
        }
        enclosing[index] = open.last().copied();
        open.push(index);
    }
    enclosing
}

fn overlaps_any_output(tree: &Path, outputs: &[PathBuf]) -> bool {
    outputs
        .iter()
        .any(|out| tree.starts_with(out) || out.starts_with(tree))
}

fn symlink_escapes_or_overlaps(
    tree: &Path,
    symlinks: &[InputSymlink],
    cwd_rel: &Path,
    outputs: &[PathBuf],
) -> bool {
    for sym in symlinks {
        // An ancestor within the input root is a symlink, or cwd/output traverses through a symlink.
        if tree.starts_with(&sym.rel_path)
            || cwd_rel.starts_with(&sym.rel_path)
            || outputs.iter().any(|out| out.starts_with(&sym.rel_path))
        {
            return true;
        }

        let parent = sym.rel_path.parent().unwrap_or_else(|| Path::new(""));
        let resolved_in_root = resolve_relative_in_root(parent, &sym.target);

        if sym.rel_path.starts_with(tree) {
            // Symlink is inside the candidate subtree: reject if absolute or escapes `tree`.
            if sym.target.starts_with('/') {
                return true;
            }
            let Some(resolved) = resolved_in_root else {
                return true;
            };
            if !resolved.starts_with(tree) {
                return true;
            }
        } else if let Some(resolved) = resolved_in_root
            && (resolved.starts_with(tree) || tree.starts_with(&resolved))
        {
            // External symlink target resolves into or above the candidate subtree.
            return true;
        }
    }
    false
}

/// Resolves `target` relative to `parent` inside the input root, returning `None` if `target` is
/// absolute or climbs above the input root via `..`.
fn resolve_relative_in_root(parent: &Path, target: &str) -> Option<PathBuf> {
    if target.starts_with('/') {
        return None;
    }
    let mut stack: Vec<&std::ffi::OsStr> = parent
        .components()
        .filter_map(|component| match component {
            Component::Normal(seg) => Some(seg),
            _ => None,
        })
        .collect();

    for segment in target.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                stack.pop()?;
            }
            other => stack.push(std::ffi::OsStr::new(other)),
        }
    }

    let mut resolved = PathBuf::new();
    for seg in stack {
        resolved.push(seg);
    }
    Some(resolved)
}

fn is_under_any(path: &Path, prefixes: &[PathBuf]) -> bool {
    prefixes.iter().any(|prefix| path.starts_with(prefix))
}

/// The workspace files that the resident cache could serve and those it no longer holds.
struct Materialized {
    owned: Vec<OwnedInput>,
    /// Files whose blob left the local cache after it was fetched. The slow store may still hold
    /// them, so they are fetched again rather than reported missing.
    evicted: Vec<InputFile>,
}

struct FetchedBlobs {
    pins: Vec<CasPin>,
    owned: HashMap<CacheKey, Option<FileLease>>,
}

async fn fetch_unbound_blobs<F, S>(
    files: &[InputFile],
    tiered: &Tiered<F, S>,
    concurrency: NonZeroUsize,
) -> Result<FetchedBlobs, StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    let mut unique_keys = Vec::new();
    let mut seen = HashSet::new();
    for file in files {
        if file.digest.is_empty() {
            continue;
        }
        let key = CacheKey::new(file.digest, BlobMode::from_executable(file.executable));
        if seen.insert(key) {
            unique_keys.push((file.digest, file.executable, key));
        }
    }

    let results: Vec<Result<(CacheKey, FetchOutcome), StagingError>> =
        futures::stream::iter(unique_keys)
            .map(|(digest, executable, key)| async move {
                let outcome = tiered.fetch_to_local(digest, executable).await?;
                Ok((key, outcome))
            })
            .buffer_unordered(concurrency.get())
            .collect()
            .await;

    let mut pins = Vec::new();
    let mut owned = HashMap::new();
    let mut missing = Vec::new();
    for item in results {
        let (key, outcome) = item?;
        match outcome {
            FetchOutcome::Empty => {}
            FetchOutcome::Cached(pin) => pins.push(pin),
            FetchOutcome::Bypassed => {
                let _ = owned.insert(key, None);
            }
            FetchOutcome::Transient(lease) => {
                let _ = owned.insert(key, Some(lease));
            }
            FetchOutcome::Missing => {
                record_missing(&mut missing, key.digest);
            }
        }
    }

    if !missing.is_empty() {
        return Err(StagingError::MissingBlobs {
            kind: "input file",
            digests: missing,
        });
    }
    Ok(FetchedBlobs { pins, owned })
}

fn record_missing(missing: &mut Vec<Digest>, digest: Digest) {
    if missing.len() < gang_reapi::MAX_REPORTED_MISSING_BLOBS {
        missing.push(digest);
    }
}

#[allow(deprecated)]
pub(crate) fn output_parent_dirs(
    working_dir: &Path,
    command: &reapi::Command,
) -> Result<Vec<PathBuf>, StagingError> {
    let mut parents = Vec::new();
    let mut seen = HashSet::new();
    let all_outputs = command
        .output_paths
        .iter()
        .chain(command.output_files.iter())
        .chain(command.output_directories.iter());
    for raw in all_outputs {
        if raw.is_empty() {
            continue;
        }
        let rel = validate_relative_path(raw, false)?;
        if let Some(parent) = rel.parent()
            && !parent.as_os_str().is_empty()
        {
            let full = working_dir.join(parent);
            if seen.insert(full.clone()) {
                parents.push(full);
            }
        }
    }
    Ok(parents)
}

#[allow(clippy::too_many_arguments)]
async fn materialize_workspace<F, S>(
    work_dir: &Path,
    working_dir: &Path,
    tmp_dir: &Path,
    unbound_dirs: &[PathBuf],
    mount_points: &[PathBuf],
    output_parents: &[PathBuf],
    unbound_files: &[InputFile],
    unbound_symlinks: &[InputSymlink],
    bypassed: HashSet<CacheKey>,
    tiered: Tiered<F, S>,
    blocking: Option<&BlockingScope>,
    #[cfg(test)] before_materialize: Option<Arc<dyn Fn() + Send + Sync>>,
) -> Result<Materialized, StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    let work_dir = work_dir.to_path_buf();
    let working_dir = working_dir.to_path_buf();
    let tmp_dir = tmp_dir.to_path_buf();
    let unbound_dirs = unbound_dirs.to_vec();
    let mount_points = mount_points.to_vec();
    let output_parents = output_parents.to_vec();
    let files = unbound_files.to_vec();
    let symlinks = unbound_symlinks.to_vec();
    let run_materialize = move |cancelled: &AtomicBool| -> Result<Materialized, StagingError> {
        #[cfg(test)]
        if let Some(hook) = before_materialize {
            hook();
        }
        check_cancelled(cancelled)?;
        create_dir(&work_dir)?;
        create_dir(&tmp_dir)?;
        create_dir(&working_dir)?;

        for rel_dir in &unbound_dirs {
            check_cancelled(cancelled)?;
            create_dir(&work_dir.join(rel_dir))?;
        }
        for mount_point in &mount_points {
            check_cancelled(cancelled)?;
            create_dir(mount_point)?;
        }
        for parent in &output_parents {
            check_cancelled(cancelled)?;
            create_dir(parent)?;
        }

        let mut owned = Vec::new();
        let mut evicted = Vec::new();
        for file in &files {
            check_cancelled(cancelled)?;
            let key = CacheKey::new(file.digest, BlobMode::from_executable(file.executable));
            if !file.digest.is_empty() && bypassed.contains(&key) {
                continue;
            }
            let dest = work_dir.join(&file.rel_path);
            match tiered.materialize_input(file.digest, &dest, file.executable, cancelled)? {
                Some(input) => owned.push(input),
                None => evicted.push(file.clone()),
            }
        }

        for sym in &symlinks {
            check_cancelled(cancelled)?;
            let dest = work_dir.join(&sym.rel_path);
            if let Some(parent) = dest.parent() {
                create_dir(parent)?;
            }
            std::os::unix::fs::symlink(&sym.target, &dest)
                .map_err(|source| StagingError::Io { path: dest, source })?;
        }

        Ok(Materialized { owned, evicted })
    };

    if let Some(scope) = blocking {
        scope.run(run_materialize).await.map_err(|err| {
            PortError::backend(format!("staging materialization task failed: {err}"))
        })?
    } else {
        tokio::task::spawn_blocking(move || run_materialize(&AtomicBool::new(false)))
            .await
            .map_err(|err| {
                PortError::backend(format!("staging materialization task failed: {err}"))
            })?
    }
}

fn check_cancelled(cancelled: &AtomicBool) -> Result<(), StagingError> {
    if cancelled.load(Ordering::Acquire) {
        Err(StagingError::Cancelled)
    } else {
        Ok(())
    }
}

fn create_dir(path: &Path) -> Result<(), StagingError> {
    fs::create_dir_all(path).map_err(|source| StagingError::Io {
        path: path.to_path_buf(),
        source,
    })
}

/// Writes the files that do not come from the resident cache straight from the store: those whose
/// blob never fit in it (`owned`) and those it lost after fetching them (`evicted`).
async fn stream_direct_files<F, S>(
    files: &[InputFile],
    owned: &HashMap<CacheKey, Option<FileLease>>,
    evicted: &[InputFile],
    work_dir: &Path,
    tiered: &Tiered<F, S>,
    concurrency: NonZeroUsize,
    blocking: Option<&BlockingScope>,
) -> Result<Vec<OwnedInput>, StagingError>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
{
    if owned.is_empty() && evicted.is_empty() {
        return Ok(Vec::new());
    }
    if blocking.is_some_and(BlockingScope::is_cancelled) {
        return Err(StagingError::Cancelled);
    }

    let bypassed = files.iter().filter(|file| {
        owned.contains_key(&CacheKey::new(
            file.digest,
            BlobMode::from_executable(file.executable),
        ))
    });
    let mut destinations: HashMap<CacheKey, Vec<PathBuf>> =
        HashMap::with_capacity(owned.len() + evicted.len());
    for file in bypassed.chain(evicted) {
        let key = CacheKey::new(file.digest, BlobMode::from_executable(file.executable));
        destinations
            .entry(key)
            .or_default()
            .push(work_dir.join(&file.rel_path));
    }

    let results: Vec<_> = futures::stream::iter(destinations)
        .map(|(key, paths)| async move {
            match tiered
                .fetch_direct_to_many(key.digest, paths, key.mode.is_executable())
                .await
            {
                Ok(files) => Ok(files),
                Err(PortError::NotFound(_)) => Err(StagingError::MissingBlobs {
                    kind: "input file",
                    digests: vec![key.digest],
                }),
                Err(error) => Err(error.into()),
            }
        })
        .buffer_unordered(concurrency.get())
        .collect()
        .await;

    let batches: Vec<_> = results.into_iter().collect::<Result<_, _>>()?;
    Ok(batches.into_iter().flatten().collect())
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashMap, HashSet};
    use std::fs;
    use std::num::NonZeroUsize;
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use gang_cas::{DiskCas, RELAYED_READS_PER_ATTEMPT, Tiered, TreeCache, TreeCacheConfig};
    use gang_reapi::build::bazel::remote::execution::v2 as reapi;
    use gang_reapi::leadingterm::gang::worker::v1 as worker_proto;
    use gang_reapi::to_proto;
    use gang_spi::{ByteRange, ContentStore, MAX_RO_BINDS, PortError};
    use gang_testkit::{MemoryContentStore, TestResult};
    use gang_types::{AttemptId, Digest, NonZeroBytes, Percent};
    use prost::Message as _;
    use tempfile::TempDir;

    use gang_cas::{MAX_TREE_RESOLVE_BYTES, ScratchLedger};
    use parking_lot::Mutex;
    use std::io;
    use std::sync::atomic::Ordering;
    use tokio::sync::watch;
    use tonic::transport::Channel;

    use super::{
        BlockingScope, DirectoryCache, RecentRoots, StageConfig, StagedAttempt, StagingError,
        resolve_input_tree, stage_attempt, stage_attempt_with_scope,
    };
    use crate::cas_fixture::CasFixture;

    fn store_proto<M: prost::Message>(store: &MemoryContentStore, msg: &M) -> Digest {
        let bytes = Bytes::from(msg.encode_to_vec());
        store.insert(bytes)
    }

    async fn open_test_cas(root: &Path, budget: u64) -> TestResult<DiskCas> {
        Ok(DiskCas::open(
            root.join("cas"),
            budget,
            ScratchLedger::new(root.to_owned()),
        )
        .await?)
    }

    fn make_dir(
        store: &MemoryContentStore,
        files: Vec<(&str, Digest, bool)>,
        subdirs: Vec<(&str, Digest)>,
        symlinks: Vec<(&str, &str)>,
    ) -> TestResult<Digest> {
        let dir = reapi::Directory {
            files: files
                .into_iter()
                .map(|(name, digest, exec)| {
                    Ok(reapi::FileNode {
                        name: name.to_owned(),
                        digest: Some(to_proto(&digest)?),
                        is_executable: exec,
                        node_properties: None,
                    })
                })
                .collect::<Result<Vec<_>, gang_reapi::DigestConversionError>>()?,
            directories: subdirs
                .into_iter()
                .map(|(name, digest)| {
                    Ok(reapi::DirectoryNode {
                        name: name.to_owned(),
                        digest: Some(to_proto(&digest)?),
                    })
                })
                .collect::<Result<Vec<_>, gang_reapi::DigestConversionError>>()?,
            symlinks: symlinks
                .into_iter()
                .map(|(name, target)| reapi::SymlinkNode {
                    name: name.to_owned(),
                    target: target.to_owned(),
                    node_properties: None,
                })
                .collect(),
            node_properties: None,
        };
        Ok(store_proto(store, &dir))
    }

    fn make_assign(
        attempt: &str,
        action_digest: Digest,
        action: Option<&reapi::Action>,
        command: Option<&reapi::Command>,
    ) -> TestResult<worker_proto::Assign> {
        Ok(worker_proto::Assign {
            attempt: attempt.to_owned(),
            operation: "op-1".to_owned(),
            action_digest: Some(to_proto(&action_digest)?),
            action: action.map(|a| Bytes::from(a.encode_to_vec())),
            command: command.map(|c| Bytes::from(c.encode_to_vec())),
            ..Default::default()
        })
    }

    fn simple_config(min_files: usize) -> StageConfig {
        StageConfig {
            download_concurrency: NonZeroUsize::new(8).expect("8 is non-zero"),
            tree_cache_min_files: NonZeroUsize::new(min_files).expect("min_files non-zero"),
            directory_cache_budget: NonZeroBytes::mib(8),
            ..StageConfig::default()
        }
    }

    #[derive(Debug)]
    struct HydrationStore {
        inner: MemoryContentStore,
        file_reads: std::sync::atomic::AtomicUsize,
        release: tokio::sync::watch::Receiver<bool>,
    }

    impl HydrationStore {
        async fn release_full_window(
            &self,
            expected: NonZeroUsize,
            release: &tokio::sync::watch::Sender<bool>,
        ) {
            use std::sync::atomic::Ordering::Relaxed;

            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            assert_eq!(
                self.file_reads.load(Relaxed),
                expected.get(),
                "cold shared tree must start exactly one full window before any file read completes",
            );
            release.send_replace(true);
        }
    }

    impl gang_spi::ContentStore for HydrationStore {
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), gang_spi::PortError> {
            self.inner.find_missing(digests, missing).await
        }

        async fn read(
            &self,
            digest: Digest,
            range: gang_spi::ByteRange,
        ) -> Result<Option<gang_spi::BlobStream>, gang_spi::PortError> {
            use std::sync::atomic::Ordering::Relaxed;

            if digest.size() == 1024 {
                self.file_reads.fetch_add(1, Relaxed);
                self.release
                    .clone()
                    .wait_for(|released| *released)
                    .await
                    .map_err(gang_spi::PortError::unavailable)?;
            }
            self.inner.read(digest, range).await
        }

        async fn write(
            &self,
            digest: Digest,
            body: gang_spi::BlobStream,
        ) -> Result<(), gang_spi::PortError> {
            self.inner.write(digest, body).await
        }

        fn usage(&self) -> Option<gang_spi::EngineStore> {
            self.inner.usage()
        }
    }

    fn deep_toolchain(
        slow: &MemoryContentStore,
        levels: u32,
        files_per_level: u32,
    ) -> TestResult<Digest> {
        let mut child = None;
        for depth in 0..levels {
            let files = (0..files_per_level)
                .map(|index| {
                    let mut data = vec![0; 1024];
                    data[..4].copy_from_slice(&(depth * files_per_level + index).to_le_bytes());
                    (format!("file{index:03}"), slow.insert(data))
                })
                .collect::<Vec<_>>();
            child = Some(make_dir(
                slow,
                files
                    .iter()
                    .map(|(name, digest)| (name.as_str(), *digest, false))
                    .collect(),
                child.into_iter().map(|digest| ("next", digest)).collect(),
                vec![],
            )?);
        }
        Ok(child.ok_or("missing fixture toolchain")?)
    }

    #[tokio::test(start_paused = true)]
    async fn cold_shared_toolchain_hydration() -> TestResult {
        const LEVELS: u32 = 32;
        const FILES_PER_LEVEL: u32 = 128;
        const ATTEMPTS: u32 = 9;

        let tmp = TempDir::new()?;
        let slow = MemoryContentStore::new();
        let toolchain = deep_toolchain(&slow, LEVELS, FILES_PER_LEVEL)?;
        let command = reapi::Command {
            arguments: vec!["true".to_owned()],
            ..Default::default()
        };
        let command_digest = store_proto(&slow, &command);
        let assign = |name: &str| -> TestResult<worker_proto::Assign> {
            let root = make_dir(&slow, vec![], vec![(name, toolchain)], vec![])?;
            let action = reapi::Action {
                command_digest: Some(to_proto(&command_digest)?),
                input_root_digest: Some(to_proto(&root)?),
                ..Default::default()
            };
            make_assign(
                AttemptId::generate()?.as_str(),
                store_proto(&slow, &action),
                Some(&action),
                Some(&command),
            )
        };
        let assignments = (0..ATTEMPTS)
            .map(|index| assign(&format!("toolchain{index}")))
            .collect::<TestResult<Vec<_>>>()?;
        let warm = assign("toolchain0")?;
        let config = simple_config(512);
        let dir_cache = DirectoryCache::new(config.directory_cache_budget);
        let disk = open_test_cas(tmp.path(), 64 * 1024 * 1024).await?;
        let tree_cache = TreeCache::open(
            tmp.path().join("trees"),
            None,
            disk.clone(),
            TreeCacheConfig::default(),
        )
        .await?;
        let (release, gate) = tokio::sync::watch::channel(false);
        let tiered = Tiered::new(
            disk,
            HydrationStore {
                inner: slow.clone(),
                file_reads: 0.into(),
                release: gate,
            },
        );
        let work = tmp.path().join("work");
        let stage_bound = |assign, store| {
            stage_attempt(
                assign,
                &work,
                store,
                Some(&tree_cache),
                &dir_cache,
                None,
                &config,
            )
        };

        let stores = (0..ATTEMPTS)
            .map(|_| tiered.track_reads())
            .collect::<Vec<_>>();
        let staging = assignments
            .iter()
            .zip(&stores)
            .map(|(assign, store)| stage_bound(assign, store));
        let (staged, ()) = tokio::join!(
            futures::future::try_join_all(staging),
            tiered
                .slow()
                .release_full_window(config.download_concurrency, &release)
        );
        let staged = staged?;
        let warm_store = tiered.track_reads();
        let warm = stage_bound(&warm, &warm_store).await?;
        let [warm_bind] = warm.read_only_trees() else {
            return Err("warm action did not bind its toolchain".into());
        };
        for attempt in &staged {
            let [bound] = attempt.read_only_trees() else {
                return Err("cold action did not bind its toolchain".into());
            };
            assert_eq!(bound.source, warm_bind.source);
        }
        let unique_reads = LEVELS * (FILES_PER_LEVEL + 1) + ATTEMPTS;
        assert_eq!(slow.read_calls(), unique_reads as usize);
        assert_eq!(
            stores
                .iter()
                .map(|store| store.read_stats().remote_blobs)
                .sum::<u64>(),
            u64::from(unique_reads)
        );
        // The files outside the one tree that is bound are read from the local cache.
        let warm_reads = warm_store.read_stats();
        assert_eq!((warm_reads.remote_blobs, warm_reads.relayed_blobs), (0, 0));
        Ok(())
    }

    /// A directory chain `depth` levels deep ending in `files` files, in the store a worker reads
    /// directly and in a controller that holds the same blobs.
    fn mirrored_chain(
        direct: &MemoryContentStore,
        controller: &CasFixture,
        depth: usize,
        files: usize,
    ) -> TestResult<Digest> {
        let mirror = |digest: Digest| -> TestResult<Digest> {
            let bytes = direct.get_bytes(digest).ok_or("blob was just stored")?;
            assert_eq!(controller.insert(bytes), digest);
            Ok(digest)
        };
        let names: Vec<String> = (0..files).map(|index| format!("leaf{index}")).collect();
        let mut leaves = Vec::with_capacity(files);
        for name in &names {
            let digest = mirror(direct.insert(name.clone().into_bytes()))?;
            leaves.push((name.as_str(), digest, false));
        }
        let mut current = mirror(make_dir(direct, leaves, vec![], vec![])?)?;
        for _ in 0..depth {
            current = mirror(make_dir(direct, vec![], vec![("d", current)], vec![])?)?;
        }
        Ok(current)
    }

    /// A staging whose reads of the store go through a controller that holds the same blobs.
    struct RelayedStaging {
        tmp: TempDir,
        direct: MemoryContentStore,
        server: CasFixture,
        tiered: Tiered<DiskCas, MemoryContentStore>,
        assign: worker_proto::Assign,
    }

    impl RelayedStaging {
        async fn new(depth: usize, files: usize) -> TestResult<Self> {
            let tmp = TempDir::new()?;
            let direct = MemoryContentStore::new();
            let server = CasFixture::start().await?;
            let root = mirrored_chain(&direct, &server, depth, files)?;
            let command = reapi::Command {
                arguments: vec!["true".to_owned()],
                ..Default::default()
            };
            let action = reapi::Action {
                command_digest: Some(to_proto(&store_proto(&direct, &command))?),
                input_root_digest: Some(to_proto(&root)?),
                ..Default::default()
            };
            let assign = make_assign(
                AttemptId::generate()?.as_str(),
                store_proto(&direct, &action),
                Some(&action),
                Some(&command),
            )?;
            let relay = Arc::new(gang_cas::Relay::new(
                String::new(),
                Arc::new(gang_clock::TestClock::default()),
            ));
            relay.set_channel(Some(server.channel()));
            relay.adopt(256 * 1024);
            let disk = open_test_cas(tmp.path(), 1024 * 1024).await?;
            let tiered = Tiered::with_relay(disk, direct.clone(), Some(relay)).track_reads();
            Ok(Self {
                tmp,
                direct,
                server,
                tiered,
                assign,
            })
        }

        async fn stage(&self) -> TestResult<gang_cas::ReadStats> {
            let dir_cache = DirectoryCache::new(NonZeroBytes::mib(1));
            stage_attempt(
                &self.assign,
                &self.tmp.path().join("work"),
                &self.tiered,
                None,
                &dir_cache,
                None,
                &simple_config(1_000),
            )
            .await?;
            Ok(self.tiered.read_stats())
        }
    }

    #[tokio::test]
    async fn a_deep_tree_stages_through_the_controller_without_a_store_read() -> TestResult {
        let staging = RelayedStaging::new(7, 1).await?;

        let reads = staging.stage().await?;

        // The root, seven levels and the file: nine blobs, none read from the store.
        assert_eq!(staging.direct.read_calls(), 0, "no store read");
        assert_eq!(staging.server.reads(), 9);
        assert_eq!((reads.relayed_blobs, reads.remote_blobs), (9, 0));
        assert!(reads.relayed_bytes > 0);
        assert_eq!(
            reads.tree_levels, 8,
            "the root and the seven directories below it are eight levels, each read after its parent"
        );
        assert_eq!(
            (
                reads.dir_cache_hits,
                reads.dir_disk_hits,
                reads.dir_relayed,
                reads.dir_s3
            ),
            (0, 0, 8, 0)
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_controller_lost_in_the_middle_of_a_staging_hands_the_rest_to_the_store() -> TestResult
    {
        let staging = RelayedStaging::new(7, 1).await?;
        staging.server.refuse_after(3);

        let reads = staging.stage().await?;

        assert_eq!(reads.relayed_blobs, 3, "the controller served three blobs");
        assert_eq!(reads.remote_blobs, 6, "the store served the other six");
        assert_eq!(staging.direct.read_calls(), 6);
        assert_eq!(
            (
                reads.dir_cache_hits,
                reads.dir_disk_hits,
                reads.dir_relayed,
                reads.dir_s3
            ),
            (0, 0, 3, 5)
        );
        assert_eq!(reads.tree_levels, 8);
        Ok(())
    }

    #[derive(Clone, Debug)]
    struct ClockStore {
        inner: MemoryContentStore,
        clock: Arc<gang_clock::TestClock>,
        delay: Duration,
    }

    impl ContentStore for ClockStore {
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
        ) -> Result<Option<gang_spi::BlobStream>, PortError> {
            self.clock.advance(self.delay);
            self.inner.read(digest, range).await
        }

        async fn write(&self, digest: Digest, body: gang_spi::BlobStream) -> Result<(), PortError> {
            self.inner.write(digest, body).await
        }

        fn usage(&self) -> Option<gang_spi::EngineStore> {
            self.inner.usage()
        }
    }

    async fn stage_reads(
        assign: &worker_proto::Assign,
        work: &Path,
        tiered: &Tiered<DiskCas, ClockStore>,
        dir_cache: &DirectoryCache,
    ) -> TestResult<gang_cas::ReadStats> {
        stage_attempt(
            assign,
            work,
            tiered,
            None,
            dir_cache,
            None,
            &simple_config(1_000),
        )
        .await?;
        Ok(tiered.read_stats())
    }

    const fn dir_counts(reads: gang_cas::ReadStats) -> (u64, u64, u64, u64) {
        (
            reads.dir_cache_hits,
            reads.dir_disk_hits,
            reads.dir_relayed,
            reads.dir_s3,
        )
    }

    #[tokio::test]
    async fn disk_and_cache_only_levels_do_not_increment_tree_levels_or_wait() -> TestResult {
        let tmp = TempDir::new()?;
        let direct = MemoryContentStore::new();
        let server = CasFixture::start().await?;
        // 4 levels: root (l0) -> d1 (l1) -> d2 (l2) -> d3 (l3) + 1 leaf file.
        let leaf = direct.insert(b"leaf".to_vec());
        let l3 = make_dir(&direct, vec![("leaf", leaf, false)], vec![], vec![])?;
        let l2 = make_dir(&direct, vec![], vec![("d3", l3)], vec![])?;
        let l1 = make_dir(&direct, vec![], vec![("d2", l2)], vec![])?;
        let l0 = make_dir(&direct, vec![], vec![("d1", l1)], vec![])?;
        // Only l2 is served by the relay; l3 is store-only.
        let l2_bytes = direct
            .read(l2, ByteRange::FULL)
            .await?
            .ok_or("missing l2")?
            .collect()
            .await?;
        server.insert(l2_bytes);

        let clock = Arc::new(gang_clock::TestClock::default());
        let relay = Arc::new(gang_cas::Relay::new(String::new(), clock.clone()));
        relay.set_channel(Some(server.channel()));
        relay.adopt(256 * 1024);

        let disk = open_test_cas(tmp.path(), 1024 * 1024).await?;
        let store = ClockStore {
            inner: direct.clone(),
            clock: clock.clone(),
            delay: Duration::from_millis(7),
        };
        let shared = Tiered::with_clock(disk, store, Some(relay), clock);

        // Seed l1 into DiskCas and l0 into DirectoryCache before the mixed attempt runs.
        let _ = shared.read(l1, ByteRange::FULL).await?;
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(1));
        let l0_bytes = direct
            .read(l0, ByteRange::FULL)
            .await?
            .ok_or("missing l0")?
            .collect()
            .await?;
        dir_cache.insert(l0, Arc::new(reapi::Directory::decode(l0_bytes)?));

        let command = reapi::Command {
            arguments: vec!["true".to_owned()],
            ..Default::default()
        };
        let action = reapi::Action {
            command_digest: Some(to_proto(&store_proto(&direct, &command))?),
            input_root_digest: Some(to_proto(&l0)?),
            ..Default::default()
        };
        let assign = make_assign(
            AttemptId::generate()?.as_str(),
            store_proto(&direct, &action),
            Some(&action),
            Some(&command),
        )?;

        let mixed = stage_reads(
            &assign,
            &tmp.path().join("work-mixed"),
            &shared.track_reads(),
            &dir_cache,
        )
        .await?;
        assert_eq!(dir_counts(mixed), (1, 1, 1, 1));
        assert_eq!(
            (mixed.tree_levels, mixed.tree_wait),
            (2, Duration::from_millis(7))
        );

        // Ensure l0 is also resident in DiskCas (the mixed run read it from DirectoryCache).
        let _ = shared.read(l0, ByteRange::FULL).await?;
        let empty_dir_cache = DirectoryCache::new(NonZeroBytes::mib(1));
        let disk_reads = stage_reads(
            &assign,
            &tmp.path().join("work-disk"),
            &shared.track_reads(),
            &empty_dir_cache,
        )
        .await?;
        assert_eq!(dir_counts(disk_reads), (0, 4, 0, 0));
        assert_eq!(
            (disk_reads.tree_levels, disk_reads.tree_wait),
            (0, Duration::ZERO)
        );

        let cache_reads = stage_reads(
            &assign,
            &tmp.path().join("work-cache"),
            &shared.track_reads(),
            &empty_dir_cache,
        )
        .await?;
        assert_eq!(dir_counts(cache_reads), (4, 0, 0, 0));
        assert_eq!(
            (cache_reads.tree_levels, cache_reads.tree_wait),
            (0, Duration::ZERO)
        );
        Ok(())
    }

    #[tokio::test]
    async fn an_attempt_with_thousands_of_blobs_relays_exactly_its_budget() -> TestResult {
        let files = 200;
        let staging = RelayedStaging::new(1, files).await?;

        let reads = staging.stage().await?;

        assert_eq!(
            reads.tree_levels, 2,
            "the root, then the directory of files"
        );
        let total = u64::try_from(files + 2)?;
        assert_eq!(
            reads.relayed_blobs, RELAYED_READS_PER_ATTEMPT,
            "64 means 64"
        );
        assert_eq!(reads.remote_blobs, total - RELAYED_READS_PER_ATTEMPT);
        assert_eq!(
            staging.server.reads(),
            usize::try_from(RELAYED_READS_PER_ATTEMPT)?,
            "the controller is not asked about the rest"
        );
        Ok(())
    }

    #[tokio::test]
    async fn staging_reports_missing_directory_and_input_files() -> TestResult {
        let tmp = TempDir::new()?;
        let slow = MemoryContentStore::new();
        let disk = DiskCas::open(
            tmp.path().join("cas"),
            1024 * 1024,
            ScratchLedger::new(tmp.path().to_owned()),
        )
        .await?;
        let tiered = Tiered::new(disk.clone(), slow.clone());
        let tree_cache = TreeCache::open(
            tmp.path().join("trees"),
            None,
            disk,
            TreeCacheConfig {
                min_files: 1,
                ..TreeCacheConfig::default()
            },
        )
        .await?;
        let command = reapi::Command {
            arguments: vec!["true".to_owned()],
            ..Default::default()
        };
        let command_digest = store_proto(&slow, &command);
        let first = Digest::from_bytes(b"absent one");
        let second = Digest::from_bytes(b"absent two");
        for kind in 0..3 {
            let child = if kind == 0 {
                first
            } else {
                make_dir(
                    &slow,
                    vec![("one", first, false), ("two", second, false)],
                    vec![],
                    vec![],
                )?
            };
            let root = if kind == 2 {
                child
            } else {
                make_dir(&slow, vec![], vec![("sub", child)], vec![])?
            };
            let action = reapi::Action {
                command_digest: Some(to_proto(&command_digest)?),
                input_root_digest: Some(to_proto(&root)?),
                ..Default::default()
            };
            let assign = make_assign(
                AttemptId::generate()?.as_str(),
                store_proto(&slow, &action),
                Some(&action),
                Some(&command),
            )?;
            let dir_cache = DirectoryCache::new(NonZeroBytes::mib(1));
            let result = stage_attempt(
                &assign,
                &tmp.path().join("work"),
                &tiered,
                if kind == 1 { Some(&tree_cache) } else { None },
                &dir_cache,
                None,
                &simple_config(1),
            )
            .await;
            let Err(StagingError::MissingBlobs { digests, .. }) = result else {
                return Err("expected missing blobs".into());
            };
            assert!(digests.contains(&first));
            if kind >= 1 {
                assert!(digests.contains(&second));
            }
            let status = gang_reapi::missing_blobs_rpc_status(&digests, "missing");
            assert_eq!(gang_reapi::extract_missing_blobs(&status), digests);
        }
        Ok(())
    }

    #[tokio::test]
    async fn staging_expands_missing_inputs_across_bound_and_unbound_trees() -> TestResult {
        let tmp = TempDir::new()?;
        let slow = MemoryContentStore::new();
        let disk = DiskCas::open(
            tmp.path().join("cas"),
            1024 * 1024,
            ScratchLedger::new(tmp.path().to_owned()),
        )
        .await?;
        let tiered = Tiered::new(disk.clone(), slow.clone());
        let tree_cache = TreeCache::open(
            tmp.path().join("trees"),
            None,
            disk,
            TreeCacheConfig {
                min_files: 1,
                ..TreeCacheConfig::default()
            },
        )
        .await?;
        let present = slow.insert(Bytes::from_static(b"present input"));
        let missing_bound_a = Digest::from_bytes(b"missing bound a");
        let missing_bound_b = Digest::from_bytes(b"missing bound b");
        let missing_unbound = Digest::from_bytes(b"missing unbound");
        let sub = make_dir(
            &slow,
            vec![
                ("a", missing_bound_a, false),
                ("a-exec", missing_bound_a, true),
                ("b", missing_bound_b, false),
                ("ok", present, false),
            ],
            vec![],
            vec![],
        )?;
        let root = make_dir(
            &slow,
            vec![("root-miss", missing_unbound, false)],
            vec![("sub", sub)],
            vec![],
        )?;
        let command = reapi::Command {
            arguments: vec!["true".to_owned()],
            ..Default::default()
        };
        let command_digest = store_proto(&slow, &command);
        let action = reapi::Action {
            command_digest: Some(to_proto(&command_digest)?),
            input_root_digest: Some(to_proto(&root)?),
            ..Default::default()
        };
        let assign = make_assign(
            AttemptId::generate()?.as_str(),
            store_proto(&slow, &action),
            Some(&action),
            Some(&command),
        )?;
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(1));
        let result = stage_attempt(
            &assign,
            &tmp.path().join("work"),
            &tiered,
            Some(&tree_cache),
            &dir_cache,
            None,
            &simple_config(1),
        )
        .await;
        let Err(StagingError::MissingBlobs { kind, digests }) = result else {
            return Err("expected missing blobs".into());
        };
        assert_eq!(kind, "input file");
        let mut expected = vec![missing_bound_a, missing_bound_b, missing_unbound];
        expected.sort_unstable();
        assert_eq!(digests, expected);
        Ok(())
    }

    #[tokio::test]
    async fn staging_expands_missing_bypassed_files() -> TestResult {
        let tmp = TempDir::new()?;
        let slow = MemoryContentStore::new();
        // Tiny DiskCas budget forces both 128-byte blobs onto the bypassed streaming path.
        let ledger = ScratchLedger::new(tmp.path().to_owned());
        let disk = DiskCas::open(tmp.path().join("cas"), 16, ledger.clone()).await?;
        let tiered = Tiered::new(disk, slow.clone());
        let reservation = ledger
            .try_admit(0)
            .map_err(|_| "scratch admission failed")?;
        let tiered = tiered.for_attempt(reservation.quota());
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(1));

        let first = slow.insert(Bytes::from(vec![b'a'; 128]));
        let second = slow.insert(Bytes::from(vec![b'b'; 128]));
        let present = slow.insert(Bytes::from(vec![b'c'; 128]));
        let root = make_dir(
            &slow,
            vec![
                ("first.bin", first, false),
                ("second.bin", second, false),
                ("present.bin", present, false),
            ],
            vec![],
            vec![],
        )?;
        let command = reapi::Command {
            arguments: vec!["true".to_owned()],
            ..Default::default()
        };
        let command_digest = store_proto(&slow, &command);
        let action = reapi::Action {
            command_digest: Some(to_proto(&command_digest)?),
            input_root_digest: Some(to_proto(&root)?),
            ..Default::default()
        };
        let assign = make_assign(
            AttemptId::generate()?.as_str(),
            store_proto(&slow, &action),
            Some(&action),
            Some(&command),
        )?;

        let slow_for_hook = slow.clone();
        let hook: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            let _ = slow_for_hook.remove(first);
            let _ = slow_for_hook.remove(second);
        });
        let result = stage_attempt_with_scope(
            &assign,
            &tmp.path().join("work"),
            &tiered,
            None,
            &dir_cache,
            None,
            None,
            &simple_config(1),
            None,
            true,
            Some(hook),
        )
        .await;
        let Err(StagingError::MissingBlobs { kind, digests }) = result else {
            return Err("expected missing blobs".into());
        };
        assert_eq!(kind, "input file");
        let mut expected = vec![first, second];
        expected.sort_unstable();
        assert_eq!(digests, expected);
        Ok(())
    }

    #[tokio::test]
    async fn staging_caps_expanded_missing_inputs_at_reapi_limit() -> TestResult {
        let tmp = TempDir::new()?;
        let slow = MemoryContentStore::new();
        let disk = DiskCas::open(
            tmp.path().join("cas"),
            1024 * 1024,
            ScratchLedger::new(tmp.path().to_owned()),
        )
        .await?;
        let tiered = Tiered::new(disk.clone(), slow.clone());
        let tree_cache = TreeCache::open(
            tmp.path().join("trees"),
            None,
            disk,
            TreeCacheConfig {
                min_files: 1,
                ..TreeCacheConfig::default()
            },
        )
        .await?;
        let total = gang_reapi::MAX_REPORTED_MISSING_BLOBS + 50;
        let mut files = Vec::with_capacity(total);
        let mut all_missing = Vec::with_capacity(total);
        for index in 0..total {
            let digest = Digest::from_bytes(format!("missing-cap-{index}").as_bytes());
            all_missing.push(digest);
            files.push((format!("f{index:04}"), digest, false));
        }
        let file_refs: Vec<(&str, Digest, bool)> = files
            .iter()
            .map(|(name, digest, exec)| (name.as_str(), *digest, *exec))
            .collect();
        let sub = make_dir(&slow, file_refs, vec![], vec![])?;
        let root = make_dir(&slow, vec![], vec![("sub", sub)], vec![])?;
        let command = reapi::Command {
            arguments: vec!["true".to_owned()],
            ..Default::default()
        };
        let command_digest = store_proto(&slow, &command);
        let action = reapi::Action {
            command_digest: Some(to_proto(&command_digest)?),
            input_root_digest: Some(to_proto(&root)?),
            ..Default::default()
        };
        let assign = make_assign(
            AttemptId::generate()?.as_str(),
            store_proto(&slow, &action),
            Some(&action),
            Some(&command),
        )?;
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(4));
        let result = stage_attempt(
            &assign,
            &tmp.path().join("work"),
            &tiered,
            Some(&tree_cache),
            &dir_cache,
            None,
            &simple_config(1),
        )
        .await;
        let Err(StagingError::MissingBlobs { kind, digests }) = result else {
            return Err("expected missing blobs".into());
        };
        assert_eq!(kind, "input file");
        assert_eq!(digests.len(), gang_reapi::MAX_REPORTED_MISSING_BLOBS);
        let unique: HashSet<Digest> = digests.iter().copied().collect();
        assert_eq!(unique.len(), gang_reapi::MAX_REPORTED_MISSING_BLOBS);
        let all_set: HashSet<Digest> = all_missing.into_iter().collect();
        assert!(digests.iter().all(|digest| all_set.contains(digest)));
        Ok(())
    }

    #[tokio::test]
    async fn rejects_exponential_directory_dag_before_materialization() -> TestResult {
        let tmp = TempDir::new()?;
        let slow = MemoryContentStore::new();
        let mut root = make_dir(&slow, vec![], vec![], vec![])?;
        for _ in 0..30 {
            root = make_dir(&slow, vec![], vec![("a", root), ("b", root)], vec![])?;
        }
        let command = reapi::Command {
            arguments: vec!["unused".into()],
            ..Default::default()
        };
        let action = reapi::Action {
            command_digest: Some(to_proto(&store_proto(&slow, &command))?),
            input_root_digest: Some(to_proto(&root)?),
            ..Default::default()
        };
        let assign = make_assign(
            "00000000-0000-4000-8000-000000000777",
            store_proto(&slow, &action),
            Some(&action),
            Some(&command),
        )?;
        let disk = DiskCas::open(
            tmp.path().join("cas"),
            1024 * 1024,
            ScratchLedger::new(tmp.path().to_owned()),
        )
        .await?;
        let tiered = Tiered::new(disk, slow);
        let result = stage_attempt(
            &assign,
            &tmp.path().join("work"),
            &tiered,
            None,
            &DirectoryCache::new(NonZeroBytes::mib(4)),
            None,
            &simple_config(2),
        )
        .await;
        assert!(
            matches!(result, Err(StagingError::InvalidTree { .. })),
            "diamond expansion was accepted: {result:?}"
        );
        Ok(())
    }

    #[test]
    fn accepts_twenty_thousand_file_inventory() -> TestResult {
        let empty = to_proto(&Digest::EMPTY)?;
        let directory = reapi::Directory {
            files: (0..20_000)
                .map(|index| reapi::FileNode {
                    name: format!("file-{index}"),
                    digest: Some(empty.clone()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let digest = Digest::from_bytes(&directory.encode_to_vec());
        let directories = HashMap::from([(digest, directory)]);
        let inventory = super::build_inventory(digest, &directories, 20_001)?;
        assert_eq!(inventory.files.len(), 20_000);
        assert!(matches!(
            super::build_inventory(digest, &directories, 20_000),
            Err(StagingError::InvalidTree { .. })
        ));
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn eager_and_lazy_share_the_input_node_limit() -> TestResult {
        use std::io::ErrorKind;
        use std::time::Duration;

        use gang_clock::{Clock as _, TestClock};
        use gang_config::WorkerConfig;
        use gang_types::WorkerLifetime;

        use crate::vfs_broker::{LeaseTransfers, ReapPolicy};
        use crate::vfs_capacity::LeaseSlots;

        tokio::time::timeout(Duration::from_secs(5), async {
            let tmp = TempDir::new()?;
            let slow = MemoryContentStore::new();
            let root = make_dir(&slow, vec![("file", Digest::EMPTY, false)], vec![], vec![])?;
            let command = reapi::Command { arguments: vec!["unused".into()], ..Default::default() };
            let action = reapi::Action {
                command_digest: Some(to_proto(&store_proto(&slow, &command))?),
                input_root_digest: Some(to_proto(&root)?),
                ..Default::default()
            };
            let attempt = AttemptId::generate()?;
            let assign = make_assign(attempt.as_str(), store_proto(&slow, &action), Some(&action), Some(&command))?;
            let tiered = Tiered::new(open_test_cas(tmp.path(), 1024 * 1024).await?, slow);
            let directories = DirectoryCache::new(NonZeroBytes::mib(1));
            let vfs = WorkerConfig::default().vfs;
            let slots = LeaseSlots::new(None, &vfs, 1_000, WorkerLifetime::LongLived)?;
            let transfers = Arc::new(LeaseTransfers::new(1, slots, &vfs, NonZeroUsize::MIN, ReapPolicy::default()));
            let missing_entrypoint = tmp.path().join("absent-supervisor");
            for nodes in [1, 2] {
                let worker = WorkerConfig {
                    max_input_tree_nodes: NonZeroUsize::new(nodes),
                    ..WorkerConfig::default()
                };
                let config = StageConfig::from_worker_config(&worker);
                let eager_root = tmp.path().join(format!("eager-{nodes}"));
                let lazy_root = tmp.path().join(format!("lazy-{nodes}"));
                fs::create_dir(&eager_root)?;
                fs::create_dir(&lazy_root)?;
                let eager = stage_attempt(&assign, &eager_root, &tiered, None, &directories, None, &config).await;
                let clock = TestClock::default();
                let deadline = clock.wall() + Duration::from_secs(5);
                let lazy = super::stage_lazy_in_worker(
                    &assign, &lazy_root, &missing_entrypoint, &tiered, &directories, None, None,
                    &config, &BlockingScope::new(), transfers.admit().unwrap(), &vfs,
                    clock, deadline, &mut None,
                ).await;
                if nodes == 1 {
                    assert!(matches!(eager, Err(StagingError::InvalidTree { .. })), "eager: {eager:?}");
                    assert!(matches!(lazy, Err(StagingError::InvalidTree { .. })), "lazy: {lazy:?}");
                    assert!(!lazy_root.join(attempt.as_str()).exists());
                } else {
                    assert!(eager?.work_dir().join("file").is_file());
                    assert!(matches!(&lazy, Err(StagingError::Io { path, source }) if path == &missing_entrypoint && source.kind() == ErrorKind::NotFound), "lazy did not reach supervisor startup: {lazy:?}");
                }
            }
            Ok(())
        }).await?
    }

    #[test]
    fn rejects_expanded_path_byte_budget_with_few_nodes() -> TestResult {
        let leaf = reapi::Directory {
            files: vec![reapi::FileNode {
                name: "f".repeat(1024),
                digest: Some(to_proto(&Digest::EMPTY)?),
                ..Default::default()
            }],
            ..Default::default()
        };
        let leaf_digest = Digest::from_bytes(&leaf.encode_to_vec());
        let mut map = HashMap::from([(leaf_digest, leaf)]);
        let mut root = leaf_digest;
        for _ in 0..16 {
            let directory = reapi::Directory {
                directories: vec![
                    reapi::DirectoryNode {
                        name: "a".into(),
                        digest: Some(to_proto(&root)?),
                    },
                    reapi::DirectoryNode {
                        name: "b".into(),
                        digest: Some(to_proto(&root)?),
                    },
                ],
                ..Default::default()
            };
            root = Digest::from_bytes(&directory.encode_to_vec());
            map.insert(root, directory);
        }
        assert!(matches!(
            super::build_inventory(
                root,
                &map,
                StageConfig::default().max_input_tree_nodes.get()
            ),
            Err(StagingError::InvalidTree { .. })
        ));
        Ok(())
    }

    #[tokio::test]
    async fn stages_tree_cache_binds_under_empty_cwd_and_releases_on_release_for_upload()
    -> TestResult {
        let tmp = TempDir::new()?;
        let slow = MemoryContentStore::new();
        let disk = open_test_cas(tmp.path(), 1024 * 1024).await?;
        let tiered = Tiered::new(disk.clone(), slow.clone());
        let tree_cache = TreeCache::open(
            tmp.path().join("trees"),
            Some(tmp.path().join("graveyard")),
            disk.clone(),
            TreeCacheConfig {
                min_files: 2,
                max_trees: 16,
                tree_pin_percent: Percent::from_percent(50),
                ..TreeCacheConfig::default()
            },
        )
        .await?;
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(4));

        // Build `external/toolchain` with 2 files (qualifies for RO bind) + `src/main.c` + `empty.txt`.
        let tc1 = slow.insert(Bytes::from_static(b"gcc-binary"));
        let tc2 = slow.insert(Bytes::from_static(b"stdlib-header"));
        let src = slow.insert(Bytes::from_static(b"int main() { return 0; }"));

        let tc_dir = make_dir(
            &slow,
            vec![("gcc", tc1, true), ("stdio.h", tc2, false)],
            vec![],
            vec![("cc", "gcc")],
        )?;
        let ext_dir = make_dir(&slow, vec![], vec![("toolchain", tc_dir)], vec![])?;
        let src_dir = make_dir(&slow, vec![("main.c", src, false)], vec![], vec![])?;
        let root_digest = make_dir(
            &slow,
            vec![("empty.txt", Digest::EMPTY, false)],
            vec![("external", ext_dir), ("src", src_dir)],
            vec![("link.c", "src/main.c")],
        )?;

        let command = reapi::Command {
            arguments: vec!["external/toolchain/gcc".to_owned()],
            output_paths: vec![
                "bazel-out/bin/app".to_owned(),
                "external/gen/out.txt".to_owned(),
            ],
            working_directory: String::new(), // cwd == ""
            ..Default::default()
        };
        let cmd_digest = store_proto(&slow, &command);
        let action = reapi::Action {
            command_digest: Some(to_proto(&cmd_digest)?),
            input_root_digest: Some(to_proto(&root_digest)?),
            ..Default::default()
        };
        let action_digest = store_proto(&slow, &action);

        let attempt_id = AttemptId::generate()?;
        let assign = make_assign(attempt_id.as_str(), action_digest, None, None)?;

        let work_root = tmp.path().join("work");
        let mut staged = stage_attempt(
            &assign,
            &work_root,
            &tiered,
            Some(&tree_cache),
            &dir_cache,
            None,
            &simple_config(2),
        )
        .await?;

        // `<attempt>/work` and `<attempt>/tmp` must both exist.
        assert!(staged.work_dir().is_dir());
        assert!(staged.tmp_dir().is_dir());
        assert_eq!(staged.working_dir(), staged.work_dir());
        // Output parent `bazel-out/bin` pre-created.
        assert!(staged.working_dir().join("bazel-out/bin").is_dir());

        // `external/toolchain` was bound even though `cwd == ""`!
        assert_eq!(staged.read_only_trees().len(), 1);
        assert_eq!(
            staged.read_only_trees()[0].relative_target,
            Path::new("work/external/toolchain")
        );
        assert_eq!(
            staged.read_only_trees()[0].target,
            staged.work_dir().join("external/toolchain")
        );
        // Empty mountpoint directory was created, not populated with unbound files.
        assert!(staged.work_dir().join("external/toolchain").is_dir());
        assert!(!staged.work_dir().join("external/toolchain/gcc").exists());

        // TreeLease and CasPins are held while StagedAttempt is active.
        assert_eq!(staged.leased_tree_count(), 1);
        assert_eq!(tree_cache.leased_count(), 1);
        assert!(staged.pin_count() >= 1);

        // Unbound files & symlinks materialized properly.
        assert_eq!(
            fs::read(staged.work_dir().join("src/main.c"))?,
            b"int main() { return 0; }"
        );
        assert_eq!(fs::read(staged.work_dir().join("empty.txt"))?, b"");
        assert_eq!(
            fs::read_link(staged.work_dir().join("link.c"))?,
            Path::new("src/main.c")
        );
        // DirectoryCache cached the root and child directories.
        assert!(dir_cache.contains(&root_digest));
        assert!(dir_cache.contains(&tc_dir));

        // Releasing for upload drops both TreeLease and CasPins.
        staged.release_for_upload();
        assert_eq!(staged.leased_tree_count(), 0);
        assert_eq!(staged.pin_count(), 0);
        assert_eq!(tree_cache.leased_count(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn excludes_cwd_ancestors_and_output_overlaps_in_both_directions() -> TestResult {
        let tmp = TempDir::new()?;
        let slow = MemoryContentStore::new();
        let disk = DiskCas::open(
            tmp.path().join("cas"),
            1024 * 1024,
            ScratchLedger::new(tmp.path().to_owned()),
        )
        .await?;
        let tiered = Tiered::new(disk.clone(), slow.clone());
        let tree_cache = TreeCache::open(
            tmp.path().join("trees"),
            Some(tmp.path().join("graveyard")),
            disk,
            TreeCacheConfig {
                min_files: 2,
                max_trees: 16,
                tree_pin_percent: Percent::from_percent(50),
                ..TreeCacheConfig::default()
            },
        )
        .await?;
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(4));

        let b1 = slow.insert(Bytes::from_static(b"blob-1"));
        let b2 = slow.insert(Bytes::from_static(b"blob-2"));
        let two_files = |n1, n2| {
            make_dir(
                &slow,
                vec![(n1, b1, false), (n2, b2, false)],
                vec![],
                vec![],
            )
        };

        let sub_ro = two_files("c", "d")?;
        let out_nested = two_files("e", "f")?;
        let out_parent_leaf = two_files("g", "h")?;
        let ok_tree = two_files("i", "j")?;
        let out_anc = make_dir(&slow, vec![], vec![("nested", out_nested)], vec![])?;
        let sub_work_full = make_dir(
            &slow,
            vec![("a", b1, false), ("b", b2, false)],
            vec![
                ("out_anc", out_anc),
                ("out_parent", out_parent_leaf),
                ("ok_tree", ok_tree),
            ],
            vec![],
        )?;
        let sub_dir = make_dir(
            &slow,
            vec![],
            vec![("dir", sub_work_full), ("ro", sub_ro)],
            vec![],
        )?;
        let root_digest = make_dir(&slow, vec![], vec![("sub", sub_dir)], vec![])?;

        let command = reapi::Command {
            arguments: vec!["/bin/true".to_owned()],
            working_directory: "sub/dir".to_owned(),
            output_paths: vec!["out_anc".to_owned(), "out_parent/leaf".to_owned()],
            ..Default::default()
        };
        let cmd_digest = store_proto(&slow, &command);
        let action = reapi::Action {
            command_digest: Some(to_proto(&cmd_digest)?),
            input_root_digest: Some(to_proto(&root_digest)?),
            ..Default::default()
        };
        let assign = make_assign(
            AttemptId::generate()?.as_str(),
            store_proto(&slow, &action),
            Some(&action),
            Some(&command),
        )?;

        let staged = stage_attempt(
            &assign,
            &tmp.path().join("work"),
            &tiered,
            Some(&tree_cache),
            &dir_cache,
            None,
            &simple_config(2),
        )
        .await?;

        let bound_targets: BTreeSet<PathBuf> = staged
            .read_only_trees()
            .iter()
            .map(|t| t.relative_target.clone())
            .collect();
        assert_eq!(
            bound_targets,
            BTreeSet::from([
                PathBuf::from("work/sub/ro"),
                PathBuf::from("work/sub/dir/ok_tree"),
            ])
        );
        assert!(staged.working_dir().join("out_anc/nested/e").exists());
        assert!(staged.working_dir().join("out_parent/g").exists());
        Ok(())
    }

    #[tokio::test]
    async fn caps_ro_binds_at_64() -> TestResult {
        let tmp = TempDir::new()?;
        let slow = MemoryContentStore::new();
        let disk = DiskCas::open(
            tmp.path().join("cas"),
            1024 * 1024,
            ScratchLedger::new(tmp.path().to_owned()),
        )
        .await?;
        let tiered = Tiered::new(disk.clone(), slow.clone());
        let tree_cache = TreeCache::open(
            tmp.path().join("trees-cap"),
            Some(tmp.path().join("graveyard-cap")),
            disk,
            TreeCacheConfig {
                min_files: 1,
                max_trees: 128,
                tree_pin_percent: Percent::from_percent(50),
                ..TreeCacheConfig::default()
            },
        )
        .await?;
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(8));

        let b = slow.insert(Bytes::from_static(b"payload"));
        let mut subdirs = Vec::new();
        for idx in 0..70_usize {
            let sub = make_dir(&slow, vec![("f", b, false)], vec![], vec![])?;
            subdirs.push((format!("t_{idx:02}"), sub));
        }
        let sub_refs: Vec<(&str, Digest)> = subdirs.iter().map(|(n, d)| (n.as_str(), *d)).collect();
        let root_70 = make_dir(&slow, vec![], sub_refs, vec![])?;

        let cmd = reapi::Command {
            arguments: vec!["/bin/true".to_owned()],
            ..Default::default()
        };
        let cmd_digest = store_proto(&slow, &cmd);
        let action_70 = reapi::Action {
            command_digest: Some(to_proto(&cmd_digest)?),
            input_root_digest: Some(to_proto(&root_70)?),
            ..Default::default()
        };
        let assign_70 = make_assign(
            AttemptId::generate()?.as_str(),
            store_proto(&slow, &action_70),
            Some(&action_70),
            Some(&cmd),
        )?;
        let staged_70 = stage_attempt(
            &assign_70,
            &tmp.path().join("work-70"),
            &tiered,
            Some(&tree_cache),
            &dir_cache,
            None,
            &simple_config(1),
        )
        .await?;
        assert_eq!(staged_70.read_only_trees().len(), MAX_RO_BINDS);
        let staged_file_count = (0..70_usize)
            .filter(|idx| staged_70.work_dir().join(format!("t_{idx:02}/f")).exists())
            .count();
        assert_eq!(staged_file_count, 70 - MAX_RO_BINDS);
        Ok(())
    }

    fn subtree(path: &str, file_count: usize) -> super::TreeSubtree {
        super::TreeSubtree {
            rel_path: PathBuf::from(path),
            digest: Digest::from_bytes(path.as_bytes()),
            file_count,
        }
    }

    /// The paths of the subtrees chosen for `subtrees`, in the order of the selection.
    fn chosen(subtrees: Vec<super::TreeSubtree>, min_files: usize) -> Vec<String> {
        let inventory = super::TreeInventory {
            subtrees,
            ..super::TreeInventory::default()
        };
        super::select_read_only_candidates(&inventory, Path::new(""), &[], min_files)
            .iter()
            .map(|tree| tree.rel_path.display().to_string())
            .collect()
    }

    #[test]
    fn a_tree_with_enough_files_of_its_own_is_bound_whole() {
        // 700 files, 200 of them in the tree inside it: 500 are its own.
        assert_eq!(
            chosen(vec![subtree("x", 700), subtree("x/y", 200)], 400),
            ["x"]
        );
        assert_eq!(
            chosen(vec![subtree("x", 1000), subtree("x/y", 600)], 400),
            ["x"]
        );
    }

    #[test]
    fn a_tree_with_few_files_of_its_own_gives_way_to_the_trees_inside_it() {
        assert_eq!(
            chosen(
                vec![subtree("x", 1100), subtree("x/y", 600), subtree("x/z", 450),],
                400
            ),
            ["x/y", "x/z"]
        );
    }

    #[test]
    fn giving_way_applies_to_each_tree_in_turn() {
        // x has 100 of its own, x/y has 100 of its own, x/y/z has 700.
        assert_eq!(
            chosen(
                vec![
                    subtree("x", 900),
                    subtree("x/y", 800),
                    subtree("x/y/z", 700),
                ],
                400
            ),
            ["x/y/z"]
        );
        // A tree between with enough of its own is bound whole, and what is inside it is not.
        assert_eq!(
            chosen(
                vec![
                    subtree("x", 1500),
                    subtree("x/y", 1400),
                    subtree("x/y/z", 400),
                ],
                400
            ),
            ["x/y"]
        );
    }

    #[test]
    fn a_tree_with_no_qualifying_tree_inside_is_bound_however_few_files_it_has_of_its_own() {
        assert_eq!(
            chosen(vec![subtree("x", 450), subtree("x/small", 100)], 400),
            ["x"]
        );
    }

    #[test]
    fn no_chosen_tree_is_inside_another() {
        let mut subtrees = vec![
            subtree("a", 3000),
            subtree("a/b", 2000),
            subtree("a/b/c", 1500),
        ];
        subtrees.extend([subtree("a/d", 900), subtree("e", 800), subtree("e/f", 500)]);
        let paths = chosen(subtrees, 400);
        for outer in &paths {
            for inner in &paths {
                assert!(
                    outer == inner || !Path::new(inner).starts_with(outer),
                    "{inner} is inside {outer}"
                );
            }
        }
        assert!(!paths.is_empty());
    }

    #[test]
    fn the_choice_depends_on_the_input_and_not_on_its_order() {
        let subtrees = vec![
            subtree("x", 1100),
            subtree("x/y", 600),
            subtree("x/z", 450),
            subtree("w", 900),
        ];
        let mut shuffled = subtrees.clone();
        shuffled.reverse();
        assert_eq!(chosen(subtrees, 400), chosen(shuffled, 400));
    }

    #[test]
    fn at_most_the_limit_is_chosen_largest_first() {
        let subtrees: Vec<_> = (0..=MAX_RO_BINDS)
            .map(|index| subtree(&format!("t{index:02}"), 1000 + index))
            .collect();
        let paths = chosen(subtrees, 400);
        assert_eq!(paths.len(), MAX_RO_BINDS);
        assert_eq!(paths[0], format!("t{MAX_RO_BINDS:02}"));
        assert!(!paths.contains(&"t00".to_owned()));
    }

    /// A worker's staging state: a store, a cache of trees and one of directories.
    struct BindFixture {
        tmp: TempDir,
        slow: MemoryContentStore,
        tiered: Tiered<DiskCas, MemoryContentStore>,
        tree_cache: TreeCache,
        dir_cache: DirectoryCache,
    }

    impl BindFixture {
        async fn new() -> TestResult<Self> {
            let tmp = TempDir::new()?;
            let slow = MemoryContentStore::new();
            let disk = open_test_cas(tmp.path(), 64 * 1024 * 1024).await?;
            let tree_cache = TreeCache::open(
                tmp.path().join("trees"),
                Some(tmp.path().join("graveyard")),
                disk.clone(),
                TreeCacheConfig {
                    min_files: 1,
                    ..TreeCacheConfig::default()
                },
            )
            .await?;
            Ok(Self {
                tiered: Tiered::new(disk, slow.clone()),
                dir_cache: DirectoryCache::new(NonZeroBytes::mib(8)),
                tmp,
                slow,
                tree_cache,
            })
        }

        fn file(&self, content: &str) -> Digest {
            self.slow.insert(Bytes::from(content.to_owned()))
        }

        /// Stages `root` as the input of an action with `command`, binding trees of 3 files or more.
        async fn stage(
            &self,
            name: &str,
            root: Digest,
            command: &reapi::Command,
        ) -> TestResult<StagedAttempt> {
            let command_digest = store_proto(&self.slow, command);
            let action = reapi::Action {
                command_digest: Some(to_proto(&command_digest)?),
                input_root_digest: Some(to_proto(&root)?),
                ..Default::default()
            };
            Ok(stage_attempt(
                &make_assign(
                    AttemptId::generate()?.as_str(),
                    store_proto(&self.slow, &action),
                    Some(&action),
                    Some(command),
                )?,
                &self.tmp.path().join(name),
                &self.tiered,
                Some(&self.tree_cache),
                &self.dir_cache,
                None,
                &simple_config(3),
            )
            .await?)
        }

        /// `shared`, with two files, an empty directory and a symlink of its own, around `inner`,
        /// which has three files.
        fn shared(&self, alias: Option<&str>) -> TestResult<Digest> {
            let inner = make_dir(
                &self.slow,
                vec![
                    ("a", self.file("a"), false),
                    ("b", self.file("b"), true),
                    ("c", self.file("c"), false),
                ],
                vec![],
                vec![],
            )?;
            let empty = make_dir(&self.slow, vec![], vec![], vec![])?;
            let shared = make_dir(
                &self.slow,
                vec![
                    ("run.sh", self.file("#!/bin/sh"), true),
                    ("top.txt", self.file("top"), false),
                ],
                vec![("empty", empty), ("inner", inner)],
                vec![("link", alias.unwrap_or("top.txt"))],
            )?;
            make_dir(&self.slow, vec![], vec![("shared", shared)], vec![])
        }
    }

    fn command() -> reapi::Command {
        reapi::Command {
            arguments: vec!["/bin/true".to_owned()],
            ..Default::default()
        }
    }

    fn targets(staged: &StagedAttempt) -> Vec<&Path> {
        staged
            .read_only_trees()
            .iter()
            .map(|tree| tree.relative_target.as_path())
            .collect()
    }

    fn mode(path: PathBuf) -> TestResult<u32> {
        Ok(fs::metadata(path)?.permissions().mode() & 0o777)
    }

    #[tokio::test]
    async fn a_tree_with_few_files_of_its_own_is_staged_beside_the_tree_inside_it() -> TestResult {
        let fixture = BindFixture::new().await?;
        let root = fixture.shared(None)?;

        let staged = fixture.stage("work", root, &command()).await?;

        assert_eq!(targets(&staged), [Path::new("work/shared/inner")]);
        let shared = staged.work_dir().join("shared");
        assert_eq!(fs::read_to_string(shared.join("top.txt"))?, "top");
        assert_ne!(mode(shared.join("run.sh"))? & 0o111, 0, "executable");
        assert_eq!(mode(shared.join("top.txt"))? & 0o111, 0, "not executable");
        assert_eq!(fs::read_link(shared.join("link"))?, Path::new("top.txt"));
        assert!(shared.join("empty").is_dir());
        assert!(shared.join("inner").is_dir(), "the mount point");
        let inner = &staged.read_only_trees()[0].source;
        assert_eq!(fs::read_to_string(inner.join("a"))?, "a");
        assert_eq!(mode(inner.join("b"))?, 0o555);
        Ok(())
    }

    #[tokio::test]
    async fn the_same_action_is_staged_the_same_way_every_time() -> TestResult {
        let fixture = BindFixture::new().await?;
        let root = fixture.shared(None)?;
        let first = fixture.stage("one", root, &command()).await?;
        let second = fixture.stage("two", root, &command()).await?;
        let third = fixture.stage("three", root, &command()).await?;
        assert_eq!(targets(&first), targets(&second));
        assert_eq!(targets(&second), targets(&third));
        assert_eq!(
            fs::read_to_string(third.work_dir().join("shared/top.txt"))?,
            "top"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_symlink_into_the_tree_inside_keeps_the_tree_whole() -> TestResult {
        let fixture = BindFixture::new().await?;
        let root = fixture.shared(Some("inner/a"))?;

        let staged = fixture.stage("work", root, &command()).await?;

        // The inner tree cannot be bound on its own, so `shared` is, whole.
        assert_eq!(targets(&staged), [Path::new("work/shared")]);
        let shared = &staged.read_only_trees()[0].source;
        assert_eq!(fs::read_to_string(shared.join("inner/a"))?, "a");
        assert_eq!(fs::read_link(shared.join("link"))?, Path::new("inner/a"));
        Ok(())
    }

    #[tokio::test]
    async fn an_output_in_the_tree_inside_leaves_the_tree_around_it_to_be_staged_as_files()
    -> TestResult {
        let fixture = BindFixture::new().await?;
        let root = fixture.shared(None)?;
        let command = reapi::Command {
            output_paths: vec!["shared/inner/out.o".to_owned()],
            ..command()
        };

        let staged = fixture.stage("work", root, &command).await?;

        // Neither can be bound: `inner` holds an output, and `shared` has `inner` inside it and
        // too few files of its own to be bound whole.
        assert!(staged.read_only_trees().is_empty());
        assert_eq!(
            fs::read_to_string(staged.work_dir().join("shared/inner/a"))?,
            "a"
        );
        Ok(())
    }

    /// A store that counts the file reads in flight, by tree: the blobs of 7,001 bytes belong to
    /// the quick tree and never wait, those of 7,002 bytes belong to the gated one and wait for
    /// the gate.
    #[derive(Debug)]
    struct WindowStore {
        inner: MemoryContentStore,
        quick_in_flight: std::sync::atomic::AtomicUsize,
        gated_in_flight: std::sync::atomic::AtomicUsize,
        most_in_flight: std::sync::atomic::AtomicUsize,
        quick_done: std::sync::atomic::AtomicUsize,
        release: tokio::sync::watch::Receiver<bool>,
    }

    impl gang_spi::ContentStore for WindowStore {
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), gang_spi::PortError> {
            self.inner.find_missing(digests, missing).await
        }

        async fn read(
            &self,
            digest: Digest,
            range: gang_spi::ByteRange,
        ) -> Result<Option<gang_spi::BlobStream>, gang_spi::PortError> {
            use std::sync::atomic::Ordering::SeqCst;

            let gated = digest.size() == 7002;
            if digest.size() == 7001 || gated {
                let counter = if gated {
                    &self.gated_in_flight
                } else {
                    &self.quick_in_flight
                };
                counter.fetch_add(1, SeqCst);
                let now = self.quick_in_flight.load(SeqCst) + self.gated_in_flight.load(SeqCst);
                self.most_in_flight.fetch_max(now, SeqCst);
                if gated {
                    self.release
                        .clone()
                        .wait_for(|released| *released)
                        .await
                        .map_err(gang_spi::PortError::unavailable)?;
                }
                let read = self.inner.read(digest, range).await;
                counter.fetch_sub(1, SeqCst);
                if !gated {
                    self.quick_done.fetch_add(1, SeqCst);
                }
                return read;
            }
            self.inner.read(digest, range).await
        }

        async fn write(
            &self,
            digest: Digest,
            body: gang_spi::BlobStream,
        ) -> Result<(), gang_spi::PortError> {
            self.inner.write(digest, body).await
        }

        fn usage(&self) -> Option<gang_spi::EngineStore> {
            self.inner.usage()
        }
    }

    const WINDOW_TREE_FILES: usize = 40;

    /// `count` directories named from `prefix`, each of `WINDOW_TREE_FILES` files of `size` bytes
    /// that no other directory has.
    fn window_trees(
        slow: &MemoryContentStore,
        prefix: &str,
        count: usize,
        size: usize,
    ) -> TestResult<Vec<(String, Digest)>> {
        (0..count)
            .map(|tag| {
                let names: Vec<String> = (0..WINDOW_TREE_FILES)
                    .map(|index| format!("f{index:03}"))
                    .collect();
                let digests: Vec<Digest> = (0..WINDOW_TREE_FILES)
                    .map(|index| {
                        let mut data = vec![0_u8; size];
                        data[..8].copy_from_slice(&(index as u64).to_le_bytes());
                        data[8..16].copy_from_slice(&(tag as u64).to_le_bytes());
                        slow.insert(data)
                    })
                    .collect();
                let entries = names
                    .iter()
                    .zip(&digests)
                    .map(|(name, digest)| (name.as_str(), *digest, false))
                    .collect();
                Ok((
                    format!("{prefix}{tag:02}"),
                    make_dir(slow, entries, vec![], vec![])?,
                ))
            })
            .collect()
    }

    /// An assignment whose input root holds `trees`.
    fn window_assign(
        slow: &MemoryContentStore,
        command: &reapi::Command,
        trees: &[&[(String, Digest)]],
    ) -> TestResult<worker_proto::Assign> {
        let entries: Vec<(&str, Digest)> = trees
            .iter()
            .flat_map(|trees| trees.iter())
            .map(|(name, digest)| (name.as_str(), *digest))
            .collect();
        let root = make_dir(slow, vec![], entries, vec![])?;
        let action = reapi::Action {
            command_digest: Some(to_proto(&store_proto(slow, command))?),
            input_root_digest: Some(to_proto(&root)?),
            ..Default::default()
        };
        make_assign(
            AttemptId::generate()?.as_str(),
            store_proto(slow, &action),
            Some(&action),
            Some(command),
        )
    }

    /// Stages an attempt whose input holds `cached` trees that an earlier attempt cached and
    /// `uncached` trees whose reads wait at the gate, and returns the reads of the uncached trees in
    /// flight and the most reads in flight at once when the attempt has used all it can.
    async fn download_window_use(cached: usize, uncached: usize) -> TestResult<(usize, usize)> {
        use std::sync::atomic::Ordering::SeqCst;

        let tmp = TempDir::new()?;
        let slow = MemoryContentStore::new();
        let config = simple_config(3);
        let window = config.download_concurrency.get();
        assert!(window < WINDOW_TREE_FILES);
        let quick = window_trees(&slow, "a", cached, 7001)?;
        let gated = window_trees(&slow, "b", uncached, 7002)?;
        let command = command();
        let assign = |trees: &[&[(String, Digest)]]| window_assign(&slow, &command, trees);
        let first = assign(&[&quick])?;
        let second = assign(&[&quick, &gated])?;
        let disk = open_test_cas(tmp.path(), 64 * 1024 * 1024).await?;
        let tree_cache = TreeCache::open(
            tmp.path().join("trees"),
            Some(tmp.path().join("graveyard")),
            disk.clone(),
            TreeCacheConfig {
                min_files: 1,
                max_trees: 128,
                ..TreeCacheConfig::default()
            },
        )
        .await?;
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(8));
        let (release, gate) = tokio::sync::watch::channel(false);
        let tiered = Tiered::new(
            disk,
            WindowStore {
                inner: slow,
                quick_in_flight: 0.into(),
                gated_in_flight: 0.into(),
                most_in_flight: 0.into(),
                quick_done: 0.into(),
                release: gate,
            },
        );
        let store = tiered.slow();
        let stage = |assign: worker_proto::Assign, name: &str| {
            let work = tmp.path().join(name);
            let (tiered, tree_cache, dir_cache, config) =
                (&tiered, &tree_cache, &dir_cache, &config);
            async move {
                stage_attempt(
                    &assign,
                    &work,
                    tiered,
                    Some(tree_cache),
                    dir_cache,
                    None,
                    config,
                )
                .await
            }
        };
        // The quick trees are cached by an attempt of their own.
        stage(first, "first").await?;
        assert_eq!(tree_cache.len(), cached);

        let observe = async {
            for _ in 0..200 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                if store.gated_in_flight.load(SeqCst) == window {
                    break;
                }
            }
            let observed = (
                store.gated_in_flight.load(SeqCst),
                store.most_in_flight.load(SeqCst),
            );
            release.send_replace(true);
            observed
        };
        let (staged, observed) = tokio::join!(stage(second, "second"), observe);
        staged?;
        Ok(observed)
    }

    /// The trees of one attempt draw from one download window, so a tree that is already cached
    /// takes none of it and the one that is fetched has all of it.
    #[tokio::test(start_paused = true)]
    async fn a_cached_tree_takes_nothing_of_the_download_window() -> TestResult {
        assert_eq!(download_window_use(1, 1).await?, (8, 8));
        Ok(())
    }

    /// Trees fetched together share the window instead of each having one of their own, however
    /// many there are.
    #[tokio::test(start_paused = true)]
    async fn trees_fetched_together_never_have_more_than_the_download_window_in_flight()
    -> TestResult {
        assert_eq!(download_window_use(0, 2).await?, (8, 8));
        assert_eq!(download_window_use(0, 40).await?, (8, 8));
        Ok(())
    }

    #[tokio::test]
    async fn falls_back_to_normal_staging_when_tree_cache_returns_none() -> TestResult {
        let tmp = TempDir::new()?;
        let slow = MemoryContentStore::new();
        let disk = DiskCas::open(
            tmp.path().join("cas"),
            1024 * 1024,
            ScratchLedger::new(tmp.path().to_owned()),
        )
        .await?;
        let tiered = Tiered::new(disk.clone(), slow.clone());
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(8));
        let tiny_cache = TreeCache::open(
            tmp.path().join("trees-tiny"),
            Some(tmp.path().join("graveyard-tiny")),
            disk,
            TreeCacheConfig {
                min_files: 1,
                max_trees: 1,
                tree_pin_percent: Percent::from_percent(50),
                ..TreeCacheConfig::default()
            },
        )
        .await?;

        let b = slow.insert(Bytes::from_static(b"payload"));
        let cmd = reapi::Command {
            arguments: vec!["/bin/true".to_owned()],
            ..Default::default()
        };
        let cmd_digest = store_proto(&slow, &cmd);
        let d_a = make_dir(&slow, vec![("a", b, false)], vec![], vec![])?;
        let d_b = make_dir(&slow, vec![("b", b, false)], vec![], vec![])?;
        let root_a = make_dir(&slow, vec![], vec![("a_dir", d_a)], vec![])?;
        let root_b = make_dir(&slow, vec![], vec![("b_dir", d_b)], vec![])?;

        let act_a = reapi::Action {
            command_digest: Some(to_proto(&cmd_digest)?),
            input_root_digest: Some(to_proto(&root_a)?),
            ..Default::default()
        };
        let act_b = reapi::Action {
            command_digest: Some(to_proto(&cmd_digest)?),
            input_root_digest: Some(to_proto(&root_b)?),
            ..Default::default()
        };

        let hold_a = stage_attempt(
            &make_assign(
                AttemptId::generate()?.as_str(),
                store_proto(&slow, &act_a),
                Some(&act_a),
                Some(&cmd),
            )?,
            &tmp.path().join("work-tiny"),
            &tiered,
            Some(&tiny_cache),
            &dir_cache,
            None,
            &simple_config(1),
        )
        .await?;
        assert_eq!(hold_a.read_only_trees().len(), 1);

        let staged_b = stage_attempt(
            &make_assign(
                AttemptId::generate()?.as_str(),
                store_proto(&slow, &act_b),
                Some(&act_b),
                Some(&cmd),
            )?,
            &tmp.path().join("work-tiny"),
            &tiered,
            Some(&tiny_cache),
            &dir_cache,
            None,
            &simple_config(1),
        )
        .await?;
        assert!(staged_b.read_only_trees().is_empty());
        assert_eq!(fs::read(staged_b.work_dir().join("b_dir/b"))?, b"payload");
        Ok(())
    }

    #[tokio::test]
    async fn stages_bypassed_blobs_directly() -> TestResult {
        let tmp = TempDir::new()?;
        let slow = MemoryContentStore::new();
        let disk = DiskCas::open(
            tmp.path().join("cas"),
            16,
            ScratchLedger::new(tmp.path().to_owned()),
        )
        .await?;
        let tiered = Tiered::new(disk, slow.clone());
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(1));

        let payload = vec![b'a'; 128];
        let big_blob = slow.insert(Bytes::from(payload.clone()));
        let root = make_dir(&slow, vec![("big.sh", big_blob, true)], vec![], vec![])?;
        let valid_cmd = reapi::Command {
            arguments: vec!["./big.sh".to_owned()],
            ..Default::default()
        };
        let cmd_digest = store_proto(&slow, &valid_cmd);
        let action = reapi::Action {
            command_digest: Some(to_proto(&cmd_digest)?),
            input_root_digest: Some(to_proto(&root)?),
            ..Default::default()
        };
        let action_digest = store_proto(&slow, &action);

        let staged = stage_attempt(
            &make_assign(
                AttemptId::generate()?.as_str(),
                action_digest,
                Some(&action),
                Some(&valid_cmd),
            )?,
            &tmp.path().join("work"),
            &tiered,
            None,
            &dir_cache,
            None,
            &simple_config(512),
        )
        .await?;
        let big_path = staged.work_dir().join("big.sh");
        assert_eq!(fs::read(&big_path)?, payload);
        assert_eq!(fs::metadata(&big_path)?.permissions().mode() & 0o111, 0o111);
        Ok(())
    }

    #[tokio::test]
    async fn rejects_path_traversal_and_reserved_names() -> TestResult {
        let tmp = TempDir::new()?;
        let slow = MemoryContentStore::new();
        let disk = DiskCas::open(
            tmp.path().join("cas"),
            1024 * 1024,
            ScratchLedger::new(tmp.path().to_owned()),
        )
        .await?;
        let tiered = Tiered::new(disk, slow.clone());
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(1));

        let root = make_dir(&slow, vec![], vec![], vec![])?;
        let valid_cmd = reapi::Command {
            arguments: vec!["/bin/true".to_owned()],
            ..Default::default()
        };
        let cmd_digest = store_proto(&slow, &valid_cmd);
        let action = reapi::Action {
            command_digest: Some(to_proto(&cmd_digest)?),
            input_root_digest: Some(to_proto(&root)?),
            ..Default::default()
        };
        let action_digest = store_proto(&slow, &action);
        let work_root = tmp.path().join("work");
        let cfg = simple_config(512);

        for bad_attempt in [".graveyard", ".side_channels", "../escape"] {
            let assign = make_assign(bad_attempt, action_digest, Some(&action), Some(&valid_cmd))?;
            let err = stage_attempt(&assign, &work_root, &tiered, None, &dir_cache, None, &cfg)
                .await
                .expect_err("bad attempt id rejected");
            assert!(matches!(err, StagingError::InvalidAttemptId(_)));
        }

        for bad_cwd in ["../up", "/abs/dir", ".graveyard/x", ".side_channels"] {
            let mut bad_cmd = valid_cmd.clone();
            bad_cmd.working_directory = bad_cwd.to_owned();
            let id = AttemptId::generate()?;
            let assign = make_assign(id.as_str(), action_digest, Some(&action), Some(&bad_cmd))?;
            let err = stage_attempt(&assign, &work_root, &tiered, None, &dir_cache, None, &cfg)
                .await
                .expect_err("bad cwd rejected");
            assert!(matches!(err, StagingError::InvalidPath { .. }));
        }

        for bad_out in [
            "../secret",
            "/etc/passwd",
            ".graveyard/out",
            ".side_channels/f",
        ] {
            let mut bad_cmd = valid_cmd.clone();
            bad_cmd.output_paths = vec![bad_out.to_owned()];
            let id = AttemptId::generate()?;
            let assign = make_assign(id.as_str(), action_digest, Some(&action), Some(&bad_cmd))?;
            let err = stage_attempt(&assign, &work_root, &tiered, None, &dir_cache, None, &cfg)
                .await
                .expect_err("bad output path rejected");
            assert!(matches!(err, StagingError::InvalidPath { .. }));
        }

        let bad_dir = reapi::Directory {
            files: vec![reapi::FileNode {
                name: "../evil".to_owned(),
                digest: Some(to_proto(&Digest::EMPTY)?),
                is_executable: false,
                node_properties: None,
            }],
            ..Default::default()
        };
        let bad_root = store_proto(&slow, &bad_dir);
        let bad_action = reapi::Action {
            command_digest: Some(to_proto(&cmd_digest)?),
            input_root_digest: Some(to_proto(&bad_root)?),
            ..Default::default()
        };
        let id = AttemptId::generate()?;
        let assign = make_assign(
            id.as_str(),
            store_proto(&slow, &bad_action),
            Some(&bad_action),
            Some(&valid_cmd),
        )?;
        let err = stage_attempt(&assign, &work_root, &tiered, None, &dir_cache, None, &cfg)
            .await
            .expect_err("bad directory entry rejected");
        assert!(matches!(err, StagingError::InvalidPath { .. }));
        Ok(())
    }

    #[tokio::test]
    async fn directory_cache_evicts_lru_within_budget() {
        let dir1 = Arc::new(reapi::Directory {
            files: vec![reapi::FileNode {
                name: "aaaa".to_owned(),
                digest: None,
                is_executable: false,
                node_properties: None,
            }],
            ..Default::default()
        });
        let dir2 = Arc::new(reapi::Directory {
            files: vec![reapi::FileNode {
                name: "bbbb".to_owned(),
                digest: None,
                is_executable: false,
                node_properties: None,
            }],
            ..Default::default()
        });
        let d1 = Digest::from_bytes(&dir1.encode_to_vec());
        let d2 = Digest::from_bytes(&dir2.encode_to_vec());
        // Budget fits one entry, not two.
        let budget = NonZeroBytes::new(gang_types::Bytes::new(d1.size() + 2)).expect("non-zero");
        let cache = DirectoryCache::new(budget);

        cache.insert(d1, Arc::clone(&dir1));
        assert!(cache.contains(&d1));
        cache.insert(d2, Arc::clone(&dir2));
        assert!(!cache.contains(&d1));
        assert!(cache.contains(&d2));
        assert!(cache.used_bytes() <= budget.get().get());
    }

    #[tokio::test]
    async fn ancestor_wins_and_escaping_symlink_is_excluded() -> TestResult {
        let tmp = TempDir::new()?;
        let slow = MemoryContentStore::new();
        let disk = DiskCas::open(
            tmp.path().join("cas"),
            1024 * 1024,
            ScratchLedger::new(tmp.path().to_owned()),
        )
        .await?;
        let tiered = Tiered::new(disk.clone(), slow.clone());
        let tree_cache = TreeCache::open(
            tmp.path().join("trees"),
            Some(tmp.path().join("graveyard")),
            disk,
            TreeCacheConfig {
                min_files: 2,
                max_trees: 16,
                tree_pin_percent: Percent::from_percent(50),
                ..TreeCacheConfig::default()
            },
        )
        .await?;
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(4));

        let b = slow.insert(Bytes::from_static(b"data"));
        let child = make_dir(
            &slow,
            vec![("b", b, false), ("c", b, false)],
            vec![],
            vec![],
        )?;
        let parent = make_dir(
            &slow,
            vec![("a", b, false), ("a2", b, false)],
            vec![("child", child)],
            vec![],
        )?;
        let escaping = make_dir(
            &slow,
            vec![("x", b, false), ("y", b, false)],
            vec![],
            vec![("escape", "../outside")],
        )?;
        let root = make_dir(
            &slow,
            vec![],
            vec![("parent", parent), ("escaping", escaping)],
            vec![],
        )?;

        let cmd = reapi::Command {
            arguments: vec!["/bin/true".to_owned()],
            ..Default::default()
        };
        let cmd_digest = store_proto(&slow, &cmd);
        let action = reapi::Action {
            command_digest: Some(to_proto(&cmd_digest)?),
            input_root_digest: Some(to_proto(&root)?),
            ..Default::default()
        };
        let staged = stage_attempt(
            &make_assign(
                AttemptId::generate()?.as_str(),
                store_proto(&slow, &action),
                Some(&action),
                Some(&cmd),
            )?,
            &tmp.path().join("work"),
            &tiered,
            Some(&tree_cache),
            &dir_cache,
            None,
            &simple_config(2),
        )
        .await?;

        assert_eq!(staged.read_only_trees().len(), 1);
        assert_eq!(
            staged.read_only_trees()[0].relative_target,
            Path::new("work/parent")
        );
        assert_eq!(
            fs::read_link(staged.work_dir().join("escaping/escape"))?,
            Path::new("../outside")
        );
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_joins_blocking_materialization_before_dir_exists()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::{future::Future as _, task::Poll};

        struct ReleaseLatch {
            done: parking_lot::Mutex<bool>,
            cv: parking_lot::Condvar,
        }
        impl ReleaseLatch {
            fn wait(&self) {
                let mut guard = self.done.lock();
                while !*guard {
                    self.cv.wait(&mut guard);
                }
            }
            fn release(&self) {
                *self.done.lock() = true;
                self.cv.notify_all();
            }
        }
        struct LatchGuard(Arc<ReleaseLatch>);
        impl Drop for LatchGuard {
            fn drop(&mut self) {
                self.0.release();
            }
        }

        let tmp = tempfile::tempdir()?;
        let ledger = ScratchLedger::new(tmp.path().to_owned());
        let disk = DiskCas::open(tmp.path().join("cas"), 1024 * 1024, ledger.clone()).await?;
        let slow = MemoryContentStore::new();
        let tiered = Tiered::new(disk, slow.clone());
        let reservation = ledger
            .try_admit(0)
            .map_err(|_| "scratch admission failed")?;
        let tiered = tiered.for_attempt(reservation.quota());
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(8));

        let payload = slow.insert(Bytes::from_static(b"hello-stage"));
        let root = make_dir(&slow, vec![("input.txt", payload, false)], vec![], vec![])?;
        let cmd = reapi::Command {
            arguments: vec!["/bin/true".to_owned()],
            ..Default::default()
        };
        let (attempt_id, cmd_digest) = (AttemptId::generate()?, store_proto(&slow, &cmd));
        let action = reapi::Action {
            command_digest: Some(to_proto(&cmd_digest)?),
            input_root_digest: Some(to_proto(&root)?),
            ..Default::default()
        };
        let assign = make_assign(
            attempt_id.as_str(),
            store_proto(&slow, &action),
            Some(&action),
            Some(&cmd),
        )?;

        let work_root = tmp.path().join("work");
        let entered = Arc::new(tokio::sync::Notify::new());
        let latch = Arc::new(ReleaseLatch {
            done: parking_lot::Mutex::new(false),
            cv: parking_lot::Condvar::new(),
        });
        let _guard = LatchGuard(Arc::clone(&latch));
        let entered_hook = Arc::clone(&entered);
        let latch_hook = Arc::clone(&latch);
        let hook: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            entered_hook.notify_one();
            latch_hook.wait();
        });

        let (blocking, stage_cfg) = (BlockingScope::new(), simple_config(64));
        let staging_future = stage_attempt_with_scope(
            &assign,
            &work_root,
            &tiered,
            None,
            &dir_cache,
            None,
            None,
            &stage_cfg,
            Some(&blocking),
            false,
            Some(hook),
        );
        let outcome = tokio::select! {
            biased;
            () = entered.notified() => None,
            res = staging_future => Some(res),
        };
        assert!(outcome.is_none(), "cancellation must interrupt staging");

        let mut join_fut = std::pin::pin!(blocking.cancel_and_join());
        let pending =
            std::future::poll_fn(|cx| Poll::Ready(join_fut.as_mut().poll(cx).is_pending())).await;
        latch.release();
        join_fut.await;

        assert!(
            pending,
            "cancel_and_join must remain Pending while blocking materialization is held"
        );
        assert!(
            !work_root.join(attempt_id.as_str()).exists(),
            "cancelled blocking materialization must never recreate the attempt directory"
        );
        Ok(())
    }

    #[tokio::test]
    async fn forced_bypass_cancellation_drains_direct_write_scope_before_cleanup()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        // Tiny DiskCas budget forces `big.bin` onto the `stream_direct_files` direct-write path.
        let ledger = ScratchLedger::new(tmp.path().to_owned());
        let disk = DiskCas::open(tmp.path().join("cas"), 16, ledger.clone()).await?;
        let slow = MemoryContentStore::new();
        let tiered = Tiered::new(disk, slow.clone());
        let reservation = ledger
            .try_admit(0)
            .map_err(|_| "scratch admission failed")?;
        let tiered = tiered.for_attempt(reservation.quota());
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(8));

        let payload = Bytes::from(vec![b'b'; 128]);
        let payload_digest = slow.insert(payload);
        let root = make_dir(
            &slow,
            vec![("big.bin", payload_digest, false)],
            vec![],
            vec![],
        )?;
        let cmd = reapi::Command {
            arguments: vec!["/bin/true".to_owned()],
            ..Default::default()
        };
        let cmd_digest = store_proto(&slow, &cmd);
        let action = reapi::Action {
            command_digest: Some(to_proto(&cmd_digest)?),
            input_root_digest: Some(to_proto(&root)?),
            ..Default::default()
        };
        let attempt_id = AttemptId::generate()?;
        let assign = make_assign(
            attempt_id.as_str(),
            store_proto(&slow, &action),
            Some(&action),
            Some(&cmd),
        )?;

        let work_root = tmp.path().join("work");
        let (blocking, stage_cfg) = (BlockingScope::new(), simple_config(64));
        let staged = stage_attempt_with_scope(
            &assign,
            &work_root,
            &tiered,
            None,
            &dir_cache,
            None,
            None,
            &stage_cfg,
            Some(&blocking),
            false,
            None,
        )
        .await?;
        assert_eq!(fs::read(staged.work_dir().join("big.bin"))?.len(), 128);

        // Pre-cancelled scope refuses direct-write staging cleanly and leaves no attempt dir.
        let attempt_id2 = AttemptId::generate()?;
        let assign2 = make_assign(
            attempt_id2.as_str(),
            store_proto(&slow, &action),
            Some(&action),
            Some(&cmd),
        )?;
        let cancelled = BlockingScope::new();
        cancelled.cancel();
        let err = stage_attempt_with_scope(
            &assign2,
            &work_root,
            &tiered,
            None,
            &dir_cache,
            None,
            None,
            &stage_cfg,
            Some(&cancelled),
            false,
            None,
        )
        .await
        .expect_err("cancelled scope must fail closed");
        assert!(matches!(err, StagingError::Cancelled));
        cancelled.cancel_and_join().await;
        assert!(!work_root.join(attempt_id2.as_str()).exists());
        Ok(())
    }

    /// Removes every object file of the CAS under `root` holding exactly `payload`, as local loss
    /// of a resident blob would, and returns how many it removed.
    fn lose_resident_copies(root: &Path, payload: &[u8]) -> usize {
        let mut removed = 0;
        let mut pending = vec![root.to_owned()];
        while let Some(dir) = pending.pop() {
            for entry in fs::read_dir(&dir).expect("CAS directory is readable") {
                let path = entry.expect("CAS entry is readable").path();
                if path.is_dir() {
                    pending.push(path);
                } else if fs::read(&path).is_ok_and(|bytes| bytes == payload) {
                    fs::remove_file(&path).expect("resident copy can be removed");
                    removed += 1;
                }
            }
        }
        removed
    }

    /// Stages one input file whose resident copy is lost after it was fetched and before it is
    /// materialized. `slow_keeps_blob` says whether the slow store still holds it.
    async fn stage_with_lost_resident_copy(
        slow_keeps_blob: bool,
    ) -> TestResult<(Result<(), StagingError>, usize, Vec<u8>)> {
        use std::sync::atomic::AtomicUsize;

        let tmp = TempDir::new()?;
        let ledger = ScratchLedger::new(tmp.path().to_owned());
        let cas_root = tmp.path().join("cas");
        let disk = DiskCas::open(cas_root.clone(), 1024 * 1024, ledger.clone()).await?;
        let slow = MemoryContentStore::new();
        let tiered = Tiered::new(disk, slow.clone());
        let reservation = ledger
            .try_admit(0)
            .map_err(|_| "scratch admission failed")?;
        let tiered = tiered.for_attempt(reservation.quota());
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(8));

        let payload = b"lost-between-fetch-and-materialize".to_vec();
        let digest = slow.insert(Bytes::from(payload.clone()));
        let root = make_dir(&slow, vec![("input.txt", digest, false)], vec![], vec![])?;
        let cmd = reapi::Command {
            arguments: vec!["/bin/true".to_owned()],
            ..Default::default()
        };
        let action = reapi::Action {
            command_digest: Some(to_proto(&store_proto(&slow, &cmd))?),
            input_root_digest: Some(to_proto(&root)?),
            ..Default::default()
        };
        let assign = make_assign(
            AttemptId::generate()?.as_str(),
            store_proto(&slow, &action),
            Some(&action),
            Some(&cmd),
        )?;

        let lost = Arc::new(AtomicUsize::new(0));
        let hook: Arc<dyn Fn() + Send + Sync> = {
            let (lost, expected, slow) = (Arc::clone(&lost), payload.clone(), slow.clone());
            Arc::new(move || {
                lost.fetch_add(
                    lose_resident_copies(&cas_root, &expected),
                    std::sync::atomic::Ordering::SeqCst,
                );
                if !slow_keeps_blob {
                    let _ = slow.remove(digest);
                }
            })
        };
        let staged = stage_attempt_with_scope(
            &assign,
            &tmp.path().join("work"),
            &tiered,
            None,
            &dir_cache,
            None,
            None,
            &simple_config(64),
            None,
            false,
            Some(hook),
        )
        .await;
        let content = match &staged {
            Ok(staged) => fs::read(staged.work_dir().join("input.txt"))?,
            Err(_) => Vec::new(),
        };
        Ok((
            staged.map(drop),
            lost.load(std::sync::atomic::Ordering::SeqCst),
            content,
        ))
    }

    #[tokio::test]
    async fn refetches_an_input_whose_resident_copy_is_lost_before_materialization() -> TestResult {
        let (staged, lost, content) = stage_with_lost_resident_copy(true).await?;

        assert_eq!(lost, 1, "the scenario must lose exactly one resident copy");
        staged
            .map_err(|error| format!("a blob the slow store holds was not refetched: {error}"))?;
        assert_eq!(content, b"lost-between-fetch-and-materialize");
        Ok(())
    }

    #[tokio::test]
    async fn reports_a_lost_input_missing_only_when_the_slow_store_lacks_it() -> TestResult {
        let (staged, lost, _) = stage_with_lost_resident_copy(false).await?;

        assert_eq!(lost, 1, "the scenario must lose exactly one resident copy");
        let Err(StagingError::MissingBlobs { kind, digests }) = staged else {
            return Err("a blob absent everywhere must be reported missing".into());
        };
        assert_eq!(kind, "input file");
        assert_eq!(digests.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn fetch_tree_via_grpc_honors_configured_max_message_size() -> TestResult {
        use std::io;

        use super::{RemoteTreeSource, fetch_tree_via_grpc};
        use crate::reapi_cas::{CasConfig, CasService, InflightBlobBudget};
        use futures::stream;
        use tokio::net::TcpListener;
        use tonic::transport::{Endpoint, Server};

        let slow = Arc::new(MemoryContentStore::default());
        let file_digest = slow.insert(Bytes::from_static(b"x"));
        let file_proto = to_proto(&file_digest)?;

        // Build a single Directory > 4 MiB (tonic's default decoding limit) so GetTree emits
        // a > 4 MiB page when the controller is configured with max_message_size = 8 MiB.
        let large_dir = reapi::Directory {
            files: (0..45_000_usize)
                .map(|i| reapi::FileNode {
                    name: format!("entry_{i:05}_padding_for_large_get_tree_page.txt"),
                    digest: Some(file_proto.clone()),
                    is_executable: false,
                    node_properties: None,
                })
                .collect(),
            ..Default::default()
        };
        let encoded_len = large_dir.encoded_len();
        assert!(
            encoded_len > 4 * 1024 * 1024,
            "encoded directory must exceed tonic's 4 MiB default ({encoded_len} bytes)"
        );
        let root_digest = store_proto(&slow, &large_dir);

        let max_bytes = NonZeroBytes::mib(8);
        let cas = CasService::new(
            Arc::clone(&slow),
            InflightBlobBudget::new(NonZeroBytes::mib(64)),
            CasConfig {
                max_batch_total_size_bytes: max_bytes,
                ..CasConfig::default()
            },
        );
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let incoming = stream::unfold(listener, |listener| async move {
            let (stream, _) = listener.accept().await.ok()?;
            Some((Ok::<_, io::Error>(stream), listener))
        });
        let server = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(
                    cas.into_server()
                        .max_encoding_message_size(max_bytes.get().as_usize())
                        .max_decoding_message_size(max_bytes.get().as_usize()),
                )
                .serve_with_incoming(incoming)
                .await;
        });

        let channel = Endpoint::from_shared(format!("http://{addr}"))?
            .connect()
            .await?;

        // A 4 MiB client cap rejects the > 4 MiB page.
        let small_source = RemoteTreeSource {
            channel: channel.clone(),
            instance_name: String::new(),
            max_message_size: NonZeroBytes::mib(4),
        };
        let mut small_map = HashMap::new();
        let small_cache = DirectoryCache::new(NonZeroBytes::mib(16));
        let err = fetch_tree_via_grpc(
            &small_source,
            root_digest,
            &small_cache,
            &mut small_map,
            |_| (),
        )
        .await
        .expect_err("4 MiB client limit must reject > 4 MiB GetTree page");
        assert!(matches!(err, StagingError::Store(_)));

        // An 8 MiB client cap decodes the > 4 MiB page cleanly.
        let large_source = RemoteTreeSource {
            channel,
            instance_name: String::new(),
            max_message_size: max_bytes,
        };
        let mut large_map = HashMap::new();
        let large_cache = DirectoryCache::new(NonZeroBytes::mib(16));
        let mut received = Vec::new();
        fetch_tree_via_grpc(
            &large_source,
            root_digest,
            &large_cache,
            &mut large_map,
            |bytes| received.push(bytes),
        )
        .await?;
        assert_eq!(received, [root_digest.size()]);
        assert_eq!(large_map.len(), 1);
        assert!(large_map.contains_key(&root_digest));
        assert!(large_cache.get(&root_digest).is_some());

        server.abort();
        Ok(())
    }

    #[test]
    fn recent_roots_prefers_target_mnemonic_dedups_and_caps_at_four() {
        let roots = RecentRoots::default();
        let d1 = Digest::from_bytes(b"r1");
        let d2 = Digest::from_bytes(b"r2");
        let d3 = Digest::from_bytes(b"r3");
        let d4 = Digest::from_bytes(b"r4");
        let d5 = Digest::from_bytes(b"r5");
        let d6 = Digest::from_bytes(b"r6");

        roots.record("//a:b", "Rustc", d1);
        roots.record("//c:d", "Cpp", d2);
        roots.record("//e:f", "Cpp", d3);
        roots.record("//g:h", "Cpp", d4);
        roots.record("//i:j", "Cpp", d5);

        let bases = roots.bases_for("//a:b", "Rustc", d6);
        assert_eq!(bases, vec![d1, d5, d4, d3]);

        // Excluding the keyed root omits it and keeps global order deduplicated.
        let bases_excl = roots.bases_for("//a:b", "Rustc", d1);
        assert_eq!(bases_excl, vec![d5, d4, d3, d2]);
    }

    #[test]
    fn recent_roots_evicts_keyed_entries_lru_not_fifo() {
        let roots = RecentRoots::default();
        let digest = |i: usize| Digest::from_bytes(format!("root-{i}").as_bytes());
        for i in 0..super::MAX_RECENT_KEYED_ROOTS {
            roots.record(&format!("//t:{i}"), "Rustc", digest(i));
        }

        // Reading //t:0 refreshes its recency, making //t:1 the LRU entry.
        assert_eq!(
            roots.bases_for("//t:0", "Rustc", Digest::EMPTY)[0],
            digest(0)
        );

        roots.record("//t:new", "Rustc", digest(super::MAX_RECENT_KEYED_ROOTS));
        // Push unrelated digests so //t:0 and //t:1 are no longer in the global ring.
        for i in 1..=super::MAX_BASE_ROOTS + 2 {
            roots.record(
                &format!("//flush:{i}"),
                "Rustc",
                digest(super::MAX_RECENT_KEYED_ROOTS + i),
            );
        }

        let probe = Digest::from_bytes(b"exclude");
        assert_eq!(
            roots.bases_for("//t:0", "Rustc", probe)[0],
            digest(0),
            "refreshed entry must survive LRU eviction"
        );
        assert!(
            !roots
                .bases_for("//t:1", "Rustc", probe)
                .contains(&digest(1)),
            "least-recently-used entry must be evicted"
        );
    }

    #[tokio::test]
    async fn rejected_build_inventory_does_not_pollute_recent_roots() -> TestResult {
        let tmp = TempDir::new()?;
        let store = MemoryContentStore::new();
        let disk = open_test_cas(tmp.path(), 1024 * 1024).await?;
        let tiered = Tiered::new(disk, store.clone());
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(1));
        let recent_roots = RecentRoots::default();

        let file = Digest::from_bytes(b"data");
        store.plant(file, b"data".to_vec());
        let root_digest = make_dir(&store, vec![("f.txt", file, false)], vec![], vec![])?;
        let command = reapi::Command {
            arguments: vec!["true".to_owned()],
            ..Default::default()
        };
        let command_digest = store_proto(&store, &command);
        let action = reapi::Action {
            command_digest: Some(to_proto(&command_digest)?),
            input_root_digest: Some(to_proto(&root_digest)?),
            ..Default::default()
        };
        let action_digest = store_proto(&store, &action);
        let mut assign = make_assign("att-reject", action_digest, Some(&action), Some(&command))?;
        assign.target = "//pkg:bad".to_owned();
        assign.mnemonic = "Rustc".to_owned();

        let config = StageConfig {
            max_input_tree_nodes: NonZeroUsize::new(1).expect("nonzero"),
            ..simple_config(2)
        };
        let Err(err) = super::preflight_attempt(
            &assign,
            &tiered,
            &dir_cache,
            None,
            Some(&recent_roots),
            &config,
        )
        .await
        else {
            panic!("2-node tree must fail max_input_tree_nodes=1");
        };
        assert!(matches!(err, StagingError::InvalidTree { .. }));
        assert!(
            recent_roots
                .bases_for("//pkg:bad", "Rustc", Digest::EMPTY)
                .is_empty(),
            "rejected tree must never enter RecentRoots"
        );
        Ok(())
    }

    #[derive(Clone, Debug)]
    struct TestTreeServer {
        inner: crate::worker_tree::WorkerTreeService<MemoryContentStore>,
        calls: Arc<std::sync::atomic::AtomicUsize>,
        mode: Arc<Mutex<TreeServerMode>>,
        released: watch::Sender<bool>,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum TreeServerMode {
        Normal,
        Fail,
        Hold,
        Corrupt,
        Unreachable,
    }

    #[tonic::async_trait]
    impl worker_proto::worker_cache_service_server::WorkerCacheService for TestTreeServer {
        async fn resolve_input_tree(
            &self,
            request: tonic::Request<worker_proto::ResolveInputTreeRequest>,
        ) -> Result<tonic::Response<worker_proto::ResolveInputTreeResponse>, tonic::Status>
        {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let mode = *self.mode.lock();
            match mode {
                TreeServerMode::Fail => return Err(tonic::Status::unavailable("boom")),
                TreeServerMode::Hold => {
                    let mut rx = self.released.subscribe();
                    let _ = rx.wait_for(|v| *v).await;
                }
                TreeServerMode::Unreachable => {
                    let unrelated = reapi::Directory {
                        files: vec![reapi::FileNode {
                            name: "other.rs".to_owned(),
                            digest: Some(
                                to_proto(&Digest::from_bytes(b"other")).expect("valid digest"),
                            ),
                            ..Default::default()
                        }],
                        ..Default::default()
                    };
                    return Ok(tonic::Response::new(
                        worker_proto::ResolveInputTreeResponse {
                            directories: vec![bytes::Bytes::from(unrelated.encode_to_vec())],
                            truncated: false,
                        },
                    ));
                }
                TreeServerMode::Normal | TreeServerMode::Corrupt => {}
            }
            let mut resp = self.inner.resolve_input_tree(request).await?;
            if mode == TreeServerMode::Corrupt {
                let mut corrupted = Vec::new();
                for blob in &resp.get_ref().directories {
                    let mut bytes = blob.to_vec();
                    if let Some(first) = bytes.first_mut() {
                        *first ^= 0xff;
                    }
                    corrupted.push(bytes::Bytes::from(bytes));
                }
                resp.get_mut().directories = corrupted;
            }
            Ok(resp)
        }
    }

    async fn spawn_tree_server(
        store: Arc<MemoryContentStore>,
        clock: Arc<dyn gang_clock::Clock>,
    ) -> TestResult<(Channel, TestTreeServer, tokio::task::JoinHandle<()>)> {
        use tokio::net::TcpListener;
        use tonic::transport::{Endpoint, Server};

        let svc = TestTreeServer {
            inner: crate::worker_tree::WorkerTreeService::new(
                store,
                crate::reapi_cas::InflightBlobBudget::new(NonZeroBytes::mib(4)),
                clock,
                MAX_TREE_RESOLVE_BYTES,
            ),
            calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            mode: Arc::new(Mutex::new(TreeServerMode::Normal)),
            released: watch::channel(false).0,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let incoming = futures::stream::unfold(listener, |l| async move {
            let (sock, _) = l.accept().await.ok()?;
            Some((Ok::<_, io::Error>(sock), l))
        });
        let server_svc = svc.clone();
        let task = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(
                    worker_proto::worker_cache_service_server::WorkerCacheServiceServer::new(
                        server_svc,
                    ),
                )
                .serve_with_incoming(incoming)
                .await;
        });
        let channel = Endpoint::from_shared(format!("http://{addr}"))?
            .connect()
            .await?;
        Ok((channel, svc, task))
    }

    fn build_spine(
        store: &MemoryContentStore,
        siblings: &[(&str, Digest)],
        leaf_payload: &[u8],
    ) -> TestResult<(Digest, Vec<Digest>)> {
        let file = Digest::from_bytes(leaf_payload);
        store.plant(file, leaf_payload.to_vec());
        let leaf = reapi::Directory {
            files: vec![reapi::FileNode {
                name: "leaf.rs".to_owned(),
                digest: Some(to_proto(&file)?),
                ..Default::default()
            }],
            ..Default::default()
        };
        let leaf_bytes = bytes::Bytes::from(leaf.encode_to_vec());
        let mut cur = Digest::from_bytes(&leaf_bytes);
        store.plant(cur, leaf_bytes.clone());
        store.cache_blob(cur, leaf_bytes);
        let mut spine = vec![cur];
        for level in 0..7 {
            let mut dirs: Vec<reapi::DirectoryNode> = siblings
                .iter()
                .map(|(n, d)| reapi::DirectoryNode {
                    name: (*n).to_owned(),
                    digest: Some(to_proto(d).expect("valid digest")),
                })
                .collect();
            dirs.push(reapi::DirectoryNode {
                name: format!("d{level}"),
                digest: Some(to_proto(&cur)?),
            });
            let parent = reapi::Directory {
                directories: dirs,
                ..Default::default()
            };
            let bytes = bytes::Bytes::from(parent.encode_to_vec());
            cur = Digest::from_bytes(&bytes);
            store.plant(cur, bytes.clone());
            store.cache_blob(cur, bytes);
            spine.push(cur);
        }
        Ok((cur, spine))
    }

    #[tokio::test]
    async fn resolve_input_tree_fetches_8_level_dirty_spine_in_one_level() -> TestResult {
        let tmp = TempDir::new()?;
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let clock = Arc::new(gang_clock::TestClock::default());

        let sib_leaf = reapi::Directory {
            files: vec![reapi::FileNode {
                name: "s.rs".to_owned(),
                digest: Some(to_proto(&Digest::from_bytes(b"sib"))?),
                ..Default::default()
            }],
            ..Default::default()
        };
        let sib_bytes = bytes::Bytes::from(sib_leaf.encode_to_vec());
        let sib_digest = Digest::from_bytes(&sib_bytes);
        store.plant(sib_digest, sib_bytes.clone());
        store.cache_blob(sib_digest, sib_bytes);

        let (base_root, _base_spine) = build_spine(&store, &[("sib", sib_digest)], b"v1")?;
        let (new_root, _new_spine) = build_spine(&store, &[("sib", sib_digest)], b"v2")?;

        let (channel, server, server_task) =
            spawn_tree_server(Arc::clone(&store), clock.clone()).await?;
        let relay = Arc::new(gang_cas::Relay::new(String::new(), clock.clone()));
        relay.set_channel(Some(channel));
        relay.adopt_tree_limit(MAX_TREE_RESOLVE_BYTES);

        let disk = open_test_cas(tmp.path(), 1024 * 1024).await?;
        let tiered = Tiered::with_clock(disk, (*store).clone(), Some(relay), clock).track_reads();
        let dir_cache = DirectoryCache::new(NonZeroBytes::mib(1));
        dir_cache.insert(sib_digest, Arc::new(sib_leaf));

        let root_proto = to_proto(&new_root)?;
        let (dir_map, got_root) = resolve_input_tree(
            Some(&root_proto),
            &tiered,
            &dir_cache,
            None,
            &[base_root],
            NonZeroUsize::new(4).expect("nonzero"),
        )
        .await?;

        assert_eq!(got_root, new_root);
        assert_eq!(dir_map.len(), 9, "8 dirty spine dirs + 1 cached sibling");
        assert_eq!(server.calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.read_calls(), 0, "zero store reads for directories");
        let stats = tiered.read_stats();
        assert_eq!(
            stats.tree_levels, 1,
            "8-level dirty spine resolved in 1 RTT"
        );
        assert_eq!(stats.dir_relayed, 8);
        assert_eq!(
            stats.dir_cache_hits, 1,
            "unchanged sibling served from dir_cache"
        );
        assert_eq!(stats.dir_s3, 0);
        assert_eq!(stats.relayed_blobs, 8);
        assert!(stats.relayed_bytes > 0);

        server_task.abort();
        Ok(())
    }

    async fn resolve_with_relay(
        cas_dir: &Path,
        store: &MemoryContentStore,
        relay: Arc<gang_cas::Relay>,
        clock: Arc<gang_clock::TestClock>,
        root: &reapi::Digest,
    ) -> TestResult<(HashMap<Digest, reapi::Directory>, gang_cas::ReadStats)> {
        let disk = open_test_cas(cas_dir, 1024 * 1024).await?;
        let tiered = Tiered::with_clock(disk, store.clone(), Some(relay), clock).track_reads();
        let cache = DirectoryCache::new(NonZeroBytes::mib(1));
        let (dirs, _) = resolve_input_tree(
            Some(root),
            &tiered,
            &cache,
            None,
            &[],
            NonZeroUsize::new(4).expect("nonzero"),
        )
        .await?;
        Ok((dirs, tiered.read_stats()))
    }

    #[tokio::test]
    async fn resolve_input_tree_falls_back_on_partial_and_disabled() -> TestResult {
        let tmp = TempDir::new()?;
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let clock = Arc::new(gang_clock::TestClock::default());
        let (root, spine) = build_spine(&store, &[], b"payload")?;
        let (channel, server, server_task) =
            spawn_tree_server(Arc::clone(&store), clock.clone()).await?;
        let root_proto = to_proto(&root)?;

        // Partial (truncated): evict depths below top 3 from small-blob cache.
        for d in spine.iter().take(5) {
            store.evict_cached(d);
        }
        let relay = Arc::new(gang_cas::Relay::new(String::new(), clock.clone()));
        relay.set_channel(Some(channel));
        relay.adopt_tree_limit(MAX_TREE_RESOLVE_BYTES);
        let (dirs, stats) = resolve_with_relay(
            &tmp.path().join("partial"),
            &store,
            relay.clone(),
            clock.clone(),
            &root_proto,
        )
        .await?;
        assert_eq!(dirs.len(), 8);
        assert_eq!(stats.dir_relayed, 3, "top 3 served by ResolveInputTree");
        assert_eq!(stats.dir_s3, 5, "remaining 5 fetched via Tiered");
        assert_eq!(stats.tree_levels, 6, "1 RPC + 5 BFS levels");

        // Disabled (tree_resolve_max_bytes == 0, v0.4.18 controller): 0 RPCs sent.
        let calls_before = server.calls.load(Ordering::SeqCst);
        relay.adopt_tree_limit(0);
        let (dirs, stats) = resolve_with_relay(
            &tmp.path().join("disabled"),
            &store,
            relay,
            clock,
            &root_proto,
        )
        .await?;
        assert_eq!(dirs.len(), 8);
        assert_eq!(server.calls.load(Ordering::SeqCst), calls_before);
        assert_eq!(stats.tree_levels, 8);

        server_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn resolve_input_tree_falls_back_on_error_corrupt_and_hedge() -> TestResult {
        use gang_cas::TreeResolveResult;

        let tmp = TempDir::new()?;
        let store = Arc::new(MemoryContentStore::new().with_small_blob_limit(64 * 1024));
        let clock = Arc::new(gang_clock::TestClock::default());
        let (root, _spine) = build_spine(&store, &[], b"payload")?;
        let (channel, server, server_task) =
            spawn_tree_server(Arc::clone(&store), clock.clone()).await?;
        let root_proto = to_proto(&root)?;
        let observed = Arc::new(Mutex::new(Vec::new()));
        let relay = Arc::new(
            gang_cas::Relay::new(String::new(), clock.clone()).observing_tree({
                let observed = Arc::clone(&observed);
                move |result| observed.lock().push(result)
            }),
        );
        relay.set_channel(Some(channel));
        relay.adopt_tree_limit(MAX_TREE_RESOLVE_BYTES);

        // RPC error fallback.
        *server.mode.lock() = TreeServerMode::Fail;
        let (dirs, stats) = resolve_with_relay(
            &tmp.path().join("error"),
            &store,
            relay.clone(),
            clock.clone(),
            &root_proto,
        )
        .await?;
        assert_eq!(dirs.len(), 8);
        assert_eq!((stats.dir_relayed, stats.dir_s3), (0, 8));
        assert_eq!(stats.tree_levels, 8);
        assert_eq!(*observed.lock(), [TreeResolveResult::Failed]);

        // Corrupt bytes (fail-closed SHA-256 / decode verification).
        observed.lock().clear();
        *server.mode.lock() = TreeServerMode::Corrupt;
        let (dirs, stats) = resolve_with_relay(
            &tmp.path().join("corrupt"),
            &store,
            relay.clone(),
            clock.clone(),
            &root_proto,
        )
        .await?;
        assert_eq!(dirs.len(), 8);
        assert_eq!((stats.dir_relayed, stats.dir_s3), (0, 8));
        assert_eq!(stats.tree_levels, 8);
        assert_eq!(*observed.lock(), [TreeResolveResult::Failed]);

        // Valid protobuf blobs unrelated/unreachable from root_digest.
        observed.lock().clear();
        *server.mode.lock() = TreeServerMode::Unreachable;
        let (dirs, stats) = resolve_with_relay(
            &tmp.path().join("unreachable"),
            &store,
            relay.clone(),
            clock.clone(),
            &root_proto,
        )
        .await?;
        assert_eq!(dirs.len(), 8);
        assert_eq!((stats.dir_relayed, stats.dir_s3), (0, 8));
        assert_eq!(stats.tree_levels, 8);
        assert_eq!(*observed.lock(), [TreeResolveResult::Failed]);

        // Hedged timeout fallback: elapsed wait is still added to tree_wait without bumping tree_levels.
        observed.lock().clear();
        server.released.send_replace(false);
        *server.mode.lock() = TreeServerMode::Hold;
        let calls_before = server.calls.load(Ordering::SeqCst);
        let hedge_path = tmp.path().join("hedge");
        let resolve_fut =
            resolve_with_relay(&hedge_path, &store, relay, clock.clone(), &root_proto);
        let advance = async {
            while server.calls.load(Ordering::SeqCst) == calls_before {
                tokio::task::yield_now().await;
            }
            clock.advance(gang_cas::RELAY_HEDGE_DELAY);
        };
        let (res, ()) = tokio::join!(resolve_fut, advance);
        let (dirs, stats) = res?;
        assert_eq!(dirs.len(), 8);
        assert_eq!((stats.dir_relayed, stats.dir_s3), (0, 8));
        assert_eq!(stats.tree_levels, 8);
        assert!(
            stats.tree_wait >= gang_cas::RELAY_HEDGE_DELAY,
            "hedge wait must be included in tree_wait, got {:?}",
            stats.tree_wait
        );
        assert_eq!(*observed.lock(), [TreeResolveResult::Overtaken]);
        server.released.send_replace(true);

        server_task.abort();
        Ok(())
    }
}
