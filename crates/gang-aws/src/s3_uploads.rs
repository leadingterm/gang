//! Shared upload prefixes backed by immutable, balanced chunk trees and a conditional S3 head.

use std::num::NonZeroUsize;
use std::sync::Arc;

use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_types::byte_stream::ByteStream;
use bytes::Bytes;
use futures::StreamExt as _;
use futures::TryStreamExt as _;
use futures::stream::{self, BoxStream, FuturesUnordered};
use gang_aws_sdk::call_error;
use gang_clock::Timestamp;
use gang_spi::{
    BlobStream, PortError, Rejection, UPLOAD_SESSION_TTL, UploadAppend, UploadSessionStore,
};
use gang_types::Digest;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use tokio::sync::Semaphore;

use crate::errors::AwsError;
use crate::s3_store::S3Backend;

// A u64-sized prefix has at most 64 balanced roots and 64 levels. Traversal therefore
// retains at most 128 references, independently of the number of chunks in the upload.
const MAX_ROOTS: usize = u64::BITS as usize;
const MAX_HEAD_BYTES: u64 = 16 * 1024;
const MAX_BRANCH_BYTES: u64 = 1024;
const MAX_BACKGROUND_CLEANUPS: usize = 16;
const MAX_CLEANUP_REQUESTS: usize = 16;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Tree {
    hash: String,
    size: u64,
    height: u32,
}

impl Tree {
    fn valid(&self) -> bool {
        hash_key(&self.hash)
            && 1_u64
                .checked_shl(self.height)
                .is_some_and(|minimum| self.size >= minimum)
    }

    fn kind(&self) -> &'static str {
        if self.height == 0 { "chunks" } else { "nodes" }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Branch {
    left: Tree,
    right: Tree,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Head {
    generation: String,
    size: u64,
    roots: Vec<Tree>,
    created: Timestamp,
}

struct Loaded {
    head: Head,
    etag: String,
}
struct Object {
    bytes: Bytes,
    etag: String,
}

struct ReclaimResult {
    children: Option<Branch>,
    error: Option<PortError>,
}

/// S3-backed resumable uploads, shared by independently started controllers.
#[derive(Debug, Clone)]
pub struct S3UploadSessionStore {
    backend: Arc<S3Backend>,
    prefix: Arc<str>,
    cleanup_permits: Arc<Semaphore>,
}

impl S3UploadSessionStore {
    pub(crate) fn new(backend: Arc<S3Backend>) -> Self {
        let prefix = Arc::from(backend.upload_prefix());
        Self {
            backend,
            prefix,
            cleanup_permits: Arc::new(Semaphore::new(MAX_BACKGROUND_CLEANUPS)),
        }
    }

    fn head_key(&self, session: Digest) -> String {
        format!("{}{}/head", self.prefix, session.hex())
    }

    fn tree_key(&self, session: Digest, generation: &str, tree: &Tree) -> String {
        format!(
            "{}{}/{generation}/{}/{}",
            self.prefix,
            session.hex(),
            tree.kind(),
            tree.hash
        )
    }

    async fn object(&self, key: &str, limit: u64) -> Result<Option<Object>, PortError> {
        let result = self
            .backend
            .client()
            .await
            .get_object()
            .bucket(self.backend.bucket())
            .key(key)
            .send()
            .await;
        let object = match result {
            Ok(object) => object,
            Err(error) if matches!(&error, SdkError::ServiceError(service) if service.raw().status().as_u16() == 404) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(AwsError::from(call_error("GetObject", error)).into()),
        };
        if object
            .content_length()
            .and_then(|size| u64::try_from(size).ok())
            .is_none_or(|size| size > limit)
        {
            return Err(AwsError::malformed("GetObject", "bounded upload object").into());
        }
        let etag = object
            .e_tag()
            .ok_or_else(|| AwsError::malformed("GetObject", "upload ETag"))?
            .to_owned();
        let bytes = object
            .body
            .collect()
            .await
            .map_err(PortError::unavailable)?
            .into_bytes();
        if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > limit {
            return Err(AwsError::malformed("GetObject", "bounded upload body").into());
        }
        Ok(Some(Object { bytes, etag }))
    }

    async fn head(&self, session: Digest) -> Result<Option<Loaded>, PortError> {
        let Some(object) = self.object(&self.head_key(session), MAX_HEAD_BYTES).await? else {
            return Ok(None);
        };
        let head: Head = serde_json::from_slice(&object.bytes).map_err(PortError::backend)?;
        let mut size = Some(0_u64);
        let mut height = u64::BITS;
        if !hash_key(&head.generation) || head.roots.len() > MAX_ROOTS {
            return Err(AwsError::malformed("GetObject", "valid upload head").into());
        }
        for root in &head.roots {
            if !root.valid() || root.height >= height {
                return Err(AwsError::malformed("GetObject", "balanced upload roots").into());
            }
            height = root.height;
            size = size.and_then(|size| size.checked_add(root.size));
        }
        if size != Some(head.size) {
            return Err(AwsError::malformed("GetObject", "contiguous upload prefix").into());
        }
        Ok(Some(Loaded {
            head,
            etag: object.etag,
        }))
    }

    async fn live_head(&self, session: Digest) -> Result<Option<Loaded>, PortError> {
        loop {
            let Some(loaded) = self.head(session).await? else {
                return Ok(None);
            };
            if self
                .backend
                .wall()
                .saturating_duration_since(loaded.head.created)
                < UPLOAD_SESSION_TTL
            {
                return Ok(Some(loaded));
            }
            if self.remove_head(session, loaded).await? {
                return Ok(None);
            }
        }
    }

    fn create(&self) -> Result<Head, PortError> {
        let mut random = [0; 32];
        getrandom::fill(&mut random).map_err(PortError::unavailable)?;
        Ok(Head {
            generation: Digest::from_bytes(&random).hex(),
            size: 0,
            roots: Vec::new(),
            created: self.backend.wall(),
        })
    }

    async fn put_immutable(&self, key: String, bytes: Bytes) -> Result<(), PortError> {
        let result = self
            .backend
            .client()
            .await
            .put_object()
            .bucket(self.backend.bucket())
            .key(key)
            .if_none_match("*")
            .body(ByteStream::from(bytes))
            .send()
            .await;
        match result {
            Ok(_) => Ok(()),
            Err(error) if status(&error) == Some(412) => Ok(()),
            Err(error) => Err(AwsError::from(call_error("PutObject", error)).into()),
        }
    }

    async fn merge(
        &self,
        session: Digest,
        generation: &str,
        left: Tree,
        right: Tree,
    ) -> Result<Tree, PortError> {
        let size = left
            .size
            .checked_add(right.size)
            .ok_or_else(|| PortError::refused(Rejection::ResourceExhausted))?;
        let height = left.height + 1;
        let bytes =
            Bytes::from(serde_json::to_vec(&Branch { left, right }).map_err(PortError::backend)?);
        let root = Tree {
            hash: Digest::from_bytes(&bytes).hex(),
            size,
            height,
        };
        self.put_immutable(self.tree_key(session, generation, &root), bytes)
            .await?;
        Ok(root)
    }

    async fn branch(
        &self,
        session: Digest,
        generation: &str,
        root: &Tree,
    ) -> Result<Branch, PortError> {
        let object = self
            .object(&self.tree_key(session, generation, root), MAX_BRANCH_BYTES)
            .await?
            .ok_or_else(|| AwsError::malformed("GetObject", "upload branch"))?;
        let branch: Branch = serde_json::from_slice(&object.bytes).map_err(PortError::backend)?;
        let height = root.height.checked_sub(1);
        if !branch.left.valid()
            || !branch.right.valid()
            || Some(branch.left.height) != height
            || Some(branch.right.height) != height
            || branch.left.size.checked_add(branch.right.size) != Some(root.size)
        {
            return Err(AwsError::malformed("GetObject", "balanced upload branch").into());
        }
        Ok(branch)
    }

    async fn chunk(
        &self,
        session: Digest,
        generation: &str,
        root: &Tree,
        chunk_limit: usize,
    ) -> Result<BlobStream, PortError> {
        if root.size > u64::try_from(chunk_limit).unwrap_or(u64::MAX)
            && chunk_limit < gang_cas::STREAM_CHUNK_BYTES
        {
            return Ok(self.ranged_chunk(
                self.tree_key(session, generation, root),
                root.size,
                chunk_limit,
            ));
        }
        let object = self
            .backend
            .client()
            .await
            .get_object()
            .bucket(self.backend.bucket())
            .key(self.tree_key(session, generation, root))
            .send()
            .await
            .map_err(|error| AwsError::from(call_error("GetObject", error)))?;
        if object
            .content_length()
            .and_then(|size| u64::try_from(size).ok())
            != Some(root.size)
        {
            return Err(AwsError::malformed("GetObject", "upload chunk length").into());
        }
        Ok(chunk_stream(object.body, root.size, chunk_limit))
    }

    fn ranged_chunk(&self, key: String, size: u64, chunk_limit: usize) -> BlobStream {
        let chunks = stream::try_unfold(
            (
                self.clone(),
                key,
                0_u64,
                None::<BoxStream<'static, Result<Bytes, PortError>>>,
            ),
            move |(store, key, mut offset, mut active)| async move {
                loop {
                    if let Some(body) = &mut active {
                        if let Some(bytes) = body.try_next().await? {
                            return Ok::<_, PortError>(Some((bytes, (store, key, offset, active))));
                        }
                        active = None;
                    }
                    if offset == size {
                        return Ok(None);
                    }
                    let length =
                        (size - offset).min(u64::try_from(chunk_limit).unwrap_or(u64::MAX));
                    let end = offset + length - 1;
                    let object = store
                        .backend
                        .client()
                        .await
                        .get_object()
                        .bucket(store.backend.bucket())
                        .key(&key)
                        .range(format!("bytes={offset}-{end}"))
                        .send()
                        .await
                        .map_err(|error| AwsError::from(call_error("GetObject", error)))?;
                    if object
                        .content_length()
                        .and_then(|value| u64::try_from(value).ok())
                        != Some(length)
                    {
                        return Err(AwsError::malformed("GetObject", "upload range length").into());
                    }
                    active = Some(chunk_stream(object.body, length, chunk_limit).chunks);
                    offset += length;
                }
            },
        );
        BlobStream {
            size,
            chunks: Box::pin(chunks),
        }
    }

    async fn publish(
        &self,
        session: Digest,
        etag: Option<&str>,
        head: &Head,
    ) -> Result<UploadAppend, PortError> {
        let body = serde_json::to_vec(head).map_err(PortError::backend)?;
        let request = self
            .backend
            .client()
            .await
            .put_object()
            .bucket(self.backend.bucket())
            .key(self.head_key(session))
            .body(ByteStream::from(body));
        let request = if let Some(etag) = etag {
            request.if_match(etag)
        } else {
            request.if_none_match("*")
        };
        match request.send().await {
            Ok(_) => Ok(UploadAppend::Appended),
            Err(error) if matches!(status(&error), Some(409 | 412)) => Ok(UploadAppend::Conflict),
            Err(error) => Err(AwsError::from(call_error("PutObject", error)).into()),
        }
    }

    async fn remove_head(&self, session: Digest, loaded: Loaded) -> Result<bool, PortError> {
        let result = self
            .backend
            .client()
            .await
            .delete_object()
            .bucket(self.backend.bucket())
            .key(self.head_key(session))
            .if_match(loaded.etag)
            .send()
            .await;
        match result {
            Ok(_) => {}
            Err(error) if matches!(status(&error), Some(409 | 412)) => return Ok(false),
            Err(error) => return Err(AwsError::from(call_error("DeleteObject", error)).into()),
        }
        // Delete the head synchronously so the session is immediately unreachable, then reclaim
        // the immutable tree off the RPC response path. Bucket lifecycle remains the backstop for
        // unpublished objects and any background cleanup skipped under pressure or shutdown.
        self.spawn_tree_cleanup(session, loaded.head.generation, loaded.head.roots);
        Ok(true)
    }

    fn spawn_tree_cleanup(&self, session: Digest, generation: String, roots: Vec<Tree>) {
        if roots.is_empty() {
            return;
        }
        let Ok(permit) = self.cleanup_permits.clone().try_acquire_owned() else {
            tracing::debug!(
                %session,
                "skipping background S3 upload tree cleanup while pool is full; bucket lifecycle will reclaim"
            );
            return;
        };
        let store = self.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(error) = store.reclaim_tree(session, &generation, roots).await {
                tracing::debug!(
                    %session,
                    %error,
                    "background S3 upload tree cleanup left objects; bucket lifecycle will reclaim"
                );
            }
        });
    }

    async fn reclaim_tree(
        &self,
        session: Digest,
        generation: &str,
        mut stack: Vec<Tree>,
    ) -> Result<(), PortError> {
        let mut pending = FuturesUnordered::new();
        let mut first_error: Option<PortError> = None;
        loop {
            while pending.len() < MAX_CLEANUP_REQUESTS {
                let Some(root) = stack.pop() else {
                    break;
                };
                pending.push(self.reclaim_node(session, generation, root));
            }
            let Some(result) = pending.next().await else {
                return first_error.map_or(Ok(()), Err);
            };
            first_error = first_error.or(result.error);
            if let Some(branch) = result.children {
                stack.push(branch.right);
                stack.push(branch.left);
            }
        }
    }

    async fn reclaim_node(&self, session: Digest, generation: &str, root: Tree) -> ReclaimResult {
        let children = if root.height == 0 {
            None
        } else {
            match self.branch(session, generation, &root).await {
                Ok(branch) => Some(branch),
                Err(error) => {
                    return ReclaimResult {
                        children: None,
                        error: Some(error),
                    };
                }
            }
        };
        let error = self.delete_tree(session, generation, &root).await.err();
        ReclaimResult { children, error }
    }

    async fn delete_tree(
        &self,
        session: Digest,
        generation: &str,
        root: &Tree,
    ) -> Result<(), PortError> {
        self.backend
            .client()
            .await
            .delete_object()
            .bucket(self.backend.bucket())
            .key(self.tree_key(session, generation, root))
            .send()
            .await
            .map_err(|error| AwsError::from(call_error("DeleteObject", error)))?;
        Ok(())
    }
}

fn hash_key(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn status<E>(error: &SdkError<E, HttpResponse>) -> Option<u16> {
    match error {
        SdkError::ServiceError(service) => Some(service.raw().status().as_u16()),
        _ => None,
    }
}

fn chunk_hash(offset: u64, bytes: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update(offset.to_le_bytes());
    hash.update(bytes);
    Digest::new(hash.finalize().into(), 0).hex()
}

fn chunk_stream(body: ByteStream, size: u64, chunk_limit: usize) -> BlobStream {
    let chunks = stream::try_unfold(
        (body, Bytes::new(), size, false),
        move |(mut body, mut pending, mut remaining, mut detach)| async move {
            while pending.is_empty() {
                let Some(bytes) = body.try_next().await.map_err(PortError::unavailable)? else {
                    return if remaining == 0 {
                        Ok(None)
                    } else {
                        Err(AwsError::malformed("GetObject", "complete upload chunk").into())
                    };
                };
                let length = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
                remaining = remaining
                    .checked_sub(length)
                    .ok_or_else(|| AwsError::malformed("GetObject", "bounded upload chunk"))?;
                detach = bytes.len() > chunk_limit;
                pending = bytes;
            }
            let length = pending.len().min(chunk_limit);
            let bytes = if detach {
                let bytes = Bytes::copy_from_slice(&pending[..length]);
                pending = pending.slice(length..);
                bytes
            } else {
                std::mem::take(&mut pending)
            };
            if pending.is_empty() {
                pending = Bytes::new();
            }
            Ok(Some((bytes, (body, pending, remaining, detach))))
        },
    );
    BlobStream {
        size,
        chunks: Box::pin(chunks),
    }
}

impl UploadSessionStore for S3UploadSessionStore {
    async fn load(
        &self,
        session: Digest,
        max_chunk: NonZeroUsize,
    ) -> Result<Option<BlobStream>, PortError> {
        let Some(loaded) = self.live_head(session).await? else {
            return Ok(None);
        };
        let size = loaded.head.size;
        let mut roots = loaded.head.roots;
        roots.reverse();
        let chunk_limit = max_chunk.get().min(gang_cas::STREAM_CHUNK_BYTES);
        let chunks = stream::try_unfold(
            (
                self.clone(),
                loaded.head.generation,
                roots,
                None::<BoxStream<'static, Result<Bytes, PortError>>>,
            ),
            move |(store, generation, mut stack, mut active)| async move {
                loop {
                    if let Some(chunk) = &mut active {
                        if let Some(bytes) = chunk.try_next().await? {
                            return Ok::<_, PortError>(Some((
                                bytes,
                                (store, generation, stack, active),
                            )));
                        }
                        active = None;
                    }
                    let Some(root) = stack.pop() else {
                        return Ok(None);
                    };
                    if root.height == 0 {
                        active = Some(
                            store
                                .chunk(session, &generation, &root, chunk_limit)
                                .await?
                                .chunks,
                        );
                    } else {
                        let branch = store.branch(session, &generation, &root).await?;
                        stack.push(branch.right);
                        stack.push(branch.left);
                    }
                }
            },
        );
        Ok(Some(BlobStream {
            size,
            chunks: Box::pin(chunks),
        }))
    }

    async fn append(
        &self,
        session: Digest,
        offset: u64,
        bytes: Bytes,
    ) -> Result<UploadAppend, PortError> {
        let (mut head, etag) = if let Some(loaded) = self.live_head(session).await? {
            (loaded.head, Some(loaded.etag))
        } else {
            if offset != 0 {
                return Ok(UploadAppend::Conflict);
            }
            (self.create()?, None)
        };
        if head.size != offset {
            return Ok(UploadAppend::Conflict);
        }
        if bytes.is_empty() {
            return if etag.is_some() {
                Ok(UploadAppend::Appended)
            } else {
                self.publish(session, None, &head).await
            };
        }
        let size = offset
            .checked_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX))
            .ok_or_else(|| PortError::refused(Rejection::ResourceExhausted))?;
        let mut root = Tree {
            hash: chunk_hash(offset, &bytes),
            size: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
            height: 0,
        };
        self.put_immutable(self.tree_key(session, &head.generation, &root), bytes)
            .await?;
        while head
            .roots
            .last()
            .is_some_and(|previous| previous.height == root.height)
        {
            let previous = head
                .roots
                .pop()
                .ok_or_else(|| AwsError::malformed("PutObject", "upload root"))?;
            root = self
                .merge(session, &head.generation, previous, root)
                .await?;
        }
        head.roots.push(root);
        head.size = size;
        self.publish(session, etag.as_deref(), &head).await
    }

    async fn remove_if_unchanged(&self, session: Digest, offset: u64) -> Result<(), PortError> {
        if let Some(loaded) = self.live_head(session).await?
            && loaded.head.size == offset
        {
            // The ETag fences an append between this observation and deletion. A failed
            // comparison must never be retried against a newer head.
            self.remove_head(session, loaded).await?;
        }
        Ok(())
    }

    async fn remove(&self, session: Digest) -> Result<(), PortError> {
        while let Some(loaded) = self.head(session).await? {
            if self.remove_head(session, loaded).await? {
                break;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::time::Duration;

    use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
    use aws_smithy_http_client::test_util::infallible_client_fn;
    use aws_smithy_types::retry::RetryConfig;
    use axum::http::{Method, Response, StatusCode};
    use gang_clock::TestClock;
    use parking_lot::Mutex;
    use tokio::sync::OnceCell;

    use super::*;

    #[derive(Default)]
    struct CleanupObjects {
        objects: HashMap<String, Bytes>,
        lengths: HashMap<String, u64>,
        failure: Option<(Method, String)>,
        failures: usize,
        ranges: Vec<(usize, usize)>,
        chunk_gets: usize,
    }

    fn cleanup_store(objects: Arc<Mutex<CleanupObjects>>) -> S3UploadSessionStore {
        let http = infallible_client_fn(move |request| {
            let key = request
                .uri()
                .path()
                .strip_prefix("/bucket/")
                .expect("bucket path");
            let mut state = objects.lock();
            let mut response = Response::new(Bytes::new());
            if state.failure.as_ref().is_some_and(|(method, failed_key)| {
                request.method() == method && key == failed_key.as_str()
            }) {
                state.failures += 1;
                *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
                return response;
            }
            match *request.method() {
                Method::GET => {
                    if key.contains("/chunks/") {
                        state.chunk_gets += 1;
                    }
                    let mut bytes = state.objects.get(key).expect("existing branch").clone();
                    if let Some(range) = request.headers().get("range") {
                        let (start, end) = range
                            .to_str()
                            .expect("range header")
                            .strip_prefix("bytes=")
                            .expect("byte range")
                            .split_once('-')
                            .expect("range bounds");
                        let start: usize = start.parse().expect("range start");
                        let end: usize = end.parse().expect("range end");
                        state.ranges.push((start, end));
                        bytes = bytes.slice(start..=end);
                        *response.status_mut() = StatusCode::PARTIAL_CONTENT;
                    }
                    response.headers_mut().insert(
                        "content-length",
                        state
                            .lengths
                            .get(key)
                            .copied()
                            .unwrap_or_else(|| u64::try_from(bytes.len()).expect("body length"))
                            .to_string()
                            .parse()
                            .expect("content length"),
                    );
                    response
                        .headers_mut()
                        .insert("etag", "\"test-etag\"".parse().expect("ETag"));
                    *response.body_mut() = bytes;
                }
                Method::PUT => {
                    let bytes =
                        Bytes::copy_from_slice(request.body().bytes().expect("immutable body"));
                    state.objects.insert(key.to_owned(), bytes);
                }
                Method::DELETE => {
                    state.objects.remove(key).expect("existing object");
                    *response.status_mut() = StatusCode::NO_CONTENT;
                }
                _ => panic!("unexpected cleanup method"),
            }
            response
        });
        let client = aws_sdk_s3::Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .credentials_provider(Credentials::new("AKID", "SECRET", None, None, "cleanup"))
                .endpoint_url("http://s3.test")
                .force_path_style(true)
                .retry_config(RetryConfig::disabled())
                .http_client(http)
                .build(),
        );
        let config = serde_json::from_value(serde_json::json!({
            "region": "us-east-1", "bucket": "bucket"
        }))
        .expect("cache config");
        S3UploadSessionStore::new(Arc::new(S3Backend::new(
            config,
            Arc::new(TestClock::default()),
            OnceCell::new_with(Some(client)),
            None,
        )))
    }

    async fn cleanup_roots(
        store: &S3UploadSessionStore,
        session: Digest,
        generation: &str,
    ) -> Vec<Tree> {
        let mut leaves = Vec::new();
        for offset in 0..4_u8 {
            let bytes = Bytes::from(vec![offset]);
            let leaf = Tree {
                hash: chunk_hash(u64::from(offset), &bytes),
                size: 1,
                height: 0,
            };
            store
                .put_immutable(store.tree_key(session, generation, &leaf), bytes)
                .await
                .expect("leaf");
            leaves.push(leaf);
        }
        let [a, b, c, d]: [Tree; 4] = leaves.try_into().expect("four leaves");
        let left = store
            .merge(session, generation, a, b)
            .await
            .expect("failing branch");
        let right = store
            .merge(session, generation, c, d)
            .await
            .expect("sibling branch");
        vec![
            store
                .merge(session, generation, left, right)
                .await
                .expect("root"),
        ]
    }

    async fn check_cleanup_failure(method: Method) {
        let objects = Arc::new(Mutex::new(CleanupObjects::default()));
        let store = cleanup_store(Arc::clone(&objects));
        let session = Digest::from_bytes(b"cleanup-failure");
        let generation = Digest::from_bytes(b"generation").hex();
        let roots = cleanup_roots(&store, session, &generation).await;
        let branch = store
            .branch(session, &generation, roots.first().expect("root"))
            .await
            .expect("root branch");
        let root = &branch.left;
        let failed_key = store.tree_key(session, &generation, root);
        let mut remaining = HashSet::from([failed_key.clone()]);
        if method == Method::GET {
            let branch = store
                .branch(session, &generation, root)
                .await
                .expect("branch before failure");
            remaining.insert(store.tree_key(session, &generation, &branch.left));
            remaining.insert(store.tree_key(session, &generation, &branch.right));
        }
        objects.lock().failure = Some((method, failed_key));
        let error = store
            .reclaim_tree(session, &generation, roots)
            .await
            .expect_err("surface S3 failure");
        assert!(
            matches!(error, PortError::Unavailable(_)),
            "unexpected error: {error}"
        );
        let state = objects.lock();
        assert_eq!(state.failures, 1, "inject exactly one failed request");
        let actual: HashSet<String> = state.objects.keys().cloned().collect();
        assert_eq!(
            actual, remaining,
            "reclaim every independently reachable object"
        );
    }

    #[tokio::test]
    async fn chunk_read_yields_before_the_object_is_complete() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let file = tempfile::NamedTempFile::new().expect("body file");
            let frame_size = u64::try_from(gang_cas::STREAM_CHUNK_BYTES).expect("frame size");
            file.as_file().set_len(frame_size * 2).expect("body size");
            let body = ByteStream::read_from()
                .path(file.path())
                .buffer_size(gang_cas::STREAM_CHUNK_BYTES)
                .build()
                .await
                .expect("SDK streaming body");
            // Make the rest available only after the first frame; eager collect() fails.
            file.as_file().set_len(frame_size).expect("initial body");
            let mut chunks =
                chunk_stream(body, frame_size * 2, gang_cas::STREAM_CHUNK_BYTES).chunks;
            let first = chunks.next().await.expect("first frame").expect("read");
            assert_eq!(first.len(), gang_cas::STREAM_CHUNK_BYTES);
            assert!(first.iter().all(|byte| *byte == 0));
            drop(first);
            file.as_file()
                .set_len(frame_size * 2)
                .expect("remaining body");
            let last = chunks.next().await.expect("last frame").expect("read");
            assert_eq!(last.len(), gang_cas::STREAM_CHUNK_BYTES);
            assert!(last.iter().all(|byte| *byte == 0));
            drop(last);
            assert!(chunks.next().await.is_none());
        })
        .await
        .expect("incremental chunk deadline");
    }

    #[tokio::test]
    async fn load_streams_bounded_frames_and_rejects_inconsistent_chunk_lengths() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let objects = Arc::new(Mutex::new(CleanupObjects::default()));
            let store = cleanup_store(Arc::clone(&objects));
            let session = Digest::from_bytes(b"streamed-session");
            let payload = Bytes::from(vec![17; 3 * gang_cas::STREAM_CHUNK_BYTES + 7]);
            let mut head = store.create().expect("head");
            let root = Tree {
                hash: chunk_hash(0, &payload),
                size: u64::try_from(payload.len()).expect("size"),
                height: 0,
            };
            let key = store.tree_key(session, &head.generation, &root);
            head.size = root.size;
            head.roots.push(root);
            {
                let mut state = objects.lock();
                state.objects.insert(
                    store.head_key(session),
                    Bytes::from(serde_json::to_vec(&head).expect("head bytes")),
                );
                state.objects.insert(key.clone(), payload.clone());
            }
            let loaded = store
                .load(
                    session,
                    NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1),
                )
                .await
                .expect("load")
                .expect("session");
            assert_eq!(loaded.size, head.size);
            let mut chunks = loaded.chunks;
            let first = chunks.next().await.expect("first frame").expect("read");
            assert_eq!(first, payload.slice(..gang_cas::STREAM_CHUNK_BYTES));
            drop(first);
            let mut actual = payload[..gang_cas::STREAM_CHUNK_BYTES].to_vec();
            let mut frames = 1;
            while let Some(frame) = chunks.next().await {
                let frame = frame.expect("read frame");
                assert!(frame.len() <= gang_cas::STREAM_CHUNK_BYTES);
                actual.extend_from_slice(&frame);
                frames += 1;
            }
            assert_eq!(frames, 4);
            assert_eq!(actual.as_slice(), payload.as_ref());
            assert_eq!(
                objects.lock().chunk_gets,
                1,
                "normal bounds keep one GET per chunk"
            );
            assert!(objects.lock().ranges.is_empty());
            for length in [payload.len() - 1, payload.len() + 1] {
                {
                    let mut state = objects.lock();
                    state
                        .objects
                        .insert(key.clone(), Bytes::from(vec![17; length]));
                    state.lengths.insert(key.clone(), head.size);
                }
                let loaded = store
                    .load(
                        session,
                        NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1),
                    )
                    .await
                    .expect("load malformed body")
                    .expect("session");
                let error = loaded
                    .collect()
                    .await
                    .expect_err("reject truncated or oversized stream");
                assert!(
                    matches!(error, PortError::Backend(_)),
                    "unexpected error: {error}"
                );
            }
            objects.lock().lengths.insert(key, head.size + 1);
            let loaded = store
                .load(
                    session,
                    NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1),
                )
                .await
                .expect("load malformed metadata")
                .expect("session");
            assert!(
                loaded.collect().await.is_err(),
                "content-length must match the root size"
            );
        })
        .await
        .expect("streaming load deadline");
    }

    #[tokio::test]
    async fn small_load_bounds_use_exact_range_reads_without_eager_io() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let objects = Arc::new(Mutex::new(CleanupObjects::default()));
            let store = cleanup_store(Arc::clone(&objects));
            let session = Digest::from_bytes(b"small-range-session");
            let payload = Bytes::from(vec![37; 129]);
            let mut head = store.create().expect("head");
            let root = Tree {
                hash: chunk_hash(0, &payload),
                size: u64::try_from(payload.len()).expect("size"),
                height: 0,
            };
            let key = store.tree_key(session, &head.generation, &root);
            head.size = root.size;
            head.roots.push(root);
            {
                let mut state = objects.lock();
                state.objects.insert(
                    store.head_key(session),
                    Bytes::from(serde_json::to_vec(&head).expect("head bytes")),
                );
                state.objects.insert(key, payload.clone());
            }
            let bound = NonZeroUsize::new(16).expect("bound");
            drop(store.load(session, bound).await.expect("metadata only"));
            assert!(
                objects.lock().ranges.is_empty(),
                "unpolled prefix reads no bytes"
            );
            let mut loaded = store
                .load(session, bound)
                .await
                .expect("load")
                .expect("prefix");
            let mut actual = Vec::new();
            while let Some(frame) = loaded.chunks.next().await {
                let bytes = frame.expect("range body");
                assert!(bytes.len() <= bound.get());
                actual.extend_from_slice(&bytes);
            }
            assert_eq!(actual.as_slice(), payload.as_ref());
            let expected: Vec<_> = (0..payload.len())
                .step_by(16)
                .map(|start| (start, (start + 15).min(payload.len() - 1)))
                .collect();
            assert_eq!(objects.lock().ranges, expected, "one bounded GET per range");
        })
        .await
        .expect("ranged upload deadline");
    }

    #[tokio::test]
    async fn branch_read_failure_preserves_only_its_unreadable_subtree() {
        tokio::time::timeout(Duration::from_secs(10), check_cleanup_failure(Method::GET))
            .await
            .expect("cleanup deadline");
    }

    #[tokio::test]
    async fn branch_delete_failure_still_reclaims_children_and_siblings() {
        tokio::time::timeout(
            Duration::from_secs(10),
            check_cleanup_failure(Method::DELETE),
        )
        .await
        .expect("cleanup deadline");
    }
}
