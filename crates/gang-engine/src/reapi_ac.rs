//! `REAPI v2` `ActionCache` gRPC service over [`gang_spi::ActionStore`].
//!
//! Implements `GetActionResult` and `UpdateActionResult` (client updates enabled, matching Gang's
//! `read_only: false` policy and checks referenced blobs before returning a hit).

use std::sync::Arc;

use bytes::Bytes;
use gang_clock::{Clock, SystemClock};
use gang_reapi::build::bazel::remote::execution::v2::action_cache_server::{
    ActionCache, ActionCacheServer,
};
use gang_reapi::build::bazel::remote::execution::v2::{
    ActionResult, GetActionResultRequest, UpdateActionResultRequest,
};
use gang_spi::{ActionStore, ContentStore, PortError};
use prost::Message as _;
use tonic::{Request, Response, Status};

use crate::cache_frame::framed_len;
use crate::cache_limit::{PrechargedResponse, charged_unary};
use crate::reapi_cas::{
    InflightBlobBudget, map_port_error, parse_proto_digest, validate_sha256_function,
};
use crate::reapi_inline::{InlineHints, Inliner};

/// `REAPI v2` `ActionCache` gRPC server backed by an [`ActionStore`].
#[derive(Debug, Clone)]
pub struct ActionCacheService<C, A> {
    actions: Arc<A>,
    content: Arc<C>,
    budget: InflightBlobBudget,
    inliner: Inliner<C>,
    guard_pins: bool,
}

impl<C: ContentStore, A: ActionStore> ActionCacheService<C, A> {
    /// Creates an [`ActionCacheService`] with a shared payload budget.
    #[must_use]
    pub fn new(actions: Arc<A>, content: Arc<C>, budget: InflightBlobBudget) -> Self {
        let message_limit = gang_config::Http2Config::default()
            .max_message_size
            .as_u64();
        Self {
            actions,
            inliner: Inliner::new(
                Arc::clone(&content),
                budget.clone(),
                message_limit,
                Arc::new(SystemClock::new()),
            ),
            content,
            budget,
            guard_pins: false,
        }
    }

    /// Overrides the [`Clock`] that bounds how long a lookup waits for the bytes it inlines.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.inliner = self.inliner.with_clock(clock);
        self
    }

    /// Refuses client updates for actions pinned to a worker rootfs: only a worker of that rootfs
    /// can have produced the result, so a client upload could key it under a rootfs that did not.
    pub(crate) const fn guarding_pins(mut self) -> Self {
        self.guard_pins = true;
        self
    }

    pub(crate) fn with_message_limit(mut self, limit: u64) -> Self {
        self.inliner = self.inliner.with_message_limit(limit);
        self
    }

    /// Wraps this service in a tonic [`ActionCacheServer`].
    #[must_use]
    pub fn into_server(self) -> ActionCacheServer<Self> {
        ActionCacheServer::new(self)
    }
}

pub(crate) async fn action_result_is_complete<C: ContentStore>(
    content: &C,
    result: &ActionResult,
) -> Result<bool, PortError> {
    let mut digests = Vec::new();
    for proto in result
        .output_files
        .iter()
        .filter_map(|file| file.digest.as_ref())
        .chain(result.output_directories.iter().flat_map(|dir| {
            [dir.tree_digest.as_ref(), dir.root_directory_digest.as_ref()]
                .into_iter()
                .flatten()
        }))
        .chain(result.stdout_digest.iter())
        .chain(result.stderr_digest.iter())
    {
        let Ok(digest) = gang_reapi::from_proto(proto) else {
            return Ok(false);
        };
        if !digest.is_empty() {
            digests.push(digest);
        }
    }
    if digests.is_empty() {
        return Ok(true);
    }
    let mut missing = Vec::new();
    content.find_missing(&digests, &mut missing).await?;
    Ok(missing.is_empty())
}

#[tonic::async_trait]
impl<C: ContentStore, A: ActionStore> ActionCache for ActionCacheService<C, A> {
    async fn get_action_result(
        &self,
        request: Request<GetActionResultRequest>,
    ) -> Result<Response<ActionResult>, Status> {
        let req = request.into_inner();
        validate_sha256_function(req.digest_function)?;
        let digest = parse_proto_digest(req.action_digest.as_ref(), "action_digest")?;

        let Some(read) = self
            .actions
            .open(digest)
            .await
            .map_err(|err| map_port_error(&err))?
        else {
            return Err(Status::not_found(format!(
                "action result not found for {digest}"
            )));
        };

        let size = read.size();
        if size > self.inliner.message_limit() {
            return Err(Status::failed_precondition(
                "cached action result exceeds the message size limit",
            ));
        }
        let mut permit = self.budget.acquire(size + framed_len(size)).await?;
        let raw = read.collect().await.map_err(|err| map_port_error(&err))?;
        let mut result = ActionResult::decode(raw)
            .map_err(|err| Status::internal(format!("corrupt cached ActionResult: {err}")))?;
        // The bytes asked for are read while the result's blobs are checked, and the check covers
        // every digest, those read included: a cached copy proves the bytes were once there.
        let content = Arc::clone(&self.content);
        let (complete, inlined) = self
            .inliner
            .fill(&mut result, &InlineHints::from(&req), |copy| async move {
                action_result_is_complete(content.as_ref(), &copy).await
            })
            .await;
        if !complete.map_err(|err| map_port_error(&err))? {
            return Err(Status::not_found(format!(
                "incomplete action result for {digest}"
            )));
        }
        if let Some(inlined) = inlined {
            permit.merge(inlined);
        }
        permit.shrink(size + framed_len(result.encoded_len() as u64));
        Ok(charged_unary(result, Some(permit)))
    }

    async fn update_action_result(
        &self,
        request: Request<UpdateActionResultRequest>,
    ) -> Result<Response<ActionResult>, Status> {
        let precharged = request.extensions().get::<PrechargedResponse>().copied();
        let req = request.into_inner();
        validate_sha256_function(req.digest_function)?;
        let digest = parse_proto_digest(req.action_digest.as_ref(), "action_digest")?;
        let action_result = req
            .action_result
            .ok_or_else(|| Status::invalid_argument("missing action_result"))?;
        if self.guard_pins {
            // Every action is pinned, so a client may never write a result: workers do. An
            // action without a valid pin is refused as at admission.
            crate::reapi_execution::action_pin(self.content.as_ref(), digest).await?;
            return Err(Status::permission_denied(
                "results of actions pinned to a worker rootfs are written by workers \
                 only; build with --noremote_upload_local_results",
            ));
        }

        let size = action_result.encoded_len() as u64;
        let space = framed_len(size);
        let permit = match precharged {
            Some(PrechargedResponse(bytes)) if bytes >= space => None,
            Some(_) => {
                return Err(Status::invalid_argument(
                    "action result expands beyond its request frame when encoded",
                ));
            }
            None => Some(self.budget.acquire(space).await?),
        };
        let encoded = Bytes::from(action_result.encode_to_vec());
        self.actions
            .put(digest, encoded)
            .await
            .map_err(|err| map_port_error(&err))?;

        Ok(charged_unary(action_result, permit))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use gang_clock::TestClock;
    use gang_reapi::build::bazel::remote::execution::v2::action_cache_server::ActionCache;
    use gang_reapi::build::bazel::remote::execution::v2::{
        ActionResult, Digest as ProtoDigest, GetActionResultRequest, OutputFile,
        UpdateActionResultRequest, digest_function,
    };
    use gang_reapi::to_proto;
    use gang_spi::{ActionRead, ActionStore, EngineStore, PortError};
    use gang_testkit::{MemoryActionStore, MemoryContentStore, TestResult};
    use gang_types::{Digest, NonZeroBytes};
    use prost::Message as _;
    use tonic::{Code, Request};

    use super::{ActionCacheService, InflightBlobBudget};
    use crate::cache_limit::CacheAdmission;
    use crate::config::EngineConfig;

    fn test_budget() -> InflightBlobBudget {
        InflightBlobBudget::new(NonZeroBytes::mib(16))
    }

    #[derive(Debug)]
    struct ObservedAction {
        reads: Arc<AtomicUsize>,
        result: Bytes,
    }

    impl ActionStore for ObservedAction {
        async fn open(&self, _: Digest) -> Result<Option<ActionRead>, PortError> {
            let reads = Arc::clone(&self.reads);
            let result = self.result.clone();
            Ok(Some(ActionRead::new(result.len() as u64, async move {
                reads.fetch_add(1, Ordering::Relaxed);
                Ok(result)
            })))
        }

        async fn put(&self, _: Digest, _: Bytes) -> Result<(), PortError> {
            Err(PortError::Unsupported {
                operation: "writing the read fixture",
            })
        }

        fn usage(&self) -> Option<EngineStore> {
            None
        }
    }

    #[tokio::test]
    async fn action_read_admits_real_bytes_before_materializing_and_returns_retry_info()
    -> TestResult {
        let result = ActionResult {
            stdout_raw: vec![42; 128].into(),
            ..ActionResult::default()
        };
        let bytes = Bytes::from(result.encode_to_vec());
        let result_size = bytes.len() as u64;
        let request = GetActionResultRequest {
            action_digest: Some(to_proto(&Digest::from_bytes(b"action"))?),
            ..GetActionResultRequest::default()
        };
        let peak = result_size + crate::cache_frame::framed_len(result_size);
        let capacity = NonZeroBytes::new(peak.into()).ok_or("positive action payload")?;
        let config = EngineConfig {
            max_inflight_blob_bytes: capacity,
            ..EngineConfig::default()
        };
        let budget = InflightBlobBudget::new(capacity);
        let clock = Arc::new(TestClock::default());
        let admission = Arc::new(CacheAdmission::new(&config, clock.clone(), &budget));
        let reads = Arc::new(AtomicUsize::new(0));
        let service = ActionCacheService::new(
            Arc::new(ObservedAction {
                reads: Arc::clone(&reads),
                result: bytes,
            }),
            Arc::new(MemoryContentStore::new()),
            budget.with_admission(&admission),
        );
        let held = budget.acquire(1).await?;
        let mut attempt = Box::pin(service.get_action_result(Request::new(request.clone())));
        assert!(futures::poll!(&mut attempt).is_pending());
        clock.advance(Duration::from_millis(999));
        assert!(futures::poll!(&mut attempt).is_pending());
        assert_eq!(
            reads.load(Ordering::Relaxed),
            0,
            "must not read before acquiring the payload budget"
        );
        clock.advance(Duration::from_millis(1));
        let std::task::Poll::Ready(Err(refusal)) = futures::poll!(&mut attempt) else {
            panic!("exhausted byte budget must refuse at the deadline");
        };
        assert_eq!(refusal.code(), Code::ResourceExhausted);
        let rich = gang_reapi::google::rpc::Status::decode(refusal.details())?;
        assert_eq!(
            rich.details[0].type_url,
            "type.googleapis.com/google.rpc.RetryInfo"
        );
        let retry = gang_reapi::google::rpc::RetryInfo::decode(rich.details[0].value.as_slice())?;
        assert_eq!(
            retry.retry_delay,
            Some(prost_types::Duration {
                seconds: 1,
                nanos: 0
            })
        );
        assert_eq!(budget.available(), budget.capacity() - 1);
        drop(held);
        let response = service.get_action_result(Request::new(request)).await?;
        assert_eq!(response.get_ref(), &result);
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        assert_eq!(budget.available(), budget.capacity() - peak);
        drop(response);
        assert_eq!(budget.available(), budget.capacity());
        Ok(())
    }

    #[tokio::test]
    async fn get_rejects_missing_outputs_and_accepts_complete_results() {
        use gang_reapi::build::bazel::remote::execution::v2::OutputDirectory;
        let actions = Arc::new(MemoryActionStore::new());
        let content = Arc::new(gang_testkit::MemoryContentStore::new());
        let service =
            ActionCacheService::new(Arc::clone(&actions), Arc::clone(&content), test_budget());
        let action = Digest::from_bytes(b"action");
        let blob = Digest::from_bytes(b"output");
        let proto = to_proto(&blob).expect("digest");
        let cases = [
            ActionResult {
                output_files: vec![OutputFile {
                    digest: Some(proto.clone()),
                    ..Default::default()
                }],
                ..Default::default()
            },
            ActionResult {
                stdout_digest: Some(proto.clone()),
                ..Default::default()
            },
            ActionResult {
                stderr_digest: Some(proto.clone()),
                ..Default::default()
            },
            ActionResult {
                output_directories: vec![OutputDirectory {
                    tree_digest: Some(proto.clone()),
                    ..Default::default()
                }],
                ..Default::default()
            },
            ActionResult {
                output_directories: vec![OutputDirectory {
                    root_directory_digest: Some(proto),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ];
        for result in cases {
            let _ = content.remove(blob);
            actions.insert(action, result.encode_to_vec());
            let request = || {
                Request::new(GetActionResultRequest {
                    action_digest: Some(to_proto(&action).expect("action")),
                    ..Default::default()
                })
            };
            assert_eq!(
                service
                    .get_action_result(request())
                    .await
                    .expect_err("missing output")
                    .code(),
                Code::NotFound
            );
            let _ = content.insert(Bytes::from_static(b"output"));
            assert_eq!(
                service
                    .get_action_result(request())
                    .await
                    .expect("complete")
                    .into_inner(),
                result
            );
        }
    }

    #[tokio::test]
    async fn get_and_update_roundtrip_and_handle_misses_and_invalid_digests() {
        let store = Arc::new(MemoryActionStore::new());
        let content = Arc::new(gang_testkit::MemoryContentStore::new().with_small_blob_limit(1024));
        let svc = ActionCacheService::new(Arc::clone(&store), Arc::clone(&content), test_budget());
        let action_digest = Digest::from_bytes(b"action-1");
        let proto_digest = to_proto(&action_digest).expect("digest");

        // Miss -> NOT_FOUND.
        let miss = svc
            .get_action_result(Request::new(GetActionResultRequest {
                instance_name: String::new(),
                action_digest: Some(proto_digest.clone()),
                inline_stdout: false,
                inline_stderr: false,
                inline_output_files: Vec::new(),
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .expect_err("cache miss");
        assert_eq!(miss.code(), Code::NotFound);

        // UpdateActionResult stores encoded ActionResult.
        let stdout_digest = Digest::from_bytes(b"out");
        let stderr_digest = Digest::from_bytes(b"err");
        let file_digest = Digest::from_bytes(b"file-body");
        let _ = content.insert(Bytes::from_static(b"out"));
        let _ = content.insert(Bytes::from_static(b"err"));
        let _ = content.insert(Bytes::from_static(b"file-body"));
        let result = ActionResult {
            exit_code: 0,
            stdout_raw: Bytes::from_static(b"out"),
            stdout_digest: Some(to_proto(&stdout_digest).expect("stdout")),
            stderr_raw: Bytes::from_static(b"err"),
            stderr_digest: Some(to_proto(&stderr_digest).expect("stderr")),
            output_files: vec![OutputFile {
                path: "bin/app".to_owned(),
                digest: Some(to_proto(&file_digest).expect("file")),
                is_executable: true,
                contents: Bytes::from_static(b"file-body"),
                node_properties: None,
            }],
            ..Default::default()
        };
        let updated = svc
            .update_action_result(Request::new(UpdateActionResultRequest {
                instance_name: String::new(),
                action_digest: Some(proto_digest.clone()),
                action_result: Some(result.clone()),
                results_cache_policy: None,
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .expect("update")
            .into_inner();
        assert_eq!(updated, result);
        assert!(store.contains(action_digest));

        // Get without inline hints strips digest-backed raw fields; with hints reads them from the
        // store.
        let non_inlined = svc
            .get_action_result(Request::new(GetActionResultRequest {
                instance_name: String::new(),
                action_digest: Some(proto_digest.clone()),
                inline_stdout: false,
                inline_stderr: false,
                inline_output_files: Vec::new(),
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .expect("get hit")
            .into_inner();
        assert!(non_inlined.stdout_raw.is_empty());
        assert!(non_inlined.stderr_raw.is_empty());
        assert!(non_inlined.output_files[0].contents.is_empty());

        let inlined = svc
            .get_action_result(Request::new(GetActionResultRequest {
                instance_name: String::new(),
                action_digest: Some(proto_digest),
                inline_stdout: true,
                inline_stderr: true,
                inline_output_files: vec!["bin/app".to_owned()],
                digest_function: digest_function::Value::Unknown as i32,
            }))
            .await
            .expect("get hit inlined")
            .into_inner();
        assert_eq!(inlined, result);
    }

    #[tokio::test]
    async fn get_rejects_invalid_digest_and_propagates_store_error() {
        let store = Arc::new(MemoryActionStore::new());
        let svc = ActionCacheService::new(
            Arc::clone(&store),
            Arc::new(gang_testkit::MemoryContentStore::new()),
            test_budget(),
        );
        let action_digest = Digest::from_bytes(b"action-2");

        // Malformed digest -> INVALID_ARGUMENT.
        let bad_digest = svc
            .get_action_result(Request::new(GetActionResultRequest {
                instance_name: String::new(),
                action_digest: Some(ProtoDigest {
                    hash: "short".to_owned(),
                    size_bytes: 1,
                }),
                inline_stdout: false,
                inline_stderr: false,
                inline_output_files: Vec::new(),
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .expect_err("bad digest");
        assert_eq!(bad_digest.code(), Code::InvalidArgument);

        // Store backend error propagates as UNAVAILABLE/INTERNAL.
        store.fail_next_get(PortError::unavailable("transient"));
        let err = svc
            .get_action_result(Request::new(GetActionResultRequest {
                instance_name: String::new(),
                action_digest: Some(to_proto(&action_digest).expect("digest")),
                inline_stdout: false,
                inline_stderr: false,
                inline_output_files: Vec::new(),
                digest_function: digest_function::Value::Sha256 as i32,
            }))
            .await
            .expect_err("unavailable");
        assert_eq!(err.code(), Code::Unavailable);
    }
}
