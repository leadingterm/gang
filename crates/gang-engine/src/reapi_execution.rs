//! `REAPI v2` `Execution` and `google.longrunning.Operations` gRPC services (`§3.2`, `§5.10`,
//! `§8.1`).
//!
//! Implements `Execution/{Execute, WaitExecution}` and
//! `Operations/{GetOperation, CancelOperation}` over [`ControllerHandle`], [`ContentStore`], and
//! [`ActionStore`]. `ListOperations`, `DeleteOperation`, and `WaitOperation` return
//! `UNIMPLEMENTED` (`§8.1`, Q3).

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use base64::Engine as _;
use base64::prelude::{BASE64_STANDARD, BASE64_STANDARD_NO_PAD};
use bytes::{Bytes, BytesMut};
use futures::StreamExt as _;
use futures::stream::{self, BoxStream};
use gang_clock::Clock;
use gang_reapi::build::bazel::remote::execution::v2::execution_server::{
    Execution, ExecutionServer,
};
use gang_reapi::build::bazel::remote::execution::v2::{
    Action, ActionResult, Command, Digest as ProtoDigest, ExecuteOperationMetadata, ExecuteRequest,
    ExecuteResponse, RequestMetadata, WaitExecutionRequest, digest_function, execution_stage,
};
use gang_reapi::google::longrunning::operations_server::{Operations, OperationsServer};
use gang_reapi::google::longrunning::{
    CancelOperationRequest, DeleteOperationRequest, GetOperationRequest, ListOperationsRequest,
    ListOperationsResponse, Operation, WaitOperationRequest, operation,
};
use gang_reapi::google::rpc::{Code as RpcCode, ErrorInfo, Status as RpcStatus};
use gang_reapi::to_proto;
use gang_scheduler::{
    AdmissionError, AdmissionRequest, ExecuteError, OperationUpdate, TerminalFailure, WorkerFailure,
};
use gang_spi::{ActionStore, Authenticated, BlobStream, ByteRange, ContentStore, Origin};
use gang_types::{
    ActionEnvironment, Digest, Identity, Mnemonic, NonZeroDuration, OperationId, OperationName,
    SourceId, TargetLabel,
};
use opentelemetry::Context as OtelContext;
use opentelemetry::baggage::BaggageExt as _;
use prost::Message as _;
use tonic::{Request, Response, Status};

use crate::actor::{ExecuteSpec, InlineActionPayload, OperationWatch, OperationWatchState};
use crate::controller::{ControllerExecuteError, ControllerHandle};
use crate::handoff::HandOff;
use crate::observer::{ENDUSER_ID, origin as build_origin};
use crate::reapi_cas::{BlobPermit, map_port_error, parse_proto_digest, validate_sha256_function};
use crate::reapi_inline::{InlineHints, Inliner, strip};
use crate::worker_service::worker_failure_rpc_code;

/// Default interval between keepalive `Operation` frames on an idle stream.
const DEFAULT_KEEPALIVE_INTERVAL: NonZeroDuration = NonZeroDuration::from_secs(30);

/// Maximum encoded size of either an Action or Command execution metadata protobuf.
const MAX_EXECUTION_PROTO_BYTES: usize = 4 * 1024 * 1024;

/// Standard gRPC binary metadata header carrying serialized Bazel `RequestMetadata`.
const REQUEST_METADATA_HEADER: &str = "build.bazel.remote.execution.v2.requestmetadata-bin";

/// OpenTelemetry baggage key used to carry base64-encoded Bazel `RequestMetadata`.
const BAZEL_METADATA_KEY: &str = "bazel.metadata";

/// Configuration for [`ExecutionService`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionServiceConfig {
    /// Interval at which open `Execute` and `WaitExecution` streams emit a keepalive `Operation`
    /// frame when no stage change has occurred (`§8.1`).
    pub keepalive_interval: NonZeroDuration,
    /// Hostname of the public endpoint, when configured for this service.
    pub service_domain: Option<Arc<str>>,
}

impl ExecutionServiceConfig {
    pub(crate) fn with_service_domain(mut self, domain: Option<Arc<str>>) -> Self {
        self.service_domain = domain;
        self
    }
}

impl Default for ExecutionServiceConfig {
    fn default() -> Self {
        Self {
            keepalive_interval: DEFAULT_KEEPALIVE_INTERVAL,
            service_domain: None,
        }
    }
}

/// `REAPI v2` `Execution` gRPC server backed by [`ControllerHandle`], [`ContentStore`], and
/// [`ActionStore`].
#[derive(Clone)]
pub struct ExecutionService<C, A> {
    controller: ControllerHandle,
    actions: Arc<A>,
    inliner: Inliner<C>,
    handoff: Option<HandOff>,
    config: ExecutionServiceConfig,
}

impl<C, A> std::fmt::Debug for ExecutionService<C, A> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ExecutionService")
            .field("controller", &self.controller)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<C: ContentStore, A: ActionStore> ExecutionService<C, A> {
    /// Creates an [`ExecutionService`] with explicit `config`. Its blobs, payload budget, message
    /// limit and clock (stream keepalive intervals, and the wait for inlined bytes) are those of
    /// `inliner`.
    #[must_use]
    pub const fn new(
        controller: ControllerHandle,
        actions: Arc<A>,
        inliner: Inliner<C>,
        config: ExecutionServiceConfig,
    ) -> Self {
        Self {
            controller,
            actions,
            inliner,
            handoff: None,
            config,
        }
    }

    /// Creates an [`ExecutionService`] with default [`ExecutionServiceConfig`].
    #[must_use]
    pub fn with_defaults(
        controller: ControllerHandle,
        actions: Arc<A>,
        inliner: Inliner<C>,
    ) -> Self {
        Self::new(
            controller,
            actions,
            inliner,
            ExecutionServiceConfig::default(),
        )
    }

    /// Attaches a controller [`HandOff`] coordinator so queued execution streams terminate with
    /// retryable `UNAVAILABLE` once leadership handoff begins.
    #[must_use]
    pub(crate) fn with_handoff(mut self, handoff: HandOff) -> Self {
        self.handoff = Some(handoff);
        self
    }

    /// Returns an [`OperationsService`] bound to the same controller as this [`ExecutionService`].
    #[must_use]
    pub fn operations_service(&self) -> OperationsService {
        OperationsService {
            controller: self.controller.clone(),
            service_domain: self.config.service_domain.clone(),
        }
    }

    /// Wraps this service in a tonic [`ExecutionServer`].
    #[must_use]
    pub fn into_server(self) -> ExecutionServer<Self> {
        ExecutionServer::new(self)
    }
}

/// `google.longrunning.Operations` gRPC server backed by [`ControllerHandle`].
///
/// Implements `GetOperation` and `CancelOperation`. `ListOperations`, `DeleteOperation`, and
/// `WaitOperation` return `UNIMPLEMENTED` (`§8.1`, Q3).
#[derive(Debug, Clone)]
pub struct OperationsService {
    controller: ControllerHandle,
    service_domain: Option<Arc<str>>,
}

impl OperationsService {
    /// Creates a standalone [`OperationsService`] backed by `controller`.
    #[must_use]
    pub const fn new(controller: ControllerHandle) -> Self {
        Self {
            controller,
            service_domain: None,
        }
    }

    /// Wraps this service in a tonic [`OperationsServer`].
    #[must_use]
    pub fn into_server(self) -> OperationsServer<Self> {
        OperationsServer::new(self)
    }
}

struct CallerMetadata {
    caller: Option<Arc<Identity>>,
    origin: Option<Origin>,
    source: Option<SourceId>,
    build: Option<gang_types::BuildId>,
    target: Option<TargetLabel>,
    mnemonic: Option<Mnemonic>,
}

fn decode_base64_request_metadata(encoded: &str) -> Option<RequestMetadata> {
    let decoded = BASE64_STANDARD_NO_PAD
        .decode(encoded.as_bytes())
        .or_else(|_| BASE64_STANDARD.decode(encoded.as_bytes()))
        .ok()?;
    RequestMetadata::decode(decoded.as_slice()).ok()
}

fn extract_caller_metadata<T>(request: &Request<T>) -> CallerMetadata {
    let otel = OtelContext::current();
    let caller = request
        .extensions()
        .get::<Authenticated>()
        .map(|auth| Arc::clone(&auth.identity))
        .or_else(|| {
            otel.baggage()
                .get(ENDUSER_ID)
                .and_then(|value| value.as_str().parse::<Identity>().ok().map(Arc::new))
        });

    let metadata = request
        .extensions()
        .get::<RequestMetadata>()
        .cloned()
        .or_else(|| {
            otel.baggage()
                .get(BAZEL_METADATA_KEY)
                .and_then(|value| decode_base64_request_metadata(value.as_str()))
        })
        .or_else(|| {
            request
                .metadata()
                .get_bin(REQUEST_METADATA_HEADER)
                .and_then(|value| value.to_bytes().ok())
                .and_then(|bytes| RequestMetadata::decode(bytes.as_ref()).ok())
        });

    let origin = match (&caller, &metadata) {
        (Some(identity), Some(meta)) => build_origin(Arc::clone(identity), meta),
        _ => None,
    };
    let source = caller.as_deref().map(SourceId::from);
    let build = origin.as_ref().map(|o| o.build.id());
    let target = origin.as_ref().and_then(|o| o.target.clone()).or_else(|| {
        metadata
            .as_ref()
            .filter(|m| !m.target_id.is_empty())
            .and_then(|m| TargetLabel::try_new(&m.target_id).ok())
    });
    let mnemonic = origin
        .as_ref()
        .and_then(|o| o.mnemonic.clone())
        .or_else(|| {
            metadata
                .as_ref()
                .filter(|m| !m.action_mnemonic.is_empty())
                .and_then(|m| Mnemonic::try_new(&m.action_mnemonic).ok())
        });

    CallerMetadata {
        caller,
        origin,
        source,
        build,
        target,
        mnemonic,
    }
}

fn mint_operation_name(instance_name: &str) -> Result<OperationName, Status> {
    let uuid = OperationId::generate()
        .map_err(|err| Status::internal(format!("failed to generate operation id: {err}")))?;
    let trimmed = instance_name.trim_matches('/');
    let raw = if trimmed.is_empty() {
        format!("operations/{uuid}")
    } else {
        format!("{trimmed}/operations/{uuid}")
    };
    OperationName::try_new(raw)
        .map_err(|err| Status::invalid_argument(format!("invalid instance_name: {err}")))
}

fn parse_operation_name(raw: &str) -> Result<OperationName, Status> {
    OperationName::try_new(raw)
        .map_err(|err| Status::invalid_argument(format!("invalid operation name: {err}")))
}

fn parse_action_timeout(
    timeout: Option<&prost_types::Duration>,
) -> Result<Option<Duration>, Status> {
    let Some(duration) = timeout else {
        return Ok(None);
    };
    if duration.seconds < 0 || duration.nanos < 0 || duration.nanos >= 1_000_000_000 {
        return Err(Status::invalid_argument(format!(
            "invalid action.timeout: seconds={}, nanos={}",
            duration.seconds, duration.nanos
        )));
    }
    let secs = u64::try_from(duration.seconds)
        .map_err(|_| Status::invalid_argument("action.timeout seconds overflow"))?;
    let nanos = u32::try_from(duration.nanos)
        .map_err(|_| Status::invalid_argument("action.timeout nanos overflow"))?;
    let parsed = Duration::new(secs, nanos);
    Ok((!parsed.is_zero()).then_some(parsed))
}

/// The platform the action runs under: the action's when it has one, else the command's.
///
/// A rootfs pin carried by the command must survive into that platform: the command is part of
/// the action key, so a pin the scheduler never saw would key results under a rootfs that did not
/// produce them.
fn extract_platform_properties(
    action: &Action,
    command: &Command,
) -> Result<BTreeMap<String, String>, Status> {
    let mut properties = BTreeMap::new();
    #[allow(deprecated)]
    let source = action
        .platform
        .as_ref()
        .filter(|platform| !platform.properties.is_empty())
        .or(command.platform.as_ref());
    if let Some(platform) = source {
        for prop in &platform.properties {
            properties.insert(prop.name.clone(), prop.value.clone());
        }
    }
    let pin = |platform: Option<&gang_reapi::build::bazel::remote::execution::v2::Platform>| {
        platform.and_then(|platform| {
            platform
                .properties
                .iter()
                .find(|prop| prop.name == gang_types::property::ACTION_ENVIRONMENT)
                .map(|prop| prop.value.clone())
        })
    };
    #[allow(deprecated)]
    let commanded = pin(command.platform.as_ref());
    if commanded.is_some()
        && commanded.as_ref() != properties.get(gang_types::property::ACTION_ENVIRONMENT)
    {
        return Err(Status::invalid_argument(format!(
            "action.platform and command.platform disagree on {}",
            gang_types::property::ACTION_ENVIRONMENT
        )));
    }
    Ok(properties)
}

/// The rootfs the action stored at `action_digest` is pinned to, from its platform or, when that
/// is empty, its command's.
///
/// # Errors
///
/// `FAILED_PRECONDITION` when the action or its command is absent or undecodable, so the caller
/// cannot tell whether it is pinned; `INVALID_ARGUMENT` when the action and command disagree on
/// the pin, when it is missing or when it is not an identity; the status of a failed read
/// otherwise.
pub(crate) async fn action_pin<C: ContentStore>(
    content: &C,
    action_digest: Digest,
) -> Result<ActionEnvironment, Status> {
    let unreadable = |what: &str| {
        Status::failed_precondition(format!(
            "the {what} of action {action_digest} is missing or malformed, so whether it is pinned to a rootfs cannot be told"
        ))
    };
    let action = read_optional_blob(content, action_digest)
        .await?
        .and_then(|bytes| Action::decode(bytes.as_ref()).ok())
        .ok_or_else(|| unreadable("action"))?;
    let command_digest = action
        .command_digest
        .as_ref()
        .and_then(|digest| parse_proto_digest(Some(digest), "action.command_digest").ok())
        .ok_or_else(|| unreadable("command digest"))?;
    let command = read_optional_blob(content, command_digest)
        .await?
        .and_then(|bytes| Command::decode(bytes.as_ref()).ok())
        .ok_or_else(|| unreadable("command"))?;
    let properties = extract_platform_properties(&action, &command)?;
    ActionEnvironment::pinned(
        properties
            .get(gang_types::property::ACTION_ENVIRONMENT)
            .map(String::as_str),
    )
    .map_err(|refusal| refusal_status(&refusal.to_string(), &refusal))
}

async fn read_optional_blob<C: ContentStore>(
    content: &C,
    digest: Digest,
) -> Result<Option<Bytes>, Status> {
    if digest.size() > MAX_EXECUTION_PROTO_BYTES as u64 {
        return Ok(None);
    }
    match content
        .read(digest, ByteRange::FULL)
        .await
        .map_err(|err| map_port_error(&err))?
    {
        Some(stream) => collect_metadata_blob(stream, "metadata").await.map(Some),
        None => Ok(None),
    }
}

async fn read_cas_blob<C: ContentStore>(
    content: &C,
    digest: Digest,
    kind: &str,
) -> Result<Bytes, Status> {
    if digest.size() > MAX_EXECUTION_PROTO_BYTES as u64 {
        return Err(Status::invalid_argument(format!(
            "{kind} blob exceeds {MAX_EXECUTION_PROTO_BYTES} bytes"
        )));
    }
    if digest.is_empty() {
        return Ok(Bytes::new());
    }
    let Some(stream) = content
        .read(digest, ByteRange::FULL)
        .await
        .map_err(|err| map_port_error(&err))?
    else {
        content.invalidate_existence(&[digest]);
        let message = format!(
            "missing {kind} blob blobs/{}/{}",
            digest.hex(),
            digest.size()
        );
        let rpc = gang_reapi::missing_blobs_rpc_status(&[digest], &message);
        return Err(Status::with_details(
            tonic::Code::FailedPrecondition,
            message,
            Bytes::from(rpc.encode_to_vec()),
        ));
    };
    collect_metadata_blob(stream, kind).await
}

async fn collect_metadata_blob(mut stream: BlobStream, kind: &str) -> Result<Bytes, Status> {
    let too_large = || {
        Status::resource_exhausted(format!(
            "{kind} blob exceeds {MAX_EXECUTION_PROTO_BYTES} bytes"
        ))
    };
    if stream.size > MAX_EXECUTION_PROTO_BYTES as u64 {
        return Err(too_large());
    }
    let capacity = usize::try_from(stream.size).unwrap_or(0);
    let mut bytes = BytesMut::with_capacity(capacity);
    while let Some(chunk) = stream.chunks.next().await {
        let chunk = chunk.map_err(|err| map_port_error(&err))?;
        if chunk.len() > MAX_EXECUTION_PROTO_BYTES - bytes.len() {
            return Err(too_large());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes.freeze())
}

/// The structured fix of a pin that no fleet serves.
fn rootfs_fix(requested: &str, offered: &[String]) -> String {
    gang_types::Fix::fix(&gang_types::Refusal::Environment {
        requested: requested.to_owned(),
        offered: offered.to_vec(),
    })
    .map(Cow::into_owned)
    .unwrap_or_default()
}

/// A `FAILED_PRECONDITION` with an `ErrorInfo` naming the pinned rootfs and those served now.
fn rootfs_rpc_status(
    message: &str,
    fix: &str,
    (requested, offered): (&str, &[String]),
    service_domain: Option<&str>,
) -> RpcStatus {
    RpcStatus {
        code: RpcCode::FailedPrecondition as i32,
        message: format!("{message}; {fix}"),
        details: vec![crate::any::pack(&ErrorInfo {
            reason: "ROOTFS_NOT_SERVED".to_owned(),
            domain: service_domain.unwrap_or("gang").to_owned(),
            metadata: [
                ("requested".to_owned(), requested.to_owned()),
                ("served".to_owned(), offered.join(",")),
                ("fix".to_owned(), fix.to_owned()),
            ]
            .into_iter()
            .collect(),
        })],
    }
}

fn rootfs_status(
    message: &str,
    fix: &str,
    pin: (&str, &[String]),
    service_domain: Option<&str>,
) -> Status {
    let rpc = rootfs_rpc_status(message, fix, pin, service_domain);
    Status::with_details(
        tonic::Code::FailedPrecondition,
        rpc.message.clone(),
        Bytes::from(rpc.encode_to_vec()),
    )
}

/// `INVALID_ARGUMENT` for a request admission refused, with the refusal's fix when it has one:
/// the Execute path and the `ActionCache` write guard answer a refusal the same way.
pub(crate) fn refusal_status(message: &str, refusal: &gang_types::Refusal) -> Status {
    Status::invalid_argument(match gang_types::Fix::fix(refusal) {
        Some(fix) => format!("{message}; {fix}"),
        None => message.to_owned(),
    })
}

fn map_execute_error(error: &ControllerExecuteError, service_domain: Option<&str>) -> Status {
    match error {
        ControllerExecuteError::Execute(ExecuteError::Admission(AdmissionError::Refused(
            gang_types::Refusal::Environment { requested, offered },
        ))) => rootfs_status(
            &error.to_string(),
            &rootfs_fix(requested, offered),
            (requested, offered),
            service_domain,
        ),
        ControllerExecuteError::Closed
        | ControllerExecuteError::Execute(ExecuteError::HandingOff) => {
            Status::unavailable(error.to_string())
        }
        ControllerExecuteError::Execute(ExecuteError::Admission(AdmissionError::Refused(
            refusal,
        ))) => refusal_status(&error.to_string(), refusal),
        ControllerExecuteError::Execute(ExecuteError::InvalidOperationName) => {
            Status::invalid_argument(error.to_string())
        }
        ControllerExecuteError::Execute(ExecuteError::Admission(AdmissionError::Registry(
            reg_err,
        ))) => match reg_err {
            gang_scheduler::AdmitError::DuplicateName => Status::already_exists(error.to_string()),
            gang_scheduler::AdmitError::SlabFull => Status::resource_exhausted(error.to_string()),
        },
    }
}

fn ok_rpc_status() -> RpcStatus {
    RpcStatus {
        code: RpcCode::Ok as i32,
        message: String::new(),
        details: Vec::new(),
    }
}

/// The status code of a terminal failure: what the client sees and the log line names.
pub(crate) fn terminal_failure_code(failure: &TerminalFailure) -> RpcCode {
    match failure {
        TerminalFailure::Worker(failure) | TerminalFailure::MissingBlobs { failure, .. } => {
            RpcCode::try_from(worker_failure_rpc_code(failure.code)).unwrap_or(RpcCode::Unknown)
        }
        TerminalFailure::DeadlineExceeded { .. } => RpcCode::DeadlineExceeded,
        TerminalFailure::Escalation(_) | TerminalFailure::RootfsRetired { .. } => {
            RpcCode::FailedPrecondition
        }
        TerminalFailure::WorkerLossExhausted { .. } => RpcCode::Unavailable,
    }
}

fn terminal_failure_status(failure: &TerminalFailure, service_domain: Option<&str>) -> RpcStatus {
    let message = match failure {
        TerminalFailure::Worker(failure) | TerminalFailure::MissingBlobs { failure, .. } => {
            return worker_failure_status(failure, service_domain);
        }
        TerminalFailure::DeadlineExceeded { operation } => {
            format!("action {operation} exceeded execution deadline")
        }
        TerminalFailure::Escalation(esc) => esc.to_string(),
        TerminalFailure::RootfsRetired {
            operation,
            environment,
            offered,
        } => {
            return rootfs_rpc_status(
                &format!(
                    "action {operation} is pinned to rootfs {environment}, which no worker serves any more"
                ),
                &rootfs_fix(environment.as_str(), offered),
                (environment.as_str(), offered),
                service_domain,
            );
        }
        TerminalFailure::WorkerLossExhausted { operation, losses } => {
            format!("action {operation} lost {losses} workers before completion")
        }
    };
    RpcStatus {
        code: terminal_failure_code(failure) as i32,
        message,
        details: Vec::new(),
    }
}

fn worker_failure_status(failure: &WorkerFailure, service_domain: Option<&str>) -> RpcStatus {
    let code = worker_failure_rpc_code(failure.code);
    let mut details: Vec<_> = failure
        .details
        .iter()
        .map(|detail| prost_types::Any {
            type_url: detail.type_url.clone(),
            value: detail.value.clone(),
        })
        .collect();
    if let Some(domain) = service_domain
        && !details.iter().any(crate::any::names::<ErrorInfo>)
    {
        let code = RpcCode::try_from(code).unwrap_or(RpcCode::Unknown);
        details.push(crate::any::pack(&ErrorInfo {
            reason: format!("WORKER_{}", code.as_str_name()),
            domain: domain.to_owned(),
            ..ErrorInfo::default()
        }));
    }
    RpcStatus {
        code,
        message: failure.message.clone(),
        details,
    }
}

fn build_operation_metadata(
    stage: execution_stage::Value,
    action_digest: Option<Digest>,
) -> Result<prost_types::Any, Status> {
    let (proto_digest, digest_fn) = match action_digest {
        Some(digest) => {
            let proto: ProtoDigest = to_proto(&digest)
                .map_err(|err| Status::internal(format!("digest conversion failed: {err}")))?;
            (Some(proto), digest_function::Value::Sha256 as i32)
        }
        None => (None, digest_function::Value::Unknown as i32),
    };
    let meta = ExecuteOperationMetadata {
        stage: stage as i32,
        action_digest: proto_digest,
        digest_function: digest_fn,
        ..Default::default()
    };
    Ok(crate::any::pack(&meta))
}

fn build_cache_hit_operation(
    op_name: &OperationName,
    action_digest: Digest,
    action_result: ActionResult,
) -> Result<Operation, Status> {
    let metadata =
        build_operation_metadata(execution_stage::Value::Completed, Some(action_digest))?;
    let response = ExecuteResponse {
        result: Some(action_result),
        cached_result: true,
        status: Some(ok_rpc_status()),
        ..Default::default()
    };
    Ok(Operation {
        name: op_name.as_str().to_owned(),
        metadata: Some(metadata),
        done: true,
        result: Some(operation::Result::Response(crate::any::pack(&response))),
    })
}

/// The operation `state` is, reporting `result` as its result when it has finished.
fn build_operation(
    state: &OperationWatchState,
    result: Option<ActionResult>,
    action_digest: Option<Digest>,
    service_domain: Option<&str>,
) -> Result<Operation, Status> {
    let exec_stage = match &state.update {
        OperationUpdate::Queued | OperationUpdate::Preempted => execution_stage::Value::Queued,
        OperationUpdate::Executing { .. } => execution_stage::Value::Executing,
        OperationUpdate::Completed | OperationUpdate::Failed(_) | OperationUpdate::Cancelled(_) => {
            execution_stage::Value::Completed
        }
    };
    let metadata = build_operation_metadata(exec_stage, action_digest)?;

    let (done, result) = match &state.update {
        OperationUpdate::Queued
        | OperationUpdate::Preempted
        | OperationUpdate::Executing { .. } => (false, None),
        OperationUpdate::Completed => {
            let response = ExecuteResponse {
                result,
                cached_result: false,
                status: Some(ok_rpc_status()),
                ..Default::default()
            };
            (
                true,
                Some(operation::Result::Response(crate::any::pack(&response))),
            )
        }
        OperationUpdate::Failed(failure) => {
            let status = terminal_failure_status(failure, service_domain);
            let response = ExecuteResponse {
                result,
                cached_result: false,
                message: status.message.clone(),
                status: Some(status),
                ..Default::default()
            };
            (
                true,
                Some(operation::Result::Response(crate::any::pack(&response))),
            )
        }
        OperationUpdate::Cancelled(_) => (
            true,
            Some(operation::Result::Error(RpcStatus {
                code: RpcCode::Cancelled as i32,
                message: "operation cancelled".to_owned(),
                details: Vec::new(),
            })),
        ),
    };

    Ok(Operation {
        name: state.operation.as_str().to_owned(),
        metadata: Some(metadata),
        done,
        result,
    })
}

struct WatchStreamState<C> {
    inline: (Inliner<C>, InlineHints),
    watch: OperationWatch,
    clock: Arc<dyn Clock>,
    handoff: Option<HandOff>,
    action_digest: Option<Digest>,
    keepalive_interval: Duration,
    service_domain: Option<Arc<str>>,
    last_state: OperationWatchState,
    sent_initial: bool,
    finished: bool,
}

/// The operation `state` is, and the reservation of the output bytes inlined in it. A finished
/// result is cleaned the same way whatever was asked for: bytes it carries for a field that has a
/// digest are not served.
async fn render<C: ContentStore>(
    inline: &(Inliner<C>, InlineHints),
    state: &OperationWatchState,
    action_digest: Option<Digest>,
    service_domain: Option<&str>,
) -> Result<(Operation, Option<BlobPermit>), Status> {
    let mut result = state.result.clone();
    let mut held = None;
    if state.is_terminal()
        && let Some(result) = &mut result
    {
        held = inline.0.fill(result, &inline.1).await;
    }
    let operation = build_operation(state, result, action_digest, service_domain)?;
    Ok((operation, held))
}

/// An operation, and the in-flight reservation of the output bytes inlined in it.
type Item = (Operation, Option<BlobPermit>);

impl<C: ContentStore> WatchStreamState<C> {
    /// The item `shown` is; `self.last_state` is shown by [`Self::item_of_last`].
    async fn item(&self, shown: &OperationWatchState) -> Result<Item, Status> {
        render(
            &self.inline,
            shown,
            self.action_digest,
            self.service_domain.as_deref(),
        )
        .await
    }

    async fn item_of_last(&self) -> Result<Item, Status> {
        self.item(&self.last_state).await
    }

    async fn initial_item(&mut self) -> Result<Item, Status> {
        self.sent_initial = true;
        if should_release_on_handoff(self.handoff.as_ref(), &self.last_state.update) {
            self.finished = true;
            return Err(handoff_unavailable());
        }
        self.finished = self.last_state.is_terminal();
        self.item_of_last().await
    }

    async fn publish(&mut self, current: OperationWatchState) -> Result<Item, Status> {
        self.finished = current.is_terminal();
        self.last_state = current;
        self.item_of_last().await
    }
}

fn handoff_unavailable() -> Status {
    Status::unavailable("the controller is handing off; submit the action again")
}

fn should_release_on_handoff(handoff: Option<&HandOff>, update: &OperationUpdate) -> bool {
    handoff.is_some_and(HandOff::is_begun) && update.enters_queue()
}

fn operation_stream<C: ContentStore>(
    mut watch: OperationWatch,
    handoff: Option<HandOff>,
    config: &ExecutionServiceConfig,
    inline: (Inliner<C>, InlineHints),
) -> BoxStream<'static, Result<Operation, Status>> {
    let initial_state = watch.borrow_and_update().clone();
    let action_digest = Some(watch.action_digest());
    let clock = Arc::clone(inline.0.clock());
    let state = WatchStreamState {
        inline,
        watch,
        clock,
        handoff,
        action_digest,
        keepalive_interval: config.keepalive_interval.get(),
        service_domain: config.service_domain.clone(),
        last_state: initial_state,
        sent_initial: false,
        finished: false,
    };

    charged(Box::pin(stream::unfold(state, |mut state| async move {
        if state.finished {
            return None;
        }
        if !state.sent_initial {
            let item = state.initial_item().await;
            return Some((item, state));
        }

        loop {
            if should_release_on_handoff(state.handoff.as_ref(), &state.last_state.update) {
                let current = state.watch.current();
                if current.update.enters_queue() {
                    state.finished = true;
                    return Some((Err(handoff_unavailable()), state));
                }
                let item = state.publish(current).await;
                return Some((item, state));
            }

            let wait_handoff = state.handoff.as_ref().is_some_and(|h| !h.is_begun());
            tokio::select! {
                biased;
                () = async {
                    if let Some(handoff) = &state.handoff {
                        handoff.begun().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                }, if wait_handoff => {
                    let current = state.watch.current();
                    if current.update.enters_queue() {
                        state.finished = true;
                        return Some((Err(handoff_unavailable()), state));
                    }
                    if current != state.last_state {
                        let item = state.publish(current).await;
                        return Some((item, state));
                    }
                }
                changed = state.watch.changed() => {
                    if let Ok(next_state) = changed {
                        if should_release_on_handoff(state.handoff.as_ref(), &next_state.update) {
                            state.finished = true;
                            return Some((Err(handoff_unavailable()), state));
                        }
                        let item = state.publish(next_state).await;
                        return Some((item, state));
                    }
                    state.finished = true;
                    let current = state.watch.current();
                    if current.is_terminal() && current != state.last_state {
                        let item = state.item(&current).await;
                        return Some((item, state));
                    }
                    return Some((Err(Status::unavailable("controller actor closed")), state));
                }
                () = state.clock.sleep(state.keepalive_interval) => {
                    let item = state.item_of_last().await;
                    return Some((item, state));
                }
            }
        }
    })))
}

/// Wraps a stream of operations and their reservations so that the reservation of the item last
/// yielded stays held until the next item replaces it or the stream is dropped, even after the
/// stream has ended. tonic drops a response stream only once its body is finished, so the inlined
/// bytes stay counted while they are encoded and queued for a slow client.
struct Charged<S> {
    items: S,
    held: Option<BlobPermit>,
}

fn charged(
    items: BoxStream<'static, Result<Item, Status>>,
) -> BoxStream<'static, Result<Operation, Status>> {
    Box::pin(Charged { items, held: None })
}

impl futures::Stream for Charged<BoxStream<'static, Result<Item, Status>>> {
    type Item = Result<Operation, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.items.poll_next_unpin(cx) {
            Poll::Ready(Some(Ok((operation, held)))) => {
                self.held = held;
                Poll::Ready(Some(Ok(operation)))
            }
            Poll::Ready(Some(Err(status))) => Poll::Ready(Some(Err(status))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[tonic::async_trait]
impl<C: ContentStore, A: ActionStore> Execution for ExecutionService<C, A> {
    type ExecuteStream = BoxStream<'static, Result<Operation, Status>>;
    type WaitExecutionStream = BoxStream<'static, Result<Operation, Status>>;

    async fn execute(
        &self,
        request: Request<ExecuteRequest>,
    ) -> Result<Response<Self::ExecuteStream>, Status> {
        let caller_meta = extract_caller_metadata(&request);
        let req = request.into_inner();
        validate_sha256_function(req.digest_function)?;
        let action_digest = parse_proto_digest(req.action_digest.as_ref(), "action_digest")?;
        let op_name = mint_operation_name(&req.instance_name)?;

        if !req.skip_cache_lookup
            && let Some(raw_result) = self
                .actions
                .get(action_digest)
                .await
                .map_err(|err| map_port_error(&err))?
        {
            let action_result = ActionResult::decode(raw_result).map_err(|err| {
                Status::internal(format!(
                    "corrupt cached ActionResult for {action_digest}: {err}"
                ))
            })?;
            let mut action_result = action_result;
            let (complete, held) = self
                .inliner
                .fill_checked(&mut action_result, &InlineHints::from(&req))
                .await;
            if complete.map_err(|err| map_port_error(&err))? {
                let operation = build_cache_hit_operation(&op_name, action_digest, action_result)?;
                return Ok(Response::new(charged(Box::pin(stream::once(
                    std::future::ready(Ok((operation, held))),
                )))));
            }
        }

        let action_bytes =
            read_cas_blob(self.inliner.content().as_ref(), action_digest, "action").await?;
        let action = Action::decode(action_bytes.as_ref()).map_err(|err| {
            Status::invalid_argument(format!("malformed Action proto for {action_digest}: {err}"))
        })?;
        let command_digest =
            parse_proto_digest(action.command_digest.as_ref(), "action.command_digest")?;
        let timeout = parse_action_timeout(action.timeout.as_ref())?;

        let command_bytes =
            read_cas_blob(self.inliner.content().as_ref(), command_digest, "command").await?;
        let command = Command::decode(command_bytes.as_ref()).map_err(|err| {
            Status::invalid_argument(format!(
                "malformed Command proto for {command_digest}: {err}"
            ))
        })?;

        let platform_properties = extract_platform_properties(&action, &command)?;
        let priority = req
            .execution_policy
            .as_ref()
            .map_or(0, |policy| policy.priority);

        let spec = ExecuteSpec {
            request: AdmissionRequest {
                name: op_name,
                action_digest,
                command_digest: command_digest.to_string(),
                platform_properties,
                skip_cache_lookup: req.skip_cache_lookup,
                do_not_cache: action.do_not_cache,
                source: caller_meta.source,
                build: caller_meta.build,
                target: caller_meta.target,
                mnemonic: caller_meta.mnemonic,
                priority,
                initial_watchers: 1,
            },
            caller: caller_meta.caller,
            origin: caller_meta.origin,
            inline: Some(InlineActionPayload {
                action: action_bytes,
                command: command_bytes,
            }),
            timeout,
        };

        let watch = self
            .controller
            .execute(spec)
            .await
            .map_err(|err| map_execute_error(&err, self.config.service_domain.as_deref()))?;
        let stream = operation_stream(
            watch,
            self.handoff.clone(),
            &self.config,
            (self.inliner.clone(), InlineHints::from(&req)),
        );
        Ok(Response::new(stream))
    }

    async fn wait_execution(
        &self,
        request: Request<WaitExecutionRequest>,
    ) -> Result<Response<Self::WaitExecutionStream>, Status> {
        let caller_meta = extract_caller_metadata(&request);
        let req = request.into_inner();
        let op_name = parse_operation_name(&req.name)?;
        let Some(watch) = self
            .controller
            .watch(op_name.clone(), caller_meta.origin)
            .await
            .map_err(|_| Status::unavailable("controller is shutting down"))?
        else {
            return Err(Status::not_found(format!("operation {op_name} not found")));
        };

        let stream = operation_stream(
            watch,
            self.handoff.clone(),
            &self.config,
            (self.inliner.clone(), InlineHints::default()),
        );
        Ok(Response::new(stream))
    }
}

#[tonic::async_trait]
impl Operations for OperationsService {
    async fn list_operations(
        &self,
        _request: Request<ListOperationsRequest>,
    ) -> Result<Response<ListOperationsResponse>, Status> {
        Err(Status::unimplemented(
            "Operations.ListOperations is not supported",
        ))
    }

    async fn get_operation(
        &self,
        request: Request<GetOperationRequest>,
    ) -> Result<Response<Operation>, Status> {
        let req = request.into_inner();
        let op_name = parse_operation_name(&req.name)?;
        let Some(mut watch) = self
            .controller
            .watch(op_name.clone(), None)
            .await
            .map_err(|_| Status::unavailable("controller is shutting down"))?
        else {
            return Err(Status::not_found(format!("operation {op_name} not found")));
        };

        let state = watch.borrow_and_update().clone();
        let action_digest = Some(watch.action_digest());
        watch.close().await;
        let mut result = state.result.clone();
        if let Some(result) = &mut result {
            strip(result);
        }
        let operation = build_operation(
            &state,
            result,
            action_digest,
            self.service_domain.as_deref(),
        )?;
        Ok(Response::new(operation))
    }

    async fn delete_operation(
        &self,
        _request: Request<DeleteOperationRequest>,
    ) -> Result<Response<()>, Status> {
        Err(Status::unimplemented(
            "Operations.DeleteOperation is not supported",
        ))
    }

    async fn cancel_operation(
        &self,
        request: Request<CancelOperationRequest>,
    ) -> Result<Response<()>, Status> {
        let req = request.into_inner();
        let op_name = parse_operation_name(&req.name)?;
        let Some(watch) = self
            .controller
            .watch(op_name.clone(), None)
            .await
            .map_err(|_| Status::unavailable("controller is shutting down"))?
        else {
            return Err(Status::not_found(format!("operation {op_name} not found")));
        };

        let key = watch.key();
        watch.close().await;
        self.controller
            .cancel(key)
            .await
            .map_err(|_| Status::unavailable("controller is shutting down"))?;
        Ok(Response::new(()))
    }

    async fn wait_operation(
        &self,
        _request: Request<WaitOperationRequest>,
    ) -> Result<Response<Operation>, Status> {
        Err(Status::unimplemented(
            "Operations.WaitOperation is not supported",
        ))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn resource_escalation_is_not_retryable_by_remote_clients() {
        use gang_scheduler::{
            EscalationFailure, EscalationFailureReason, KillCause, KillResource, TerminalFailure,
        };
        let failure = TerminalFailure::Escalation(EscalationFailure {
            action: gang_types::OperationName::try_new("operations/test").expect("operation"),
            resource: KillResource::Disk,
            cause: KillCause::SoftDisk,
            measured_peak_kb: None,
            capacity_kb: 1,
            reason: EscalationFailureReason::SoftDiskKill,
        });
        let status = super::terminal_failure_status(&failure, None);
        assert_eq!(status.code, tonic::Code::FailedPrecondition as i32);
        assert!(status.message.contains("exceeded its disk reservation"));
    }

    #[test]
    fn worker_deadline_returns_deadline_exceeded() {
        let failure = gang_scheduler::TerminalFailure::DeadlineExceeded {
            operation: gang_types::OperationName::try_new("operations/test").expect("operation"),
        };
        assert_eq!(
            super::terminal_failure_status(&failure, None).code,
            tonic::Code::DeadlineExceeded as i32
        );
    }
    use std::collections::BTreeMap;
    use std::num::{NonZeroU32, NonZeroUsize};
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes as RawBytes;
    use futures::StreamExt as _;
    use gang_clock::{Clock as _, TestClock, Timestamp};
    use gang_config::{ActionsConfig, WholeKib};
    use gang_reapi::build::bazel::remote::execution::v2::execution_server::Execution as _;
    use gang_reapi::build::bazel::remote::execution::v2::platform::Property;
    use gang_reapi::build::bazel::remote::execution::v2::{
        Action, ActionResult, Command, ExecuteOperationMetadata, ExecuteRequest, ExecuteResponse,
        ExecutedActionMetadata, ExecutionPolicy, OutputFile, Platform, RequestMetadata,
        ToolDetails, WaitExecutionRequest, digest_function, execution_stage,
    };
    use gang_reapi::google::longrunning::operations_server::Operations as _;
    use gang_reapi::google::longrunning::{
        CancelOperationRequest, DeleteOperationRequest, GetOperationRequest, ListOperationsRequest,
        WaitOperationRequest, operation,
    };
    use gang_reapi::google::rpc::{Code as RpcCode, ErrorInfo, RetryInfo, Status as RpcStatus};
    use gang_reapi::leadingterm::gang::worker::v1 as proto;
    use gang_reapi::to_proto;
    use gang_scheduler::{
        AttemptUsage, CompletionStatus, Learned, Scheduler, SchedulerPolicy, Termination,
        WorkerCompleted, WorkerEvent, WorkerExecuted, WorkerRegistration,
    };
    use gang_spi::{Authenticated, BlobStream, Observation, ObservationSink, SchedulerSnapshot};
    use gang_testkit::{MemoryActionStore, MemoryContentStore};
    use gang_types::{
        ActionResources, AttemptId, Bytes, CpuWeight, Digest, FleetActionPolicy, FleetCatalog,
        FleetName, FleetProperties, Identity, InstanceId, Isa, NonZeroDuration, Principal,
        ProviderName, Resources, property,
    };
    use prost::Message as _;
    use tonic::metadata::MetadataValue;
    use tonic::{Code, Request};

    use super::{
        ExecutionService, ExecutionServiceConfig, OperationsService, REQUEST_METADATA_HEADER,
    };
    use crate::actor::{
        ActorConfig, CompletionPayload, ControllerRuntime, RegisteredWorker, WorkerOutbound,
    };
    use crate::controller::{ControllerHandle, LearnedSlot, spawn_controller};
    use crate::worker_service::{CapacityFailure, decode_worker_status};

    fn test_catalog() -> FleetCatalog {
        let fleet = FleetProperties::new(
            &FleetName::try_new("small").expect("fleet"),
            Isa::X86_64,
            &"bwrap",
            &"host:test".parse().expect("env"),
            Resources {
                vcpus: 8,
                memory: Bytes::gib(8),
                disk: Bytes::gib(100),
            },
            &FleetActionPolicy::default(),
            std::iter::empty(),
        );
        FleetCatalog::try_new(vec![fleet]).expect("catalog")
    }

    fn test_policy() -> SchedulerPolicy {
        let mut actions = ActionsConfig::default();
        actions.cold_start.cpu_millicores = NonZeroU32::new(2_000).expect("2000");
        actions.cold_start.memory = WholeKib::from_units(2 * 1024 * 1024);
        actions.cold_start.disk = WholeKib::from_units(4 * 1024 * 1024);
        SchedulerPolicy {
            actions,
            expected_gang_version: "0.3.9".to_owned(),
            dispatch_ack_timeout: Duration::from_secs(5),
            worker_timeout: Duration::from_secs(10),
            client_action_timeout: Duration::from_secs(8),
            attempt_budget: Duration::from_secs(30),
            ..SchedulerPolicy::default()
        }
    }

    fn make_scheduler(policy: SchedulerPolicy) -> Scheduler {
        let catalog = test_catalog();
        let learned =
            Learned::new(&policy.actions, &policy.scaling, catalog.len()).expect("learned");
        Scheduler::new(policy, &catalog, learned).expect("scheduler")
    }

    fn worker_reg(instance: &str, seed: u8) -> WorkerRegistration {
        WorkerRegistration {
            effective_max_inflight: None,
            instance: Arc::new(InstanceId::try_new(instance).expect("instance")),
            instance_type: None,
            fleet: FleetName::try_new("small").expect("fleet"),
            gang_version: "0.3.9".to_owned(),
            properties: BTreeMap::new(),
            capacity: ActionResources {
                cpu_millicores: 16_000,
                memory: Bytes::gib(8),
                disk: Bytes::gib(100),
            },
            ceilings: ActionResources {
                cpu_millicores: 8_000,
                memory: Bytes::gib(8),
                disk: Bytes::gib(100),
            },
            max_inflight: None,
            single_use: false,
            environment: Some("host:test".parse().expect("env")),
            uuid_bytes: [seed; 16],
        }
    }

    fn store_action_and_command(
        content: &MemoryContentStore,
        args: &[&str],
        isa: &str,
        timeout_secs: Option<i64>,
        do_not_cache: bool,
    ) -> (Digest, Digest) {
        let command = Command {
            arguments: args.iter().map(|s| (*s).to_owned()).collect(),
            ..Default::default()
        };
        let command_bytes = RawBytes::from(command.encode_to_vec());
        let command_digest = content.insert(command_bytes);

        let action = Action {
            command_digest: Some(to_proto(&command_digest).expect("command digest")),
            timeout: timeout_secs.map(|seconds| prost_types::Duration { seconds, nanos: 0 }),
            do_not_cache,
            platform: Some(Platform {
                properties: vec![
                    Property {
                        name: property::ISA.to_owned(),
                        value: isa.to_owned(),
                    },
                    Property {
                        name: property::ACTION_ENVIRONMENT.to_owned(),
                        value: "host:test".to_owned(),
                    },
                ],
            }),
            ..Default::default()
        };
        let action_bytes = RawBytes::from(action.encode_to_vec());
        let action_digest = content.insert(action_bytes);
        (action_digest, command_digest)
    }

    fn decode_metadata(
        op: &gang_reapi::google::longrunning::Operation,
    ) -> ExecuteOperationMetadata {
        let any = op.metadata.as_ref().expect("operation metadata");
        assert_eq!(
            any.type_url,
            "type.googleapis.com/build.bazel.remote.execution.v2.ExecuteOperationMetadata"
        );
        ExecuteOperationMetadata::decode(any.value.as_ref())
            .expect("decode ExecuteOperationMetadata")
    }

    fn decode_response(op: &gang_reapi::google::longrunning::Operation) -> ExecuteResponse {
        match op.result.as_ref().expect("operation result") {
            operation::Result::Response(any) => {
                assert_eq!(
                    any.type_url,
                    "type.googleapis.com/build.bazel.remote.execution.v2.ExecuteResponse"
                );
                ExecuteResponse::decode(any.value.as_ref()).expect("decode ExecuteResponse")
            }
            operation::Result::Error(err) => panic!("expected Response, got Error({err:?})"),
        }
    }

    struct TestHarness {
        controller: ControllerHandle,
        task: tokio::task::JoinHandle<()>,
        content: Arc<MemoryContentStore>,
        actions: Arc<MemoryActionStore>,
        budget: crate::InflightBlobBudget,
        execution: ExecutionService<MemoryContentStore, MemoryActionStore>,
        operations: OperationsService,
    }

    fn setup_service(clock: &Arc<TestClock>, observations: Option<ObservationSink>) -> TestHarness {
        let runtime = ControllerRuntime {
            observations,
            ..crate::actor::test_runtime()
        };
        let (controller, task) = spawn_controller(
            make_scheduler(test_policy()),
            Arc::clone(clock),
            ActorConfig::default(),
            LearnedSlot::empty(),
            runtime,
        );
        let content = Arc::new(MemoryContentStore::new().with_small_blob_limit(256 * 1024));
        let actions = Arc::new(MemoryActionStore::new());
        let budget = crate::InflightBlobBudget::new(gang_types::NonZeroBytes::mib(16));
        let execution = ExecutionService::new(
            controller.clone(),
            Arc::clone(&actions),
            crate::Inliner::new(
                Arc::clone(&content),
                budget.clone(),
                4 * 1024 * 1024,
                Arc::clone(clock) as Arc<dyn gang_clock::Clock>,
                &opentelemetry::global::meter("test"),
            ),
            ExecutionServiceConfig {
                keepalive_interval: NonZeroDuration::from_secs(5),
                service_domain: crate::EngineConfig::default()
                    .with_public_endpoint(
                        &"https://execution.example.test:8443"
                            .parse()
                            .expect("public endpoint"),
                    )
                    .service_domain,
            },
        );
        let operations = execution.operations_service();
        TestHarness {
            controller,
            task,
            content,
            actions,
            budget,
            execution,
            operations,
        }
    }

    async fn drive_worker_ok(
        controller: &ControllerHandle,
        clock: &TestClock,
        worker: gang_scheduler::WorkerKey,
        attempt_id: AttemptId,
        stream: &mut futures::stream::BoxStream<
            'static,
            Result<gang_reapi::google::longrunning::Operation, tonic::Status>,
        >,
        result: ActionResult,
    ) {
        let exec_start = clock.wall();
        controller
            .worker_event(
                worker,
                WorkerEvent::Accept {
                    attempt_id: attempt_id.clone(),
                },
            )
            .await
            .expect("accept");
        let exec_op = stream
            .next()
            .await
            .expect("executing")
            .expect("ok executing");
        assert!(!exec_op.done);
        assert_eq!(
            decode_metadata(&exec_op).stage,
            execution_stage::Value::Executing as i32
        );

        clock.advance(Duration::from_secs(2));
        let exec_end = clock.wall();
        controller
            .worker_event(
                worker,
                WorkerEvent::Executed(WorkerExecuted {
                    attempt_id: attempt_id.clone(),
                    usage: AttemptUsage::default(),
                    termination: Termination::Exited,
                    side_channel_memory_failure: false,
                }),
            )
            .await
            .expect("executed");
        controller
            .worker_event_with_completion(
                worker,
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id,
                    status: CompletionStatus::Ok,
                    execution_timestamps: Some((exec_start, exec_end)),
                }),
                CompletionPayload {
                    result: Some(result),
                    exit_code: 0,
                    error: false,
                    ..CompletionPayload::default()
                },
            )
            .await
            .expect("completed");
    }

    async fn assert_disconnected_terminal(completion: Result<ActionResult, RpcStatus>) {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let mut worker = h
            .controller
            .register_worker(worker_reg("i-reconnect", 9))
            .await
            .expect("register");
        let (digest, _) = store_action_and_command(&h.content, &["build"], "x86-64", None, true);
        let mut stream = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&digest).expect("digest")),
                skip_cache_lookup: true,
                ..Default::default()
            }))
            .await
            .expect("execute")
            .into_inner();
        let name = stream
            .next()
            .await
            .expect("queued")
            .expect("operation")
            .name;
        drop(stream);
        // Client-lane FIFO makes this a barrier for the dropped Execute subscription.
        let watch = h
            .controller
            .watch(name.parse().expect("name"), None)
            .await
            .expect("watch")
            .expect("operation");
        watch.close().await;
        complete_disconnected(&h, &clock, &mut worker, &completion).await;
        let response = terminal_replays(&h, &name, digest).await;
        match completion {
            Ok(mut expected) => {
                expected
                    .execution_metadata
                    .as_mut()
                    .expect("metadata")
                    .queued_timestamp = Some(prost_types::Timestamp {
                    seconds: 1,
                    nanos: 0,
                });
                assert_eq!(response.result, Some(expected));
                assert_eq!(response.status, Some(super::ok_rpc_status()));
            }
            Err(status) => {
                assert_eq!(response.status, Some(status));
                assert!(response.result.is_none());
            }
        }
        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    async fn complete_disconnected(
        h: &TestHarness,
        clock: &TestClock,
        worker: &mut RegisteredWorker,
        completion: &Result<ActionResult, RpcStatus>,
    ) {
        let attempts = if matches!(completion, Err(status) if status.code == RpcCode::Unavailable as i32)
        {
            test_policy().actions.max_job_retries.get() + 1
        } else {
            1
        };
        for attempt in 1..=attempts {
            let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
                panic!("expected assignment");
            };
            let attempt_id: AttemptId = assign.attempt.parse().expect("attempt");
            h.controller
                .worker_event(
                    worker.key,
                    WorkerEvent::Accept {
                        attempt_id: attempt_id.clone(),
                    },
                )
                .await
                .expect("accept");
            h.controller
                .worker_event(
                    worker.key,
                    WorkerEvent::Executed(WorkerExecuted {
                        attempt_id: attempt_id.clone(),
                        usage: AttemptUsage::default(),
                        termination: Termination::Exited,
                        side_channel_memory_failure: false,
                    }),
                )
                .await
                .expect("executed");
            let status = match completion {
                Ok(_) => CompletionStatus::Ok,
                Err(status) if attempt < attempts => decode_worker_status(RpcStatus {
                    code: status.code,
                    message: "earlier transient failure".to_owned(),
                    details: Vec::new(),
                }),
                Err(status) => decode_worker_status(status.clone()),
            };
            h.controller
                .worker_event_with_completion(
                    worker.key,
                    WorkerEvent::Completed(WorkerCompleted {
                        attempt_id,
                        status,
                        execution_timestamps: Some((clock.wall(), clock.wall())),
                    }),
                    CompletionPayload {
                        result: completion.as_ref().ok().cloned(),
                        exit_code: 7,
                        error: completion.is_err(),
                        ..CompletionPayload::default()
                    },
                )
                .await
                .expect("completed");
        }
        // Worker-lane FIFO provides a deterministic barrier for every Completed event.
        let _barrier = h
            .controller
            .register_worker(worker_reg("i-barrier", 10))
            .await
            .expect("barrier");
        assert!(
            worker.outbound.try_recv().is_err(),
            "unexpected extra assignment"
        );
    }

    async fn terminal_replays(h: &TestHarness, name: &str, digest: Digest) -> ExecuteResponse {
        let mut replay = h
            .execution
            .wait_execution(Request::new(WaitExecutionRequest {
                name: name.to_owned(),
            }))
            .await
            .expect("wait execution")
            .into_inner();
        let waited = replay.next().await.expect("terminal").expect("operation");
        let got = h
            .operations
            .get_operation(Request::new(GetOperationRequest {
                name: name.to_owned(),
            }))
            .await
            .expect("get operation")
            .into_inner();
        assert!(waited.done);
        assert!(got.done);
        assert_eq!(waited, got);
        assert_eq!(
            decode_metadata(&got).action_digest,
            Some(to_proto(&digest).expect("digest"))
        );
        let response = decode_response(&got);
        assert!(replay.next().await.is_none());
        response
    }

    #[tokio::test(flavor = "current_thread")]
    async fn disconnected_execute_retains_complete_success() {
        assert_disconnected_terminal(Ok(ActionResult {
            exit_code: 7,
            stdout_raw: RawBytes::from_static(b"stdout"),
            output_files: vec![OutputFile {
                path: "out/object".to_owned(),
                digest: Some(to_proto(&Digest::from_bytes(b"output")).expect("digest")),
                is_executable: true,
                ..Default::default()
            }],
            execution_metadata: Some(ExecutedActionMetadata::default()),
            ..Default::default()
        }))
        .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn disconnected_execute_retains_unavailable_after_retries() {
        let mut status = worker_error(RpcCode::Unavailable);
        status.details.push(crate::any::pack(&RetryInfo {
            retry_delay: Some(prost_types::Duration {
                seconds: 2,
                nanos: 0,
            }),
        }));
        assert_disconnected_terminal(Err(status)).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn disconnected_execute_does_not_retry_permanent_statuses() {
        for code in [
            RpcCode::DataLoss,
            RpcCode::FailedPrecondition,
            RpcCode::InvalidArgument,
            RpcCode::OutOfRange,
            RpcCode::Unimplemented,
        ] {
            assert_disconnected_terminal(Err(worker_error(code))).await;
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn legacy_internal_and_deadline_statuses_still_retry() {
        for code in [RpcCode::Internal, RpcCode::DeadlineExceeded] {
            assert_completion_requeues(worker_error(code), false).await;
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn disk_shortage_places_retry_on_another_worker() {
        assert_completion_requeues(CapacityFailure::DiskShortage.status(), true).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn vfs_lease_budget_allows_immediate_worker_reuse() {
        assert_completion_requeues(CapacityFailure::VfsLeaseBudget.status(), false).await;
    }

    async fn assert_completion_requeues(status: RpcStatus, expect_disk_hold: bool) {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let mut first = h
            .controller
            .register_worker(worker_reg("i-first", 1))
            .await
            .expect("worker");
        let (digest, _) = store_action_and_command(&h.content, &["true"], "x86-64", None, true);
        let mut stream = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&digest).expect("digest")),
                ..Default::default()
            }))
            .await
            .expect("execute")
            .into_inner();
        let _ = stream.next().await.expect("queued").expect("operation");
        let Some(WorkerOutbound::Assign(assign)) = first.outbound.recv().await else {
            panic!("expected first assignment");
        };
        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt");
        h.controller
            .worker_event(
                first.key,
                WorkerEvent::Accept {
                    attempt_id: attempt_id.clone(),
                },
            )
            .await
            .expect("accept");
        h.controller
            .worker_event(
                first.key,
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id,
                    status: decode_worker_status(status),
                    execution_timestamps: None,
                }),
            )
            .await
            .expect("complete");
        let mut second = h
            .controller
            .register_worker(worker_reg("i-second", 2))
            .await
            .expect("worker barrier");
        if expect_disk_hold {
            let _barrier = h
                .controller
                .register_worker(worker_reg("i-barrier", 3))
                .await
                .expect("assignment barrier");
            assert!(
                first.outbound.try_recv().is_err(),
                "disk hold must prevent immediate reuse"
            );
            assert!(
                matches!(second.outbound.try_recv(), Ok(WorkerOutbound::Assign(_))),
                "replacement worker must receive the disk-shortage retry"
            );
        } else {
            assert!(
                matches!(first.outbound.try_recv(), Ok(WorkerOutbound::Assign(_))),
                "retry without a disk hold must immediately reuse the first worker"
            );
        }
        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    fn worker_error(code: RpcCode) -> RpcStatus {
        RpcStatus {
            code: code as i32,
            message: "worker could not complete the attempt".to_owned(),
            details: vec![crate::any::pack(&ErrorInfo {
                reason: "ATTEMPT_FAILED".to_owned(),
                domain: "gang".to_owned(),
                ..ErrorInfo::default()
            })],
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn metadata_stream_limit_checks_actual_bytes_and_declared_size() {
        for declared_size in [1, 4 * 1024 * 1024 + 1] {
            let blob = BlobStream {
                size: declared_size,
                chunks: Box::pin(futures::stream::iter([
                    Ok(RawBytes::from(vec![0; 4 * 1024 * 1024])),
                    Ok(RawBytes::from_static(b"overflow")),
                ])),
            };
            let error = super::collect_metadata_blob(blob, "command")
                .await
                .expect_err("oversized stream");
            assert_eq!(error.code(), Code::ResourceExhausted);
        }
        let bytes = RawBytes::from(vec![0; 4 * 1024 * 1024]);
        let read = super::collect_metadata_blob(BlobStream::from_bytes(bytes.clone()), "action")
            .await
            .expect("exactly at limit");
        assert_eq!(read, bytes);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn oversized_action_and_command_digests_are_rejected_before_read() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let oversized = Digest::new([1; 32], 4 * 1024 * 1024 + 1);
        for kind in ["action", "command"] {
            h.content.reset_calls();
            let action_digest = if kind == "action" {
                oversized
            } else {
                h.content.insert(RawBytes::from(
                    Action {
                        command_digest: Some(to_proto(&oversized).expect("digest")),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                ))
            };
            let error = h
                .execution
                .execute(Request::new(ExecuteRequest {
                    action_digest: Some(to_proto(&action_digest).expect("digest")),
                    skip_cache_lookup: true,
                    ..Default::default()
                }))
                .await
                .err()
                .expect("oversized metadata rejected");
            assert_eq!(error.code(), Code::InvalidArgument, "{kind}");
            assert_eq!(
                h.content.read_calls(),
                usize::from(kind == "command"),
                "oversized {kind} must not be read"
            );
        }
        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn action_cache_hit_short_circuits_without_dispatch() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let mut worker = h
            .controller
            .register_worker(worker_reg("i-cache", 1))
            .await
            .expect("register");

        let (action_digest, _) =
            store_action_and_command(&h.content, &["echo", "hi"], "x86-64", None, false);
        let cached = ActionResult {
            exit_code: 0,
            stdout_raw: RawBytes::from_static(b"cached-stdout"),
            ..Default::default()
        };
        h.actions.insert(action_digest, cached.encode_to_vec());

        // Remove Action from CAS to prove AC hit does not touch CAS or dispatch to workers.
        let _ = h.content.remove(action_digest);

        let mut hit_stream = h
            .execution
            .execute(Request::new(ExecuteRequest {
                instance_name: String::new(),
                skip_cache_lookup: false,
                action_digest: Some(to_proto(&action_digest).expect("digest")),
                digest_function: digest_function::Value::Sha256 as i32,
                ..Default::default()
            }))
            .await
            .expect("ac hit")
            .into_inner();

        let hit_op = hit_stream.next().await.expect("single op").expect("ok op");
        assert!(hit_op.done);
        let meta = decode_metadata(&hit_op);
        assert_eq!(meta.stage, execution_stage::Value::Completed as i32);
        assert_eq!(
            meta.action_digest,
            Some(to_proto(&action_digest).expect("digest"))
        );
        let resp = decode_response(&hit_op);
        assert!(resp.cached_result);
        assert_eq!(resp.result, Some(cached));
        assert_eq!(
            resp.status.as_ref().map(|s| s.code),
            Some(RpcCode::Ok as i32)
        );
        assert!(hit_stream.next().await.is_none(), "stream must end");
        assert!(
            worker.outbound.try_recv().is_err(),
            "AC hit must not dispatch to workers"
        );

        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    /// A cached result whose file, stdout and stderr are in the store, and what a client may ask.
    fn stored_outputs(h: &TestHarness) -> ActionResult {
        let file = h
            .content
            .insert(RawBytes::from_static(b"deps of the object"));
        let stdout = h.content.insert(RawBytes::from_static(b"compiler output"));
        ActionResult {
            output_files: vec![OutputFile {
                path: "out/object.d".to_owned(),
                digest: Some(to_proto(&file).expect("digest")),
                ..Default::default()
            }],
            stdout_digest: Some(to_proto(&stdout).expect("digest")),
            ..Default::default()
        }
    }

    fn asking(digest: Digest, stdout: bool, files: &[&str]) -> Request<ExecuteRequest> {
        Request::new(ExecuteRequest {
            action_digest: Some(to_proto(&digest).expect("digest")),
            inline_stdout: stdout,
            inline_output_files: files.iter().map(|path| (*path).to_owned()).collect(),
            ..Default::default()
        })
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_cache_hit_carries_the_output_bytes_the_request_asked_for() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let (action_digest, _) =
            store_action_and_command(&h.content, &["compile"], "x86-64", None, false);
        let stored = stored_outputs(&h);
        h.actions.insert(action_digest, stored.encode_to_vec());

        let mut asked = h
            .execution
            .execute(asking(action_digest, true, &["out/object.d"]))
            .await
            .expect("hit")
            .into_inner();
        let result = decode_response(&asked.next().await.expect("op").expect("ok"))
            .result
            .expect("result");
        let mut plain = h
            .execution
            .execute(asking(action_digest, false, &[]))
            .await
            .expect("hit")
            .into_inner();
        let unasked = decode_response(&plain.next().await.expect("op").expect("ok"))
            .result
            .expect("result");

        assert_eq!(
            result.output_files[0].contents,
            RawBytes::from_static(b"deps of the object")
        );
        assert_eq!(result.stdout_raw, RawBytes::from_static(b"compiler output"));
        assert_eq!(result.output_files[0].digest, stored.output_files[0].digest);
        assert_eq!(
            unasked, stored,
            "the same hit without the hints is the stored result"
        );

        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    /// An action running on `worker` for the client that made `request`: the client's stream, past
    /// its queued item, the operation's name and the attempt.
    async fn running(
        h: &TestHarness,
        worker: &mut RegisteredWorker,
        request: Request<ExecuteRequest>,
    ) -> (OperationStream, String, AttemptId) {
        let mut stream = h
            .execution
            .execute(request)
            .await
            .expect("execute")
            .into_inner();
        let name = stream.next().await.expect("queued").expect("ok").name;
        let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
            panic!("expected Assign");
        };
        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt");
        h.controller
            .worker_event(
                worker.key,
                WorkerEvent::Accept {
                    attempt_id: attempt_id.clone(),
                },
            )
            .await
            .expect("accept");
        (stream, name, attempt_id)
    }

    /// The first item of `stream` that is done.
    async fn until_done(
        stream: &mut OperationStream,
    ) -> gang_reapi::google::longrunning::Operation {
        loop {
            let item = stream.next().await.expect("an item").expect("ok");
            if item.done {
                return item;
            }
        }
    }

    fn result_of(operation: &gang_reapi::google::longrunning::Operation) -> ActionResult {
        decode_response(operation).result.expect("result")
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_completed_execution_carries_the_output_bytes_only_to_the_client_that_asked() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let mut worker = h
            .controller
            .register_worker(worker_reg("i-inline", 14))
            .await
            .expect("register");
        let (digest, _) = store_action_and_command(&h.content, &["compile"], "x86-64", None, false);
        let clean = stored_outputs(&h);
        // What a worker reports, with bytes of its own in the fields that have a digest.
        let mut produced = clean.clone();
        produced.output_files[0].contents = RawBytes::from_static(b"poison");
        produced.stdout_raw = RawBytes::from_static(b"poison");
        let (mut asker, name, attempt_id) =
            running(&h, &mut worker, asking(digest, true, &["out/object.d"])).await;
        let mut other = h
            .execution
            .execute(asking(digest, false, &[]))
            .await
            .expect("other")
            .into_inner();
        other.next().await.expect("joined").expect("ok");

        complete_with(&h, worker.key, &attempt_id, produced).await;

        let with_bytes = result_of(&until_done(&mut asker).await);
        let without = result_of(&until_done(&mut other).await);
        assert_eq!(
            with_bytes.output_files[0].contents,
            RawBytes::from_static(b"deps of the object")
        );
        assert_eq!(
            with_bytes.stdout_raw,
            RawBytes::from_static(b"compiler output")
        );
        assert_eq!(
            without, clean,
            "a client that did not ask gets the digests only, and not what a worker wrote"
        );
        let replayed = terminal_replays(&h, &name, digest)
            .await
            .result
            .expect("result");
        assert_eq!(replayed, clean, "a WaitExecution has no hints to honour");

        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_bytes_inlined_in_an_execute_stay_charged_until_its_stream_is_dropped() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let capacity = h.budget.capacity();
        let (hit, _) = store_action_and_command(&h.content, &["hit"], "x86-64", None, false);
        h.actions.insert(hit, stored_outputs(&h).encode_to_vec());

        let mut cached = h
            .execution
            .execute(asking(hit, true, &["out/object.d"]))
            .await
            .expect("hit")
            .into_inner();
        let operation = cached.next().await.expect("op").expect("ok");
        assert!(
            h.budget.available() < capacity,
            "a cache hit's bytes are charged after the item was handed over"
        );
        assert!(cached.next().await.is_none());
        assert!(
            h.budget.available() < capacity,
            "and while the stream is alive, though it has ended: tonic drops it when the body is done"
        );
        drop(cached);
        assert_eq!(h.budget.available(), capacity);
        drop(operation);

        let mut worker = h
            .controller
            .register_worker(worker_reg("i-charged", 15))
            .await
            .expect("register");
        let (miss, _) = store_action_and_command(&h.content, &["run"], "x86-64", None, false);
        let (mut running_stream, _, attempt_id) =
            running(&h, &mut worker, asking(miss, true, &["out/object.d"])).await;
        complete_with(&h, worker.key, &attempt_id, stored_outputs(&h)).await;
        let done = until_done(&mut running_stream).await;
        assert!(h.budget.available() < capacity, "a completion's bytes too");
        drop(done);
        drop(running_stream);
        assert_eq!(h.budget.available(), capacity);

        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_execute_does_not_wait_for_a_slow_store_past_the_deadline() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let stored = stored_outputs(&h);
        let slow_blobs: Vec<Digest> = [
            stored.output_files[0].digest.as_ref(),
            stored.stdout_digest.as_ref(),
        ]
        .into_iter()
        .flatten()
        .map(|digest| gang_reapi::from_proto(digest).expect("digest"))
        .collect();
        let hold = h.content.hold_reads(slow_blobs);

        // A cache hit.
        let (hit, _) = store_action_and_command(&h.content, &["hit"], "x86-64", None, false);
        h.actions.insert(hit, stored.encode_to_vec());
        let attempt = h.execution.execute(asking(hit, true, &["out/object.d"]));
        tokio::pin!(attempt);
        while h.content.read_calls() < 2 {
            assert!(futures::poll!(&mut attempt).is_pending());
            tokio::task::yield_now().await;
        }
        clock.advance(crate::reapi_inline::INLINE_DEADLINE);
        let mut cached = attempt.await.expect("hit").into_inner();
        assert_eq!(
            result_of(&cached.next().await.expect("op").expect("ok")),
            stored,
            "the hit as stored: digests, no bytes"
        );

        // A completion.
        let mut worker = h
            .controller
            .register_worker(worker_reg("i-slow", 16))
            .await
            .expect("register");
        let (miss, _) = store_action_and_command(&h.content, &["run"], "x86-64", None, false);
        let (mut stream, _, attempt_id) =
            running(&h, &mut worker, asking(miss, true, &["out/object.d"])).await;
        let before = h.content.read_calls();
        complete_with(&h, worker.key, &attempt_id, stored.clone()).await;
        let done = until_done(&mut stream);
        tokio::pin!(done);
        while h.content.read_calls() < before + 2 {
            assert!(futures::poll!(&mut done).is_pending());
            tokio::task::yield_now().await;
        }
        clock.advance(crate::reapi_inline::INLINE_DEADLINE);
        assert_eq!(result_of(&done.await), stored);

        hold.release();
        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn skip_cache_lookup_bypasses_hit_and_streams_full_lifecycle() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let mut worker = h
            .controller
            .register_worker(worker_reg("i-bypass", 1))
            .await
            .expect("register");

        let (action_digest, _) =
            store_action_and_command(&h.content, &["echo", "hi"], "x86-64", None, false);
        h.actions.insert(
            action_digest,
            ActionResult {
                exit_code: 0,
                stdout_raw: RawBytes::from_static(b"cached"),
                ..Default::default()
            }
            .encode_to_vec(),
        );

        let mut bypass_stream = h
            .execution
            .execute(Request::new(ExecuteRequest {
                instance_name: "tenant".to_owned(),
                skip_cache_lookup: true,
                action_digest: Some(to_proto(&action_digest).expect("digest")),
                digest_function: digest_function::Value::Sha256 as i32,
                ..Default::default()
            }))
            .await
            .expect("skip cache")
            .into_inner();

        let queued_op = bypass_stream
            .next()
            .await
            .expect("queued")
            .expect("ok queued");
        assert!(!queued_op.done);
        assert!(queued_op.name.starts_with("tenant/operations/"));
        assert_eq!(
            decode_metadata(&queued_op).stage,
            execution_stage::Value::Queued as i32
        );

        let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
            panic!("expected Assign after skip_cache_lookup");
        };
        assert!(assign.skip_cache_lookup);
        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt");

        let fresh_result = ActionResult {
            exit_code: 0,
            stdout_raw: RawBytes::from_static(b"fresh-stdout"),
            ..Default::default()
        };
        drive_worker_ok(
            &h.controller,
            &clock,
            worker.key,
            attempt_id,
            &mut bypass_stream,
            fresh_result.clone(),
        )
        .await;

        let done_op = bypass_stream
            .next()
            .await
            .expect("completed")
            .expect("ok completed");
        assert!(done_op.done);
        assert_eq!(
            decode_metadata(&done_op).stage,
            execution_stage::Value::Completed as i32
        );
        let done_resp = decode_response(&done_op);
        assert!(!done_resp.cached_result);
        assert_eq!(done_resp.result, Some(fresh_result));
        assert!(bypass_stream.next().await.is_none());

        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn incomplete_cached_result_is_executed() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let mut worker = h
            .controller
            .register_worker(worker_reg("i-missing-output", 1))
            .await
            .expect("register");
        let (action, _) = store_action_and_command(&h.content, &["true"], "x86-64", None, false);
        let missing = Digest::from_bytes(b"evicted output");
        h.actions.insert(
            action,
            ActionResult {
                stdout_digest: Some(to_proto(&missing).expect("digest")),
                ..Default::default()
            }
            .encode_to_vec(),
        );
        let mut stream = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&action).expect("action")),
                ..Default::default()
            }))
            .await
            .expect("execute")
            .into_inner();
        let queued = stream.next().await.expect("queued").expect("operation");
        assert!(!queued.done);
        assert!(matches!(
            worker.outbound.recv().await,
            Some(WorkerOutbound::Assign(_))
        ));
        drop(stream);
        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_missing_blobs_finish_execute_with_rich_status() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let mut worker = h
            .controller
            .register_worker(worker_reg("i-missing-blob", 1))
            .await
            .expect("register");
        let (action, _) = store_action_and_command(&h.content, &["true"], "x86-64", None, false);
        let mut stream = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&action).expect("action")),
                ..Default::default()
            }))
            .await
            .expect("execute")
            .into_inner();
        let _ = stream.next().await.expect("queued").expect("operation");
        let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
            panic!("expected assignment");
        };
        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt");
        h.controller
            .worker_event(
                worker.key,
                WorkerEvent::Accept {
                    attempt_id: attempt_id.clone(),
                },
            )
            .await
            .expect("accept");
        let missing = Digest::from_bytes(b"missing directory");
        h.controller
            .worker_event_with_completion(
                worker.key,
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id,
                    status: decode_worker_status(gang_reapi::missing_blobs_rpc_status(
                        &[missing],
                        "missing",
                    )),
                    execution_timestamps: None,
                }),
                CompletionPayload {
                    result: None,
                    exit_code: 0,
                    error: true,
                    ..CompletionPayload::default()
                },
            )
            .await
            .expect("complete");
        let terminal = loop {
            let operation = stream.next().await.expect("operation").expect("ok");
            if operation.done {
                break operation;
            }
        };
        let response = decode_response(&terminal);
        let status = response.status.expect("status");
        assert_eq!(status.code, RpcCode::FailedPrecondition as i32);
        assert_eq!(gang_reapi::extract_missing_blobs(&status), vec![missing]);
        assert_eq!(status.message, "missing");
        let error_info = status
            .details
            .iter()
            .find(|detail| detail.type_url == "type.googleapis.com/google.rpc.ErrorInfo")
            .expect("ErrorInfo");
        let error_info = ErrorInfo::decode(error_info.value.as_slice()).expect("decode ErrorInfo");
        assert_eq!(error_info.reason, "WORKER_FAILED_PRECONDITION");
        assert_eq!(error_info.domain, "execution.example.test");
        assert!(worker.outbound.try_recv().is_err());
        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn missing_action_or_command_returns_failed_precondition() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);

        // 1. Missing Action in CAS -> FAILED_PRECONDITION.
        let missing_action = Digest::from_bytes(b"missing-action");
        let err = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&missing_action).expect("digest")),
                ..Default::default()
            }))
            .await
            .err()
            .expect("missing action error");
        assert_eq!(err.code(), Code::FailedPrecondition);
        let status = gang_reapi::google::rpc::Status::decode(err.details()).expect("rich status");
        assert_eq!(
            gang_reapi::extract_missing_blobs(&status),
            vec![missing_action]
        );

        // 2. Action present, Command missing in CAS -> FAILED_PRECONDITION.
        let (action_with_missing_cmd, cmd_digest) =
            store_action_and_command(&h.content, &["true"], "x86-64", None, false);
        let _ = h.content.remove(cmd_digest);
        let err = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&action_with_missing_cmd).expect("digest")),
                ..Default::default()
            }))
            .await
            .err()
            .expect("missing command error");
        assert_eq!(err.code(), Code::FailedPrecondition);
        let status = gang_reapi::google::rpc::Status::decode(err.details()).expect("rich status");
        assert_eq!(gang_reapi::extract_missing_blobs(&status), vec![cmd_digest]);

        // 3. Malformed Action protobuf -> INVALID_ARGUMENT.
        let corrupt_action = h.content.insert(RawBytes::from_static(&[0xff, 0xff, 0xff]));
        let err = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&corrupt_action).expect("digest")),
                ..Default::default()
            }))
            .await
            .err()
            .expect("corrupt action error");
        assert_eq!(err.code(), Code::InvalidArgument);

        // 4. Malformed action_digest -> INVALID_ARGUMENT.
        let err = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(gang_reapi::build::bazel::remote::execution::v2::Digest {
                    hash: "bad".to_owned(),
                    size_bytes: 1,
                }),
                ..Default::default()
            }))
            .await
            .err()
            .expect("malformed digest error");
        assert_eq!(err.code(), Code::InvalidArgument);

        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn execute_stream_emits_keepalive_on_interval() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(5_000)));
        let h = setup_service(&clock, None);
        let (action, _) = store_action_and_command(&h.content, &["wait"], "x86-64", None, false);
        let mut stream = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&action).expect("digest")),
                ..Default::default()
            }))
            .await
            .expect("admitted")
            .into_inner();

        let queued = stream.next().await.expect("queued").expect("ok");
        assert_eq!(
            decode_metadata(&queued).stage,
            execution_stage::Value::Queued as i32
        );

        let next_fut = stream.next();
        tokio::pin!(next_fut);
        assert!(futures::poll!(&mut next_fut).is_pending());

        clock.advance(Duration::from_secs(5));
        let keepalive = next_fut
            .await
            .expect("keepalive frame")
            .expect("ok keepalive");
        assert!(!keepalive.done);
        assert_eq!(
            decode_metadata(&keepalive).stage,
            execution_stage::Value::Queued as i32
        );

        drop(stream);
        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    async fn assert_dispatch_wait_observed(observations: &mut gang_spi::Observations) {
        let Some(Observation::Queued(wait)) = observations
            .next()
            .await
            .expect("queue wait")
            .into_observation()
        else {
            panic!("expected the queue wait before the execution");
        };
        assert_eq!(wait.end, gang_spi::QueueEnd::Dispatched);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn execute_extracts_metadata_gate_priority_and_negative_priority() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(5_000)));
        let (sink, mut observations) =
            ObservationSink::channel(NonZeroUsize::new(8).expect("8"), NonZeroUsize::MIN);
        let h = setup_service(&clock, Some(sink));

        let (low_action, _) =
            store_action_and_command(&h.content, &["low"], "x86-64", Some(15), true);
        let mut low_stream = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&low_action).expect("digest")),
                execution_policy: Some(ExecutionPolicy { priority: -10 }),
                ..Default::default()
            }))
            .await
            .expect("negative priority admitted")
            .into_inner();
        let low_queued = low_stream.next().await.expect("low queued").expect("ok");

        let (gate_action, _) =
            store_action_and_command(&h.content, &["gate"], "x86-64", Some(42), false);
        let mut gate_req = Request::new(ExecuteRequest {
            action_digest: Some(to_proto(&gate_action).expect("digest")),
            execution_policy: Some(ExecutionPolicy { priority: 250 }),
            ..Default::default()
        });
        let identity = Arc::new(Identity::new(
            ProviderName::try_new("github-actions").expect("provider"),
            Principal::try_new("alice").expect("principal"),
        ));
        gate_req.extensions_mut().insert(Authenticated {
            identity,
            valid_until: None,
        });
        let req_meta = RequestMetadata {
            tool_invocation_id: "inv-42".to_owned(),
            target_id: "//pkg:gate_bin".to_owned(),
            action_mnemonic: "Rustc".to_owned(),
            tool_details: Some(ToolDetails {
                tool_name: "bazel".to_owned(),
                tool_version: "8.0.0".to_owned(),
            }),
            ..Default::default()
        };
        gate_req.metadata_mut().insert_bin(
            REQUEST_METADATA_HEADER,
            MetadataValue::from_bytes(&req_meta.encode_to_vec()),
        );

        let mut gate_stream = h
            .execution
            .execute(gate_req)
            .await
            .expect("gate admitted")
            .into_inner();
        let gate_queued = gate_stream.next().await.expect("gate queued").expect("ok");

        // Worker with max_inflight = 1 dispatches gate (250) BEFORE low (-10).
        let mut reg = worker_reg("i-prio", 2);
        reg.max_inflight = Some(NonZeroU32::new(1).expect("1"));
        let mut worker = h.controller.register_worker(reg).await.expect("register");

        let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
            panic!("expected Assign");
        };
        assert_eq!(assign.operation, gate_queued.name);
        assert_eq!(
            assign.cpu_weight,
            CpuWeight::for_priority_and_millicores(250, 2_000).get()
        );
        assert_eq!(assign.target, "//pkg:gate_bin");
        assert_eq!(assign.mnemonic, "Rustc");
        assert_eq!(assign.timeout.as_ref().map(|d| d.seconds), Some(42));
        assert!(!assign.do_not_cache);

        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt");
        drive_worker_ok(
            &h.controller,
            &clock,
            worker.key,
            attempt_id,
            &mut gate_stream,
            ActionResult {
                exit_code: 0,
                ..Default::default()
            },
        )
        .await;
        assert!(gate_stream.next().await.expect("done").expect("ok").done);

        assert_dispatch_wait_observed(&mut observations).await;
        let delivery = observations.next().await.expect("observation");
        let Some(Observation::Executed(obs)) = delivery.into_observation() else {
            panic!("expected Executed observation");
        };
        assert_eq!(obs.origin.build.invocation.as_str(), "inv-42");

        let Some(WorkerOutbound::Assign(low_assign)) = worker.outbound.recv().await else {
            panic!("expected low Assign");
        };
        assert_eq!(low_assign.operation, low_queued.name);
        assert!(low_assign.do_not_cache);
        assert_eq!(low_assign.timeout.as_ref().map(|d| d.seconds), Some(15));

        drop(low_stream);
        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn wait_execution_follows_active_operation_and_rejects_unknown() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let mut worker = h
            .controller
            .register_worker(worker_reg("i-wait", 3))
            .await
            .expect("register");

        let wait_missing = h
            .execution
            .wait_execution(Request::new(WaitExecutionRequest {
                name: "operations/unknown".to_owned(),
            }))
            .await
            .err()
            .expect("wait missing");
        assert_eq!(wait_missing.code(), Code::NotFound);

        let (digest, _) = store_action_and_command(&h.content, &["run1"], "x86-64", None, false);
        let mut exec_stream = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&digest).expect("digest")),
                ..Default::default()
            }))
            .await
            .expect("execute")
            .into_inner();
        let op_init = exec_stream.next().await.expect("init").expect("ok");
        let op_name = op_init.name.clone();

        let mut wait_stream = h
            .execution
            .wait_execution(Request::new(WaitExecutionRequest {
                name: op_name.clone(),
            }))
            .await
            .expect("wait execution")
            .into_inner();
        let wait_init = wait_stream.next().await.expect("wait init").expect("ok");
        assert_eq!(wait_init.name, op_name);
        assert!(!wait_init.done);
        assert_eq!(
            decode_metadata(&wait_init).action_digest,
            Some(to_proto(&digest).expect("digest"))
        );

        let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
            panic!("expected Assign");
        };
        let attempt: AttemptId = assign.attempt.parse().expect("attempt");
        let result = ActionResult {
            exit_code: 0,
            stdout_raw: RawBytes::from_static(b"done-1"),
            ..Default::default()
        };
        drive_worker_ok(
            &h.controller,
            &clock,
            worker.key,
            attempt,
            &mut wait_stream,
            result.clone(),
        )
        .await;

        let wait_done = wait_stream.next().await.expect("wait done").expect("ok");
        assert!(wait_done.done);
        assert_eq!(decode_response(&wait_done).result, Some(result.clone()));
        assert!(wait_stream.next().await.is_none());

        // GetOperation after completion preserves action_digest and ActionResult.
        let get_done = h
            .operations
            .get_operation(Request::new(GetOperationRequest { name: op_name }))
            .await
            .expect("get done")
            .into_inner();
        assert!(get_done.done);
        assert_eq!(decode_response(&get_done).result, Some(result));
        assert_eq!(
            decode_metadata(&get_done).action_digest,
            Some(to_proto(&digest).expect("digest"))
        );

        drop(exec_stream);
        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn operations_unimplemented_methods_return_unimplemented() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);

        assert_eq!(
            h.operations
                .list_operations(Request::new(ListOperationsRequest::default()))
                .await
                .expect_err("list")
                .code(),
            Code::Unimplemented
        );
        assert_eq!(
            h.operations
                .delete_operation(Request::new(DeleteOperationRequest {
                    name: "operations/any".to_owned(),
                }))
                .await
                .expect_err("delete")
                .code(),
            Code::Unimplemented
        );
        assert_eq!(
            h.operations
                .wait_operation(Request::new(WaitOperationRequest {
                    name: "operations/any".to_owned(),
                    ..Default::default()
                }))
                .await
                .expect_err("wait")
                .code(),
            Code::Unimplemented
        );

        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn operations_service_handles_get_and_cancel() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let mut worker = h
            .controller
            .register_worker(worker_reg("i-ops", 5))
            .await
            .expect("register");

        assert_eq!(
            h.operations
                .get_operation(Request::new(GetOperationRequest {
                    name: "operations/unknown".to_owned(),
                }))
                .await
                .expect_err("get missing")
                .code(),
            Code::NotFound
        );
        assert_eq!(
            h.operations
                .cancel_operation(Request::new(CancelOperationRequest {
                    name: "operations/unknown".to_owned(),
                }))
                .await
                .expect_err("cancel missing")
                .code(),
            Code::NotFound
        );

        let (digest, _) = store_action_and_command(&h.content, &["run2"], "x86-64", None, false);
        let mut stream = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&digest).expect("digest")),
                ..Default::default()
            }))
            .await
            .expect("execute")
            .into_inner();
        let op_name = stream.next().await.expect("init").expect("ok").name;

        let snap = h
            .operations
            .get_operation(Request::new(GetOperationRequest {
                name: op_name.clone(),
            }))
            .await
            .expect("get operation")
            .into_inner();
        assert!(!snap.done);
        assert_eq!(snap.name, op_name);

        let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
            panic!("expected Assign");
        };
        let attempt: AttemptId = assign.attempt.parse().expect("attempt");
        h.controller
            .worker_event(
                worker.key,
                WorkerEvent::Accept {
                    attempt_id: attempt,
                },
            )
            .await
            .expect("accept");
        let _ = stream.next().await.expect("exec").expect("ok");

        h.operations
            .cancel_operation(Request::new(CancelOperationRequest { name: op_name }))
            .await
            .expect("cancel op");

        let kill = worker.outbound.recv().await.expect("kill");
        assert!(matches!(
            kill,
            WorkerOutbound::Kill(proto::Kill { attempt, reason })
                if attempt == assign.attempt && reason == proto::KillReason::Cancelled as i32
        ));

        let cancelled_op = stream.next().await.expect("cancelled").expect("ok");
        assert!(cancelled_op.done);
        match cancelled_op.result {
            Some(operation::Result::Error(status)) => {
                assert_eq!(status.code, RpcCode::Cancelled as i32);
            }
            other => panic!("expected Error(Cancelled), got {other:?}"),
        }

        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    type OperationStream = futures::stream::BoxStream<
        'static,
        Result<gang_reapi::google::longrunning::Operation, tonic::Status>,
    >;

    /// How an action that three streams watch ends.
    #[derive(Clone, Copy, Debug)]
    enum Ending {
        Completed,
        Cancelled,
        DeadlineExceeded,
    }

    impl Ending {
        /// The `google.rpc.Code` every stream must report.
        fn code(self) -> RpcCode {
            match self {
                Self::Completed => RpcCode::Ok,
                Self::Cancelled => RpcCode::Cancelled,
                Self::DeadlineExceeded => RpcCode::DeadlineExceeded,
            }
        }
    }

    /// The code a finished operation carries, whether as an `ExecuteResponse` status or as an
    /// operation error.
    fn terminal_code(op: &gang_reapi::google::longrunning::Operation) -> i32 {
        match op.result.as_ref().expect("a done operation has a result") {
            operation::Result::Response(_) => decode_response(op).status.expect("status").code,
            operation::Result::Error(status) => status.code,
        }
    }

    /// Drains `stream` to its end under a hard deadline and returns what it yielded.
    ///
    /// The runtime clock is paused, so a stream that never ends fails here deterministically
    /// instead of hanging.
    async fn drain_to_end(
        stream: &mut OperationStream,
    ) -> Vec<gang_reapi::google::longrunning::Operation> {
        let drained = tokio::time::timeout(Duration::from_hours(1), async {
            let mut items = Vec::new();
            while let Some(item) = stream.next().await {
                items.push(item.expect("an ok operation"));
            }
            items
        })
        .await;
        drained.expect("the stream must end after its terminal operation")
    }

    fn executed(attempt_id: &AttemptId, termination: Termination) -> WorkerEvent {
        WorkerEvent::Executed(WorkerExecuted {
            attempt_id: attempt_id.clone(),
            usage: AttemptUsage::default(),
            termination,
            side_channel_memory_failure: false,
        })
    }

    /// Reports an accepted attempt executed and completed successfully.
    async fn complete_ok(h: &TestHarness, worker: gang_scheduler::WorkerKey, attempt: &AttemptId) {
        complete_with(h, worker, attempt, ActionResult::default()).await;
    }

    /// Reports an accepted attempt executed and completed successfully with `result`.
    async fn complete_with(
        h: &TestHarness,
        worker: gang_scheduler::WorkerKey,
        attempt: &AttemptId,
        result: ActionResult,
    ) {
        h.controller
            .worker_event(worker, executed(attempt, Termination::Exited))
            .await
            .expect("executed");
        h.controller
            .worker_event_with_completion(
                worker,
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id: attempt.clone(),
                    status: CompletionStatus::Ok,
                    execution_timestamps: None,
                }),
                CompletionPayload {
                    result: Some(result),
                    exit_code: 0,
                    error: false,
                    ..CompletionPayload::default()
                },
            )
            .await
            .expect("completed");
    }

    /// Two `Execute` calls for one action join one operation, and a `WaitExecution` attaches to
    /// it. However the operation ends, each of the three streams reports the same terminal
    /// status as its last item and then ends.
    async fn assert_every_stream_ends(ending: Ending) {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let mut worker = h
            .controller
            .register_worker(worker_reg("i-join", 11))
            .await
            .expect("register");
        let (digest, _) =
            store_action_and_command(&h.content, &["join"], "x86-64", Some(900), false);
        let request = || {
            Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&digest).expect("digest")),
                ..Default::default()
            })
        };
        let mut first = h
            .execution
            .execute(request())
            .await
            .expect("first")
            .into_inner();
        let name = first.next().await.expect("queued").expect("ok").name;
        let mut second = h
            .execution
            .execute(request())
            .await
            .expect("second")
            .into_inner();
        let joined = second.next().await.expect("joined").expect("ok");
        assert_eq!(joined.name, name, "the second Execute joins the operation");
        let mut waiter = h
            .execution
            .wait_execution(Request::new(WaitExecutionRequest { name: name.clone() }))
            .await
            .expect("wait")
            .into_inner();
        waiter.next().await.expect("attached").expect("ok");

        let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
            panic!("expected Assign");
        };
        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt");
        h.controller
            .worker_event(
                worker.key,
                WorkerEvent::Accept {
                    attempt_id: attempt_id.clone(),
                },
            )
            .await
            .expect("accept");
        match ending {
            Ending::Completed => complete_ok(&h, worker.key, &attempt_id).await,
            Ending::Cancelled => h
                .operations
                .cancel_operation(Request::new(CancelOperationRequest { name: name.clone() }))
                .await
                .map(|_| ())
                .expect("cancel"),
            Ending::DeadlineExceeded => h
                .controller
                .worker_event(
                    worker.key,
                    executed(&attempt_id, Termination::DeadlineExceeded),
                )
                .await
                .expect("executed past its deadline"),
        }

        for (label, stream) in [
            ("first Execute", &mut first),
            ("joined Execute", &mut second),
            ("WaitExecution", &mut waiter),
        ] {
            let items = drain_to_end(stream).await;
            let last = items
                .last()
                .unwrap_or_else(|| panic!("{ending:?}: {label} ended without a terminal item"));
            assert!(
                last.done,
                "{ending:?}: {label} must end on a done operation"
            );
            assert_eq!(
                terminal_code(last),
                ending.code() as i32,
                "{ending:?}: {label} reported the wrong terminal status"
            );
            assert!(
                items[..items.len() - 1].iter().all(|op| !op.done),
                "{ending:?}: {label} reported a terminal status before the last item"
            );
        }

        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    #[tokio::test(start_paused = true)]
    async fn every_stream_of_a_completed_operation_ends_with_its_result() {
        assert_every_stream_ends(Ending::Completed).await;
    }

    #[tokio::test(start_paused = true)]
    async fn every_stream_of_a_cancelled_operation_ends_cancelled() {
        assert_every_stream_ends(Ending::Cancelled).await;
    }

    #[tokio::test(start_paused = true)]
    async fn every_stream_of_a_timed_out_operation_ends_deadline_exceeded() {
        assert_every_stream_ends(Ending::DeadlineExceeded).await;
    }

    /// One of two joined clients going away must not cancel the operation the other still waits
    /// for, and the remaining client still receives the completion.
    #[tokio::test(start_paused = true)]
    async fn a_joined_client_that_leaves_does_not_strand_the_remaining_one() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let mut worker = h
            .controller
            .register_worker(worker_reg("i-leave", 12))
            .await
            .expect("register");
        let (digest, _) = store_action_and_command(&h.content, &["leave"], "x86-64", None, false);
        let request = || {
            Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&digest).expect("digest")),
                ..Default::default()
            })
        };
        let mut leaver = h
            .execution
            .execute(request())
            .await
            .expect("leaver")
            .into_inner();
        leaver.next().await.expect("queued").expect("ok");
        let mut stayer = h
            .execution
            .execute(request())
            .await
            .expect("stayer")
            .into_inner();
        stayer.next().await.expect("joined").expect("ok");
        let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
            panic!("expected Assign");
        };
        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt");
        h.controller
            .worker_event(
                worker.key,
                WorkerEvent::Accept {
                    attempt_id: attempt_id.clone(),
                },
            )
            .await
            .expect("accept");

        drop(leaver);
        let mut snap = SchedulerSnapshot::default();
        h.controller
            .snapshot(&mut snap)
            .await
            .expect("sync unwatch");
        // Past `client_action_timeout` (8 s), within the worker's 10 s liveness window.
        clock.advance(Duration::from_secs(9));
        let mut snap = SchedulerSnapshot::default();
        h.controller.snapshot(&mut snap).await.expect("sync timers");
        assert!(
            worker.outbound.try_recv().is_err(),
            "the operation still has a watcher, so nothing kills it"
        );

        complete_ok(&h, worker.key, &attempt_id).await;
        let items = drain_to_end(&mut stayer).await;
        assert!(
            items.last().is_some_and(|op| op.done),
            "the remaining client must receive the completion, got {items:?}"
        );

        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    /// Once the controller forgets a finished operation, a `WaitExecution` for it fails with
    /// `NOT_FOUND`, which tells the client to submit the action again, instead of staying open.
    #[tokio::test(start_paused = true)]
    async fn wait_execution_for_a_forgotten_operation_is_not_found() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let mut worker = h
            .controller
            .register_worker(worker_reg("i-forget", 13))
            .await
            .expect("register");
        let (digest, _) = store_action_and_command(&h.content, &["forget"], "x86-64", None, false);
        let mut stream = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&digest).expect("digest")),
                ..Default::default()
            }))
            .await
            .expect("execute")
            .into_inner();
        let name = stream.next().await.expect("queued").expect("ok").name;
        let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
            panic!("expected Assign");
        };
        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt");
        h.controller
            .worker_event(
                worker.key,
                WorkerEvent::Accept {
                    attempt_id: attempt_id.clone(),
                },
            )
            .await
            .expect("accept");
        complete_ok(&h, worker.key, &attempt_id).await;
        let items = drain_to_end(&mut stream).await;
        assert!(items.last().is_some_and(|op| op.done));

        let wait = |name: &str| {
            h.execution
                .wait_execution(Request::new(WaitExecutionRequest {
                    name: name.to_owned(),
                }))
        };
        let mut retained = wait(&name).await.expect("still retained").into_inner();
        let replay = drain_to_end(&mut retained).await;
        assert!(replay.last().is_some_and(|op| op.done));

        clock.advance(test_policy().actions.retain_completed_for.get() + Duration::from_secs(1));
        let forgotten = wait(&name).await.err().expect("forgotten");
        assert_eq!(forgotten.code(), Code::NotFound);

        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }

    /// An operation that is still queued when the controller stops ends every open stream with
    /// the retryable `UNAVAILABLE`, never silence.
    #[tokio::test(start_paused = true)]
    async fn controller_shutdown_ends_open_streams_unavailable() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let (digest, _) = store_action_and_command(&h.content, &["stop"], "x86-64", None, false);
        let mut execute = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&digest).expect("digest")),
                ..Default::default()
            }))
            .await
            .expect("execute")
            .into_inner();
        let name = execute.next().await.expect("queued").expect("ok").name;
        let mut waiter = h
            .execution
            .wait_execution(Request::new(WaitExecutionRequest { name }))
            .await
            .expect("wait")
            .into_inner();
        waiter.next().await.expect("attached").expect("ok");

        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");

        for (label, stream) in [("Execute", &mut execute), ("WaitExecution", &mut waiter)] {
            let items = tokio::time::timeout(Duration::from_hours(1), async {
                let mut items = Vec::new();
                while let Some(item) = stream.next().await {
                    items.push(item);
                }
                items
            })
            .await
            .unwrap_or_else(|_| panic!("{label} must end after the controller stops"));
            let [Err(status)] = items.as_slice() else {
                panic!("{label} must end with one UNAVAILABLE error, got {items:?}");
            };
            assert_eq!(status.code(), Code::Unavailable, "{label}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_client_stream_triggers_unwatch_and_client_less_expiry() {
        let clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let h = setup_service(&clock, None);
        let mut worker = h
            .controller
            .register_worker(worker_reg("i-drop", 4))
            .await
            .expect("register");

        let (digest, _) =
            store_action_and_command(&h.content, &["sleep", "60"], "x86-64", None, false);
        let mut stream = h
            .execution
            .execute(Request::new(ExecuteRequest {
                action_digest: Some(to_proto(&digest).expect("digest")),
                ..Default::default()
            }))
            .await
            .expect("execute")
            .into_inner();
        let _ = stream.next().await.expect("queued").expect("ok");

        let Some(WorkerOutbound::Assign(assign)) = worker.outbound.recv().await else {
            panic!("expected Assign");
        };
        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt");
        h.controller
            .worker_event(worker.key, WorkerEvent::Accept { attempt_id })
            .await
            .expect("accept");
        let _ = stream.next().await.expect("executing").expect("ok");

        // Drop client stream -> OperationWatch::drop sends Unwatch -> arms client_action_timeout (8s).
        drop(stream);
        let mut snap = SchedulerSnapshot::default();
        h.controller
            .snapshot(&mut snap)
            .await
            .expect("sync unwatch");

        clock.advance(Duration::from_secs(8));
        let kill = worker.outbound.recv().await.expect("client-less kill");
        assert!(matches!(
            kill,
            WorkerOutbound::Kill(proto::Kill { attempt, reason })
                if attempt == assign.attempt && reason == proto::KillReason::Cancelled as i32
        ));

        h.controller.shutdown().await.expect("shutdown");
        h.task.await.expect("actor joined");
    }
}
