//! Bazel's remote gRPC log (`--remote_grpc_log`): its records, and the resource usage the remote
//! executor reported in the action results Bazel received.

use std::fs;
use std::path::Path;

use gang_reapi::build::bazel::remote::execution::v2::{ExecuteResponse, RequestMetadata};
use gang_reapi::google::longrunning::{Operation, operation};
use gang_reapi::leadingterm::gang::reapi::v1::ActionUsage;
use prost::{Message, Name};

use crate::errors::{E2eError, Result};

// These projections use Bazel 8.7's remote execution log wire numbers. Unknown fields are skipped.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct LogEntry {
    #[prost(message, optional, tag = "1")]
    pub(crate) metadata: Option<RequestMetadata>,
    #[prost(message, optional, tag = "2")]
    pub(crate) status: Option<Status>,
    #[prost(string, tag = "3")]
    pub(crate) method_name: String,
    #[prost(message, optional, tag = "4")]
    pub(crate) details: Option<Details>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct Status {
    #[prost(int32, tag = "1")]
    pub(crate) code: i32,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct Details {
    #[prost(
        oneof = "details::Call",
        tags = "5, 6, 7, 8, 9, 10, 12, 13, 14, 15, 16"
    )]
    pub(crate) call: Option<details::Call>,
}

pub(crate) mod details {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub(crate) enum Call {
        #[prost(bytes, tag = "5")]
        Read(Vec<u8>),
        #[prost(bytes, tag = "6")]
        Write(Vec<u8>),
        #[prost(bytes, tag = "7")]
        Execute(Vec<u8>),
        #[prost(bytes, tag = "8")]
        GetActionResult(Vec<u8>),
        #[prost(bytes, tag = "9")]
        WaitExecution(Vec<u8>),
        #[prost(bytes, tag = "10")]
        FindMissingBlobs(Vec<u8>),
        #[prost(bytes, tag = "12")]
        GetCapabilities(Vec<u8>),
        #[prost(bytes, tag = "13")]
        UpdateActionResult(Vec<u8>),
        #[prost(bytes, tag = "14")]
        QueryWriteStatus(Vec<u8>),
        #[prost(bytes, tag = "15")]
        Split(Vec<u8>),
        #[prost(bytes, tag = "16")]
        Splice(Vec<u8>),
    }
}

/// The request and every operation a streaming `Execute` or `WaitExecution` call received.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct CallDetail {
    #[prost(bytes, optional, tag = "1")]
    pub(crate) request: Option<Vec<u8>>,
    #[prost(message, repeated, tag = "2")]
    pub(crate) responses: Vec<Operation>,
}

/// Reads every varint-length-delimited record of the log at `path`.
pub(crate) fn read(path: &Path) -> Result<Vec<LogEntry>> {
    let bytes = fs::read(path).map_err(E2eError::io(format!("reading {}", path.display())))?;
    let mut remaining = bytes.as_slice();
    let mut entries = Vec::new();
    while !remaining.is_empty() {
        entries.push(
            LogEntry::decode_length_delimited(&mut remaining)
                .map_err(E2eError::system_from("decoding Bazel gRPC log"))?,
        );
    }
    Ok(entries)
}

/// The peak memory, in KiB, that the remote executor reported in the `ActionUsage` of each
/// action result Bazel received for `label`, in log order. These are the executor's own
/// measurements of the attempts that completed, never values derived by the harness.
pub(crate) fn reported_peaks_kb(entries: &[LogEntry], label: &str) -> Result<Vec<u64>> {
    let mut peaks = Vec::new();
    for entry in entries {
        let names_label = entry
            .metadata
            .as_ref()
            .is_some_and(|metadata| canonical(&metadata.target_id) == canonical(label));
        let Some(details::Call::Execute(raw) | details::Call::WaitExecution(raw)) = entry
            .details
            .as_ref()
            .and_then(|details| details.call.as_ref())
        else {
            continue;
        };
        if !names_label {
            continue;
        }
        let detail = CallDetail::decode(raw.as_slice())
            .map_err(E2eError::system_from("decoding streaming gRPC detail"))?;
        for response in detail.responses.iter().filter(|response| response.done) {
            let Some(operation::Result::Response(any)) = &response.result else {
                continue;
            };
            let execute = ExecuteResponse::decode(any.value.as_slice())
                .map_err(E2eError::system_from("decoding ExecuteResponse"))?;
            let usages = execute
                .result
                .and_then(|result| result.execution_metadata)
                .map(|metadata| metadata.auxiliary_metadata)
                .unwrap_or_default();
            for usage in usages
                .iter()
                .filter(|any| any.type_url == ActionUsage::type_url())
            {
                let usage = ActionUsage::decode(usage.value.as_slice())
                    .map_err(E2eError::system_from("decoding ActionUsage"))?;
                peaks.extend(usage.peak_memory_bytes.map(|peak| peak.div_ceil(1024)));
            }
        }
    }
    Ok(peaks)
}

/// A label without the `@` or `@@` that Bazel's canonical form puts before the main repository.
fn canonical(label: &str) -> &str {
    label.trim_start_matches('@')
}

#[cfg(test)]
mod tests {
    use gang_reapi::build::bazel::remote::execution::v2::{ActionResult, ExecutedActionMetadata};

    use super::*;

    const VICTIM: &str = "//:pressure_victim";

    /// An `Any`, built through a generated field because only `gang-reapi` depends on
    /// `prost-types`.
    macro_rules! any {
        ($type_url:expr, $value:expr) => {{
            let mut any = ExecutedActionMetadata {
                auxiliary_metadata: vec![Default::default()],
                ..ExecutedActionMetadata::default()
            }
            .auxiliary_metadata
            .remove(0);
            any.type_url = $type_url;
            any.value = $value;
            any
        }};
    }

    /// An `ActionUsage` auxiliary metadata entry reporting `peak_memory_bytes`.
    fn usage(peak_memory_bytes: Option<u64>) -> (String, Vec<u8>) {
        let usage = ActionUsage {
            peak_memory_bytes,
            ..ActionUsage::default()
        };
        (ActionUsage::type_url(), usage.encode_to_vec())
    }

    /// A completed operation whose action result carries `auxiliary` metadata.
    fn done(auxiliary: Vec<(String, Vec<u8>)>) -> Operation {
        let response = ExecuteResponse {
            result: Some(ActionResult {
                execution_metadata: Some(ExecutedActionMetadata {
                    auxiliary_metadata: auxiliary
                        .into_iter()
                        .map(|(type_url, value)| any!(type_url, value))
                        .collect(),
                    ..ExecutedActionMetadata::default()
                }),
                ..ActionResult::default()
            }),
            ..ExecuteResponse::default()
        };
        Operation {
            done: true,
            result: Some(operation::Result::Response(any!(
                ExecuteResponse::type_url(),
                response.encode_to_vec()
            ))),
            ..Operation::default()
        }
    }

    fn entry(
        target_id: &str,
        call: fn(Vec<u8>) -> details::Call,
        responses: Vec<Operation>,
    ) -> LogEntry {
        LogEntry {
            metadata: Some(RequestMetadata {
                target_id: target_id.to_owned(),
                ..RequestMetadata::default()
            }),
            status: None,
            method_name: "execute".to_owned(),
            details: Some(Details {
                call: Some(call(
                    CallDetail {
                        request: None,
                        responses,
                    }
                    .encode_to_vec(),
                )),
            }),
        }
    }

    fn written(entries: &[LogEntry]) -> Vec<LogEntry> {
        let mut bytes = Vec::new();
        for entry in entries {
            entry
                .encode_length_delimited(&mut bytes)
                .expect("encode record");
        }
        let dir = tempfile::tempdir().expect("temporary directory");
        let path = dir.path().join("rpc");
        fs::write(&path, bytes).expect("write RPC log");
        read(&path).expect("read RPC log")
    }

    #[test]
    fn reads_the_reported_peak_of_the_label_from_execute_and_wait() {
        let pending = Operation {
            name: "operation/1".to_owned(),
            ..Operation::default()
        };
        let entries = written(&[
            entry(
                "@@//:pressure_victim",
                details::Call::Execute,
                vec![pending, done(vec![usage(Some(192 * 1024 * 1024 + 1))])],
            ),
            entry(
                "//:pressure_neighbour",
                details::Call::Execute,
                vec![done(vec![usage(Some(320 * 1024 * 1024))])],
            ),
            entry(
                VICTIM,
                details::Call::WaitExecution,
                vec![done(vec![usage(Some(188 * 1024 * 1024))])],
            ),
        ]);
        assert_eq!(
            reported_peaks_kb(&entries, VICTIM).expect("peaks"),
            [192 * 1024 + 1, 188 * 1024],
            "the victim's reports, rounded up to KiB, and none of the neighbour's"
        );
    }

    #[test]
    fn results_without_a_measured_peak_report_nothing() {
        let foreign = (
            "type.googleapis.com/example.Other".to_owned(),
            usage(Some(1)).1,
        );
        let entries = written(&[entry(
            VICTIM,
            details::Call::Execute,
            vec![
                done(vec![usage(None)]),
                done(vec![foreign]),
                done(Vec::new()),
            ],
        )]);
        assert!(
            reported_peaks_kb(&entries, VICTIM)
                .expect("peaks")
                .is_empty()
        );
    }
}
