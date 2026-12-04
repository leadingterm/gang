//! The final outcome of an action, written by the wrapper for its worker.

use serde::{Deserialize, Serialize};

use crate::limits_port::ActionUsage;

/// The result the wrapper observed, distinct from its own process exit status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReportedAction {
    /// The sandbox returned an action exit status.
    ActionExited {
        /// Action exit code, or 128 plus its termination signal.
        code: u8,
    },
    /// The wrapper did not establish the action limits.
    LimitsSetupFailed {
        /// Diagnostic chain from the wrapper.
        cause: String,
    },
    /// The wrapper failed to read scope usage after the sandbox returned.
    UsageReadFailed {
        /// Diagnostic chain from the wrapper.
        cause: String,
    },
    /// The wrapper could not obtain an action result for another reason.
    WrapperFailed {
        /// Diagnostic chain from the wrapper.
        cause: String,
    },
}

/// A final outcome and any kernel memory evidence from the same execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionReport {
    /// The authoritative action outcome.
    pub outcome: ReportedAction,
    /// Whether the action scope registered a kernel OOM kill.
    pub oom_killed: bool,
    /// Peak scope memory in whole KiB, rounded up when available.
    pub peak_memory_kb: Option<u64>,
}

impl ActionReport {
    /// Records the wrapper's outcome and measured memory evidence.
    #[must_use]
    pub fn new(outcome: ReportedAction, usage: Option<ActionUsage>) -> Self {
        Self {
            outcome,
            oom_killed: usage.is_some_and(|usage| usage.oom_kills > 0),
            peak_memory_kb: usage
                .and_then(|usage| usage.peak_memory.map(|bytes| bytes.get().div_ceil(1024))),
        }
    }

    /// Encodes the protected report.
    ///
    /// # Errors
    ///
    /// Returns a serialization error if the report cannot be encoded.
    pub fn encode(&self) -> serde_json::Result<Vec<u8>> {
        serde_json::to_vec(self)
    }

    /// Decodes a complete protected report, requiring an outcome.
    ///
    /// # Errors
    ///
    /// Returns a deserialization error for an invalid or incomplete report.
    pub fn decode(bytes: &[u8]) -> serde_json::Result<Self> {
        serde_json::from_slice(bytes)
    }
}
