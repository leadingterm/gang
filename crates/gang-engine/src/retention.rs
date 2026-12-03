//! One expiry and byte budget for terminal replies and operation attribution.

use std::collections::{HashMap, VecDeque};
use std::mem::size_of;
use std::time::Duration;

use gang_clock::Tick;
use gang_reapi::build::bazel::remote::execution::v2::ActionResult;
use gang_scheduler::{
    OperationKey, OperationUpdate, TerminalFailure, WorkerFailure, WorkerFailureDetail,
};
use gang_spi::{AttemptAttribution, OperationAttribution};
use gang_types::{Digest, OperationName};
use prost::Message;

use crate::actor::OperationWatchState;

pub(crate) struct RetainedOperation {
    pub(crate) attribution: OperationAttribution,
    update: OperationUpdate,
    result: Option<Box<[u8]>>,
    bytes: usize,
}

pub(crate) fn public_name(name: &OperationName) -> &str {
    let name = name.as_str();
    name.rfind("/operations/")
        .map_or(name, |split| &name[split + 1..])
}

impl RetainedOperation {
    pub(crate) fn watch_state(&self) -> Result<OperationWatchState, prost::DecodeError> {
        Ok(OperationWatchState {
            operation: self.attribution.name.clone(),
            update: self.update.clone(),
            result: self
                .result
                .as_deref()
                .map(ActionResult::decode)
                .transpose()?,
        })
    }
}

fn entry_bytes(
    attribution: &OperationAttribution,
    update: &OperationUpdate,
    result_bytes: usize,
) -> usize {
    let mut bytes = 2
        * (size_of::<RetainedOperation>()
            + size_of::<OperationName>()
            + 2 * size_of::<OperationKey>())
        + size_of::<(Tick, OperationKey)>()
        + attribution.name.as_str().len().saturating_mul(4)
        + attribution
            .target
            .as_ref()
            .map_or(0, |target| target.as_str().len().saturating_mul(2))
        + attribution
            .mnemonic
            .as_ref()
            .map_or(0, |mnemonic| mnemonic.as_str().len().saturating_mul(2))
        + attribution
            .attempts
            .capacity()
            .saturating_mul(size_of::<AttemptAttribution>());
    for attempt in &attribution.attempts {
        bytes = bytes.saturating_add(attempt.id.as_str().len() + attempt.worker.as_str().len());
    }
    bytes
        .saturating_add(result_bytes)
        .saturating_add(failure_bytes(update))
}

fn failure_bytes(update: &OperationUpdate) -> usize {
    match update {
        OperationUpdate::Failed(TerminalFailure::MissingBlobs { digests, failure }) => digests
            .capacity()
            .saturating_mul(size_of::<Digest>())
            .saturating_add(worker_failure_bytes(failure)),
        OperationUpdate::Failed(TerminalFailure::Worker(failure)) => worker_failure_bytes(failure),
        OperationUpdate::Failed(
            TerminalFailure::DeadlineExceeded { operation }
            | TerminalFailure::WorkerLossExhausted { operation, .. },
        ) => operation.as_str().len(),
        OperationUpdate::Failed(TerminalFailure::Escalation(failure)) => {
            failure.action.as_str().len()
        }
        _ => 0,
    }
}

fn worker_failure_bytes(failure: &WorkerFailure) -> usize {
    let fixed = size_of::<WorkerFailure>()
        + 2 * size_of::<usize>()
        + failure.message.capacity()
        + failure
            .details
            .capacity()
            .saturating_mul(size_of::<WorkerFailureDetail>());
    failure.details.iter().fold(fixed, |bytes, detail| {
        bytes
            .saturating_add(detail.type_url.capacity())
            .saturating_add(detail.value.capacity())
    })
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct RetentionMetrics {
    pub(crate) bytes: usize,
    pub(crate) expired: u64,
    pub(crate) budget: u64,
}

pub(crate) struct RetainedOperations {
    entries: HashMap<OperationKey, RetainedOperation>,
    by_name: HashMap<String, OperationKey>,
    order: VecDeque<(Tick, OperationKey)>,
    metrics: RetentionMetrics,
    max_bytes: usize,
    retention: Duration,
}

impl RetainedOperations {
    pub(crate) fn new(max_bytes: usize, retention: Duration) -> Self {
        Self {
            entries: HashMap::new(),
            by_name: HashMap::new(),
            order: VecDeque::new(),
            metrics: RetentionMetrics::default(),
            max_bytes,
            retention,
        }
    }

    pub(crate) const fn metrics(&self) -> RetentionMetrics {
        self.metrics
    }

    pub(crate) fn get(&self, name: &str) -> Option<(OperationKey, &RetainedOperation)> {
        let key = *self.by_name.get(name)?;
        Some((key, self.entries.get(&key)?))
    }

    pub(crate) fn attribution_mut(
        &mut self,
        key: OperationKey,
    ) -> Option<&mut OperationAttribution> {
        self.entries
            .get_mut(&key)
            .map(|entry| &mut entry.attribution)
    }

    pub(crate) fn attribution(&self, key: OperationKey) -> Option<&OperationAttribution> {
        self.entries.get(&key).map(|entry| &entry.attribution)
    }

    pub(crate) fn next_expiry(&self) -> Option<Tick> {
        self.order.front().map(|(expires, _)| *expires)
    }

    pub(crate) fn expire(&mut self, now: Tick) {
        while self.next_expiry().is_some_and(|expires| expires <= now) {
            if !self.evict_oldest() {
                break;
            }
            self.metrics.expired = self.metrics.expired.saturating_add(1);
        }
    }

    pub(crate) fn insert(
        &mut self,
        now: Tick,
        key: OperationKey,
        attribution: OperationAttribution,
        state: OperationWatchState,
    ) {
        self.expire(now);
        let name = public_name(&attribution.name);
        if let Some(&previous) = self.by_name.get(name) {
            self.remove(previous);
            self.order.retain(|(_, old)| *old != previous);
        }
        let result_bytes = state.result.as_ref().map_or(0, Message::encoded_len);
        let bytes = entry_bytes(&attribution, &state.update, result_bytes);
        if bytes > self.max_bytes {
            self.metrics.budget = self.metrics.budget.saturating_add(1);
            return;
        }
        while self.metrics.bytes > self.max_bytes - bytes {
            if !self.evict_oldest() {
                break;
            }
            self.metrics.budget = self.metrics.budget.saturating_add(1);
        }
        let result = state
            .result
            .map(|result| result.encode_to_vec().into_boxed_slice());
        self.metrics.bytes += bytes;
        self.order.push_back((now + self.retention, key));
        self.by_name.insert(name.to_owned(), key);
        self.entries.insert(
            key,
            RetainedOperation {
                attribution,
                update: state.update,
                result,
                bytes,
            },
        );
    }

    fn remove(&mut self, key: OperationKey) -> bool {
        let Some(entry) = self.entries.remove(&key) else {
            return false;
        };
        self.by_name.remove(public_name(&entry.attribution.name));
        self.metrics.bytes -= entry.bytes;
        true
    }

    fn evict_oldest(&mut self) -> bool {
        let Some((_, key)) = self.order.pop_front() else {
            return false;
        };
        self.remove(key)
    }
}

#[cfg(test)]
mod tests {
    use gang_clock::Timestamp;
    use gang_spi::{AttemptOutcome, ExecutionTimes};
    use gang_types::{AttemptId, Mnemonic, TargetLabel};

    use super::*;

    fn operation_with_attempts() -> OperationAttribution {
        let mut attempts = VecDeque::new();
        for seed in 0..4 {
            attempts.push_back(AttemptAttribution {
                id: AttemptId::from_random_bytes([seed; 16]),
                worker: "i-0123456789abcdef0-23a711b8-9c27-4ed8-b8ca-258e26534356"
                    .parse()
                    .unwrap(),
                dispatched_at: Timestamp::UNIX_EPOCH,
                accepted_at: None,
                finished_at: Timestamp::UNIX_EPOCH,
                times: ExecutionTimes::default(),
                outcome: AttemptOutcome::ExitCode(0),
                input_fetch: None,
            });
        }
        OperationAttribution {
            name: "operations/ae8c39c0-bf77-4e75-b080-ba2a6557c3e4"
                .parse()
                .unwrap(),
            action_digest: Digest::from_bytes(b"action"),
            build: None,
            target: TargetLabel::try_new("//packages/tools/worker:worker_test").ok(),
            mnemonic: Mnemonic::try_new("Rustc").ok(),
            queued_at: Timestamp::UNIX_EPOCH,
            completed_at: Some(Timestamp::UNIX_EPOCH),
            attempts,
            discarded_attempts: 0,
        }
    }

    #[test]
    fn retained_charge_includes_payload_bytes() {
        let operation = operation_with_attempts();
        let fixed = entry_bytes(&operation, &OperationUpdate::Completed, 0);
        let result = ActionResult {
            stdout_raw: b"action output".to_vec().into(),
            ..ActionResult::default()
        };
        let encoded = result.encode_to_vec();
        let with_result = entry_bytes(&operation, &OperationUpdate::Completed, encoded.len());
        assert_eq!(with_result, fixed + result.encoded_len());
        let mut message = String::with_capacity(256);
        message.push_str("retryable worker failure");
        let mut value = Vec::with_capacity(2048);
        value.push(8);
        let payload_capacity = message.capacity() + value.capacity();
        let failure = OperationUpdate::Failed(TerminalFailure::Worker(std::sync::Arc::new(
            WorkerFailure {
                code: gang_scheduler::WorkerFailureCode::Retryable(14),
                message,
                details: vec![WorkerFailureDetail {
                    type_url: "type.googleapis.com/test.Detail".to_owned(),
                    value,
                }],
            },
        )));
        assert!(entry_bytes(&operation, &failure, 0) >= fixed + payload_capacity);
    }
}
