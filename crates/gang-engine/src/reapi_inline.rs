//! The bytes a client asked to have inlined in an `ActionResult` (`inline_stdout`,
//! `inline_stderr`, `inline_output_files`), read from the content store at lookup time.
//!
//! A hint, never an error: what cannot be inlined (too large, absent, unreadable, no room in the
//! message or the in-flight budget, or too slow) is left out, with its digest, and the client reads
//! it as it would without the hint.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt as _;
use futures::stream;
use gang_clock::Clock;
use gang_reapi::build::bazel::remote::execution::v2::{
    ActionResult, ExecuteRequest, GetActionResultRequest,
};
use gang_reapi::from_proto;
use gang_spi::{ByteRange, ContentStore};
use gang_types::Digest;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram};
use prost::Message as _;

use crate::cache_frame::framed_len;
use crate::reapi_cas::{BlobPermit, InflightBlobBudget};

/// How long a lookup waits for the bytes it was asked to inline, from the first read to the last.
///
/// A cold S3 read takes about 25 ms (median of a worker's reads of a small blob); the client that
/// is not given the bytes makes the same read after a round trip of its own, a few milliseconds
/// within the VPC and about 190 ms from a laptop. So a read that is going to finish is worth
/// waiting for, and one that is not must not hold the answer. Past the deadline the reads are
/// dropped, except the store's own fill of its small-blob cache, which finishes on its own, so the
/// client's follow-up read finds the bytes in memory. Recorded by `gang.action_cache.inline.wait`.
pub(super) const INLINE_DEADLINE: Duration = Duration::from_millis(100);

/// What a message carries besides the inlined bytes: framing and the rest of the response.
pub(super) const MESSAGE_SLACK: u64 = 64 * 1024;

/// Reads in flight at once for one result.
const INLINE_READS: usize = 16;

/// The outputs a request asked to have inlined.
#[derive(Debug, Clone, Default)]
pub(crate) struct InlineHints {
    stdout: bool,
    stderr: bool,
    files: Vec<String>,
}

impl InlineHints {
    pub(crate) fn is_empty(&self) -> bool {
        !self.stdout && !self.stderr && self.files.is_empty()
    }
}

impl From<&GetActionResultRequest> for InlineHints {
    fn from(request: &GetActionResultRequest) -> Self {
        Self {
            stdout: request.inline_stdout,
            stderr: request.inline_stderr,
            files: request.inline_output_files.clone(),
        }
    }
}

impl From<&ExecuteRequest> for InlineHints {
    fn from(request: &ExecuteRequest) -> Self {
        Self {
            stdout: request.inline_stdout,
            stderr: request.inline_stderr,
            files: request.inline_output_files.clone(),
        }
    }
}

/// A field of an `ActionResult` that holds output bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Slot {
    File(usize),
    Stdout,
    Stderr,
}

/// What is to be read for one result, and the in-flight bytes reserved for it.
#[derive(Debug)]
struct Plan {
    reads: Vec<(Slot, Digest)>,
    permit: Option<BlobPermit>,
}

impl Plan {
    /// What is to be read, by slot.
    fn reads(&self) -> Vec<(Slot, Digest)> {
        self.reads.clone()
    }

    /// The reservation to hold until the response is built, if anything is to be read.
    fn take_permit(&mut self) -> Option<BlobPermit> {
        self.permit.take()
    }
}

/// The bytes read for a [`Plan`], by slot.
#[derive(Debug, Default)]
struct Filled(Vec<(Slot, Bytes)>);

/// How a hint ended, for the `result` attribute of `gang.action_cache.inline`.
#[derive(Debug, Clone, Copy)]
enum Outcome {
    Filled,
    TooLarge,
    NoRoom,
    Unreadable,
    Late,
}

impl Outcome {
    const fn name(self) -> &'static str {
        match self {
            Self::Filled => "filled",
            Self::TooLarge => "too_large",
            Self::NoRoom => "no_room",
            Self::Unreadable => "unreadable",
            Self::Late => "late",
        }
    }
}

/// Fills the output bytes a client asked for into the results the cache serves.
pub(crate) struct Inliner<C> {
    content: Arc<C>,
    budget: InflightBlobBudget,
    message_limit: u64,
    clock: Arc<dyn Clock>,
    hints: Counter<u64>,
    wait: Histogram<f64>,
}

impl<C> Clone for Inliner<C> {
    fn clone(&self) -> Self {
        Self {
            content: Arc::clone(&self.content),
            budget: self.budget.clone(),
            message_limit: self.message_limit,
            clock: Arc::clone(&self.clock),
            hints: self.hints.clone(),
            wait: self.wait.clone(),
        }
    }
}

impl<C> fmt::Debug for Inliner<C> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Inliner")
            .field("message_limit", &self.message_limit)
            .finish_non_exhaustive()
    }
}

impl<C: ContentStore> Inliner<C> {
    pub(crate) fn new(
        content: Arc<C>,
        budget: InflightBlobBudget,
        message_limit: u64,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let meter = opentelemetry::global::meter("gang.action_cache");
        Self {
            content,
            budget,
            message_limit,
            clock,
            hints: meter
                .u64_counter("gang.action_cache.inline")
                .with_description(
                    "Output bytes a lookup was asked to inline, by what became of them",
                )
                .build(),
            wait: meter
                .f64_histogram("gang.action_cache.inline.wait")
                .with_unit("s")
                .with_description("Time a lookup spent reading the bytes it was asked to inline")
                .build(),
        }
    }

    pub(crate) fn with_message_limit(mut self, limit: u64) -> Self {
        self.message_limit = limit;
        self
    }

    pub(crate) fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    pub(crate) const fn message_limit(&self) -> u64 {
        self.message_limit
    }

    /// Chooses, reads and puts in `result` the bytes `hints` ask for, while `check` runs on a copy
    /// of the result (its digests are untouched): the lookup's own check of the result overlaps the
    /// reads. Returns what `check` returned and the reservation to hold until the response is built.
    pub(crate) async fn fill<T, F>(
        &self,
        result: &mut ActionResult,
        hints: &InlineHints,
        check: impl FnOnce(ActionResult) -> F,
    ) -> (T, Option<BlobPermit>)
    where
        F: Future<Output = T>,
    {
        let mut plan = self.plan(result, hints);
        let checking = check(result.clone());
        let (checked, filled) = tokio::join!(checking, self.read(plan.reads()));
        Self::apply(result, filled);
        (checked, plan.take_permit())
    }

    /// Discards the bytes the stored result carries for fields that have a digest, which a client
    /// may have written and nothing has checked, and chooses what to read for `hints`.
    ///
    /// Bytes without a digest (`stdout_raw` of a result that has no `stdout_digest`) exist nowhere
    /// else and stay as they are.
    fn plan(&self, result: &mut ActionResult, hints: &InlineHints) -> Plan {
        for file in &mut result.output_files {
            if file.digest.is_some() {
                file.contents = Bytes::new();
            }
        }
        if result.stdout_digest.is_some() {
            result.stdout_raw = Bytes::new();
        }
        if result.stderr_digest.is_some() {
            result.stderr_raw = Bytes::new();
        }
        let none = Plan {
            reads: Vec::new(),
            permit: None,
        };
        let per_blob = self.content.small_blob_limit();
        if hints.is_empty() || per_blob == 0 {
            return none;
        }
        let mut room = self
            .message_limit
            .saturating_sub(result.encoded_len() as u64)
            .saturating_sub(MESSAGE_SLACK);
        let mut reads = Vec::new();
        for (slot, digest) in candidates(result, hints) {
            if digest.size() > per_blob {
                self.hints.add(1, &[outcome(Outcome::TooLarge)]);
            } else if digest.size() > room {
                self.hints.add(1, &[outcome(Outcome::NoRoom)]);
            } else {
                room -= digest.size();
                reads.push((slot, digest));
            }
        }
        let wanted: u64 = reads.iter().map(|(_, digest)| digest.size()).sum();
        if wanted == 0 {
            return none;
        }
        // The bytes are charged before they are read, and a hint never waits for the budget.
        if let Ok(Some(permit)) = self.budget.try_acquire(wanted + framed_len(wanted)) {
            return Plan {
                reads,
                permit: Some(permit),
            };
        }
        self.hints.add(
            u64::try_from(reads.len()).unwrap_or(u64::MAX),
            &[outcome(Outcome::NoRoom)],
        );
        none
    }

    /// Reads what a [`Plan`] chose, concurrently, until all of it is read or [`INLINE_DEADLINE`]
    /// has passed: whatever was read by then is returned.
    async fn read(&self, wanted: Vec<(Slot, Digest)>) -> Filled {
        if wanted.is_empty() {
            return Filled::default();
        }
        let started = self.clock.monotonic();
        let count = wanted.len();
        let mut filled = Vec::with_capacity(count);
        let mut reads = stream::iter(wanted)
            .map(|(slot, digest)| self.read_slot(slot, digest))
            .buffer_unordered(INLINE_READS);
        let finished = Clock::timeout(&self.clock.as_ref(), INLINE_DEADLINE, async {
            while let Some((slot, bytes)) = reads.next().await {
                match bytes {
                    Some(bytes) => {
                        self.hints.add(1, &[outcome(Outcome::Filled)]);
                        filled.push((slot, bytes));
                    }
                    None => self.hints.add(1, &[outcome(Outcome::Unreadable)]),
                }
            }
        })
        .await
        .is_ok();
        if !finished {
            let late = count - filled.len();
            self.hints.add(
                u64::try_from(late).unwrap_or(u64::MAX),
                &[outcome(Outcome::Late)],
            );
        }
        self.wait.record(
            self.clock
                .monotonic()
                .saturating_duration_since(started)
                .as_secs_f64(),
            &[],
        );
        Filled(filled)
    }

    async fn read_slot(&self, slot: Slot, digest: Digest) -> (Slot, Option<Bytes>) {
        (slot, self.read_blob(digest).await)
    }

    /// The whole blob, or `None` when the store lacks it, fails, or answers with another size.
    ///
    /// The store verifies what it serves against the digest: an S3 read hashes the object as it
    /// streams (`verified_read_stream`, `decompress_zstd_stream`), and the small-blob cache holds
    /// only bytes that passed one of those or the upload's `verify_identity_stream`.
    async fn read_blob(&self, digest: Digest) -> Option<Bytes> {
        let stream = self
            .content
            .read(digest, ByteRange::FULL)
            .await
            .inspect_err(|error| tracing::debug!(%error, %digest, "inline read failed"))
            .ok()??;
        let bytes = stream
            .collect()
            .await
            .inspect_err(|error| tracing::debug!(%error, %digest, "inline read failed"))
            .ok()?;
        (bytes.len() as u64 == digest.size()).then_some(bytes)
    }

    /// Puts what was read in `result`.
    fn apply(result: &mut ActionResult, filled: Filled) {
        for (slot, bytes) in filled.0 {
            match slot {
                Slot::File(index) => result.output_files[index].contents = bytes,
                Slot::Stdout => result.stdout_raw = bytes,
                Slot::Stderr => result.stderr_raw = bytes,
            }
        }
    }
}

/// The fields of `result` that `hints` ask for and that have a digest, in the order of the
/// request: the files by path, then stdout and stderr. Empty ones need no read.
fn candidates(result: &ActionResult, hints: &InlineHints) -> Vec<(Slot, Digest)> {
    let mut found = Vec::new();
    let mut push =
        |slot: Slot, proto: Option<&gang_reapi::build::bazel::remote::execution::v2::Digest>| {
            if let Some(Ok(digest)) = proto.map(from_proto)
                && !digest.is_empty()
                && !found.iter().any(|(seen, _)| *seen == slot)
            {
                found.push((slot, digest));
            }
        };
    for path in &hints.files {
        if let Some(index) = result
            .output_files
            .iter()
            .position(|file| &file.path == path)
        {
            push(
                Slot::File(index),
                result.output_files[index].digest.as_ref(),
            );
        }
    }
    if hints.stdout {
        push(Slot::Stdout, result.stdout_digest.as_ref());
    }
    if hints.stderr {
        push(Slot::Stderr, result.stderr_digest.as_ref());
    }
    found
}

fn outcome(outcome: Outcome) -> KeyValue {
    KeyValue::new("result", outcome.name())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use gang_clock::TestClock;
    use gang_reapi::build::bazel::remote::execution::v2::action_cache_server::ActionCache;
    use gang_reapi::build::bazel::remote::execution::v2::{Digest as ProtoDigest, OutputFile};
    use gang_reapi::to_proto;
    use gang_spi::{BlobStream, PortError};
    use gang_testkit::{MemoryActionStore, MemoryContentStore, TestResult};
    use gang_types::NonZeroBytes;
    use tonic::{Code, Request, Status};

    use super::*;
    use crate::reapi_ac::ActionCacheService;

    const LIMIT: u64 = 256 * 1024;

    /// The outputs of one cached action, in a store that serves blobs up to [`LIMIT`] from memory.
    struct Rig {
        actions: Arc<MemoryActionStore>,
        content: Arc<MemoryContentStore>,
        action: Digest,
    }

    /// What a client asks to have inlined.
    #[derive(Default)]
    struct Ask {
        stdout: bool,
        stderr: bool,
        files: &'static [&'static str],
    }

    impl Rig {
        fn new() -> Self {
            Self {
                actions: Arc::new(MemoryActionStore::new()),
                content: Arc::new(MemoryContentStore::new().with_small_blob_limit(LIMIT)),
                action: Digest::from_bytes(b"action"),
            }
        }

        fn blob(&self, bytes: &[u8]) -> TestResult<ProtoDigest> {
            Ok(to_proto(
                &self.content.insert(Bytes::copy_from_slice(bytes)),
            )?)
        }

        fn file(&self, path: &str, bytes: &[u8]) -> TestResult<OutputFile> {
            Ok(OutputFile {
                path: path.to_owned(),
                digest: Some(self.blob(bytes)?),
                ..OutputFile::default()
            })
        }

        /// A result with a file `a.d`, stdout and stderr, each in the store.
        fn result(&self) -> TestResult<ActionResult> {
            Ok(ActionResult {
                output_files: vec![self.file("a.d", b"deps of a")?],
                stdout_digest: Some(self.blob(b"standard output")?),
                stderr_digest: Some(self.blob(b"standard error")?),
                ..ActionResult::default()
            })
        }

        fn store(&self, result: &ActionResult) {
            self.actions.insert(self.action, result.encode_to_vec());
        }

        fn service(&self) -> ActionCacheService<MemoryContentStore, MemoryActionStore> {
            ActionCacheService::new(
                Arc::clone(&self.actions),
                Arc::clone(&self.content),
                InflightBlobBudget::new(NonZeroBytes::mib(16)),
            )
        }

        async fn get<C: ContentStore>(
            &self,
            service: &ActionCacheService<C, MemoryActionStore>,
            ask: &Ask,
        ) -> Result<ActionResult, Status> {
            let request = GetActionResultRequest {
                action_digest: Some(to_proto(&self.action).expect("digest")),
                inline_stdout: ask.stdout,
                inline_stderr: ask.stderr,
                inline_output_files: ask.files.iter().map(|path| (*path).to_owned()).collect(),
                ..GetActionResultRequest::default()
            };
            service
                .get_action_result(Request::new(request))
                .await
                .map(tonic::Response::into_inner)
        }
    }

    const EVERYTHING: Ask = Ask {
        stdout: true,
        stderr: true,
        files: &["a.d"],
    };

    #[tokio::test]
    async fn the_outputs_a_client_asks_for_come_back_in_the_same_answer() -> TestResult {
        let rig = Rig::new();
        let stored = rig.result()?;
        rig.store(&stored);

        let got = rig.get(&rig.service(), &EVERYTHING).await?;

        assert_eq!(
            got.output_files[0].contents,
            Bytes::from_static(b"deps of a")
        );
        assert_eq!(got.stdout_raw, Bytes::from_static(b"standard output"));
        assert_eq!(got.stderr_raw, Bytes::from_static(b"standard error"));
        assert_eq!(got.output_files[0].digest, stored.output_files[0].digest);
        assert_eq!(got.stdout_digest, stored.stdout_digest);
        assert_eq!(got.stderr_digest, stored.stderr_digest);
        Ok(())
    }

    #[tokio::test]
    async fn only_what_is_asked_for_is_read_and_returned() -> TestResult {
        let rig = Rig::new();
        rig.store(&rig.result()?);
        let ask = Ask {
            stdout: true,
            ..Ask::default()
        };

        let got = rig.get(&rig.service(), &ask).await?;

        assert_eq!(got.stdout_raw, Bytes::from_static(b"standard output"));
        assert!(got.stderr_raw.is_empty());
        assert!(got.output_files[0].contents.is_empty());
        assert_eq!(rig.content.read_calls(), 1, "one blob asked, one blob read");
        Ok(())
    }

    #[tokio::test]
    async fn nothing_asked_nothing_read_and_a_poisoned_stored_copy_is_not_served() -> TestResult {
        let rig = Rig::new();
        let mut stored = rig.result()?;
        stored.output_files[0].contents = Bytes::from_static(b"poison");
        stored.stdout_raw = Bytes::from_static(b"poison");
        stored.stderr_raw = Bytes::from_static(b"poison");
        rig.store(&stored);

        let got = rig.get(&rig.service(), &Ask::default()).await?;

        assert!(got.output_files[0].contents.is_empty());
        assert!(got.stdout_raw.is_empty() && got.stderr_raw.is_empty());
        assert_eq!(rig.content.read_calls(), 0);
        let asked = rig.get(&rig.service(), &EVERYTHING).await?;
        assert_eq!(
            asked.output_files[0].contents,
            Bytes::from_static(b"deps of a"),
            "what is served is what the store holds, never the client's copy"
        );
        assert_eq!(asked.stdout_raw, Bytes::from_static(b"standard output"));
        Ok(())
    }

    #[tokio::test]
    async fn output_without_a_digest_exists_nowhere_else_and_stays() -> TestResult {
        let rig = Rig::new();
        let stored = ActionResult {
            stdout_raw: Bytes::from_static(b"only in the result"),
            stderr_raw: Bytes::from_static(b"also only here"),
            ..ActionResult::default()
        };
        rig.store(&stored);

        for ask in [&Ask::default(), &EVERYTHING] {
            let got = rig.get(&rig.service(), ask).await?;
            assert_eq!(got, stored);
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_blob_over_the_stores_small_limit_is_left_to_the_client() -> TestResult {
        let rig = Rig::new();
        let big = vec![7_u8; usize::try_from(LIMIT)? + 1];
        let mut stored = rig.result()?;
        stored.output_files = vec![rig.file("a.d", &big)?];
        rig.store(&stored);

        let got = rig.get(&rig.service(), &EVERYTHING).await?;

        assert!(got.output_files[0].contents.is_empty());
        assert_eq!(got.output_files[0].digest, stored.output_files[0].digest);
        assert_eq!(
            got.stdout_raw,
            Bytes::from_static(b"standard output"),
            "the small ones still come"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_store_that_keeps_no_small_blobs_inlines_nothing() -> TestResult {
        let rig = Rig::new();
        let content = Arc::new(MemoryContentStore::new());
        let stored = ActionResult {
            stdout_digest: Some(to_proto(&content.insert(Bytes::from_static(b"out")))?),
            ..ActionResult::default()
        };
        rig.actions.insert(rig.action, stored.encode_to_vec());
        let service = ActionCacheService::new(
            Arc::clone(&rig.actions),
            Arc::clone(&content),
            InflightBlobBudget::new(NonZeroBytes::mib(16)),
        );

        let got = rig.get(&service, &EVERYTHING).await?;

        assert_eq!(got, stored);
        assert_eq!(content.read_calls(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn a_read_that_fails_is_a_missing_hint_and_not_an_error() -> TestResult {
        let rig = Rig::new();
        let stored = rig.result()?;
        rig.store(&stored);
        rig.content
            .fail_next_read(PortError::unavailable("S3 is down"));

        let got = rig
            .get(
                &rig.service(),
                &Ask {
                    files: &["a.d"],
                    ..Ask::default()
                },
            )
            .await?;

        assert!(got.output_files[0].contents.is_empty());
        assert_eq!(got.output_files[0].digest, stored.output_files[0].digest);
        Ok(())
    }

    #[tokio::test]
    async fn bytes_of_another_length_than_the_digest_are_never_inlined() -> TestResult {
        let rig = Rig::new();
        let stored = rig.result()?;
        rig.store(&stored);
        let digest = from_proto(stored.output_files[0].digest.as_ref().expect("digest"))?;
        rig.content.plant(digest, Bytes::from_static(b"short"));

        let got = rig.get(&rig.service(), &EVERYTHING).await?;

        assert!(got.output_files[0].contents.is_empty());
        assert_eq!(got.stdout_raw, Bytes::from_static(b"standard output"));
        Ok(())
    }

    /// A store that finds every blob in `read` but reports `missing` absent from `find_missing`,
    /// as one whose cache outlived the object.
    #[derive(Debug)]
    struct ReportsMissing {
        inner: MemoryContentStore,
        missing: Digest,
    }

    impl ContentStore for ReportsMissing {
        fn small_blob_limit(&self) -> u64 {
            self.inner.small_blob_limit()
        }

        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            self.inner.find_missing(digests, missing).await?;
            if digests.contains(&self.missing) {
                missing.push(self.missing);
            }
            Ok(())
        }

        async fn read(
            &self,
            digest: Digest,
            range: gang_spi::ByteRange,
        ) -> Result<Option<BlobStream>, PortError> {
            self.inner.read(digest, range).await
        }

        async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
            self.inner.write(digest, body).await
        }

        fn usage(&self) -> Option<gang_spi::EngineStore> {
            None
        }
    }

    #[tokio::test]
    async fn the_completeness_check_covers_the_blobs_that_were_read_too() -> TestResult {
        let rig = Rig::new();
        let stored = rig.result()?;
        rig.store(&stored);
        let file = from_proto(stored.output_files[0].digest.as_ref().expect("digest"))?;
        let service = ActionCacheService::new(
            Arc::clone(&rig.actions),
            Arc::new(ReportsMissing {
                inner: (*rig.content).clone(),
                missing: file,
            }),
            InflightBlobBudget::new(NonZeroBytes::mib(16)),
        );

        let refused = rig
            .get(
                &service,
                &Ask {
                    files: &["a.d"],
                    ..Ask::default()
                },
            )
            .await
            .expect_err("a blob the store reports missing makes the result incomplete");

        assert_eq!(refused.code(), Code::NotFound);
        Ok(())
    }

    #[tokio::test]
    async fn an_incomplete_result_is_not_found_whatever_was_asked() -> TestResult {
        let rig = Rig::new();
        let mut stored = rig.result()?;
        stored.stderr_digest = Some(to_proto(&Digest::from_bytes(b"never uploaded"))?);
        rig.store(&stored);

        let refused = rig
            .get(&rig.service(), &EVERYTHING)
            .await
            .expect_err("stderr is missing from the store");

        assert_eq!(refused.code(), Code::NotFound);
        Ok(())
    }

    #[tokio::test]
    async fn files_are_inlined_in_order_while_the_message_has_room_and_a_smaller_later_one_fits()
    -> TestResult {
        let rig = Rig::new();
        let sizes = [9_000_usize, 3_000, 500];
        let files: Vec<OutputFile> = sizes
            .iter()
            .enumerate()
            .map(|(index, size)| {
                rig.file(
                    &format!("f{index}"),
                    &vec![b'a' + u8::try_from(index)?; *size],
                )
            })
            .collect::<TestResult<_>>()?;
        let stored = ActionResult {
            output_files: files,
            ..ActionResult::default()
        };
        rig.store(&stored);
        // Room for 10,000 bytes beside the result and the slack.
        let limit = stored.encoded_len() as u64 + MESSAGE_SLACK + 10_000;
        let service = rig.service().with_message_limit(limit);

        let got = rig
            .get(
                &service,
                &Ask {
                    files: &["f0", "f1", "f2"],
                    ..Ask::default()
                },
            )
            .await?;

        let inlined: Vec<usize> = got
            .output_files
            .iter()
            .map(|file| file.contents.len())
            .collect();
        assert_eq!(
            inlined,
            [9_000, 0, 500],
            "the second does not fit the 1,000 bytes left, the third does"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_result_gets_no_hint_and_nothing_waits_when_the_budget_has_no_room() -> TestResult {
        let rig = Rig::new();
        let stored = rig.result()?;
        rig.store(&stored);
        let size = stored.encoded_len() as u64;
        let peak = size + framed_len(size);
        let budget = InflightBlobBudget::new(NonZeroBytes::new(peak.into()).ok_or("capacity")?);
        let service = ActionCacheService::new(
            Arc::clone(&rig.actions),
            Arc::clone(&rig.content),
            budget.clone(),
        );

        let got =
            tokio::time::timeout(Duration::from_secs(5), rig.get(&service, &EVERYTHING)).await??;

        assert_eq!(got, stored, "the plain result, digests and no bytes");
        assert_eq!(rig.content.read_calls(), 0, "no read was started");
        assert_eq!(budget.available(), budget.capacity());
        Ok(())
    }

    #[tokio::test]
    async fn a_slow_store_does_not_hold_the_answer_past_the_deadline() -> TestResult {
        let rig = Rig::new();
        let stored = rig.result()?;
        rig.store(&stored);
        let clock = Arc::new(TestClock::default());
        let service = rig.service().with_clock(clock.clone());
        let hold = rig.content.hold_reads();

        let answer = rig.get(&service, &EVERYTHING);
        tokio::pin!(answer);
        // The reads are under way and stuck: the clock is the only thing that moves.
        while rig.content.read_calls() < 3 {
            assert!(futures::poll!(&mut answer).is_pending());
            tokio::task::yield_now().await;
        }
        clock.advance(INLINE_DEADLINE);
        let got = tokio::time::timeout(Duration::from_secs(5), answer).await??;

        assert_eq!(got, stored, "the result as stored, digests and no bytes");
        hold.release();
        Ok(())
    }
}
