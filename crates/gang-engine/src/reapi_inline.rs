//! The bytes a client asked to have inlined in an `ActionResult` (`inline_stdout`,
//! `inline_stderr`, `inline_output_files`), read from the content store at lookup time.
//!
//! A hint, never an error: what cannot be inlined (too large, absent, unreadable, no room in the
//! message or the in-flight budget, or too slow) is left out, with its digest, and the client reads
//! it as it would without the hint.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt as _;
use futures::stream;
use gang_clock::Clock;
use gang_reapi::build::bazel::remote::execution::v2::{
    ActionResult, Digest as ProtoDigest, ExecuteRequest, GetActionResultRequest, OutputFile,
};
use gang_reapi::from_proto;
use gang_spi::{ByteRange, ContentStore, PortError};
use gang_types::Digest;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, Meter};
use prost::Message as _;
use prost::encoding::encoded_len_varint;

use crate::cache_frame::framed_len;
use crate::reapi_ac::action_result_is_complete;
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

/// What a message carries besides the inlined bytes: the envelope of the response, which the
/// result's own length does not include.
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
    fn is_empty(&self) -> bool {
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
struct Plan {
    reads: Vec<(Slot, Digest)>,
    permit: Option<BlobPermit>,
}

/// How a hint ended, for the `result` attribute of `gang.action_cache.inline`. Every hint ends in
/// exactly one of them.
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

/// The part of a cache that serves output bytes: the store they come from, the in-flight budget
/// they are charged to, the message size they must fit and the clock that bounds the wait.
///
/// The action cache and the execution service are both built from one, so what a response may
/// carry is decided in one place, and a service cannot be built without it.
pub struct Inliner<C> {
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

impl<C> Inliner<C> {
    /// Serves the output bytes of `content` into responses of at most `message_limit` bytes,
    /// charged to `budget`, waiting on `clock`, and reports to `meter`.
    #[must_use]
    pub fn new(
        content: Arc<C>,
        budget: InflightBlobBudget,
        message_limit: u64,
        clock: Arc<dyn Clock>,
        meter: &Meter,
    ) -> Self {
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

    pub(crate) fn content(&self) -> &Arc<C> {
        &self.content
    }

    pub(crate) fn budget(&self) -> &InflightBlobBudget {
        &self.budget
    }

    pub(crate) fn message_limit(&self) -> u64 {
        self.message_limit
    }

    pub(crate) fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    fn count(&self, outcome: Outcome, hints: usize) {
        if hints > 0 {
            self.hints.add(
                u64::try_from(hints).unwrap_or(u64::MAX),
                &[KeyValue::new("result", outcome.name())],
            );
        }
    }
}

impl<C: ContentStore> Inliner<C> {
    /// Puts in `result` the bytes `hints` ask for, and drops the bytes it carries for fields that
    /// have a digest, which a client may have written and nothing has checked. Bytes without a
    /// digest (`stdout_raw` of a result that has no `stdout_digest`) exist nowhere else and stay.
    ///
    /// Whether every blob the result names is in the store is checked concurrently with the reads,
    /// and returned with the reservation of the inlined bytes, which the caller holds until the
    /// response has been encoded.
    pub(crate) async fn fill_checked(
        &self,
        result: &mut ActionResult,
        hints: &InlineHints,
    ) -> (Result<bool, PortError>, Option<BlobPermit>) {
        strip(result);
        let Plan { reads, permit } = self.plan(result, hints);
        if reads.is_empty() {
            return (
                action_result_is_complete(self.content.as_ref(), result).await,
                None,
            );
        }
        let (complete, filled) = tokio::join!(
            action_result_is_complete(self.content.as_ref(), result),
            self.read(reads)
        );
        apply(result, filled);
        (complete, permit)
    }

    /// [`Self::fill_checked`] for a result whose blobs are known to be in the store: one a worker
    /// has just uploaded.
    pub(crate) async fn fill(
        &self,
        result: &mut ActionResult,
        hints: &InlineHints,
    ) -> Option<BlobPermit> {
        strip(result);
        let Plan { reads, permit } = self.plan(result, hints);
        if !reads.is_empty() {
            apply(result, self.read(reads).await);
        }
        permit
    }

    /// Chooses what to read for `hints`, and reserves its bytes without waiting for them.
    fn plan(&self, result: &ActionResult, hints: &InlineHints) -> Plan {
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
            let added = added_len(result, slot, digest.size());
            if digest.size() > per_blob {
                self.count(Outcome::TooLarge, 1);
            } else if added > room {
                self.count(Outcome::NoRoom, 1);
            } else {
                room -= added;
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
        self.count(Outcome::NoRoom, reads.len());
        none
    }

    /// Reads what a [`Plan`] chose, concurrently, until all of it is read or [`INLINE_DEADLINE`]
    /// has passed: whatever was read by then is returned.
    async fn read(&self, wanted: Vec<(Slot, Digest)>) -> Vec<(Slot, Bytes)> {
        let started = self.clock.monotonic();
        let count = wanted.len();
        let mut filled = Vec::with_capacity(count);
        let mut unreadable = 0_usize;
        let mut reads = stream::iter(wanted)
            .map(|(slot, digest)| async move { (slot, self.read_blob(digest).await) })
            .buffer_unordered(INLINE_READS);
        // A read that is still running at the deadline is dropped.
        let _ = Clock::timeout(&self.clock.as_ref(), INLINE_DEADLINE, async {
            while let Some((slot, bytes)) = reads.next().await {
                match bytes {
                    Some(bytes) => filled.push((slot, bytes)),
                    None => unreadable += 1,
                }
            }
        })
        .await;
        self.count(Outcome::Filled, filled.len());
        self.count(Outcome::Unreadable, unreadable);
        self.count(Outcome::Late, count - filled.len() - unreadable);
        self.wait.record(
            self.clock
                .monotonic()
                .saturating_duration_since(started)
                .as_secs_f64(),
            &[],
        );
        filled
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
            .inspect_err(|error| tracing::warn!(%error, %digest, "inline read failed"))
            .ok()??;
        let bytes = stream
            .collect()
            .await
            .inspect_err(|error| tracing::warn!(%error, %digest, "inline read failed"))
            .ok()?;
        let expected = digest.size();
        let actual = bytes.len();
        if actual as u64 != expected {
            tracing::warn!(%digest, expected, actual, "inline read size mismatch");
            return None;
        }
        Some(bytes)
    }
}

/// Drops the bytes `result` carries for fields that have a digest.
pub(crate) fn strip(result: &mut ActionResult) {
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
}

/// Puts what was read in `result`.
fn apply(result: &mut ActionResult, filled: Vec<(Slot, Bytes)>) {
    for (slot, bytes) in filled {
        match slot {
            Slot::File(index) => result.output_files[index].contents = bytes,
            Slot::Stdout => result.stdout_raw = bytes,
            Slot::Stderr => result.stderr_raw = bytes,
        }
    }
}

/// The fields of `result` that `hints` ask for and that have a digest, in the order of the
/// request: the files by path, then stdout and stderr. Empty ones need no read.
fn candidates(result: &ActionResult, hints: &InlineHints) -> Vec<(Slot, Digest)> {
    let mut found = Vec::new();
    let mut push = |slot: Slot, proto: Option<&ProtoDigest>| {
        if let Some(Ok(digest)) = proto.map(from_proto)
            && !digest.is_empty()
        {
            found.push((slot, digest));
        }
    };
    if !hints.files.is_empty() {
        let mut by_path: HashMap<&str, usize> = HashMap::with_capacity(result.output_files.len());
        for (index, file) in result.output_files.iter().enumerate() {
            by_path.entry(file.path.as_str()).or_insert(index);
        }
        let mut named = HashSet::new();
        for path in &hints.files {
            if let Some(&index) = by_path.get(path.as_str())
                && named.insert(index)
            {
                push(
                    Slot::File(index),
                    result.output_files[index].digest.as_ref(),
                );
            }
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

/// How many bytes `size` bytes in `slot` add to the encoded `result`: the data, its field key and
/// length prefix, and, for a file, the growth of the length prefix of the file's own message. All
/// of it from prost's own length functions, so it is what `encode` will write.
fn added_len(result: &ActionResult, slot: Slot, size: u64) -> u64 {
    // A field of one byte encodes as key, length (one byte for a length of 1), and the byte.
    let key = |one_byte: usize| one_byte as u64 - 2;
    let field = |key: u64| key + encoded_len_varint(size) as u64 + size;
    match slot {
        Slot::Stdout => field(key(ActionResult {
            stdout_raw: Bytes::from_static(&[0]),
            ..ActionResult::default()
        }
        .encoded_len())),
        Slot::Stderr => field(key(ActionResult {
            stderr_raw: Bytes::from_static(&[0]),
            ..ActionResult::default()
        }
        .encoded_len())),
        Slot::File(index) => {
            let inner = field(key(OutputFile {
                contents: Bytes::from_static(&[0]),
                ..OutputFile::default()
            }
            .encoded_len()));
            let file_len = result.output_files[index].encoded_len() as u64;
            inner + (encoded_len_varint(file_len + inner) - encoded_len_varint(file_len)) as u64
        }
    }
}

/// An [`Inliner`] over `content` and `budget` for tests of the services built from one: a 4 MiB
/// message limit, the system clock, and metrics nobody reads.
#[cfg(test)]
pub(crate) fn inliner_for_tests<C>(content: Arc<C>, budget: InflightBlobBudget) -> Inliner<C> {
    Inliner::new(
        content,
        budget,
        4 * 1024 * 1024,
        Arc::new(gang_clock::SystemClock::new()),
        &opentelemetry::global::meter("test"),
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use gang_clock::TestClock;
    use gang_reapi::build::bazel::remote::execution::v2::action_cache_server::ActionCache;
    use gang_reapi::to_proto;
    use gang_spi::{BlobStream, PortError};
    use gang_testkit::{MemoryActionStore, MemoryContentStore, TestResult};
    use gang_types::NonZeroBytes;
    use tonic::{Code, Request, Status};

    use super::*;
    use crate::emf::{Exported, Series};
    use crate::reapi_ac::ActionCacheService;

    const LIMIT: u64 = 256 * 1024;

    /// The outputs of one cached action, in a store that serves blobs up to [`LIMIT`] from memory.
    struct Rig {
        actions: Arc<MemoryActionStore>,
        content: Arc<MemoryContentStore>,
        action: Digest,
        clock: Arc<TestClock>,
        budget: InflightBlobBudget,
        exported: Exported,
        message_limit: u64,
    }

    /// What a client asks to have inlined.
    #[derive(Default)]
    struct Ask {
        stdout: bool,
        stderr: bool,
        files: &'static [&'static str],
    }

    const EVERYTHING: Ask = Ask {
        stdout: true,
        stderr: true,
        files: &["a.d"],
    };

    impl Rig {
        fn new() -> Self {
            Self::with_budget(InflightBlobBudget::new(NonZeroBytes::mib(16)))
        }

        fn with_budget(budget: InflightBlobBudget) -> Self {
            Self {
                actions: Arc::new(MemoryActionStore::new()),
                content: Arc::new(MemoryContentStore::new().with_small_blob_limit(LIMIT)),
                action: Digest::from_bytes(b"action"),
                clock: Arc::new(TestClock::default()),
                budget,
                exported: Exported::new(),
                message_limit: 4 * 1024 * 1024,
            }
        }

        fn inliner<S>(&self, content: Arc<S>) -> Inliner<S> {
            Inliner::new(
                content,
                self.budget.clone(),
                self.message_limit,
                self.clock.clone(),
                &self.exported.meter("gang.action_cache"),
            )
        }

        fn service(&self) -> ActionCacheService<MemoryContentStore, MemoryActionStore> {
            ActionCacheService::new(
                Arc::clone(&self.actions),
                self.inliner(Arc::clone(&self.content)),
            )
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

        fn request(&self, ask: &Ask) -> Request<GetActionResultRequest> {
            Request::new(GetActionResultRequest {
                action_digest: Some(to_proto(&self.action).expect("digest")),
                inline_stdout: ask.stdout,
                inline_stderr: ask.stderr,
                inline_output_files: ask.files.iter().map(|path| (*path).to_owned()).collect(),
                ..GetActionResultRequest::default()
            })
        }

        async fn get<C: ContentStore>(
            &self,
            service: &ActionCacheService<C, MemoryActionStore>,
            ask: &Ask,
        ) -> Result<ActionResult, Status> {
            service
                .get_action_result(self.request(ask))
                .await
                .map(tonic::Response::into_inner)
        }

        fn results(&self) -> Vec<Series> {
            self.exported.series("gang.action_cache.inline")
        }
    }

    fn digest_of(file: &OutputFile) -> TestResult<Digest> {
        Ok(from_proto(file.digest.as_ref().ok_or("digest")?)?)
    }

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
    async fn the_same_path_named_twice_is_read_once() -> TestResult {
        let rig = Rig::new();
        rig.store(&rig.result()?);
        let ask = Ask {
            files: &["a.d", "a.d", "missing"],
            ..Ask::default()
        };

        let got = rig.get(&rig.service(), &ask).await?;

        assert_eq!(
            got.output_files[0].contents,
            Bytes::from_static(b"deps of a")
        );
        assert_eq!(rig.content.read_calls(), 1);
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
        let service =
            ActionCacheService::new(Arc::clone(&rig.actions), rig.inliner(Arc::clone(&content)));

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
        assert_eq!(rig.results(), [Series::new("unreadable", "counter", 1)]);
        Ok(())
    }

    #[tokio::test]
    async fn bytes_of_another_length_than_the_digest_are_never_inlined() -> TestResult {
        let rig = Rig::new();
        let stored = rig.result()?;
        rig.store(&stored);
        rig.content.plant(
            digest_of(&stored.output_files[0])?,
            Bytes::from_static(b"short"),
        );

        let got = rig.get(&rig.service(), &EVERYTHING).await?;

        assert!(got.output_files[0].contents.is_empty());
        assert_eq!(got.stdout_raw, Bytes::from_static(b"standard output"));
        assert_eq!(
            rig.results(),
            [
                Series::new("filled", "counter", 2),
                Series::new("unreadable", "counter", 1),
            ]
        );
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
        let service = ActionCacheService::new(
            Arc::clone(&rig.actions),
            rig.inliner(Arc::new(ReportsMissing {
                inner: (*rig.content).clone(),
                missing: digest_of(&stored.output_files[0])?,
            })),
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

    /// `added_len` is what the encoder writes, at the sizes where a varint grows: the data's own
    /// length, and the length of the file's message.
    #[test]
    fn what_a_blob_adds_to_the_message_is_what_the_encoder_adds() {
        for size in [1_usize, 126, 127, 128, 129, 16_382, 16_383, 16_384, 70_000] {
            for path_len in [0_usize, 100, 120, 125, 126, 127] {
                let result = ActionResult {
                    output_files: vec![OutputFile {
                        path: "p".repeat(path_len),
                        digest: Some(ProtoDigest {
                            hash: "0".repeat(64),
                            size_bytes: i64::try_from(size).expect("size"),
                        }),
                        ..OutputFile::default()
                    }],
                    ..ActionResult::default()
                };
                let mut filled = result.clone();
                filled.output_files[0].contents = Bytes::from(vec![1; size]);
                assert_eq!(
                    added_len(&result, Slot::File(0), size as u64),
                    (filled.encoded_len() - result.encoded_len()) as u64,
                    "a file of {size} bytes, path of {path_len}"
                );
                for (slot, set) in [(Slot::Stdout, 5_u8), (Slot::Stderr, 7_u8)] {
                    let mut filled = result.clone();
                    if set == 5 {
                        filled.stdout_raw = Bytes::from(vec![1; size]);
                    } else {
                        filled.stderr_raw = Bytes::from(vec![1; size]);
                    }
                    assert_eq!(
                        added_len(&result, slot, size as u64),
                        (filled.encoded_len() - result.encoded_len()) as u64,
                        "{slot:?} of {size} bytes"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn the_message_room_is_charged_what_the_encoder_adds_to_the_byte() -> TestResult {
        let mut rig = Rig::new();
        let sizes = [9_000_usize, 3_000, 500];
        let files = sizes
            .iter()
            .enumerate()
            .map(|(index, size)| {
                rig.file(
                    &format!("f{index}"),
                    &vec![b'a' + u8::try_from(index)?; *size],
                )
            })
            .collect::<TestResult<Vec<_>>>()?;
        let stored = ActionResult {
            output_files: files,
            ..ActionResult::default()
        };
        rig.store(&stored);
        let plain = stored.encoded_len() as u64;
        let first = added_len(&stored, Slot::File(0), 9_000);
        let third = added_len(&stored, Slot::File(2), 500);
        assert!(
            first > 9_000 && third > 500,
            "a field costs more than its data"
        );
        let ask = Ask {
            files: &["f0", "f1", "f2"],
            ..Ask::default()
        };

        // Room for the first and the third to the byte, and for nothing in between; one byte
        // less and the third no longer fits, though its data would.
        let mut inlined = Vec::new();
        for room in [first + third, first + third - 1] {
            rig.message_limit = plain + MESSAGE_SLACK + room;
            let got = rig.get(&rig.service(), &ask).await?;
            assert!(
                got.encoded_len() as u64 <= rig.message_limit - MESSAGE_SLACK,
                "what was inlined fits the message"
            );
            inlined.push(
                got.output_files
                    .iter()
                    .map(|file| file.contents.len())
                    .collect::<Vec<_>>(),
            );
        }

        assert_eq!(inlined, [vec![9_000, 0, 500], vec![9_000, 0, 0]]);
        Ok(())
    }

    #[tokio::test]
    async fn every_hint_ends_in_exactly_one_result() -> TestResult {
        let mut rig = Rig::new();
        let small = |byte: u8, size: usize| vec![byte; size];
        let big = small(b'b', usize::try_from(LIMIT)? + 1);
        let files = vec![
            rig.file("too_large", &big)?,
            rig.file("no_room", &small(b'n', 5_000))?,
            rig.file("unreadable", &small(b'u', 100))?,
            rig.file("filled", &small(b'f', 100))?,
            rig.file("late", &small(b'l', 100))?,
        ];
        let stored = ActionResult {
            output_files: files,
            ..ActionResult::default()
        };
        rig.store(&stored);
        rig.message_limit = stored.encoded_len() as u64 + MESSAGE_SLACK + 3_000;
        rig.content.plant(
            digest_of(&stored.output_files[2])?,
            Bytes::from_static(b"wrong length"),
        );
        let hold = rig
            .content
            .hold_reads([digest_of(&stored.output_files[4])?]);
        let service = rig.service();
        let ask = Ask {
            files: &["too_large", "no_room", "unreadable", "filled", "late"],
            ..Ask::default()
        };

        let answer = rig.get(&service, &ask);
        tokio::pin!(answer);
        // Four reads start; the held one is the only one that cannot end.
        while rig.content.read_calls() < 3 {
            assert!(futures::poll!(&mut answer).is_pending());
            tokio::task::yield_now().await;
        }
        rig.clock.advance(INLINE_DEADLINE);
        let got = tokio::time::timeout(Duration::from_secs(5), answer).await??;
        hold.release();

        let inlined: Vec<&str> = got
            .output_files
            .iter()
            .filter(|file| !file.contents.is_empty())
            .map(|file| file.path.as_str())
            .collect();
        assert_eq!(inlined, ["filled"]);
        assert_eq!(
            rig.results(),
            [
                Series::new("filled", "counter", 1),
                Series::new("late", "counter", 1),
                Series::new("no_room", "counter", 1),
                Series::new("too_large", "counter", 1),
                Series::new("unreadable", "counter", 1),
            ],
            "five hints, five results, none counted twice"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_result_gets_no_hint_and_nothing_waits_when_the_budget_has_no_room() -> TestResult {
        let stored_size = {
            let rig = Rig::new();
            rig.result()?.encoded_len() as u64
        };
        let peak = stored_size + framed_len(stored_size);
        let budget = InflightBlobBudget::new(NonZeroBytes::new(peak.into()).ok_or("capacity")?);
        let rig = Rig::with_budget(budget.clone());
        let stored = rig.result()?;
        rig.store(&stored);

        let got =
            tokio::time::timeout(Duration::from_secs(5), rig.get(&rig.service(), &EVERYTHING))
                .await??;

        assert_eq!(got, stored, "the plain result, digests and no bytes");
        assert_eq!(rig.content.read_calls(), 0, "no read was started");
        assert_eq!(
            budget.available(),
            budget.capacity(),
            "and nothing is left held"
        );
        Ok(())
    }

    #[tokio::test]
    async fn the_inlined_bytes_stay_charged_while_the_response_is_unsent_and_are_freed_after()
    -> TestResult {
        let rig = Rig::new();
        rig.store(&rig.result()?);
        let capacity = rig.budget.capacity();

        let response = rig
            .service()
            .get_action_result(rig.request(&EVERYTHING))
            .await?;

        let size = response.get_ref().encoded_len() as u64;
        assert!(
            capacity - rig.budget.available() >= size,
            "the answer, bytes included, is counted while it is held"
        );
        drop(response);
        assert_eq!(rig.budget.available(), capacity, "freed with the response");
        Ok(())
    }

    #[tokio::test]
    async fn a_lookup_dropped_mid_fill_frees_its_reservation_and_starts_no_more_reads() -> TestResult
    {
        let rig = Rig::new();
        let files = (0..24_u8)
            .map(|index| rig.file(&format!("f{index}"), &[index; 64]))
            .collect::<TestResult<Vec<_>>>()?;
        let digests = files
            .iter()
            .map(digest_of)
            .collect::<TestResult<Vec<_>>>()?;
        rig.store(&ActionResult {
            output_files: files,
            ..ActionResult::default()
        });
        let hold = rig.content.hold_reads(digests);
        let paths: Vec<String> = (0..24).map(|index| format!("f{index}")).collect();
        let request = GetActionResultRequest {
            action_digest: Some(to_proto(&rig.action)?),
            inline_output_files: paths,
            ..GetActionResultRequest::default()
        };
        let service = rig.service();
        let capacity = rig.budget.capacity();

        let mut answer = Box::pin(service.get_action_result(Request::new(request)));
        while rig.content.read_calls() < INLINE_READS {
            assert!(futures::poll!(&mut answer).is_pending());
            tokio::task::yield_now().await;
        }
        assert!(rig.budget.available() < capacity, "the reads are charged");
        drop(answer);

        assert_eq!(
            rig.budget.available(),
            capacity,
            "the client left: freed at once"
        );
        hold.release();
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            rig.content.read_calls(),
            INLINE_READS,
            "no read was started for a client that is gone"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_slow_store_does_not_hold_the_answer_past_the_deadline() -> TestResult {
        let rig = Rig::new();
        let stored = rig.result()?;
        rig.store(&stored);
        let hold = rig.content.hold_reads([
            digest_of(&stored.output_files[0])?,
            from_proto(stored.stdout_digest.as_ref().ok_or("digest")?)?,
            from_proto(stored.stderr_digest.as_ref().ok_or("digest")?)?,
        ]);
        let service = rig.service();

        let answer = rig.get(&service, &EVERYTHING);
        tokio::pin!(answer);
        // The reads are under way and stuck: the clock is the only thing that moves.
        while rig.content.read_calls() < 3 {
            assert!(futures::poll!(&mut answer).is_pending());
            tokio::task::yield_now().await;
        }
        rig.clock.advance(INLINE_DEADLINE);
        let got = tokio::time::timeout(Duration::from_secs(5), answer).await??;

        assert_eq!(got, stored, "the result as stored, digests and no bytes");
        hold.release();
        Ok(())
    }
}
