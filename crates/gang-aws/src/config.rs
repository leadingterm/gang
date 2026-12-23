//! Settings for the AWS plugins, read from the `[provisioner.aws]`, `[cache.s3]` and
//! `[signer.kms]` tables of the gang config.
//!
//! Every struct rejects unknown keys. Each tunable has a default, applied when its key is
//! absent. The types of the fields enforce their bounds, so a config value that parses is valid.

use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
use std::time::Duration;

use gang_types::{
    Audience, BoundedDuration, Bytes, FleetName, MachineClass, NANOS_PER_SECOND, NonZeroBytes,
    NonZeroDuration, Percent, Url,
};
use serde::{Deserialize, Serialize};

use crate::names::{BucketName, FleetTagKey, KeyId, KeyPrefix, MountPoint};
use crate::upload_budget::UploadSizes;
use gang_aws_sdk::{ClientSettings, Region};

/// Suffix that names the on-demand twin of an opted-in fleet's spot group.
pub(crate) const ON_DEMAND_SUFFIX: &str = "-on-demand";

/// Default interval between shared supply group snapshots.
pub(crate) const DEFAULT_SUPPLY_POLL_INTERVAL: NonZeroDuration = NonZeroDuration::from_secs(1);
const DEFAULT_AUTOSCALING_REQUEST_INTERVAL: NonZeroDuration = NonZeroDuration::from_millis(500);
const DEFAULT_ACTIVITY_POLL_INTERVAL: NonZeroDuration = NonZeroDuration::from_secs(60);
pub(crate) const DEFAULT_MUTATION_DEADLINE: NonZeroDuration = NonZeroDuration::from_secs(5);
pub(crate) const DEFAULT_MUTATION_GRACE: NonZeroDuration = NonZeroDuration::from_secs(2);

/// Settings for the `Aws` provisioner plugin, read from the `[provisioner.aws]` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, gang_types::WorkerReads)]
#[serde(deny_unknown_fields)]
pub struct AwsConfig {
    /// AWS region of the Auto Scaling groups, EC2 instances, STS and IMDS calls. Required:
    /// non-empty, only `a-z`, `0-9` and `-`.
    #[worker_reads(worker)]
    pub region: Region,
    /// Absolute path where the root service has mounted the scratch volume. Required. Must not
    /// be `/`. The plugin adopts the volume and never formats or mounts it.
    #[worker_reads(worker)]
    pub scratch_mount_point: MountPoint,
    /// Audience and lifetime requested for workload tokens. Defaults to audience `gang` and
    /// 15 minutes. The audience must be 1 to 1000 characters. The lifetime must be a whole
    /// number of seconds within `1m` to `1h`.
    #[serde(default)]
    #[worker_reads(nested)]
    pub workload_token: WorkloadTokenConfig,
    /// Signing algorithm requested for workload tokens. Default `rs256`; `es384` is the other
    /// choice.
    #[serde(default)]
    #[worker_reads(worker)]
    pub workload_token_algorithm: WorkloadTokenAlgorithm,
    /// Timeouts, attempts and retry backoff of each AWS operation, shared by the provisioner and
    /// the KMS signer. Defaults to 10 seconds per operation, 3 attempts, 3100 milliseconds to
    /// connect, and backoff from one to 20 seconds. See [`ClientSettings`] for each field.
    #[serde(default)]
    #[worker_reads(nested)]
    pub client: ClientSettings,
    /// Budget for one fleet mutation dispatch, excluding preliminary observations. Default `5s`.
    #[serde(default = "default_mutation_deadline")]
    #[worker_reads(
        controller = "read only by the fleet controller's mutation timing (gang-aws/src/plugin.rs:103)"
    )]
    pub mutation_deadline: NonZeroDuration,
    /// Best-effort grace before observing an unknown fleet mutation outcome. Default `2s`.
    #[serde(default = "default_mutation_grace")]
    #[worker_reads(
        controller = "read only by the fleet controller's mutation timing (gang-aws/src/plugin.rs:103)"
    )]
    pub mutation_grace: NonZeroDuration,
    /// How long a healthy worker can bootstrap and a successor waits for a first registration.
    /// Default `90s`.
    #[serde(default = "default_registration_grace")]
    #[worker_reads(
        controller = "read only by the server's worker registration check (gang-server/src/worker_lifecycle.rs:418)"
    )]
    pub registration_grace: NonZeroDuration,
    /// Minimum interval between Auto Scaling HTTP attempts, including SDK retries. Default
    /// `500ms`.
    #[serde(default = "default_autoscaling_request_interval")]
    #[worker_reads(
        controller = "read only to pace the controller's autoscaling client (gang-aws/src/plugin.rs:85)"
    )]
    pub autoscaling_request_interval: NonZeroDuration,
    /// Interval between shared batched supply group snapshots. Mutations read fresh state.
    /// Default `1s`.
    #[serde(default = "default_supply_poll_interval")]
    #[worker_reads(
        controller = "read only by the controller's supply observation (gang-aws/src/plugin.rs:102)"
    )]
    pub supply_poll_interval: NonZeroDuration,
    /// Minimum interval between eligible queue-less history polls, including failures. Default
    /// `60s`. Settled, unchanged groups with acknowledged history need no periodic poll.
    #[serde(default = "default_activity_poll_interval")]
    #[worker_reads(
        controller = "read only by the controller's scaling-activity events loop (gang-aws/src/events.rs:179)"
    )]
    pub activity_poll_interval: NonZeroDuration,
    /// Bound on each instance metadata (IMDS) request. Default `1s`. Must be greater than zero.
    #[serde(default = "default_imds_request_timeout")]
    #[worker_reads(worker)]
    pub imds_request_timeout: NonZeroDuration,
    /// Key of the EC2 instance tag, readable through the instance metadata service, that names
    /// the node's fleet. Defaults to `gang-fleet`. Must be 1 to 128 characters of `a-z`, `A-Z`, `0-9` and
    /// `_ . : = + - @ ,`, and must not be `.`, `..` or `_index`, which the instance metadata
    /// service reserves.
    #[serde(default)]
    #[worker_reads(worker)]
    pub fleet_tag_key: FleetTagKey,
    /// Whether `SetDesiredCapacity` waits for the Auto Scaling group's cooldown. Default
    /// `ignore`, which applies the capacity change at once; `honor` waits for the cooldown.
    #[serde(default)]
    #[worker_reads(
        controller = "read only by the controller's fleet capacity cooldown (gang-aws/src/plugin.rs:98)"
    )]
    pub set_capacity_cooldown: CooldownPolicy,
    /// Optional SQS queue carrying `EventBridge` infrastructure observations.
    #[serde(default)]
    #[worker_reads(
        controller = "read only by the controller's events consumer (gang-aws/src/events.rs:175)"
    )]
    pub events_queue_url: Option<Url>,
    /// Maximum number of messages received at once, from 1 to 10.
    #[serde(
        default = "default_event_batch_limit",
        deserialize_with = "deserialize_event_batch_limit"
    )]
    #[worker_reads(
        controller = "read only by the controller's events consumer (gang-aws/src/events.rs:176)"
    )]
    pub event_batch_limit: u8,
    /// How long received messages remain invisible, in whole seconds up to 12 hours.
    #[serde(
        default = "default_event_visibility_timeout",
        deserialize_with = "deserialize_event_visibility_timeout"
    )]
    #[worker_reads(
        controller = "read only by the controller's events consumer (gang-aws/src/events.rs:177)"
    )]
    pub event_visibility_timeout: NonZeroDuration,
    /// Age of scaling activities considered for infrastructure observations.
    #[serde(default = "default_activity_history_window")]
    #[worker_reads(
        controller = "read only by the controller's scaling-activity events loop (gang-aws/src/events.rs:178)"
    )]
    pub activity_history_window: NonZeroDuration,
    /// Maximum scaling activities inspected per group, from 1 to 1000.
    #[serde(
        default = "default_activity_limit",
        deserialize_with = "deserialize_activity_limit"
    )]
    #[worker_reads(
        controller = "read only by the controller's scaling-activity events loop (gang-aws/src/events.rs:180)"
    )]
    pub activity_limit: u32,
}

const fn default_autoscaling_request_interval() -> NonZeroDuration {
    DEFAULT_AUTOSCALING_REQUEST_INTERVAL
}
const fn default_mutation_deadline() -> NonZeroDuration {
    DEFAULT_MUTATION_DEADLINE
}
const fn default_mutation_grace() -> NonZeroDuration {
    DEFAULT_MUTATION_GRACE
}
const fn default_registration_grace() -> NonZeroDuration {
    NonZeroDuration::from_secs(90)
}
const fn default_supply_poll_interval() -> NonZeroDuration {
    DEFAULT_SUPPLY_POLL_INTERVAL
}
const fn default_activity_poll_interval() -> NonZeroDuration {
    DEFAULT_ACTIVITY_POLL_INTERVAL
}

const fn default_event_batch_limit() -> u8 {
    10
}
const fn default_activity_limit() -> u32 {
    100
}
const fn default_event_visibility_timeout() -> NonZeroDuration {
    NonZeroDuration::from_secs(30)
}
const fn default_activity_history_window() -> NonZeroDuration {
    NonZeroDuration::from_mins(15)
}

fn deserialize_event_batch_limit<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<u8, D::Error> {
    let value = u8::deserialize(deserializer)?;
    if (1..=10).contains(&value) {
        Ok(value)
    } else {
        Err(serde::de::Error::custom(
            "event_batch_limit must be between 1 and 10",
        ))
    }
}

fn deserialize_activity_limit<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<u32, D::Error> {
    let value = u32::deserialize(deserializer)?;
    if (1..=1000).contains(&value) {
        Ok(value)
    } else {
        Err(serde::de::Error::custom(
            "activity_limit must be between 1 and 1000",
        ))
    }
}

fn deserialize_event_visibility_timeout<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<NonZeroDuration, D::Error> {
    let value = NonZeroDuration::deserialize(deserializer)?;
    if value.get().subsec_nanos() == 0 && value.get().as_secs() <= 43_200 {
        Ok(value)
    } else {
        Err(serde::de::Error::custom(
            "event_visibility_timeout must be whole seconds up to 12 hours",
        ))
    }
}

/// An STS workload token lifetime: whole seconds from one minute to one hour inclusive.
///
/// `GetWebIdentityToken` requires at least 60 seconds, independently of Gang's client-token bounds.
pub type WorkloadTokenTtl = BoundedDuration<NANOS_PER_SECOND, 60, 3600>;

/// Audience and lifetime requested from STS for a worker's workload token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, gang_types::WorkerReads)]
#[serde(default, deny_unknown_fields)]
pub struct WorkloadTokenConfig {
    /// The audience the token is issued for.
    #[worker_reads(worker)]
    pub audience: Audience,
    /// The lifetime accepted by STS: whole seconds from one minute to one hour inclusive.
    #[worker_reads(worker)]
    pub ttl: WorkloadTokenTtl,
}

impl Default for WorkloadTokenConfig {
    fn default() -> Self {
        Self {
            audience: Audience::DEFAULT,
            ttl: WorkloadTokenTtl::from_units(900),
        }
    }
}

gang_types::string_enum! {
    /// Signing algorithm for workload tokens, written as `rs256` or `es384` in the config.
    #[derive(Default)]
    pub enum WorkloadTokenAlgorithm("workload token algorithm") {
        /// RSASSA-PKCS1-v1_5 with SHA-256. The default.
        #[default]
        Rs256 = "rs256",
        /// ECDSA with P-384 and SHA-384.
        Es384 = "es384",
    }
}

impl WorkloadTokenAlgorithm {
    /// The algorithm name as STS expects it, such as RS256.
    #[must_use]
    pub const fn sts_name(self) -> &'static str {
        match self {
            Self::Rs256 => "RS256",
            Self::Es384 => "ES384",
        }
    }
}

gang_types::string_enum! {
    /// Whether `SetDesiredCapacity` waits for the Auto Scaling group's cooldown. Written as `honor`
    /// or `ignore`.
    #[derive(Default)]
    pub enum CooldownPolicy("cooldown policy") {
        /// Apply the capacity change at once. The default.
        #[default]
        Ignore = "ignore",
        /// Wait for the Auto Scaling group's cooldown to end before the capacity change applies.
        Honor = "honor",
    }
}

impl CooldownPolicy {
    /// Whether the policy waits for the cooldown.
    pub(crate) const fn honors(self) -> bool {
        matches!(self, Self::Honor)
    }
}

gang_types::string_enum! {
    /// Whether a fleet buys spot or on-demand capacity. Written as `spot` or `on-demand`.
    pub enum Capacity("capacity") {
        /// Interruptible capacity, bought at the spot price.
        Spot = "spot",
        /// Capacity at the on-demand price, which AWS does not reclaim.
        OnDemand = "on-demand",
    }
}

/// The `[fleets.options]` table of the `Aws` provisioner.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, gang_spi::FleetOptions)]
#[serde(deny_unknown_fields)]
#[fleet_options(validate = AwsFleetOptions::validate_fallback)]
#[fleet_options(validate_fleets = AwsFleetOptions::validate_twins)]
pub struct AwsFleetOptions {
    /// `spot` or `on-demand`. Actions request it with the `capacity` property.
    pub capacity: Capacity,
    /// Optional qualitative class, for example `gpu`. Actions request it with the
    /// `machine_class` property.
    pub machine_class: Option<MachineClass>,
    /// Presence opts a spot fleet into on-demand fallback: when Spot launches fail, new capacity
    /// is bought on-demand for `retry_spot_after`. Requires `capacity = "spot"`. Launch-only: it
    /// is not a worker property.
    #[option(launch)]
    pub fallback: Option<SpotFallback>,
}

/// Delay before on-demand fallback retries Spot, read from `retry_spot_after`. Must be a whole
/// number of milliseconds from one minute to 24 hours, inclusive. Written as a duration such as
/// `5m`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "NonZeroDuration", into = "NonZeroDuration")]
pub struct RetrySpotAfter(NonZeroDuration);

impl RetrySpotAfter {
    /// Shortest accepted delay, one minute.
    pub const MIN: Self = Self(NonZeroDuration::from_mins(1));
    /// Longest accepted delay, 24 hours.
    pub const MAX: Self = Self(NonZeroDuration::from_hours(24));

    /// Wraps `value` if it is a whole number of milliseconds within [`Self::MIN`] and
    /// [`Self::MAX`], inclusive.
    ///
    /// # Errors
    ///
    /// Returns [`RetrySpotAfterError::OutOfRange`] when `value` lies outside those bounds.
    pub fn try_new(value: Duration) -> Result<Self, RetrySpotAfterError> {
        match NonZeroDuration::try_new(value) {
            Ok(delay) if (Self::MIN.get()..=Self::MAX.get()).contains(&value) => Ok(Self(delay)),
            _ => Err(RetrySpotAfterError::OutOfRange {
                min: Self::MIN.get(),
                max: Self::MAX.get(),
            }),
        }
    }

    /// Returns the delay.
    #[must_use]
    pub const fn get(self) -> Duration {
        self.0.get()
    }
}

impl Default for RetrySpotAfter {
    fn default() -> Self {
        Self(NonZeroDuration::from_mins(5))
    }
}

impl TryFrom<NonZeroDuration> for RetrySpotAfter {
    type Error = RetrySpotAfterError;

    fn try_from(value: NonZeroDuration) -> Result<Self, Self::Error> {
        Self::try_new(value.get())
    }
}

impl From<RetrySpotAfter> for NonZeroDuration {
    fn from(value: RetrySpotAfter) -> Self {
        value.0
    }
}

/// Why a duration is not a valid [`RetrySpotAfter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RetrySpotAfterError {
    /// The duration lies outside the accepted range.
    #[error(
        "retry_spot_after must be a whole number of milliseconds between {} and {}",
        gang_types::duration::display(*.min),
        gang_types::duration::display(*.max)
    )]
    OutOfRange {
        /// Shortest accepted duration.
        min: Duration,
        /// Longest accepted duration.
        max: Duration,
    },
}

/// Opt-in on-demand fallback for a spot fleet, read from `[fleets.options.fallback]`. Every key
/// has a default, so an empty table enables the fallback with the defaults. Rejects unknown keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SpotFallback {
    /// How long after the latest failed Spot launch new capacity is bought on-demand before
    /// Spot is tried again. Defaults to five minutes. Must be within `1m` to `24h`.
    pub retry_spot_after: RetrySpotAfter,
    /// Whether on-demand instances are released before Spot instances when the fleet has
    /// surplus capacity. Defaults to `true`.
    pub drain_on_demand_first: bool,
}

impl Default for SpotFallback {
    fn default() -> Self {
        Self {
            retry_spot_after: RetrySpotAfter::default(),
            drain_on_demand_first: true,
        }
    }
}

/// Encoding used for newly written S3 CAS objects.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum S3Compression {
    /// Store uncompressed bytes.
    #[default]
    None,
    /// Compress suitable objects with Zstandard.
    Zstd,
}

/// Chunking used for newly written S3 CAS objects.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum S3Chunking {
    /// Store each blob as one object.
    #[default]
    None,
    /// Store large blobs as content-defined chunks.
    Fastcdc,
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_default_chunking(value: &S3Chunking) -> bool {
    *value == S3Chunking::None
}

/// Settings for the `S3Cache` plugin, read from the `[cache.s3]` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, gang_types::WorkerReads)]
#[serde(deny_unknown_fields)]
pub struct S3CacheConfig {
    /// AWS region of the bucket. Required: non-empty, only `a-z`, `0-9` and `-`.
    #[worker_reads(worker)]
    pub region: Region,
    /// Name of the bucket that holds cache objects. Required. Must be 3 to 63 characters of
    /// `a-z`, `0-9`, `.` and `-`.
    #[worker_reads(worker)]
    pub bucket: BucketName,
    /// HTTP(S) S3-compatible service endpoint. Unset by default, using the AWS regional endpoint.
    #[serde(default, deserialize_with = "deserialize_s3_endpoint")]
    #[worker_reads(worker)]
    pub endpoint: Option<Url>,
    /// Use path-style addressing, needed by many S3-compatible services. Defaults to false.
    #[serde(default)]
    #[worker_reads(worker)]
    pub force_path_style: bool,
    /// Prefix prepended to every object key. Defaults to an empty string. Must not start with `/`.
    #[serde(default)]
    #[worker_reads(worker)]
    pub key_prefix: KeyPrefix,
    /// Encoding for new CAS objects. Defaults to `none`; both encodings remain readable.
    #[serde(default)]
    #[worker_reads(worker)]
    pub compression: S3Compression,
    /// Chunking for new large CAS objects. Defaults to `none`.
    #[serde(default, skip_serializing_if = "is_default_chunking")]
    #[worker_reads(worker)]
    pub chunking: S3Chunking,
    /// Retry, multipart upload and expiry tuning. Defaults to 6 retries, a 300 millisecond
    /// retry delay, 50% jitter, 10 concurrent uploads, a 5 MiB retry buffer and no expiry.
    /// See [`S3Tuning`] for each field.
    #[serde(default, deserialize_with = "deserialize_tuning")]
    #[worker_reads(nested)]
    pub tuning: S3Tuning,
    /// How often the leader asks `CloudWatch` for the bucket's daily storage metrics. Defaults to
    /// `1h`. Must be at least `1h`. See [`UsageInterval`].
    #[serde(default)]
    #[worker_reads(
        controller = "read only by the server's cache usage reporter (gang-aws/src/cloudwatch.rs:78)"
    )]
    pub usage_interval: UsageInterval,
    /// Timeouts, attempts and retry backoff of each `CloudWatch` request. Defaults to 10 seconds
    /// per operation, 3 attempts, 3100 milliseconds to connect, and backoff from one to 20
    /// seconds. See [`ClientSettings`] for each field.
    #[serde(default)]
    #[worker_reads(nested)]
    pub client: ClientSettings,
}

/// Parses the tuning and rejects values its fields cannot be checked for one by one.
fn deserialize_tuning<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<S3Tuning, D::Error> {
    let tuning = S3Tuning::deserialize(deserializer)?;
    tuning.validate().map_err(serde::de::Error::custom)?;
    Ok(tuning)
}

/// Parses the optional endpoint and rejects schemes the S3 HTTP client cannot use.
fn deserialize_s3_endpoint<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Url>, D::Error> {
    let endpoint = Option::<Url>::deserialize(deserializer)?;
    if endpoint
        .as_ref()
        .is_some_and(|url| !matches!(url.scheme(), "http" | "https"))
    {
        return Err(serde::de::Error::custom(
            "S3 endpoint must use http or https",
        ));
    }
    Ok(endpoint)
}

/// Tuning of the `S3Cache` plugin's retries, multipart uploads and expiry, read from
/// `[cache.s3.tuning]`. Every key has a default. Rejects unknown keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, gang_types::WorkerReads)]
#[serde(default, deny_unknown_fields)]
pub struct S3Tuning {
    /// Retries after a failed request. Defaults to 6.
    #[worker_reads(controller = "dead: no reader outside gang-aws/src/config.rs")]
    pub max_retries: u32,
    /// Base delay between retries. Defaults to 300 milliseconds.
    #[worker_reads(controller = "dead: no reader outside gang-aws/src/config.rs")]
    pub retry_delay: NonZeroDuration,
    /// Random jitter applied to each retry delay, as a percentage of the delay. Defaults to 50%.
    /// Must be 1 to `100`.
    #[worker_reads(controller = "dead: no reader outside gang-aws/src/config.rs")]
    pub retry_jitter_percent: Percent,
    /// Parts of one multipart upload sent in parallel. Defaults to 10. Must be at least 1.
    #[worker_reads(worker)]
    pub multipart_max_concurrent_uploads: NonZeroU32,
    /// Minimum remaining S3 object lifetime before a cached object needs a server-side refresh.
    /// Defaults to `12h`.
    #[worker_reads(worker)]
    pub min_remaining_lifetime: NonZeroDuration,
    /// Maximum concurrent `HeadObject` requests issued by `ContentStore::find_missing`.
    /// Defaults to `128`.
    #[worker_reads(worker)]
    pub head_concurrency: NonZeroUsize,
    /// Maximum concurrent S3 self-copies per cache backend. Defaults to `32`.
    #[worker_reads(worker)]
    pub refresh_concurrency: NonZeroU16,
    /// Maximum blob size uploaded in a single `PutObject` request; larger blobs stream through
    /// multipart upload. Must be at least `5MiB`. Defaults to `5MiB`.
    #[worker_reads(worker)]
    pub single_put_max: SinglePutMax,
    /// Ceiling on the bytes the controller holds for S3 uploads at once, across all uploads and
    /// every path: the buffers of a blob and its compressed copy, the chunker and the chunks
    /// awaiting upload with the bookkeeping of their manifest, and the parts of a multipart
    /// upload with the compressor and the list of completed parts. An upload takes everything it
    /// needs from it when it starts, waiting while others hold it, and never waits for it again, so
    /// it bounds memory, not throughput per upload. Must fund the largest share one upload asks
    /// for (about 129 MiB with the defaults). Defaults to 256 MiB.
    #[worker_reads(worker)]
    pub upload_buffer_bytes: NonZeroBytes,
    /// Maximum number of positive existence entries cached in memory. Defaults to `1_048_576`.
    #[worker_reads(worker)]
    pub existence_cache_entries: NonZeroUsize,
    /// Maximum duration a positive existence entry remains fresh in memory. Defaults to `1h`.
    #[worker_reads(worker)]
    pub existence_ttl: NonZeroDuration,
    /// All the memory small blobs may take on the controller, kept or being read; zero disables
    /// them. A quarter of it is for reads that finish after their caller has gone, so the cache
    /// warms (see [`S3Tuning::small_blob_share`]), the rest holds blobs.
    #[serde(skip_serializing_if = "is_default_small_blob_cache_bytes")]
    #[worker_reads(
        controller = "read only by the controller's content store constructor (gang-aws/src/s3_store.rs:615)"
    )]
    pub small_blob_cache_bytes: Bytes,
    /// Largest blob admitted to the controller cache.
    #[serde(skip_serializing_if = "is_default_small_blob_max_bytes")]
    #[worker_reads(
        controller = "read only by the controller's content store constructor (gang-aws/src/s3_store.rs:616)"
    )]
    pub small_blob_max_bytes: Bytes,
    /// Persist the controller existence cache across restarts.
    #[serde(skip_serializing_if = "is_default_existence_snapshot")]
    #[worker_reads(
        controller = "read only by the controller's warm_cache (gang-aws/src/s3_store.rs:187)"
    )]
    pub existence_snapshot: bool,
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_default_small_blob_cache_bytes(value: &Bytes) -> bool {
    *value == Bytes::mib(256)
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_default_small_blob_max_bytes(value: &Bytes) -> bool {
    *value == Bytes::kib(256)
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_default_existence_snapshot(value: &bool) -> bool {
    *value
}

impl Default for S3Tuning {
    fn default() -> Self {
        Self {
            max_retries: 6,
            retry_delay: NonZeroDuration::from_millis(300),
            retry_jitter_percent: Percent::from_percent(50),
            multipart_max_concurrent_uploads: NonZeroU32::MIN.saturating_add(9),
            min_remaining_lifetime: NonZeroDuration::from_hours(12),
            head_concurrency: NonZeroUsize::MIN.saturating_add(127),
            refresh_concurrency: NonZeroU16::MIN.saturating_add(31),
            single_put_max: SinglePutMax::MIN,
            upload_buffer_bytes: NonZeroBytes::mib(256),
            existence_cache_entries: NonZeroUsize::MIN.saturating_add(1_048_575),
            existence_ttl: NonZeroDuration::from_hours(1),
            small_blob_cache_bytes: Bytes::mib(256),
            small_blob_max_bytes: Bytes::kib(256),
            existence_snapshot: true,
        }
    }
}

impl S3Tuning {
    /// Checks the relations between fields that no field's type can.
    ///
    /// # Errors
    ///
    /// [`S3TuningError`] when `upload_buffer_bytes` cannot fund the largest share one upload asks
    /// for, or a blob the small-blob cache admits is larger than a single request carries.
    pub fn validate(&self) -> Result<(), S3TuningError> {
        let small = self.small_blob_max_bytes.get();
        let single = self.single_put_max.as_u64();
        if small > single {
            return Err(S3TuningError::SmallBlobAboveSinglePut { small, single });
        }
        let budget = self.upload_buffer_bytes.as_u64();
        let required = self.minimum_upload_buffer_bytes();
        if budget < required {
            return Err(S3TuningError::UploadBufferTooSmall { budget, required });
        }
        Ok(())
    }
}

impl S3Tuning {
    /// Splits `small_blob_cache_bytes` into what the cache holds and what the reads that finish
    /// after their caller has gone may hold. Such a read is the only one that outlives its caller,
    /// so the cache warms for the next one; with no budget left, a read stays with its caller and
    /// ends when the caller does. The two parts never exceed the setting, so the declared memory
    /// stays one number.
    #[must_use]
    pub fn small_blob_share(&self) -> SmallBlobShare {
        let total = self.small_blob_cache_bytes.get();
        let fills = total / 4;
        SmallBlobShare {
            cache: total - fills,
            fills,
        }
    }

    /// What `upload_buffer_bytes` must at least fund: the largest share any upload path asks for
    /// at once with these settings, assuming zstd compression and chunking, which the tuning
    /// alone does not say.
    #[must_use]
    pub fn minimum_upload_buffer_bytes(&self) -> u64 {
        UploadSizes::new(self, true).largest(self.small_blob_max_bytes.get())
    }
}

/// How `small_blob_cache_bytes` is shared between the blobs the cache holds and the blobs being
/// read for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SmallBlobShare {
    /// Bytes of blobs the cache keeps.
    pub cache: u64,
    /// Bytes of blobs read for the cache after their callers have gone.
    pub fills: u64,
}

/// Why [`S3Tuning`] is not consistent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum S3TuningError {
    /// The upload buffer budget is below what one upload path holds, so that upload could never
    /// start.
    #[error(
        "upload_buffer_bytes is {budget}B, below the {required}B the largest S3 upload holds; raise it to at least {required}B or lower single_put_max or multipart_max_concurrent_uploads"
    )]
    UploadBufferTooSmall {
        /// The configured `upload_buffer_bytes`.
        budget: u64,
        /// What the largest upload path holds with this tuning.
        required: u64,
    },
    /// The small-blob cache admits blobs that a single request cannot carry.
    #[error(
        "small_blob_max_bytes ({small}B) must not exceed single_put_max ({single}B): small blobs are written in one request"
    )]
    SmallBlobAboveSinglePut {
        /// The configured `small_blob_max_bytes`.
        small: u64,
        /// The configured `single_put_max`.
        single: u64,
    },
}

/// Maximum blob size uploaded in a single `PutObject` request, read from `single_put_max`.
///
/// S3 requires every non-final part of a multipart upload to be at least `5MiB`, so smaller values
/// are rejected. Defaults to `5MiB`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Bytes", into = "Bytes")]
pub struct SinglePutMax(Bytes);

impl SinglePutMax {
    /// Smallest accepted threshold, `5MiB` (S3's minimum non-final multipart part size).
    pub const MIN: Self = Self(Bytes::mib(5));

    /// Wraps `value` if it is at least [`Self::MIN`].
    ///
    /// # Errors
    ///
    /// Returns [`SinglePutMaxError::TooSmall`] when `value` is smaller than [`Self::MIN`].
    pub const fn try_new(value: Bytes) -> Result<Self, SinglePutMaxError> {
        if value.get() >= Self::MIN.0.get() {
            Ok(Self(value))
        } else {
            Err(SinglePutMaxError::TooSmall { min: Self::MIN.0 })
        }
    }

    /// Returns the threshold.
    #[must_use]
    pub const fn get(self) -> Bytes {
        self.0
    }

    /// Returns the threshold in bytes.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0.get()
    }
}

impl Default for SinglePutMax {
    fn default() -> Self {
        Self::MIN
    }
}

impl TryFrom<Bytes> for SinglePutMax {
    type Error = SinglePutMaxError;

    fn try_from(value: Bytes) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl From<SinglePutMax> for Bytes {
    fn from(value: SinglePutMax) -> Self {
        value.0
    }
}

/// Why a size is not a valid [`SinglePutMax`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SinglePutMaxError {
    /// The size is below S3's `5MiB` minimum non-final multipart part size.
    #[error("single_put_max must be at least {}", *.min)]
    TooSmall {
        /// Smallest accepted size.
        min: Bytes,
    },
}

/// How often the leader asks `CloudWatch` for the bucket's storage metrics, read from
/// `usage_interval`. `CloudWatch` reports them once a day, so the interval is at least one hour.
/// Defaults to one hour. Written as a duration such as `6h`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "NonZeroDuration", into = "NonZeroDuration")]
pub struct UsageInterval(NonZeroDuration);

impl UsageInterval {
    /// Shortest accepted interval, one hour.
    pub const MIN: Self = Self(NonZeroDuration::from_hours(1));

    /// Wraps `value` if it is a whole number of milliseconds of at least [`Self::MIN`].
    ///
    /// # Errors
    ///
    /// Returns [`UsageIntervalError::TooShort`] when `value` is shorter than [`Self::MIN`] or
    /// not a valid duration.
    pub fn try_new(value: Duration) -> Result<Self, UsageIntervalError> {
        match NonZeroDuration::try_new(value) {
            Ok(interval) if interval >= Self::MIN.0 => Ok(Self(interval)),
            _ => Err(UsageIntervalError::TooShort {
                min: Self::MIN.get(),
            }),
        }
    }

    /// Returns the interval.
    #[must_use]
    pub const fn get(self) -> Duration {
        self.0.get()
    }
}

impl Default for UsageInterval {
    fn default() -> Self {
        Self::MIN
    }
}

impl TryFrom<NonZeroDuration> for UsageInterval {
    type Error = UsageIntervalError;

    fn try_from(value: NonZeroDuration) -> Result<Self, Self::Error> {
        Self::try_new(value.get())
    }
}

impl From<UsageInterval> for NonZeroDuration {
    fn from(value: UsageInterval) -> Self {
        value.0
    }
}

/// Why a duration is not a valid [`UsageInterval`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum UsageIntervalError {
    /// The duration is shorter than the accepted minimum.
    #[error(
        "usage_interval must be a whole number of milliseconds of at least {}",
        gang_types::duration::display(*.min)
    )]
    TooShort {
        /// Shortest accepted duration.
        min: Duration,
    },
}

/// Settings for the `KmsSigner` plugin, read from the `[signer.kms]` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, gang_types::WorkerReads)]
#[serde(deny_unknown_fields)]
pub struct KmsSignerConfig {
    /// AWS region of the KMS key. Required: non-empty, only `a-z`, `0-9` and `-`.
    #[worker_reads(worker)]
    pub region: Region,
    /// KMS key, as a key id, key ARN or alias. Required and non-empty.
    #[worker_reads(worker)]
    pub key_id: KeyId,
    /// Timeouts, attempts and retry backoff of each KMS operation, shared with the provisioner.
    /// Defaults to 10 seconds per operation, 3 attempts, 3100 milliseconds to connect, and
    /// backoff from one to 20 seconds. See [`ClientSettings`] for each field.
    #[serde(default)]
    #[worker_reads(nested)]
    pub client: ClientSettings,
}

/// Default bound on each instance metadata request.
fn default_imds_request_timeout() -> NonZeroDuration {
    NonZeroDuration::from_secs(1)
}

impl AwsFleetOptions {
    /// Checks that `fallback` is set only on a spot fleet, a rule serde cannot express across
    /// fields. The `FleetOptions` derive calls this from its `validate` hook when the
    /// configuration loads, so a violation fails the parse and names the fleet.
    ///
    /// # Errors
    ///
    /// Returns a lowercase message, without a trailing period, naming the violated rule.
    pub fn validate_fallback(&self) -> Result<(), String> {
        if self.fallback.is_some() && self.capacity != Capacity::Spot {
            return Err("fallback requires capacity = \"spot\"".to_owned());
        }
        Ok(())
    }

    /// Rejects a fleet named like the on-demand twin of another fleet that opts into spot
    /// fallback: both would drive the same Auto Scaling group. Called once with every fleet, when the
    /// configuration loads.
    ///
    /// # Errors
    ///
    /// The rule and both fleet names.
    pub fn validate_twins(fleets: &[(&FleetName, &Self)]) -> Result<(), String> {
        for (name, options) in fleets {
            if options.fallback.is_some() {
                let twin = format!("{name}{ON_DEMAND_SUFFIX}");
                if fleets.iter().any(|(other, _)| other.as_str() == twin) {
                    return Err(format!(
                        "fleet `{twin}` is the on-demand twin of fleet `{name}`, which opts into spot fallback; rename one of them"
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use gang_types::{Bytes, FleetName};
    use serde_json::json;

    use super::{AwsConfig, AwsFleetOptions, RetrySpotAfter, S3CacheConfig, S3Chunking};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn s3_chunking_config_is_opt_in() -> TestResult {
        let base = json!({"region": "us-east-1", "bucket": "example-bucket"});
        let default: S3CacheConfig = serde_json::from_value(base.clone())?;
        assert_eq!(default.chunking, S3Chunking::None);
        assert!(serde_json::to_value(&default)?.get("chunking").is_none());
        let mut configured = base;
        configured["chunking"] = json!("none");
        let explicit: S3CacheConfig = serde_json::from_value(configured.clone())?;
        assert_eq!(explicit, default);
        configured["chunking"] = json!("fastcdc");
        let parsed: S3CacheConfig = serde_json::from_value(configured.clone())?;
        assert_eq!(parsed.chunking, S3Chunking::Fastcdc);
        assert_eq!(serde_json::to_value(parsed)?["chunking"], "fastcdc");
        configured["chunking"] = json!("invalid");
        assert!(serde_json::from_value::<S3CacheConfig>(configured).is_err());
        Ok(())
    }

    #[test]
    fn observation_intervals_default_and_reject_zero() -> TestResult {
        let config: AwsConfig = serde_json::from_value(json!({
            "region": "us-east-1",
            "scratch_mount_point": "/mnt/scratch"
        }))?;
        assert_eq!(
            config.autoscaling_request_interval.get(),
            Duration::from_millis(500)
        );
        assert_eq!(config.supply_poll_interval.get(), Duration::from_secs(1));
        assert_eq!(config.activity_poll_interval.get(), Duration::from_mins(1));

        for key in [
            "autoscaling_request_interval",
            "supply_poll_interval",
            "activity_poll_interval",
        ] {
            let mut value = json!({
                "region": "us-east-1",
                "scratch_mount_point": "/mnt/scratch"
            });
            value[key] = json!("0s");
            assert!(
                serde_json::from_value::<AwsConfig>(value.clone()).is_err(),
                "{key}"
            );
            value[key] = json!("2s");
            let configured: AwsConfig = serde_json::from_value(value)?;
            let interval = match key {
                "autoscaling_request_interval" => configured.autoscaling_request_interval,
                "supply_poll_interval" => configured.supply_poll_interval,
                _ => configured.activity_poll_interval,
            };
            assert_eq!(interval.get(), Duration::from_secs(2));
        }
        Ok(())
    }

    #[test]
    fn rejects_unknown_capacity_with_expected_names() {
        let result = serde_json::from_value::<AwsFleetOptions>(json!({
            "capacity": "reserved"
        }));
        assert!(matches!(result, Err(error) if error.to_string().contains("spot, on-demand")));
    }

    #[test]
    fn a_fleet_named_like_a_fallback_twin_is_rejected() -> TestResult {
        let worker = FleetName::try_new("worker")?;
        let twin = FleetName::try_new("worker-on-demand")?;
        let spot: AwsFleetOptions = serde_json::from_value(json!({
            "capacity": "spot",
            "fallback": {}
        }))?;
        let plain: AwsFleetOptions = serde_json::from_value(json!({
            "capacity": "on-demand"
        }))?;
        assert_eq!(
            AwsFleetOptions::validate_twins(&[(&worker, &spot), (&twin, &plain)]),
            Err("fleet `worker-on-demand` is the on-demand twin of fleet `worker`, which opts into spot fallback; rename one of them".to_owned())
        );
        Ok(())
    }

    #[test]
    fn a_twin_name_without_fallback_is_accepted() -> TestResult {
        let worker = FleetName::try_new("worker")?;
        let twin = FleetName::try_new("worker-on-demand")?;
        let spot: AwsFleetOptions = serde_json::from_value(json!({
            "capacity": "spot"
        }))?;
        let plain: AwsFleetOptions = serde_json::from_value(json!({
            "capacity": "on-demand"
        }))?;
        assert_eq!(
            AwsFleetOptions::validate_twins(&[(&worker, &spot), (&twin, &plain)]),
            Ok(())
        );
        Ok(())
    }

    #[test]
    fn rejects_below_one_minute() {
        assert!(RetrySpotAfter::try_new(Duration::from_secs(59)).is_err());
    }

    #[test]
    fn rejects_above_twenty_four_hours() {
        assert!(RetrySpotAfter::try_new(Duration::from_secs(24 * 3600 + 1)).is_err());
    }

    #[test]
    fn accepts_both_bounds() -> TestResult {
        let min = RetrySpotAfter::try_new(Duration::from_mins(1))?;
        let max = RetrySpotAfter::try_new(Duration::from_hours(24))?;
        assert_eq!(min.get(), Duration::from_mins(1));
        assert_eq!(max.get(), Duration::from_hours(24));
        Ok(())
    }

    #[test]
    fn parses_duration_text() -> TestResult {
        let parsed: RetrySpotAfter = serde_json::from_value(json!("2m"))?;
        assert_eq!(parsed.get(), Duration::from_mins(2));
        Ok(())
    }

    #[test]
    fn default_is_five_minutes() {
        assert_eq!(RetrySpotAfter::default().get(), Duration::from_mins(5));
    }

    #[test]
    fn rejects_a_delay_that_is_not_whole_milliseconds() {
        assert!(
            RetrySpotAfter::try_new(Duration::from_mins(1) + Duration::from_micros(1)).is_err()
        );
    }

    #[test]
    fn s3_tuning_defaults_match_spec() -> TestResult {
        let tuning = super::S3Tuning::default();
        assert_eq!(tuning.head_concurrency.get(), 128);
        assert_eq!(tuning.single_put_max.as_u64(), 5 * 1024 * 1024);
        assert_eq!(tuning.upload_buffer_bytes.get(), Bytes::mib(256));
        assert_eq!(tuning.existence_cache_entries.get(), 1_048_576);
        assert_eq!(tuning.existence_ttl.get(), Duration::from_hours(1));
        assert_eq!(
            tuning.min_remaining_lifetime.get(),
            Duration::from_hours(12)
        );

        let parsed: super::S3Tuning = serde_json::from_value(json!({}))?;
        assert_eq!(parsed, tuning);
        Ok(())
    }

    #[test]
    fn single_put_max_rejects_below_five_mib_and_accepts_five_mib_or_more() -> TestResult {
        for rejected in ["0B", "1B", "1KiB", "4MiB", "5242879B"] {
            assert!(
                serde_json::from_value::<super::S3Tuning>(json!({
                    "single_put_max": rejected
                }))
                .is_err(),
                "{rejected} must be rejected"
            );
        }
        for (accepted, expected) in [
            ("5MiB", 5 * 1024 * 1024_u64),
            ("5242880B", 5 * 1024 * 1024_u64),
            ("16MiB", 16 * 1024 * 1024_u64),
        ] {
            let parsed: super::S3Tuning = serde_json::from_value(json!({
                "single_put_max": accepted
            }))?;
            assert_eq!(parsed.single_put_max.as_u64(), expected);
        }
        assert!(serde_json::from_value::<super::S3Tuning>(json!({"head_concurrency": 0})).is_err());
        assert!(
            serde_json::from_value::<super::S3Tuning>(json!({"existence_cache_entries": 0}))
                .is_err()
        );
        assert!(serde_json::from_value::<super::S3Tuning>(json!({"existence_ttl": "0s"})).is_err());
        assert!(
            serde_json::from_value::<super::S3Tuning>(json!({"min_remaining_lifetime": "0s"}))
                .is_err()
        );
        assert!(
            serde_json::from_value::<super::S3Tuning>(json!({"consider_expired_after": "6d"}))
                .is_err()
        );
        Ok(())
    }
}

#[cfg(test)]
mod worker_reads_tests {
    use gang_types::{WorkerField, WorkerReads, worker_paths};

    use super::{AwsConfig, KmsSignerConfig, S3CacheConfig};

    fn worker_leaves(prefix: &str, fields: &[WorkerField]) -> Vec<String> {
        let mut paths = Vec::new();
        worker_paths(prefix, fields, &mut paths);
        paths.sort();
        paths
    }

    #[test]
    fn aws_plugin_sections_roll_workers_only_for_their_worker_keys() {
        assert_eq!(
            worker_leaves("provisioner.aws", AwsConfig::FIELDS),
            [
                "provisioner.aws.client.connect_timeout",
                "provisioner.aws.client.max_attempts",
                "provisioner.aws.client.request_timeout",
                "provisioner.aws.client.retry_initial_backoff",
                "provisioner.aws.client.retry_max_backoff",
                "provisioner.aws.fleet_tag_key",
                "provisioner.aws.imds_request_timeout",
                "provisioner.aws.region",
                "provisioner.aws.scratch_mount_point",
                "provisioner.aws.workload_token.audience",
                "provisioner.aws.workload_token.ttl",
                "provisioner.aws.workload_token_algorithm",
            ],
        );
        assert_eq!(
            worker_leaves("cache.s3", S3CacheConfig::FIELDS),
            [
                "cache.s3.bucket",
                "cache.s3.chunking",
                "cache.s3.client.connect_timeout",
                "cache.s3.client.max_attempts",
                "cache.s3.client.request_timeout",
                "cache.s3.client.retry_initial_backoff",
                "cache.s3.client.retry_max_backoff",
                "cache.s3.compression",
                "cache.s3.endpoint",
                "cache.s3.force_path_style",
                "cache.s3.key_prefix",
                "cache.s3.region",
                "cache.s3.tuning.existence_cache_entries",
                "cache.s3.tuning.existence_ttl",
                "cache.s3.tuning.head_concurrency",
                "cache.s3.tuning.min_remaining_lifetime",
                "cache.s3.tuning.multipart_max_concurrent_uploads",
                "cache.s3.tuning.refresh_concurrency",
                "cache.s3.tuning.single_put_max",
                "cache.s3.tuning.upload_buffer_bytes",
            ],
        );
        assert_eq!(
            worker_leaves("signer.kms", KmsSignerConfig::FIELDS),
            [
                "signer.kms.client.connect_timeout",
                "signer.kms.client.max_attempts",
                "signer.kms.client.request_timeout",
                "signer.kms.client.retry_initial_backoff",
                "signer.kms.client.retry_max_backoff",
                "signer.kms.key_id",
                "signer.kms.region",
            ],
        );
    }
}
