//! Test-support kit shared by the workspace's test crates.
//!
//! This crate is test support: depend on it only from `[dev-dependencies]`. Production code never depends on it.
//!
//! The kit serves the workspace's tests and the end-to-end harness.
//!
//! The kit provides:
//!
//! - [`fork_gate`]: the process-wide gate between lifetime-lock users and child spawns.
//! - [`with_subscriber`]: runs a closure under a scoped tracing subscriber that other test threads cannot blind.
//! - [`ChildTest`]: a test of the running binary that another test re-executes in a child process and requires to complete.
//! - `run_answering`: drives interactive commands on a pseudo-terminal on Unix.
//! - [`TestResult`]: the result type test functions return.
//! - [`assert_sources_not_repeated`]: the error-message check for `every_variant()` tests.
//! - [`park_then_signal`]: a wrapper that signals once its future first parks, so tests can order wake-ups.
//! - [`ready_now`]: polls a future once, for tests asserting that an operation completes without waiting.
//! - [`must_ready`]: polls once and asserts that a future completes without waiting.
//! - [`FakeCache`]: a cache whose stores are in memory.
//! - [`ClosedPort`]: a loopback port that refuses connections and that nothing else can take.
//! - [`TestSigner`], [`FailingSigner`], [`WrongKeySigner`], [`GarbageSigner`]: deterministic certificate signers.
//! - [`TestAuthority`] and [`TestLeaf`]: a throwaway certificate authority that issues TLS test certificates.
//! - [`FakeRepository`]: an in-memory state repository with failure injection.
//! - [`Fixture`] and [`database_contract`]: shared database contract checks.
//! - [`FakeDynamoDb`]: an in-memory `DynamoDB` protocol server.
//! - [`ScriptedProbe`] and [`probe_contract`]: a capability probe driven by a script, and the contract every probe passes.
//! - [`FakeProvisioner`]: a configurable fleet and worker-side provisioner.
//! - [`FakeScheduler`] and its [`Controller`], [`Behaviour`] and [`CallCount`] helpers.
//! - [`TestPlugins`], [`OpaquePlugins`] and [`STANDARD_GANG_TOML`]: plugin sets and a standard configuration.
//! - [`fleet_policy`], [`fleet_of`], [`fleet`] and [`scheduled_minimum`]: sample fleet builders.
//! - [`worker_on`] and [`worker_id`]: deterministic worker identifiers for an instance.
//! - [`generate_es256_key`]: generate the signing key and JWK that test issuers publish.
//! - [`signer_contract`]: checks the shared certificate signer boundary.
//!
//! ```
//! # use gang_testkit::{TestResult, fleet_policy};
//! # fn main() -> TestResult {
//! let policy = fleet_policy("workers")?;
//! assert_eq!(policy.instances.max().get(), 4);
//! # Ok(())
//! # }
//! ```

mod builders;
mod cache;
mod call_log;
mod child_test;
mod closed_port;
/// Shared contract checks for database implementations.
pub mod database_contract;
mod errors;
/// Shared contract checks for expiring record implementations.
pub mod expiring_contract;
mod fake_dynamodb;
/// Deterministic fencing permissions for tests.
pub mod fence;
pub mod fork_gate;
mod generation;
mod jwt;
/// Shared contract checks for a worker told to kill an attempt.
pub mod kill_contract;
/// Shared contract checks for leader lease implementations.
pub mod lease_contract;
mod limits;
mod park;
mod plugins;
mod postgres;
mod probe;
/// The contract suite that every `CapabilityProbe` must pass.
pub mod probe_contract;
mod provisioner;
/// Shared contract checks for `ProvisionerPort` implementations.
pub mod provisioner_contract;
#[cfg(unix)]
mod pty;
mod repository;
/// The contract suite that every `StateRepositoryPort` implementation must pass.
pub mod repository_contract;
mod sandbox;
mod scheduler;
/// Shared contract checks for database schema compatibility.
pub mod schema_contract;
mod signer;
/// The contract suite that every `CertificateSignerPort` implementation must pass.
pub mod signer_contract;
mod stores;
mod uploads;

mod subscriber;
mod test_result;
mod tls_authority;
mod worker;

pub use builders::{fleet, fleet_of, fleet_policy, scheduled_minimum};
pub use cache::FakeCache;
pub use call_log::CallLog;
pub use child_test::ChildTest;
pub use closed_port::ClosedPort;
pub use database_contract::Fixture;
pub use errors::assert_sources_not_repeated;
pub use fake_dynamodb::{FakeDynamoDb, FakeDynamoError};
pub use generation::{GenerationCase, assert_generation_contract};
pub use jwt::generate_es256_key;
pub use limits::{LimitsStep, RecordedScope, RecordingLimits};
pub use park::{must_ready, park_then_signal, ready_now};
pub use plugins::{
    BoxedSection, Opaque, OpaquePlugins, STANDARD_GANG_TOML, SandboxConfig, SandboxKey, TestLimits,
    TestPluginSet, TestPlugins,
};
pub use postgres::{
    POSTGRES_ARCHIVE_ENV, PostgresError, PostgresServer, SUPERUSER, shared_postgres,
};
pub use probe::{Refusal, ScriptedProbe};
pub use provisioner::{FakeProvisioner, FleetCall};
#[cfg(unix)]
pub use pty::{PtyOutput, run_answering};
pub use repository::FakeRepository;
pub use sandbox::{ScriptedSandbox, StartedAction};
pub use scheduler::{
    Behaviour, CallCount, Controller, FakeScheduler, FakeWorker, Received, RecordedSpec,
    RecordedTls, Side,
};
pub use signer::{
    AUTHORITY_SEED, FailingSigner, GarbageSigner, TestSigner, WrongKeySigner, signing_key,
};
pub use stores::{
    MemoryActionStore, MemoryContentStore, action_store_contract, content_empty_digest,
    content_store_contract, content_write_and_read_ranges, content_write_verification,
};
pub use subscriber::with_subscriber;
pub use test_result::TestResult;
pub use tls_authority::{
    ExtendedKeyUsagePurpose, TestAuthority, TestLeaf, TlsFixtureError, Window,
};
pub use uploads::{MemoryUploadSessionStore, upload_session_contract};
pub use worker::{worker_id, worker_on};
