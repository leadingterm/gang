//! The typed `gang.toml`: everything that is the same for every plugin set, generic over the
//! plugin configuration types `gang_spi::compose!` generates.
//!
//! ```
//! use std::fmt;
//! use std::path::PathBuf;
//!
//! use gang_config::{
//!     ConfigError, FleetOptionsError, FleetOptionsTable, GangConfig,
//!     PluginSet, SandboxSelection,
//! };
//! use gang_types::{AuthenticationSettings, Bytes, MemorySettings, WorkerField, WorkerReads};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
//! #[serde(rename_all = "snake_case")]
//! enum Backend {
//!     Local {},
//! }
//!
//! impl MemorySettings for Backend {
//!     fn declared_memory(&self) -> Bytes {
//!         Bytes::new(0)
//!     }
//! }
//!
//! #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
//! enum SandboxKey {
//!     #[serde(rename = "noop")]
//!     Noop,
//! }
//!
//! impl fmt::Display for SandboxKey {
//!     fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
//!         match self {
//!             Self::Noop => formatter.write_str("noop"),
//!         }
//!     }
//! }
//!
//! #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
//! struct Sandboxes {
//!     noop: Option<toml::Table>,
//! }
//!
//! impl SandboxSelection for Sandboxes {
//!     type Key = SandboxKey;
//!
//!     fn is_configured(&self, key: SandboxKey) -> bool {
//!         match key {
//!             SandboxKey::Noop => self.noop.is_some(),
//!         }
//!     }
//!     fn supports_capability(&self, _: SandboxKey, _: gang_types::Capability) -> bool {
//!         false
//!     }
//!

//!     fn try_for_each_program<E>(
//!         &mut self,
//!         _key: SandboxKey,
//!         _visit: impl FnMut(&mut PathBuf) -> Result<(), E>,
//!     ) -> Result<(), E> {
//!         Ok(())
//!     }
//!
//!     fn try_for_each_root<E>(
//!         &mut self,
//!         _key: SandboxKey,
//!         _visit: impl FnMut(&mut gang_types::AbsolutePathBuf) -> Result<(), E>,
//!     ) -> Result<(), E> {
//!         Ok(())
//!     }
//! }
//!
//! impl AuthenticationSettings for Backend {}
//!
//! impl WorkerReads for Backend {
//!     const FIELDS: &'static [WorkerField] = &[];
//! }
//!
//! impl WorkerReads for Sandboxes {
//!     const FIELDS: &'static [WorkerField] = &[];
//! }
//!
//! #[derive(Debug)]
//! struct Plugins;
//!
//! impl PluginSet for Plugins {
//!     type Provisioner = Backend;
//!     type Cache = Backend;
//!     type Signer = Backend;
//!     type Database = Backend;
//!     type SandboxKey = SandboxKey;
//!     type Sandbox = Sandboxes;
//!     type IdentityProvider = Backend;
//!     type ClientAuthentication = Backend;
//!     type WorkerAuthentication = Backend;
//!     type Limits = Backend;
//!     type FleetOptions = ();
//!
//!     fn fleet_options(_: &Backend, _: FleetOptionsTable) -> Result<(), FleetOptionsError> {
//!         Ok(())
//!     }
//!
//!     fn option_properties(_: &()) -> Vec<(&'static str, String)> {
//!         Vec::new()
//!     }
//! }
//!
//! let rejected = "poll_interval = \"1s\"".parse::<GangConfig<Plugins>>();
//! assert!(matches!(rejected, Err(ConfigError::Gang(_))));
//! let old = "[scheduler.nativelink]\n".parse::<GangConfig<Plugins>>();
//! assert!(matches!(old, Err(ConfigError::Gang(_))));
//! let unrelated = "[not_scheduler]\n".parse::<GangConfig<Plugins>>();
//! assert!(matches!(unrelated, Err(ConfigError::Gang(_))));
//! let nested = "[server]\nscheduler = 1\n".parse::<GangConfig<Plugins>>();
//! assert!(matches!(nested, Err(ConfigError::Gang(_))));
//! ```

mod action_resources;
mod actions;
mod authentication_config;
mod builds_config;
mod ca_pin_setting;
mod client_secret;
mod dashboard_config;
mod declared_memory;
mod endpoint;
mod errors;
mod execution_config;
mod fleet_policy;
mod fleets;
mod gang_config;
mod http2_config;
mod identity_config;
mod metrics_config;
mod open_file_limit;
mod plugin_set;
mod proxy_protocol_config;
mod rate_limit_config;
mod role_config;
mod sandbox_file;
mod scaling;
mod scheduled_minimum;
mod server_config;
mod worker_config;
mod worker_view;

pub use action_resources::{
    ColdStartTuning, CpuTuning, DiskEnforcement, DiskMinReservation, DiskTuning, EscalationError,
    EscalationPercent, MemoryEnforcement, MemoryTuning, MinReservation, WholeKib,
};
pub use actions::{
    ActionsConfig, HeadroomTuning, HistoryHalfLife, HistoryMemoryBudget, HistoryWindow,
    QueuedLogInterval, SiblingHistoryTuning, WholeSeconds,
};
pub use authentication_config::AuthenticationConfig;
pub use builds_config::BuildsConfig;
pub use ca_pin_setting::CaPinSetting;
pub use client_secret::{ClientSecretSource, SecretFileError};
pub use dashboard_config::{DashboardConfig, DashboardLogin, DeviceConfig};
pub use declared_memory::DeclaredMemory;
pub use endpoint::ListenerUrlError;
pub use errors::{
    CaPinSettingError, ConfigError, Http2BudgetError, MemoryBudgetError, PaybackPercentError,
    SourceLimitError, WaterlinePercentError,
};
pub use execution_config::{ExecutionConfig, InputTrees};
pub use fleet_policy::{FleetPolicy, InstanceBounds, InstanceBoundsError, ScheduledMinimumError};
pub use fleets::{FleetConfig, FleetMember, Fleets, RawFleet};
pub use gang_config::{Document, GangConfig};
pub use http2_config::{
    Http2Config, KeepaliveTimeout, MIN_RECEIVE_WINDOW, ReceiveWindow, STREAM_SEND_BUFFER,
};
pub use identity_config::IdentityConfig;
pub use metrics_config::{MetricsConfig, MetricsInterval, MetricsNamespace};
pub use open_file_limit::{OpenFileLimit, OpenFileLimitError};
pub use plugin_set::{
    FleetOptionsError, FleetOptionsTable, PluginSet, SandboxSelection, validated_fleet_options,
};
pub use proxy_protocol_config::ProxyProtocolConfig;
pub use rate_limit_config::{
    BucketConfig, Ipv6PrefixLength, Ipv6PrefixLengthError, RateLimitConfig,
};
pub use role_config::{RoleConfig, RolePrincipal};
pub use sandbox_file::{SANDBOX_FILE_NAME, SandboxFile, SandboxFileError};
pub use scaling::{PaybackPercent, ScalingConfig, ScalingInterval, SourceLimit, WaterlinePercent};
pub use scheduled_minimum::{
    ClockTime, ClockTimeError, IanaTimeZone, ScheduledMinimum, UnknownTimeZone, Weekday, Weekdays,
    WeekdaysError, WindowError,
};
pub use server_config::{
    CacheAdmissionConfig, CacheAdmissionWait, DEFAULT_REQUEST_TIMEOUT, DEFAULT_WORKER_TIMEOUT,
    EndpointTrust, LeadershipConfig, ServerConfig, ServerRole, ServerTransport, Transport,
    WorkerLifecycleConfig,
};
pub use worker_config::{
    DescriptorsPerLease, DescriptorsPerLeaseError, WorkerConfig, WorkerRuntimeConfig,
    WorkerVfsConfig,
};
pub use worker_view::{WorkerFleet, WorkerFleets, WorkerView};
