//! Server-side pieces of `gang server`.
//!
//! The crate composes a Gang server from its ports. One public listener carries the client
//! services and the Gang API, which the controller serves as its fallback; one private listener
//! carries workers. Both listeners open on every controller and refuse new public requests until
//! promotion and after handoff. Only the current promoted holder is healthy and admitting.
//! The original engine keeps its admitted response streams and authenticated worker store I/O
//! while draining to controller-stamped attempt deadlines, then waits for actual routing-away.
//! Each listener is guarded by a plugin that authenticates its callers. The crate also provides the
//! control loop that reconciles fleet capacity against the scheduler's snapshot.
//!
//! A server endpoint is an http or https URL:
//!
//! ```
//! use gang_server::PublicEndpoint;
//! use gang_types::Url;
//!
//! let grpc = Url::parse("grpc://example.com").expect("url parses");
//! assert!(PublicEndpoint::try_new(grpc).is_err());
//! let https = Url::parse("https://example.com").expect("url parses");
//! assert!(PublicEndpoint::try_new(https).is_ok());
//! ```

mod actions;
mod alarms;
mod api;
mod api_error;
mod attempts;
mod authorizer;
mod builds;
mod cache_proxy;
mod cache_usage;
mod client_address;
mod composite;
mod control;
mod cookies;
mod core;
mod dashboard;
mod deployment;
mod device_logins;
mod endpoint;
mod errors;
mod events;
mod gate;
mod health;
mod history;
mod host;
mod hub;
mod identity;
mod info;
mod leadership;
mod listeners;
mod login;
mod operation;
mod principals;
mod protection;
mod proxy_protocol;
mod publish;
mod query;
mod rate_limit;
mod records;
mod renewal_flights;
mod renewal_seal;
mod replacements;
mod resources;
mod responses;
mod revocation;
mod revocation_refresh;
mod rollout;
mod runtime_delay;
mod security;
mod server;
mod settings;
mod stream;
mod ttl_map;
mod worker_lifecycle;

#[cfg(test)]
mod actions_tests;
#[cfg(test)]
mod api_builds_tests;
#[cfg(test)]
mod api_certificates_tests;
#[cfg(test)]
mod api_contract_tests;
#[cfg(test)]
mod api_docs_tests;
#[cfg(test)]
mod api_events_tests;
#[cfg(test)]
mod api_handover_tests;
#[cfg(test)]
mod api_principals_tests;
#[cfg(test)]
mod api_revocation_tests;
#[cfg(test)]
mod api_roles_tests;
#[cfg(test)]
mod api_routing_tests;
#[cfg(test)]
mod api_session_tests;
#[cfg(test)]
mod api_state_tests;
#[cfg(test)]
mod api_test_support;
#[cfg(test)]
mod cache_usage_tests;
#[cfg(test)]
mod composite_tests;
#[cfg(test)]
mod control_tests;
#[cfg(test)]
mod dashboard_tests;
#[cfg(test)]
mod device_api_tests;
#[cfg(test)]
mod gate_tests;
#[cfg(test)]
mod host_tests;
#[cfg(test)]
mod hub_tests;
#[cfg(test)]
mod identity_tests;
#[cfg(test)]
mod leadership_tests;
#[cfg(test)]
mod leading_tests;
#[cfg(test)]
mod listeners_tests;
#[cfg(test)]
mod rate_limit_tests;
#[cfg(test)]
mod revocation_refresh_tests;
#[cfg(test)]
mod security_tests;
#[cfg(test)]
mod serving_tests;
#[cfg(test)]
mod session_login_tests;
#[cfg(test)]
mod session_tests;
#[cfg(test)]
mod shutdown_tests;
#[cfg(test)]
mod stream_tests;
#[cfg(test)]
mod term_baseline_tests;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod test_support_api;
#[cfg(test)]
mod test_support_clock;
#[cfg(test)]
mod test_support_crypto;
#[cfg(test)]
mod test_support_deployment;
#[cfg(test)]
mod test_support_events;
#[cfg(test)]
mod test_support_fleet;
#[cfg(test)]
mod test_support_memory;
#[cfg(test)]
mod test_support_session;
#[cfg(test)]
mod test_support_session_harness;
#[cfg(test)]
mod test_support_verifier;

pub use deployment::{Deployment, Listeners, Parts, Stack};
pub use endpoint::{EndpointRole, PublicEndpoint};
pub use errors::ServerError;
pub use history::{HistoryError, LearnedHistoryStore};
pub use identity::{Provider, Providers};
pub use runtime_delay::{RuntimeRole, watch_runtime_delay};
pub use server::Server;
pub use settings::{
    DeviceSettings, HandshakeSettings, LoginSettings, RequestLimits, ServerSettings, TlsSettings,
    TransportSettings,
};

pub use cache_proxy::{CacheProxy, CacheProxyGate, CacheProxyHealth};
