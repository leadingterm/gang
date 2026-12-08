//! Configuration for the native execution [`Engine`](crate::Engine) (`§9`).

use std::num::NonZeroUsize;
use std::sync::Arc;

use gang_config::{
    CacheAdmissionConfig, DEFAULT_WORKER_TIMEOUT, Http2BudgetError, Http2Config, MetricsConfig,
    MetricsInterval, OpenFileLimit, ServerConfig, WholeSeconds, WorkerConfig,
};
use gang_types::{Bytes, NonZeroBytes, NonZeroDuration, Url};

use crate::actor::{
    DEFAULT_ASSIGN_INLINE_MAX, DEFAULT_SCHEDULER_BATCH, DEFAULT_SCHEDULER_QUEUE_DEPTH,
    DEFAULT_WORKER_OUTBOUND_DEPTH,
};
use crate::reapi_cas::minimum_cache_budget;

/// Default timeout before an unacknowledged `Assign` triggers worker-loss retry (`10s`).
const DEFAULT_DISPATCH_ACK_TIMEOUT: NonZeroDuration = NonZeroDuration::from_secs(10);

/// Default maximum non-fitting queued entries skipped per worker-driven dispatch scan (`256`).
const DEFAULT_DISPATCH_SCAN_LIMIT: NonZeroUsize = NonZeroUsize::MIN.saturating_add(255);
const DEFAULT_DISPATCH_CLASS_LIMIT: NonZeroUsize = NonZeroUsize::MIN.saturating_add(63);

/// Default total bytes of CAS blobs allowed in flight simultaneously (`1 GiB`).
const DEFAULT_MAX_INFLIGHT_BLOB_BYTES: NonZeroBytes = NonZeroBytes::gib(1);

/// Default `ByteStream.Read` response chunk size (`64 KiB`).
const DEFAULT_READ_CHUNK: NonZeroBytes = NonZeroBytes::kib(64);

/// Errors validating or resolving [`EngineConfig`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, gang_spi::PortFailure, gang_types::Fix)]
pub enum EngineConfigError {
    /// The configured RPC budget exceeds Tokio's supported semaphore capacity.
    #[error("a [server.cache_admission] RPC limit exceeds the runtime semaphore capacity")]
    #[failure(config)]
    CacheRpcLimit,

    /// The gRPC request prefix cannot express the configured message length.
    #[error("[server.http2] max_message_size exceeds the gRPC frame length range")]
    #[fix("set server.http2.max_message_size to at most 4294967295B")]
    #[failure(config)]
    CacheMessageLimit,

    /// The shared byte budget cannot admit the largest supported cache request and its work.
    #[error(
        "[server] max_inflight_blob_bytes is {configured}B; at least {required}B is needed for one cache request and its working bytes"
    )]
    #[fix(
        "raise server.max_inflight_blob_bytes to at least {required}B or lower server.http2.max_message_size"
    )]
    #[failure(config)]
    CacheByteBudget {
        /// Configured byte budget.
        configured: u64,
        /// Minimum byte budget at the configured gRPC message limit.
        required: u64,
    },

    /// The HTTP/2 transport budget cannot give every listener connection the minimum window.
    #[error(transparent)]
    #[fix(source)]
    #[failure(config)]
    TransportBudget(#[from] Http2BudgetError),

    /// Only `grpc` and `grpcs` schemes can be dialed by workers.
    #[error("{endpoint} must use grpc or grpcs, not `{scheme}`")]
    #[failure(config)]
    EndpointScheme {
        /// The configuration field holding the endpoint.
        endpoint: &'static str,
        /// The unsupported scheme found on the URL.
        scheme: String,
    },
    /// An endpoint without a host cannot be dialed.
    #[error("{0} has no host")]
    #[failure(config)]
    EndpointHost(&'static str),
    /// `worker_endpoint` was omitted when constructing an [`Engine`](crate::Engine).
    #[error(
        "worker_endpoint is required for gang worker; set worker_endpoint or --worker-endpoint"
    )]
    #[failure(config)]
    WorkerEndpointUnresolved,
    /// The worker endpoint scheme does not match the worker's TLS configuration.
    #[error("worker_endpoint must use {expected}")]
    #[failure(config)]
    WorkerEndpointTls {
        /// Expected URL scheme (`grpc` or `grpcs`).
        expected: &'static str,
    },
}

/// Role-specific settings needed to run the native execution [`Engine`](crate::Engine) (`§9`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineConfig {
    /// Services exposed on the public listener.
    pub role: gang_config::ServerRole,
    /// Public cache RPC limits and permit wait policy.
    pub cache_admission: CacheAdmissionConfig,
    /// The URL workers dial to reach the controller, resolved before construction.
    pub worker_endpoint: Option<Url>,
    /// The deployment's public hostname for controller-authored error details.
    pub service_domain: Option<Arc<str>>,
    /// The process open-file limit.
    pub max_open_files: OpenFileLimit,
    /// How long a worker may be silent before the controller drops it.
    pub worker_timeout: WholeSeconds,
    /// Capacity of each scheduler actor inbox (`control_rx`, `worker_rx`, `client_rx`).
    pub scheduler_queue_depth: NonZeroUsize,
    /// Maximum worker or client messages drained per scheduler actor iteration.
    pub scheduler_batch: NonZeroUsize,
    /// Per-worker outbound channel capacity.
    pub worker_outbound_depth: NonZeroUsize,
    /// Timeout before an unacknowledged `Assign` triggers worker-loss retry.
    pub dispatch_ack_timeout: NonZeroDuration,
    /// Maximum non-fitting queued jobs skipped per worker-driven dispatch scan.
    pub dispatch_scan_limit: NonZeroUsize,
    /// Entry classes one dispatch scan remembers a blocked verdict for.
    pub dispatch_class_limit: NonZeroUsize,
    /// Maximum combined `Action` + `Command` bytes inlined in `worker.v1::Assign`.
    pub assign_inline_max: Bytes,
    /// Total bytes of CAS blobs allowed in flight simultaneously across listeners.
    pub max_inflight_blob_bytes: NonZeroBytes,
    /// Target chunk size emitted per `ByteStream.Read` response frame.
    pub read_chunk: NonZeroBytes,
    /// Controller HTTP/2 limits and timeouts.
    pub http2: Http2Config,
    /// Control API deadline, populated for controller-role configs.
    pub request_timeout: Option<NonZeroDuration>,
    /// Worker connection and execution settings.
    pub worker: WorkerConfig,
    /// Worker threads started by the host outside the engine's runtime and helper pools.
    pub worker_dedicated_tasks: usize,
    /// How often metrics are collected (`[metrics] interval`), which also bounds how often the
    /// controller walks its queue to find the oldest queued action.
    pub metrics_interval: MetricsInterval,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            role: gang_config::ServerRole::Combined,
            cache_admission: CacheAdmissionConfig::default(),
            worker_endpoint: None,
            service_domain: None,
            max_open_files: OpenFileLimit::default(),
            worker_timeout: DEFAULT_WORKER_TIMEOUT,
            scheduler_queue_depth: DEFAULT_SCHEDULER_QUEUE_DEPTH,
            scheduler_batch: DEFAULT_SCHEDULER_BATCH,
            worker_outbound_depth: DEFAULT_WORKER_OUTBOUND_DEPTH,
            dispatch_ack_timeout: DEFAULT_DISPATCH_ACK_TIMEOUT,
            dispatch_scan_limit: DEFAULT_DISPATCH_SCAN_LIMIT,
            dispatch_class_limit: DEFAULT_DISPATCH_CLASS_LIMIT,
            assign_inline_max: DEFAULT_ASSIGN_INLINE_MAX,
            max_inflight_blob_bytes: DEFAULT_MAX_INFLIGHT_BLOB_BYTES,
            read_chunk: DEFAULT_READ_CHUNK,
            http2: Http2Config::default(),
            request_timeout: None,
            worker: WorkerConfig::default(),
            worker_dedicated_tasks: 0,
            metrics_interval: MetricsConfig::default().interval,
        }
    }
}

impl EngineConfig {
    /// Uses the resolved public endpoint's host as the controller's error domain.
    #[must_use]
    pub fn with_public_endpoint(mut self, endpoint: &Url) -> Self {
        self.service_domain = endpoint.host_str().map(Arc::from);
        self
    }

    /// Constructs controller settings from the resolved `worker_endpoint` and the `[server]` and
    /// `[metrics]` config.
    #[must_use]
    pub fn for_controller(
        worker_endpoint: Url,
        server: &ServerConfig,
        metrics: &MetricsConfig,
    ) -> Self {
        Self {
            worker_endpoint: Some(worker_endpoint),
            ..Self::for_server(server, metrics)
        }
    }

    /// Constructs listener and cache settings from `[server]` and `[metrics]`, without a worker
    /// endpoint.
    #[must_use]
    pub fn for_server(server: &ServerConfig, metrics: &MetricsConfig) -> Self {
        Self {
            role: server.role,
            cache_admission: server.cache_admission,
            worker_endpoint: None,
            service_domain: None,
            max_open_files: server.max_open_files,
            worker_timeout: server.worker_timeout,
            scheduler_queue_depth: server.scheduler_queue_depth,
            scheduler_batch: server.scheduler_batch,
            worker_outbound_depth: server.worker_outbound_depth,
            dispatch_ack_timeout: server.dispatch_ack_timeout,
            dispatch_scan_limit: server.dispatch_scan_limit,
            dispatch_class_limit: server.dispatch_class_limit,
            assign_inline_max: server.assign_inline_max,
            max_inflight_blob_bytes: server.max_inflight_blob_bytes,
            read_chunk: server.read_chunk,
            http2: server.http2.clone(),
            request_timeout: Some(server.request_timeout),
            worker: WorkerConfig::default(),
            worker_dedicated_tasks: 0,
            metrics_interval: metrics.interval,
        }
    }

    /// Constructs worker settings from the optional `worker_endpoint` and `[worker]` config.
    #[must_use]
    pub fn for_worker(worker_endpoint: Option<Url>, worker: &WorkerConfig) -> Self {
        Self {
            worker_endpoint,
            max_open_files: worker.max_open_files,
            worker: worker.clone(),
            ..Self::default()
        }
    }

    /// Validates the cache limits, the transport budget for the public listener, and configured
    /// endpoints (`grpc` or `grpcs` scheme and non-empty host when present). The worker
    /// listener's connections are budgeted when the controller starts.
    ///
    /// # Errors
    ///
    /// Returns an error if the public cache limits exceed runtime capacity, the transport budget
    /// cannot cover `max_connections`, or the worker endpoint is set to an invalid dial target.
    pub fn validate(&self) -> Result<(), EngineConfigError> {
        let max_cache_rpcs = self
            .cache_admission
            .max_unary_rpcs
            .max(self.cache_admission.max_streaming_rpcs);
        if max_cache_rpcs.get() > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(EngineConfigError::CacheRpcLimit);
        }
        let message_limit = self.http2.max_message_size.as_u64();
        if message_limit > u64::from(u32::MAX) {
            return Err(EngineConfigError::CacheMessageLimit);
        }
        let configured = self.max_inflight_blob_bytes.as_u64();
        let required = minimum_cache_budget(configured, message_limit);
        if configured < required {
            return Err(EngineConfigError::CacheByteBudget {
                configured,
                required,
            });
        }
        self.http2.fits(self.http2.max_connections)?;
        if let Some(url) = &self.worker_endpoint {
            if !matches!(url.scheme(), "grpc" | "grpcs") {
                return Err(EngineConfigError::EndpointScheme {
                    endpoint: "worker_endpoint",
                    scheme: url.scheme().to_owned(),
                });
            }
            if url.host_str().is_none_or(str::is_empty) {
                return Err(EngineConfigError::EndpointHost("worker_endpoint"));
            }
        }
        Ok(())
    }

    /// Validates the config and extracts the required `worker_endpoint`.
    pub(crate) fn resolve_worker_endpoint(&self) -> Result<Url, EngineConfigError> {
        self.validate()?;
        self.worker_endpoint
            .clone()
            .ok_or(EngineConfigError::WorkerEndpointUnresolved)
    }
}

#[cfg(test)]
mod tests {
    use gang_spi::PortError;
    use gang_testkit::TestResult;

    use super::*;

    #[test]
    fn defaults_match_domain_defaults() {
        let config = EngineConfig::default();
        assert!(config.worker_endpoint.is_none());
        assert_eq!(config.max_open_files, OpenFileLimit::default());
        assert_eq!(config.worker_timeout, WholeSeconds::from_units(10));
        assert_eq!(config.scheduler_queue_depth.get(), 4096);
        assert_eq!(config.scheduler_batch.get(), 64);
        assert_eq!(config.worker_outbound_depth.get(), 256);
        assert_eq!(config.dispatch_ack_timeout, NonZeroDuration::from_secs(10));
        assert_eq!(config.dispatch_scan_limit.get(), 256);
        assert_eq!(config.dispatch_class_limit.get(), 64);
        assert_eq!(config.assign_inline_max, Bytes::kib(64));
        assert_eq!(config.max_inflight_blob_bytes, NonZeroBytes::gib(1));
        assert_eq!(config.read_chunk, NonZeroBytes::kib(64));
        assert_eq!(config.http2, Http2Config::default());
        assert!(config.request_timeout.is_none());
        assert_eq!(config.worker, WorkerConfig::default());
    }

    #[test]
    fn validates_both_cache_count_overrides_against_semaphore_capacity() {
        let mut config = EngineConfig::default();
        config.cache_admission.max_unary_rpcs = NonZeroUsize::MAX;
        assert_eq!(config.validate(), Err(EngineConfigError::CacheRpcLimit));
        config.cache_admission.max_unary_rpcs = NonZeroUsize::MIN;
        config.cache_admission.max_streaming_rpcs = NonZeroUsize::MAX;
        assert_eq!(config.validate(), Err(EngineConfigError::CacheRpcLimit));
    }

    #[test]
    fn cache_budget_fits_the_largest_request_and_extra_work() {
        use gang_types::Fix as _;

        let mut config = EngineConfig {
            max_inflight_blob_bytes: NonZeroBytes::mib(4),
            ..Default::default()
        };
        let error = config
            .validate()
            .expect_err("message alone fits but working bytes do not");
        let EngineConfigError::CacheByteBudget { required, .. } = error else {
            panic!("expected a typed byte budget error");
        };
        assert!(
            error
                .fix()
                .expect("operator hint")
                .contains(&format!("{required}B"))
        );
        config.max_inflight_blob_bytes =
            NonZeroBytes::new(Bytes::new(required - 1)).expect("budget");
        assert!(matches!(
            config.validate(),
            Err(EngineConfigError::CacheByteBudget { .. })
        ));
        config.max_inflight_blob_bytes = NonZeroBytes::new(Bytes::new(required)).expect("budget");
        assert_eq!(config.validate(), Ok(()));
    }

    #[test]
    fn validate_rejects_a_transport_budget_too_small_for_max_connections() -> TestResult {
        use gang_types::Fix as _;

        let max_connections = Http2Config::default().max_connections.get();
        let required = u64::try_from(max_connections)? * gang_config::MIN_RECEIVE_WINDOW;
        let mut config = EngineConfig::default();
        config.http2.transport_memory_budget =
            NonZeroBytes::new(Bytes::new(required - 1)).ok_or("nonzero budget")?;
        let error = config
            .validate()
            .expect_err("budget cannot give every public connection the minimum window");
        assert!(matches!(error, EngineConfigError::TransportBudget(_)));
        assert!(
            error
                .fix()
                .expect("operator hint")
                .contains("transport_memory_budget")
        );
        assert_eq!(EngineConfig::default().validate(), Ok(()));
        Ok(())
    }

    #[test]
    fn controller_copies_controller_and_native_server_settings() -> TestResult {
        let mut server = gang_testkit::STANDARD_GANG_TOML
            .parse::<gang_config::GangConfig<gang_testkit::OpaquePlugins>>()?
            .server;
        server.transport = gang_config::Transport::Plaintext;
        server.max_open_files = OpenFileLimit::try_from(8192)?;
        server.worker_timeout = WholeSeconds::from_units(17);
        server.scheduler_queue_depth = NonZeroUsize::new(8192).ok_or("nonzero")?;
        server.scheduler_batch = NonZeroUsize::new(128).ok_or("nonzero")?;
        server.worker_outbound_depth = NonZeroUsize::new(512).ok_or("nonzero")?;
        server.dispatch_ack_timeout = NonZeroDuration::from_secs(25);
        server.dispatch_scan_limit = NonZeroUsize::new(1024).ok_or("nonzero")?;
        server.dispatch_class_limit = NonZeroUsize::new(128).ok_or("nonzero")?;
        server.assign_inline_max = Bytes::new(0);
        server.max_inflight_blob_bytes = NonZeroBytes::gib(2);
        server.cache_admission.max_unary_rpcs = NonZeroUsize::MIN.saturating_add(6);
        server.read_chunk = NonZeroBytes::kib(128);
        server.request_timeout = NonZeroDuration::from_secs(7);
        server.http2.max_message_size = NonZeroBytes::mib(8);

        let endpoint: Url = "grpc://localhost:9002".parse()?;
        let config =
            EngineConfig::for_controller(endpoint.clone(), &server, &MetricsConfig::default());
        assert_eq!(config.worker_endpoint, Some(endpoint));
        assert_eq!(config.max_open_files, server.max_open_files);
        assert_eq!(config.worker_timeout, server.worker_timeout);
        assert_eq!(config.scheduler_queue_depth, server.scheduler_queue_depth);
        assert_eq!(config.scheduler_batch, server.scheduler_batch);
        assert_eq!(config.worker_outbound_depth, server.worker_outbound_depth);
        assert_eq!(config.dispatch_ack_timeout, server.dispatch_ack_timeout);
        assert_eq!(config.dispatch_scan_limit, server.dispatch_scan_limit);
        assert_eq!(config.dispatch_class_limit, server.dispatch_class_limit);
        assert_eq!(config.assign_inline_max, server.assign_inline_max);
        assert_eq!(
            config.max_inflight_blob_bytes,
            server.max_inflight_blob_bytes
        );
        assert_eq!(config.read_chunk, server.read_chunk);
        assert_eq!(config.cache_admission, server.cache_admission);
        assert_eq!(config.http2, server.http2);
        assert_eq!(config.request_timeout, Some(server.request_timeout));
        assert_eq!(config.worker, WorkerConfig::default());
        Ok(())
    }

    #[test]
    fn worker_copies_worker_settings_and_defaults_controller_settings() -> TestResult {
        let worker = WorkerConfig {
            max_open_files: OpenFileLimit::try_from(8192)?,
            connect_timeout: WholeSeconds::from_units(7),
            ..WorkerConfig::default()
        };
        let endpoint: Url = "grpcs://localhost:9002".parse()?;
        let config = EngineConfig::for_worker(Some(endpoint.clone()), &worker);
        assert_eq!(config.worker_endpoint, Some(endpoint));
        assert_eq!(config.max_open_files, worker.max_open_files);
        assert_eq!(config.worker, worker);
        assert_eq!(config.worker_timeout, WholeSeconds::from_units(10));
        assert_eq!(config.http2, Http2Config::default());
        assert!(config.request_timeout.is_none());
        assert!(
            EngineConfig::for_worker(None, &worker)
                .worker_endpoint
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn validation_checks_endpoint_scheme_and_host() -> TestResult {
        for endpoint in ["grpc://localhost:9002", "grpcs://localhost:9002"] {
            let config =
                EngineConfig::for_worker(Some(endpoint.parse()?), &WorkerConfig::default());
            config.validate()?;
            assert_eq!(config.resolve_worker_endpoint()?.as_str(), endpoint);
        }

        let bad_scheme = EngineConfig {
            worker_endpoint: Some("https://localhost:9002".parse()?),
            ..EngineConfig::default()
        };
        assert!(matches!(
            bad_scheme.validate(),
            Err(EngineConfigError::EndpointScheme { .. })
        ));
        assert!(matches!(
            PortError::from(bad_scheme.validate().err().ok_or("expected error")?),
            PortError::Config(_)
        ));

        let no_host = EngineConfig {
            worker_endpoint: Some("grpc:///worker".parse()?),
            ..EngineConfig::default()
        };
        assert!(matches!(
            no_host.validate(),
            Err(EngineConfigError::EndpointHost(_))
        ));

        let unresolved = EngineConfig::default();
        unresolved.validate()?;
        assert!(matches!(
            unresolved.resolve_worker_endpoint(),
            Err(EngineConfigError::WorkerEndpointUnresolved)
        ));
        Ok(())
    }
}
