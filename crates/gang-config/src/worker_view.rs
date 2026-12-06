//! The configuration a `gang worker` reads. Every other `gang.toml` key is read only by the
//! controller, so a change to it must not roll the worker fleet. Each row names the configuration
//! keys its field derives from, once: that row list is the single owner of what a worker reads.

use gang_types::{
    ActionEnvironment, FleetActionPolicy, FleetName, FleetProperties, Isa, NonZeroBytes, Url,
    WorkerReads, worker_paths, worker_present_paths,
};

use crate::actions::ActionsConfig;
use crate::ca_pin_setting::CaPinSetting;
use crate::execution_config::ExecutionConfig;
use crate::fleets::{FleetConfig, Fleets};
use crate::gang_config::GangConfig;
use crate::metrics_config::MetricsConfig;
use crate::plugin_set::PluginSet;
use crate::worker_config::WorkerConfig;

/// Declares one worker fleet: each row is a field, its `[[fleets]]` keys and the expression that
/// derives it from the fleet. Expands to the struct, `READS` (the keys of one `[[fleets]]` entry,
/// in row order) and the projection of a resolved fleet.
macro_rules! worker_fleet {
    (
        $fleet:ident;
        $(
            $(#[$meta:meta])*
            $field:ident: $ty:ty = [$($path:literal),* $(,)?] => $expr:expr
        ),* $(,)?
    ) => {
        /// One worker fleet as a worker reads it.
        #[derive(Debug)]
        pub struct WorkerFleet<P: PluginSet> {
            $(
                $(#[$meta])*
                pub $field: $ty,
            )*
        }

        impl<P: PluginSet> WorkerFleet<P> {
            /// The keys of one `[[fleets]]` entry that a worker reads, in declaration order.
            pub const READS: &'static [&'static str] = &[$($($path,)*)*];

            /// The worker's view of `fleet`.
            #[must_use]
            pub fn new($fleet: FleetConfig<'_, P>) -> Self {
                Self {
                    $($field: $expr,)*
                }
            }
        }
    };
}

worker_fleet! {
    fleet;
    /// The fleet's name, which the identity of a worker names.
    name: FleetName = ["name"] => fleet.policy.name.clone(),
    /// The instruction set the fleet's workers run.
    isa: Isa = ["isa"] => fleet.policy.isa,
    /// The action environment of the fleet's workers.
    action_environment: ActionEnvironment = ["action_environment"]
        => fleet.policy.action_environment.clone(),
    /// The disk an action may hold per worker.
    disk_per_instance: NonZeroBytes = ["disk_per_instance"] => fleet.policy.disk_per_instance,
    /// The capabilities and per-action resource ceilings of the fleet.
    actions: FleetActionPolicy = ["actions"] => fleet.policy.actions.clone(),
    /// The sandbox the fleet's actions run in.
    sandbox: P::SandboxKey = ["sandbox"] => fleet.sandbox,
    /// The platform properties the fleet's workers register with. Derived from the keys above,
    /// the usable memory (which also reads `[actions]`) and the non-launch `[fleets.options]`.
    properties: FleetProperties = ["vcpus_per_instance", "memory_per_instance"]
        => fleet.properties.clone(),
}

/// The worker fleets in preference order, as `gang worker` receives them.
#[derive(Debug)]
pub struct WorkerFleets<P: PluginSet>(Vec<WorkerFleet<P>>);

impl<P: PluginSet> WorkerFleets<P> {
    /// The fleet named `name`.
    #[must_use]
    pub fn by_name(&self, name: &FleetName) -> Option<&WorkerFleet<P>> {
        self.0.iter().find(|fleet| &fleet.name == name)
    }

    /// The number of fleets.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether no fleet is configured.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The fleets in preference order.
    pub fn iter(&self) -> std::slice::Iter<'_, WorkerFleet<P>> {
        self.into_iter()
    }
}

impl<'a, P: PluginSet> IntoIterator for &'a WorkerFleets<P> {
    type Item = &'a WorkerFleet<P>;
    type IntoIter = std::slice::Iter<'a, WorkerFleet<P>>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl<P: PluginSet> Fleets<P> {
    /// The worker's view of every fleet, in preference order.
    #[must_use]
    pub fn worker_fleets(&self) -> WorkerFleets<P> {
        WorkerFleets(self.iter().map(WorkerFleet::new).collect())
    }
}

/// Declares the worker's view of the configuration. Each row is a field, where a worker reads it
/// from, and the expression that reads it from the validated configuration, which is bound to
/// `$config`. A row names its source in one of three forms, so a row that reads nothing does not
/// compile:
///
/// - `reads("a", "b")`: the whole keys `a` and `b`, at least one.
/// - `walks("section")`: the field's type implements `WorkerReads`, so only its worker-read keys
///   under `section` count, and its presence-significant tables.
/// - `fleets()`: the `[[fleets]]` entry keys of [`WorkerFleet::READS`].
///
/// Expands to the view, `reads()`, `present()` and the move out of a validated configuration.
macro_rules! worker_view {
    (@reads $keys:ident; $ty:ty; reads($($path:literal),+ $(,)?)) => {
        $keys.extend([$($path),+].map(str::to_owned));
    };
    (@reads $keys:ident; $ty:ty; walks($section:literal)) => {
        worker_paths($section, <$ty as WorkerReads>::FIELDS, &mut $keys);
    };
    (@reads $keys:ident; $ty:ty; fleets()) => {
        $keys.extend(
            WorkerFleet::<P>::READS
                .iter()
                .map(|key| format!("fleets.{key}")),
        );
    };
    (@present $tables:ident; $ty:ty; reads($($path:literal),+ $(,)?)) => {};
    (@present $tables:ident; $ty:ty; walks($section:literal)) => {
        worker_present_paths($section, <$ty as WorkerReads>::FIELDS, &mut $tables);
    };
    (@present $tables:ident; $ty:ty; fleets()) => {};
    (
        $config:ident;
        $(
            $(#[$meta:meta])*
            $field:ident: $ty:ty = $source:ident($($argument:tt)*) => $expr:expr
        ),* $(,)?
    ) => {
        /// What a `gang worker` reads from its configuration. Every other key is read only by the
        /// controller.
        #[derive(Debug)]
        pub struct WorkerView<P: PluginSet> {
            $(
                $(#[$meta])*
                pub $field: $ty,
            )*
        }

        impl<P: PluginSet> WorkerView<P> {
            /// The `gang.toml` keys a worker reads, sorted and without duplicates: the whole
            /// keys, every fleet entry key under `fleets.` and the worker-read leaves of every
            /// classified section. A classified section rolls workers only through its
            /// worker-read keys.
            #[must_use]
            pub fn reads() -> Vec<String> {
                let mut keys: Vec<String> = Vec::new();
                $(worker_view!(@reads keys; $ty; $source($($argument)*));)*
                keys.sort_unstable();
                keys.dedup();
                keys
            }

            /// The `gang.toml` tables whose presence alone changes a worker, sorted and without
            /// duplicates: every plugin section of the worker domains, and the optional tables
            /// that `WorkerReads` marks presence-significant.
            #[must_use]
            pub fn present() -> Vec<String> {
                let mut tables: Vec<String> = Vec::new();
                $(worker_view!(@present tables; $ty; $source($($argument)*));)*
                tables.sort_unstable();
                tables.dedup();
                tables
            }
        }

        impl<P: PluginSet> GangConfig<P> {
            /// Moves the worker's fields out of this validated configuration and drops the rest.
            #[must_use]
            pub fn into_worker_view(self) -> WorkerView<P> {
                let $config = self;
                WorkerView {
                    $($field: $expr,)*
                }
            }
        }
    };
}

worker_view! {
    config;
    /// The URL clients and workers dial to reach the server.
    endpoint: Option<Url> = reads("endpoint") => config.endpoint,
    /// The URL workers dial to reach the worker listener.
    worker_endpoint: Option<Url> = reads("worker_endpoint") => config.worker_endpoint,
    /// The worker fleets; their keys are listed per fleet by [`WorkerFleet::READS`].
    fleets: WorkerFleets<P> = fleets() => config.fleets.worker_fleets(),
    /// The shared action resource and scheduling configuration.
    actions: ActionsConfig = walks("actions") => config.actions,
    /// The `[execution]` section.
    execution: ExecutionConfig = walks("execution") => config.execution,
    /// The `[worker]` section.
    worker: WorkerConfig = walks("worker") => config.worker,
    /// The `[metrics]` section.
    metrics: MetricsConfig = walks("metrics") => config.metrics,
    /// The sandbox plugin sections.
    sandbox: P::Sandbox = walks("sandbox") => config.sandbox,
    /// The limits plugin, when one is configured.
    limits: Option<P::Limits> = walks("limits") => config.limits,
    /// The provisioner plugin.
    provisioner: P::Provisioner = walks("provisioner") => config.provisioner,
    /// The cache plugin.
    cache: P::Cache = walks("cache") => config.cache,
    /// The signer plugin.
    signer: P::Signer = walks("signer") => config.signer,
    /// The worker authentication plugin.
    workers_authentication: P::WorkerAuthentication = walks("authentication.workers")
        => config.authentication.workers,
    /// The CA pin of the server.
    ca_pin: Option<CaPinSetting> = reads("server.ca_pin") => config.server.ca_pin,
}
