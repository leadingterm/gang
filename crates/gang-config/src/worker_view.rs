//! The configuration a `gang worker` reads. Every other `gang.toml` key is read only by the
//! controller, so a change to it must not roll the worker fleet. Each row names the configuration
//! keys its field derives from, once: that row list is the single owner of what a worker reads.

use gang_types::{
    ActionEnvironment, FleetActionPolicy, FleetName, FleetProperties, Isa, NonZeroBytes, Url,
    WorkerReads, worker_paths,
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

/// Declares the worker's view of the configuration. Each row is a field, the `gang.toml` paths it
/// is read whole through, optionally `walks "<section>"` (the field's type derives `WorkerReads`,
/// so only its worker-read keys under `<section>` count), and the expression that reads it from
/// the validated configuration, which is bound to `$config`. The plugin rows name no path: the
/// composition lists their worker-read keys through `PluginSet::worker_reads`. Expands to the
/// view, `reads()` and the move out of a validated configuration.
macro_rules! worker_view {
    (
        $config:ident;
        $(
            $(#[$meta:meta])*
            $field:ident: $ty:ty = [$($path:literal),* $(,)?] $(walks $walk:literal)? => $expr:expr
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
            /// keys, every fleet entry key under `fleets.`, the worker-read leaves of the
            /// classified first-party sections and the plugin keys of
            /// [`PluginSet::worker_reads`]. A classified section rolls workers only through its
            /// worker-read keys.
            #[must_use]
            pub fn reads() -> Vec<String> {
                let whole: &[&str] = &[$($($path,)*)*];
                let mut reads: Vec<String> = whole
                    .iter()
                    .map(|path| (*path).to_owned())
                    .chain(
                        WorkerFleet::<P>::READS
                            .iter()
                            .map(|key| format!("fleets.{key}")),
                    )
                    .collect();
                $($(
                    worker_paths($walk, <$ty as WorkerReads>::FIELDS, &mut reads);
                )?)*
                reads.extend(P::worker_reads());
                reads.sort_unstable();
                reads.dedup();
                reads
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
    endpoint: Option<Url> = ["endpoint"] => config.endpoint,
    /// The URL workers dial to reach the worker listener.
    worker_endpoint: Option<Url> = ["worker_endpoint"] => config.worker_endpoint,
    /// The worker fleets; their keys are listed per fleet by [`WorkerFleet::READS`].
    fleets: WorkerFleets<P> = [] => config.fleets.worker_fleets(),
    /// The shared action resource and scheduling configuration.
    actions: ActionsConfig = [] walks "actions" => config.actions,
    /// The `[execution]` section.
    execution: ExecutionConfig = [] walks "execution" => config.execution,
    /// The `[worker]` section.
    worker: WorkerConfig = [] walks "worker" => config.worker,
    /// The `[metrics]` section.
    metrics: MetricsConfig = [] walks "metrics" => config.metrics,
    /// The sandbox plugin sections.
    sandbox: P::Sandbox = [] => config.sandbox,
    /// The limits plugin, when one is configured.
    limits: Option<P::Limits> = [] => config.limits,
    /// The provisioner plugin.
    provisioner: P::Provisioner = [] => config.provisioner,
    /// The cache plugin.
    cache: P::Cache = [] => config.cache,
    /// The signer plugin.
    signer: P::Signer = [] => config.signer,
    /// The worker authentication plugin.
    workers_authentication: P::WorkerAuthentication = []
        => config.authentication.workers,
    /// The CA pin of the server.
    ca_pin: Option<CaPinSetting> = ["server.ca_pin"] => config.server.ca_pin,
}
