//! The configuration a `gang worker` reads. Every other `gang.toml` key is read only by the
//! controller, so a change to it must not roll the worker fleet.

use gang_types::Url;

use crate::actions::ActionsConfig;
use crate::ca_pin_setting::CaPinSetting;
use crate::execution_config::ExecutionConfig;
use crate::fleets::Fleets;
use crate::gang_config::GangConfig;
use crate::metrics_config::MetricsConfig;
use crate::plugin_set::PluginSet;
use crate::worker_config::WorkerConfig;

/// Declares the worker's view: one row per field, giving its type, its `gang.toml` path and the
/// path of the field in [`GangConfig`]. Expands to the view, its `READS` list and the move out of
/// a validated configuration.
macro_rules! worker_view {
    ($($field:ident: $ty:ty = $path:literal => $($segment:ident).+),* $(,)?) => {
        /// What a `gang worker` reads from its configuration. Every other key is read only by the
        /// controller.
        #[derive(Debug)]
        pub struct WorkerView<P: PluginSet> {
            $(
                #[doc = concat!("The `", $path, "` setting.")]
                pub $field: $ty,
            )*
        }

        impl<P: PluginSet> WorkerView<P> {
            /// The `gang.toml` paths a worker reads, in declaration order.
            pub const READS: &'static [&'static str] = &[$($path),*];
        }

        impl<P: PluginSet> GangConfig<P> {
            /// Moves the worker's fields out of this validated configuration and drops the rest.
            #[must_use]
            pub fn into_worker_view(self) -> WorkerView<P> {
                WorkerView {
                    $($field: self.$($segment).+,)*
                }
            }
        }
    };
}

worker_view! {
    endpoint: Option<Url> = "endpoint" => endpoint,
    worker_endpoint: Option<Url> = "worker_endpoint" => worker_endpoint,
    fleets: Fleets<P> = "fleets" => fleets,
    actions: ActionsConfig = "actions" => actions,
    execution: ExecutionConfig = "execution" => execution,
    worker: WorkerConfig = "worker" => worker,
    metrics: MetricsConfig = "metrics" => metrics,
    sandbox: P::Sandbox = "sandbox" => sandbox,
    limits: Option<P::Limits> = "limits" => limits,
    provisioner: P::Provisioner = "provisioner" => provisioner,
    cache: P::Cache = "cache" => cache,
    signer: P::Signer = "signer" => signer,
    workers_authentication: P::WorkerAuthentication = "authentication.workers" => authentication.workers,
    ca_pin: Option<CaPinSetting> = "server.ca_pin" => server.ca_pin,
}
