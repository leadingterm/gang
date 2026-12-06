//! Provisioner: how many workers exist and how to change that.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;

use futures::future::BoxFuture;
use gang_clock::Timestamp;
use gang_types::{Fleet, FleetName, InstanceId, InstanceLifecycle, Url, WorkerLifetime};
use serde::{Deserialize, Serialize};

use crate::{
    BoxedError, Fence, Held, InfrastructureEvent, PortError, WorkerRetirementApproval, port,
};

/// A fleet write needs another observation before the controller can decide what to do next.
#[derive(Debug, thiserror::Error)]
#[error("fleet mutation awaits provider reconciliation")]
pub struct FleetMutationUnsettled(#[source] pub Option<BoxedError>);

/// Whether a removed instance may be reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminationMode {
    /// Ordinary scale-in may retain the instance in standby.
    ScaleIn,
    /// Replacement must physically destroy the instance, never returning it to standby.
    Replace,
}

/// The provider incarnation of a worker within a configured deployment fleet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetIncarnation {
    /// The configured fleet that owns this instance.
    pub fleet: FleetName,
    /// The identifier reported by the provider.
    pub instance: InstanceId,
    /// The launch time reported by the provider, not the registration time.
    pub launched_at: Timestamp,
}

/// Why an incarnation can enter irreversible retirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemovalCause {
    /// A capable worker acknowledged retirement. Records committed by v0.4.10 controllers under
    /// the removed legacy drain path are stored as `legacy` and resume as this cause.
    #[serde(alias = "legacy")]
    Acknowledged,
    /// The provider proves the instance has failed and its stream is gone.
    ProviderDead,
    /// A healthy instance has never been admitted past its bootstrap grace.
    NeverRegistered,
    /// A provider Spot interruption ends the instance's availability.
    SpotInterruption,
}

/// Committed authority to finish removing a provider incarnation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemovalIntent {
    /// The leader epoch that authorized the irreversible transition.
    pub epoch: crate::LeaseEpoch,
    /// Whether removing this member satisfies a reduction in desired capacity.
    pub mode: TerminationMode,
    /// The observed authorization for the transition.
    pub cause: RemovalCause,
}

/// What a fresh provider read establishes about a committed retirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemovalProgress {
    /// The incarnation remains or the provider has not settled the last request.
    Pending,
    /// The provider no longer runs this incarnation or holds it in the group.
    Removed,
}

/// Independent provider evidence about a member's health; neither case proves stream loss.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryHealth {
    /// The provider proves the member is running and healthy.
    Healthy,
    /// The provider proves the member is unhealthy or ending.
    Dead,
}

/// A member that may be considered for either bootstrap or dead-capacity recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryMember {
    /// Provider-owned identity and incarnation.
    pub incarnation: FleetIncarnation,
    /// Provider-owned health of the exact incarnation.
    pub health: RecoveryHealth,
}

/// The worker fleets, on the compute backend that runs the instances.
///
/// A method that changes anything takes a [`Held`], the fence's permission: reads take none, so
/// no read can change a fleet, and no change starts once the leader lease could have passed to
/// another controller.
#[port]
pub trait ProvisionerPort: Send + Sync {
    /// The typed `[fleets.options]` table of the provisioner. `compose!` requires the types of
    /// the composed provisioners to implement [`FleetOptions`](crate::FleetOptions).
    type FleetOptions: std::fmt::Debug + Send + Sync + 'static;

    /// Clears the configured fleet set before registering all fleets for a refresh.
    fn reset_configured_fleets(&self) {}

    /// Registers a configured fleet before any fleet is converged.
    ///
    /// # Errors
    ///
    /// [`PortError`] when the fleet cannot be configured.
    fn configure_fleet(&self, fleet: Fleet<'_, Self::FleetOptions>) -> Result<(), PortError> {
        let _ = fleet;
        Ok(())
    }

    /// Overwrites `into` with the fleet's current size, instances, and observed early exits. It
    /// only reads: it never changes the fleet or the backend. Its buffers are reused so callers
    /// can pass the same value on every pass. On `Err`, `into` is unspecified; callers skip the
    /// pass.
    ///
    /// Unacknowledged exits are repeated across calls and restarts until acknowledged. A
    /// provisioner must persist an exit before retiring the corresponding instance.
    ///
    /// # Errors
    ///
    /// [`PortError`] when the provisioner cannot be queried.
    async fn supply(
        &self,
        fleet: Fleet<'_, Self::FleetOptions>,
        into: &mut FleetSupply,
    ) -> Result<(), PortError>;

    /// Returns the latest best-effort observation failure for this fleet, if any.
    /// This diagnostic is not a launch failure and does not make a successful supply unsafe.
    /// The getter performs no I/O.
    ///
    /// # Errors
    ///
    /// [`PortError`] when the fleet's options cannot be matched to the provisioner.
    fn observation_error(
        &self,
        fleet: Fleet<'_, Self::FleetOptions>,
    ) -> Result<Option<String>, PortError> {
        let _ = fleet;
        Ok(None)
    }

    /// Acknowledges an exit after its audit event has been durably recorded. Unknown instance
    /// IDs are harmless, so repeated acknowledgements succeed. Delivery is at least once: a
    /// crash or an ambiguous audit append or acknowledgement failure may repeat an audit event.
    ///
    /// The default is only for provisioners that produce no exits.
    ///
    /// # Errors
    ///
    /// [`PortError`] when the provisioner cannot acknowledge the exit.
    async fn acknowledge_exit(
        &self,
        held: &Held,
        fleet: Fleet<'_, Self::FleetOptions>,
        instance: &InstanceId,
    ) -> Result<(), PortError> {
        let _ = (fleet, instance);
        held.check()?;
        Ok(())
    }

    /// Acknowledges an infrastructure observation after it has been durably recorded.
    ///
    /// # Errors
    ///
    /// [`PortError`] when the permission has expired or the observation cannot be acknowledged.
    async fn acknowledge_event(
        &self,
        held: &Held,
        fleet: Fleet<'_, Self::FleetOptions>,
        event_id: &str,
    ) -> Result<(), PortError> {
        let _ = (fleet, event_id);
        held.check()?;
        Ok(())
    }

    /// Does what the backend would do by itself to keep the fleet at its desired capacity:
    /// retires instances that died, replaces them, and ends terminations past their grace. The
    /// leader calls it before every [`supply`](Self::supply). The default changes nothing, for a
    /// backend that converges by itself, such as an auto scaling group, and refuses an expired
    /// permission like every other change.
    ///
    /// # Errors
    ///
    /// [`PortError`] when the provisioner cannot converge the fleet or `held` has expired.
    async fn converge(
        &self,
        held: &Held,
        fleet: Fleet<'_, Self::FleetOptions>,
    ) -> Result<(), PortError> {
        let _ = fleet;
        held.check()?;
        Ok(())
    }

    /// Reconciles provider-owned lifecycle state, budgeting observation and mutation separately.
    ///
    /// # Errors
    /// Returns an error when this fleet cannot be reconciled under the current lease.
    async fn reconcile_fleet(
        &self,
        fence: &Fence,
        fleet: Fleet<'_, Self::FleetOptions>,
    ) -> Result<(), PortError> {
        fence
            .run(async |held| self.converge(held, fleet).await)
            .await
            .map_err(PortError::from)
    }

    /// Sets the instances the fleet asks for, each [`Fleet::instance`] in size. A higher
    /// `desired` raises the request; a lower one withdraws requested instances that do not exist
    /// yet, never below the instances that exist (pending or in service, not terminating). It
    /// never removes an instance: scale-in drains a worker and then calls
    /// [`terminate`](Self::terminate). A call that keeps `desired` unchanged withdraws abandoned
    /// requests; any other call changes only the requested count.
    ///
    /// # Errors
    ///
    /// [`PortError`] when the provisioner rejects the request; unsupported by default.
    async fn set_desired_capacity(
        &self,
        held: &Held,
        fleet: Fleet<'_, Self::FleetOptions>,
        desired: u32,
    ) -> Result<CapacityChange, PortError> {
        let _ = (held, fleet, desired);
        Err(PortError::Unsupported {
            operation: "set desired capacity",
        })
    }

    /// Reconciles desired capacity, allowing observations before the write budget begins.
    ///
    /// # Errors
    /// Returns an error if the fleet cannot be observed or changed under current authority.
    async fn reconcile_capacity(
        &self,
        fence: &Fence,
        fleet: Fleet<'_, Self::FleetOptions>,
        desired: u32,
    ) -> Result<CapacityChange, PortError> {
        fence
            .run(async |held| self.set_desired_capacity(held, fleet, desired).await)
            .await
            .map_err(PortError::from)
    }

    /// Removes one instance from the fleet and lowers the desired capacity with it. The mode
    /// controls whether the instance may be retained in a standby pool. `Ok` when the instance
    /// is already gone, so a repeated call is harmless. A [`Pending`](InstanceLifecycle::Pending)
    /// instance is cancelled.
    /// Terminating an instance that is not a member of the fleet (it never existed, is already
    /// gone, or belongs to another fleet) is Ok and changes nothing.
    ///
    /// # Errors
    ///
    /// [`PortError`] when the provisioner cannot terminate the instance; unsupported by default.
    async fn terminate(
        &self,
        held: &Held,
        fleet: Fleet<'_, Self::FleetOptions>,
        instance: &InstanceId,
        mode: TerminationMode,
    ) -> Result<(), PortError> {
        let _ = (held, fleet, instance, mode);
        Err(PortError::Unsupported {
            operation: "unmanaged fleet termination",
        })
    }

    /// Whether voluntary removal of a live member requires a worker retirement approval.
    fn requires_retirement_approval(&self) -> bool {
        false
    }

    /// Confirms the registering instance's actual incarnation and protects it before dispatch.
    ///
    /// # Errors
    /// Returns a rejection, an unavailable provider, or a lapsed lease.
    async fn prepare_worker(
        &self,
        fence: &Fence,
        fleet: &gang_types::FleetName,
        instance: &InstanceId,
        identity: Option<&gang_types::Ec2InstanceArn>,
    ) -> Result<FleetIncarnation, PortError> {
        let _ = (fence, fleet, instance, identity);
        Err(PortError::Unsupported {
            operation: "prepare_worker",
        })
    }

    /// Verifies that the voluntary approval matches the exact live provider member.
    ///
    /// # Errors
    /// Rejects unsupported providers, an old epoch, or a provider identity mismatch.
    async fn verify_retirement(
        &self,
        fence: &Fence,
        fleet: Fleet<'_, Self::FleetOptions>,
        approval: &WorkerRetirementApproval,
    ) -> Result<FleetIncarnation, PortError> {
        let _ = (fence, fleet, approval);
        Err(PortError::Unsupported {
            operation: "verify_retirement",
        })
    }

    /// Reconciles physical removal from a committed retirement intent, not from a provider tag.
    ///
    /// # Errors
    /// Rejects unsupported providers, a lapsed lease, or a provider identity mismatch.
    async fn reconcile_removal(
        &self,
        fence: &Fence,
        fleet: Fleet<'_, Self::FleetOptions>,
        incarnation: &FleetIncarnation,
        intent: RemovalIntent,
    ) -> Result<RemovalProgress, PortError> {
        let _ = (fence, fleet, incarnation, intent);
        Err(PortError::Unsupported {
            operation: "reconcile_removal",
        })
    }

    /// The minimum age for replacing an instance that could not register, if supported.
    fn registration_grace(&self) -> Option<gang_types::NonZeroDuration> {
        None
    }

    /// Best-effort grace before this controller begins its fleet mutation loop.
    fn takeover_grace(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }

    /// Reports whether a fresh, complete fleet census excludes this exact incarnation.
    ///
    /// # Errors
    /// Returns a provider failure if its census cannot be used.
    async fn confirms_worker_absent(
        &self,
        incarnation: &FleetIncarnation,
    ) -> Result<bool, PortError> {
        let _ = incarnation;
        Ok(false)
    }

    /// Lists members with independent provider health and exact launch evidence.
    ///
    /// # Errors
    /// Returns a provider read failure. No mutation is attempted.
    async fn recovery_members(
        &self,
        fleet: Fleet<'_, Self::FleetOptions>,
        into: &mut Vec<RecoveryMember>,
    ) -> Result<(), PortError> {
        let _ = fleet;
        into.clear();
        Ok(())
    }

    /// Whether the workers it starts serve many actions or exactly one. Does no I/O. A
    /// provisioner whose workers could reuse volumes returns
    /// [`LongLived`](WorkerLifetime::LongLived).
    fn worker_lifetime(&self) -> WorkerLifetime;

    /// Attaches the provisioner to the server that is about to serve: it learns where clients
    /// and workers reach the server, and may return a sidecar task the server runs while it
    /// serves. The default has nothing to attach. It takes no [`Held`]: attaching changes no
    /// fleet, and a leader whose lease lapsed keeps serving its workers (fail static), so it
    /// may attach again after its sidecar stopped.
    ///
    /// # Errors
    ///
    /// [`PortError`] when the provisioner cannot attach.
    async fn attach(&self, endpoints: &ServerEndpoints) -> Result<Option<Sidecar>, PortError> {
        let _ = endpoints;
        Ok(None)
    }
}

/// Desired capacity before reconciliation and after the provider confirmed its writes.
/// Equal counts mean there was no net capacity change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CapacityChange {
    /// The desired capacity read before applying the request.
    pub from: u32,
    /// The desired capacity after any successful changes or provider clamping.
    pub to: u32,
}

/// A fleet as the provisioner reports it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FleetSupply {
    /// Immutable target generation across all provider groups, when known.
    pub target_generation: Option<BTreeMap<String, LaunchTemplateVersion>>,
    /// The instances that exist and have not ended, pending ones included. It falls by itself
    /// when an instance exits and is not replaced (a finished pod or job); an autoscaling
    /// group keeps its stored value.
    pub desired: u32,
    /// The actual request, when different from the planner's capacity; `None` means `desired`.
    pub requested: Option<u32>,
    /// Instances still requested from the backend but excluded from `desired` because the
    /// provisioner gave up launching them (for example, a down Spot group's unmet request).
    /// A `set_desired_capacity` call at the current `desired` withdraws them; zero if requests
    /// are never abandoned.
    pub abandoned: u32,
    /// The instances that exist, in any state.
    pub instances: Vec<FleetInstance>,
    /// The instances parked in a warm pool; `0` without one.
    pub warm: u32,
    /// The instances whose worker failed soon after launch and whose exits have not yet been
    /// acknowledged; empty for a provisioner that cannot tell.
    pub exits: Vec<InstanceExit>,
    /// Provider infrastructure observations awaiting acknowledgement or still in history.
    pub events: Vec<InfrastructureEvent>,
    /// Why the provisioner cannot launch the instances `desired` asks for beyond those that
    /// exist: the newest launch attempt for the fleet failed and no launch is in flight.
    /// `None` while the request is met, while a launch is in flight, or when the provisioner
    /// cannot tell.
    pub launch_failure: Option<LaunchFailure>,
}

/// A failed launch attempt for a fleet whose request remains unmet and has no launch in flight.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchFailure {
    /// The provider's own message, verbatim.
    pub reason: String,
}

/// An instance whose worker failed soon after its launch, as a provisioner observed it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceExit {
    /// The instance whose worker failed.
    pub instance: InstanceId,
    /// The worker's own failure record.
    pub failure: String,
}

/// The provider's evidence about an instance's launch generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstanceGeneration {
    /// The instance uses the current generation.
    Current,
    /// The instance is proven to use a noncurrent generation, including after a rollback.
    Stale,
    /// The provider cannot determine the instance's generation.
    Unknown,
}

/// The effective launch template selected by a provider group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchTemplateVersion {
    /// Provider launch template identifier.
    pub id: String,
    /// Exact resolved version of the launch template.
    pub version: u64,
}

/// One instance of a fleet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FleetInstance {
    /// The provider's observation of the instance's launch generation.
    pub generation: InstanceGeneration,
    /// The provisioner's id; the worker on it is named after it.
    pub id: InstanceId,
    /// Where the instance is in its life.
    pub lifecycle: InstanceLifecycle,
    /// When the instance began running (left [`Pending`](InstanceLifecycle::Pending)); for a
    /// pending instance, the request time, which the reconciler ignores. Separates a booting
    /// instance from an orphan.
    pub launched_at: Timestamp,
    /// Release this instance before others when the fleet has surplus capacity; `false` for
    /// every provisioner that has no cheaper-first preference.
    pub release_first: bool,
}

/// The addresses of the server that a provisioner attaches to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerEndpoints {
    /// The URL clients reach the server's public listener on.
    pub public: Url,
    /// The URL workers reach the server's worker listener on.
    pub worker: Url,
}

/// A task the provisioner needs the server to run beside it, for example the mock
/// instance-metadata service of a local provisioner. `local_addr` is where it listens. Its
/// future never completes normally: when it completes, the server treats that as a failure
/// and the output is the error.
pub struct Sidecar {
    local_addr: SocketAddr,
    serve: BoxFuture<'static, PortError>,
}

impl Sidecar {
    /// Wraps `serve`, the task that listens on `local_addr`.
    #[must_use]
    pub fn new(
        local_addr: SocketAddr,
        serve: impl Future<Output = PortError> + Send + 'static,
    ) -> Self {
        Self {
            local_addr,
            serve: Box::pin(serve),
        }
    }

    /// The address the sidecar listens on.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Runs the task; the future resolves to the error it ended with.
    #[must_use]
    pub fn serve(self) -> BoxFuture<'static, PortError> {
        self.serve
    }
}

impl fmt::Debug for Sidecar {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Sidecar")
            .field("local_addr", &self.local_addr)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sidecar_reports_the_address_it_was_given() {
        let addr = SocketAddr::from(([127, 0, 0, 1], 9169));
        let sidecar = Sidecar::new(addr, std::future::pending::<PortError>());
        assert_eq!(sidecar.local_addr(), addr);
    }

    #[test]
    fn legacy_removal_cause_resumes_as_acknowledged() {
        let resumed: RemovalCause =
            serde_json::from_str("\"legacy\"").expect("v0.4.10 record cause");
        assert_eq!(resumed, RemovalCause::Acknowledged);
        let written = serde_json::to_string(&RemovalCause::Acknowledged).expect("serialize");
        assert_eq!(written, "\"acknowledged\"");
    }

    #[tokio::test]
    async fn serve_resolves_to_the_error_of_the_future() {
        let addr = SocketAddr::from(([127, 0, 0, 1], 9169));
        let sidecar = Sidecar::new(addr, async {
            PortError::config("metadata listener stopped")
        });
        let error = sidecar.serve().await;
        assert!(matches!(
            &error,
            PortError::Config(cause) if cause.to_string() == "metadata listener stopped"
        ));
    }
}
