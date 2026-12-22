//! The startup-failure backoff: a fleet whose new instances never serve buys capacity at a
//! falling pace until one of them does.
//!
//! A *strike* is an attempt that failed: an instance of this term that ended without a worker ever
//! having registered on it, and that the previous strike did not already cover (it was not in the
//! fleet's supply when that strike was struck). A batch that fails together is one strike. Only
//! one producer reports a provisioner's failed starts: the provider's removal for never
//! registering where the provisioner has a registration grace, the reconciler's orphan rule where
//! it has none. A strike expires once it is older than the longest hold plus two boot graces (the
//! probe bought when the hold lapses has that long to fail), so a lone failure long ago is no
//! strike. From the second strike the fleet is held: it buys nothing for
//! `boot_grace · 2^(strikes − 2)`, at most [`MAX_HOLD`], then buys a single probe instance and
//! nothing more until a worker registers. A failed probe is another strike.
//!
//! The hold is for a launch generation that has never produced a worker: a bad image or bad
//! configuration, which no further purchase repairs. Once a worker of the fleet's target
//! generation has served in this term, the generation is *proven* and stays so until the target
//! generation changes, even if the fleet then scales to zero: its strikes clear and its failures
//! stop counting, because a failure is from then on one bad instance type or one bad instance,
//! which a hold cannot repair and would only starve the instances that work. Such failures are
//! still reported, by type, and alarmed.
//!
//! Nothing here persists: a new term starts without strikes and without proof, so after a
//! handover a fleet at zero that cannot start workers costs up to two full attempts before it is
//! held, and a fleet at zero that works is held no longer than its first two failures.

use std::collections::BTreeMap;
use std::time::Duration;

use gang_clock::{Tick, Timestamp};
use gang_spi::LaunchTemplateVersion;
use gang_types::{InstanceId, InstanceType};

/// The launch generation a fleet targets, as its provisioner reports it.
pub(crate) type Generation = Option<BTreeMap<String, LaunchTemplateVersion>>;

/// The longest a fleet is held between probes. An hour is long enough that a fleet that cannot
/// start workers costs one instance per hour, and short enough that a repair made while the fleet
/// is held is noticed within the hour.
pub(crate) const MAX_HOLD: Duration = Duration::from_hours(1);

/// Strikes before a fleet is held: one orphan is routine, two consecutive attempts are not.
const HOLD_AT: u32 = 2;

/// How an instance failed to start a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartupCause {
    /// It was in service for `boot_grace` and no worker registered on it.
    Orphan,
    /// The provider's registration grace passed with no worker admitted on it, and it was removed.
    NeverRegistered,
}

/// A fleet that buys capacity at a reduced pace because its new instances never served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartupHold {
    /// Consecutive failed attempts to start a worker.
    pub strikes: u32,
    /// How the instance that began the latest strike failed.
    pub cause: StartupCause,
    /// The instance that began the latest strike.
    pub instance: InstanceId,
    /// Its instance type, when the provider reports one.
    pub instance_type: Option<InstanceType>,
    /// When the fleet may buy a probe instance, by the wall clock; `None` once it may, until a
    /// worker registers.
    pub resume_at: Option<Timestamp>,
}

impl StartupHold {
    /// Whether the fleet may buy nothing now. Otherwise it may buy one probe instance.
    #[must_use]
    pub fn holding(&self) -> bool {
        self.resume_at.is_some()
    }
}

#[derive(Debug, Clone)]
struct Strike {
    /// The instance whose failure began the strike.
    instance: InstanceId,
    instance_type: Option<InstanceType>,
    cause: StartupCause,
    /// When the strike was struck.
    at: Tick,
    wall: Timestamp,
    /// The instances in the fleet's supply when it was struck: the attempt the strike counts. A
    /// failure among them belongs to it, and only an instance bought after it can be another.
    covered: Vec<InstanceId>,
}

/// The first qualifying failure of a pass.
#[derive(Debug)]
struct Failure {
    instance: InstanceId,
    instance_type: Option<InstanceType>,
    cause: StartupCause,
}

#[derive(Debug, Default)]
struct FleetStrikes {
    count: u32,
    latest: Option<Strike>,
    /// The first qualifying failure of the running pass.
    failed: Option<Failure>,
    /// A worker of a non-stale generation served in the running pass.
    served: bool,
    /// The target generation a worker has served on, until the target changes.
    proven: Option<Generation>,
}

/// The strikes of every fleet, in configured order.
#[derive(Debug)]
pub(crate) struct Startup {
    fleets: Vec<FleetStrikes>,
}

impl Startup {
    pub(crate) fn new(fleets: usize) -> Self {
        Self {
            fleets: (0..fleets).map(|_| FleetStrikes::default()).collect(),
        }
    }

    /// Notes that `instance` ended without ever serving. It is a failed attempt, and adds a
    /// strike, only if `counts` and the previous strike did not already cover it.
    pub(crate) fn failed(
        &mut self,
        fleet: usize,
        instance: &InstanceId,
        instance_type: Option<InstanceType>,
        cause: StartupCause,
        counts: bool,
    ) {
        let strikes = &mut self.fleets[fleet];
        let new_attempt = strikes
            .latest
            .as_ref()
            .is_none_or(|strike| !strike.covered.contains(instance));
        if counts && new_attempt && strikes.failed.is_none() {
            strikes.failed = Some(Failure {
                instance: instance.clone(),
                instance_type,
                cause,
            });
        }
    }

    /// Notes that a worker serves on an instance that is not of an obsolete generation.
    pub(crate) fn served(&mut self, fleet: usize) {
        self.fleets[fleet].served = true;
    }

    /// Settles the pass's observations of `fleet`, whatever their order: a proven target
    /// generation clears every strike and counts none, otherwise a failed attempt adds one
    /// covering `instances`. Returns the hold now in force.
    pub(crate) fn settle<'a>(
        &mut self,
        fleet: usize,
        boot_grace: Duration,
        (now, wall): (Tick, Timestamp),
        (generation, instances): (&Generation, impl Iterator<Item = &'a InstanceId>),
    ) -> Option<StartupHold> {
        let strikes = &mut self.fleets[fleet];
        let failed = strikes.failed.take();
        if strikes
            .proven
            .as_ref()
            .is_some_and(|proven| proven != generation)
        {
            strikes.proven = None;
        }
        if std::mem::take(&mut strikes.served) && strikes.proven.is_none() {
            strikes.proven = Some(generation.clone());
        }
        let expired = strikes.latest.as_ref().is_some_and(|strike| {
            now.saturating_duration_since(strike.at) >= MAX_HOLD.saturating_add(boot_grace * 2)
        });
        if expired || strikes.proven.is_some() {
            strikes.count = 0;
            strikes.latest = None;
        }
        if strikes.proven.is_some() {
            return None;
        }
        if let Some(Failure {
            instance,
            instance_type,
            cause,
        }) = failed
        {
            strikes.count = strikes.count.saturating_add(1);
            strikes.latest = Some(Strike {
                instance,
                instance_type,
                cause,
                at: now,
                wall,
                covered: instances.cloned().collect(),
            });
        }
        let latest = strikes.latest.as_ref()?;
        if strikes.count < HOLD_AT {
            return None;
        }
        let hold = hold_after(strikes.count, boot_grace);
        let holding = now.saturating_duration_since(latest.at) < hold;
        Some(StartupHold {
            strikes: strikes.count,
            cause: latest.cause,
            instance: latest.instance.clone(),
            instance_type: latest.instance_type.clone(),
            resume_at: holding.then(|| latest.wall + hold),
        })
    }
}

/// How long a fleet with `strikes` strikes buys nothing.
fn hold_after(strikes: u32, boot_grace: Duration) -> Duration {
    let doublings = strikes.saturating_sub(HOLD_AT).min(16);
    boot_grace.saturating_mul(1_u32 << doublings).min(MAX_HOLD)
}

/// The most a purchase may raise a fleet from `desired` capacity: as much as it needs without a
/// hold, nothing while held, and one probe while no instance that has not yet served is in
/// flight. `unproven` counts the instances requested or booting that no worker has registered on.
pub(crate) fn ceiling(hold: Option<&StartupHold>, desired: u32, unproven: u32) -> u32 {
    match hold {
        None => u32::MAX,
        Some(hold) if hold.holding() => desired,
        Some(_) => desired.saturating_add(1_u32.saturating_sub(unproven)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hold_doubles_from_boot_grace_to_the_cap() {
        let grace = Duration::from_mins(10);
        assert_eq!(hold_after(2, grace), grace);
        assert_eq!(hold_after(3, grace), Duration::from_mins(20));
        assert_eq!(hold_after(4, grace), Duration::from_mins(40));
        assert_eq!(hold_after(5, grace), MAX_HOLD);
        assert_eq!(hold_after(u32::MAX, grace), MAX_HOLD);
    }

    #[test]
    fn a_zero_boot_grace_holds_for_no_time() {
        assert_eq!(hold_after(9, Duration::ZERO), Duration::ZERO);
    }

    #[test]
    fn ceiling_is_unbounded_then_the_desired_capacity_then_one_probe() {
        let held = StartupHold {
            strikes: 2,
            cause: StartupCause::Orphan,
            instance: InstanceId::try_new("i-1").expect("valid"),
            instance_type: None,
            resume_at: Some(Timestamp::from_unix_millis(1_000)),
        };
        let probing = StartupHold {
            resume_at: None,
            ..held.clone()
        };
        assert_eq!(ceiling(None, 3, 3), u32::MAX);
        assert_eq!(ceiling(Some(&held), 3, 0), 3);
        assert_eq!(ceiling(Some(&probing), 3, 0), 4);
        assert_eq!(ceiling(Some(&probing), 4, 1), 4, "the probe is in flight");
        assert_eq!(ceiling(Some(&probing), 6, 3), 6, "nothing more is bought");
    }
}
