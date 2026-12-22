//! The startup-failure backoff: a fleet whose new instances never serve buys capacity at a
//! falling pace until one of them does.
//!
//! Standing belongs to a launch generation. For each generation a fleet has targeted in this term
//! there is one record: [`Standing::Proven`] once a worker served on it, or [`Standing::Struck`]
//! with a count of failed attempts. A generation that served carries no strikes, so "proven with
//! strikes" cannot be written. The hold in force is the record of the current target: a rollback
//! finds its generation proven and a fix starts clean, while going back to a generation that was
//! struck finds its strikes. A target that is briefly unknown loses nothing.
//!
//! A *failed start* is an instance that ended without a worker ever registering on it. Evidence
//! counts only for the generation an instance is known to run: an instance the provisioner calls
//! `Current` runs the target, a `Stale` or `Unknown` one proves and strikes nothing, and where the
//! provisioner has no generations at all (no target) everything counts for that one generation. A
//! failed start is a *strike* when it was launched after the latest strike: instances launched no
//! later than the strike are the same attempt, so a batch that fails together is one strike
//! however its failures arrive, and a second report of one instance adds nothing. Strikes do not
//! expire: only a worker serving on the generation ends them, so two attempts in a row that never
//! served are the hold's condition however far apart.
//!
//! From the second strike the fleet is held: it buys nothing for `boot_grace · 2^(strikes − 2)`,
//! at most [`MAX_HOLD`], then buys a single probe instance and nothing more until a worker serves.
//! A failed probe is another strike. After two failed first boots a fleet is held for at least one
//! `boot_grace`, and then it buys one probe at a time until something serves.
//!
//! Nothing here persists: a new term starts without records, so after a handover a fleet at zero
//! is unproven until a worker serves, and the cost of an unproven fleet that cannot start workers
//! is up to two full-demand attempts before it is held.

use std::collections::BTreeMap;
use std::mem;
use std::time::Duration;

use gang_clock::{Tick, Timestamp};
use gang_spi::{InstanceGeneration, LaunchTemplateVersion};
use gang_types::{InstanceId, InstanceType};

/// The launch generation a fleet targets, as its provisioner reports it; `None` where the
/// provisioner has none, or does not know it.
pub(crate) type Generation = Option<BTreeMap<String, LaunchTemplateVersion>>;

/// The longest a fleet is held between probes. An hour is long enough that a fleet that cannot
/// start workers costs one instance per hour, and short enough that a repair made while the fleet
/// is held is noticed within the hour.
pub(crate) const MAX_HOLD: Duration = Duration::from_hours(1);

/// Strikes before a fleet is held: one failed attempt is routine, two in a row are not.
const HOLD_AT: u32 = 2;

/// Generations remembered per fleet; a term sees a handful of deploys.
const MAX_GENERATIONS: usize = 8;

/// How an instance failed to start a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartupCause {
    /// It was in service for `boot_grace` and no worker registered on it.
    Orphan,
    /// The provider's registration grace passed with no worker admitted on it, and it was removed.
    NeverRegistered,
}

/// An instance that ended without a worker ever having registered on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedStart {
    /// The instance.
    pub instance: InstanceId,
    /// Its instance type, when the provider reports one.
    pub instance_type: Option<InstanceType>,
    /// When it was launched.
    pub launched_at: Timestamp,
    /// Its launch generation relative to the fleet's target, as the provisioner reported it.
    pub generation: InstanceGeneration,
    /// How it failed.
    pub cause: StartupCause,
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
    /// worker serves.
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
    instance: InstanceId,
    instance_type: Option<InstanceType>,
    cause: StartupCause,
    at: Tick,
    wall: Timestamp,
}

/// What a fleet knows of one launch generation.
#[derive(Debug, Clone)]
enum Standing {
    /// A worker served on it in this term.
    Proven,
    /// Failed attempts, and none served; at least one.
    Struck { count: u32, latest: Strike },
}

#[derive(Debug, Default)]
struct FleetStanding {
    /// The last target the provisioner reported, kept while it reports none.
    current: Generation,
    standings: Vec<(Generation, Standing)>,
    /// Failed starts reported since the last settle, with the generation each counts for.
    failed: Vec<(Generation, FailedStart)>,
}

impl FleetStanding {
    /// The generation evidence about an instance counts for: where the provisioner has no
    /// generations, the one there is; otherwise the target, for an instance known to run it and
    /// for no other.
    fn evidence_for(&self, instance: InstanceGeneration) -> Option<Generation> {
        match (&self.current, instance) {
            (None, _) => Some(None),
            (Some(_), InstanceGeneration::Current) => Some(self.current.clone()),
            (Some(_), _) => None,
        }
    }

    fn standing(&self, key: &Generation) -> Option<&Standing> {
        self.standings
            .iter()
            .find_map(|(held, standing)| (held == key).then_some(standing))
    }

    fn set(&mut self, key: &Generation, standing: Standing) {
        if let Some(held) = self.standings.iter_mut().find(|(held, _)| held == key) {
            held.1 = standing;
            return;
        }
        if self.standings.len() >= MAX_GENERATIONS
            && let Some(oldest) = self
                .standings
                .iter()
                .position(|(held, _)| held != &self.current)
        {
            self.standings.remove(oldest);
        }
        self.standings.push((key.clone(), standing));
    }

    /// Strikes the generation of `start` unless it is proven or `start` belongs to the attempt of
    /// the latest strike.
    fn strike(&mut self, key: &Generation, start: FailedStart, (now, wall): (Tick, Timestamp)) {
        let count = match self.standing(key) {
            Some(Standing::Proven) => return,
            Some(Standing::Struck { latest, .. }) if start.launched_at <= latest.wall => return,
            Some(Standing::Struck { count, .. }) => count.saturating_add(1),
            None => 1,
        };
        let latest = Strike {
            instance: start.instance,
            instance_type: start.instance_type,
            cause: start.cause,
            at: now,
            wall,
        };
        self.set(key, Standing::Struck { count, latest });
    }
}

/// The standing of every fleet's launch generations, in configured order.
#[derive(Debug)]
pub(crate) struct Startup {
    fleets: Vec<FleetStanding>,
}

impl Startup {
    pub(crate) fn new(fleets: usize) -> Self {
        Self {
            fleets: (0..fleets).map(|_| FleetStanding::default()).collect(),
        }
    }

    /// Notes the fleet's target, which a provisioner that has no generation reports as `None`; an
    /// unknown target after a known one changes nothing.
    pub(crate) fn target(&mut self, fleet: usize, target: &Generation) {
        if target.is_some() {
            self.fleets[fleet].current.clone_from(target);
        }
    }

    /// Notes that a worker serves on an instance of `generation`: the fleet's generation is
    /// proven.
    pub(crate) fn served(&mut self, fleet: usize, generation: InstanceGeneration) {
        let standing = &mut self.fleets[fleet];
        if let Some(key) = standing.evidence_for(generation) {
            standing.set(&key, Standing::Proven);
        }
    }

    /// Notes that `start`, launched in this term, ended without ever serving. The next settle
    /// counts it, against the generation it is known to run now.
    pub(crate) fn failed(&mut self, fleet: usize, start: FailedStart) {
        let standing = &mut self.fleets[fleet];
        if let Some(key) = standing.evidence_for(start.generation) {
            standing.failed.push((key, start));
        }
    }

    /// Counts the failed starts reported since the last settle, then returns the hold in force on
    /// `fleet`: the current target's strikes, once there are enough.
    pub(crate) fn settle(
        &mut self,
        fleet: usize,
        boot_grace: Duration,
        (now, wall): (Tick, Timestamp),
    ) -> Option<StartupHold> {
        let standing = &mut self.fleets[fleet];
        for (key, start) in mem::take(&mut standing.failed) {
            standing.strike(&key, start, (now, wall));
        }
        let Some(Standing::Struck { count, latest }) = standing.standing(&standing.current) else {
            return None;
        };
        if *count < HOLD_AT {
            return None;
        }
        let hold = hold_after(*count, boot_grace);
        let holding = now.saturating_duration_since(latest.at) < hold;
        Some(StartupHold {
            strikes: *count,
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
