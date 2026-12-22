//! A fleet whose new instances never serve buys at a falling pace until a worker registers.

use std::collections::BTreeMap;
use std::time::Duration;

use gang_clock::Clock;
use gang_reconciler::{FailedStart, StartupCause};
use gang_spi::{InstanceGeneration, LaunchFailure, LaunchTemplateVersion};
use gang_testkit::TestResult;
use gang_types::{ActionResources, InstanceLifecycle};

use super::work_aware::{fleet, settings};
use super::{Change, changes};
use crate::support::{Harness, X86};

/// Time between passes.
const TICK: Duration = Duration::from_secs(30);
/// Time from a pass to the launch of what it bought.
const LAUNCH_DELAY: Duration = Duration::from_secs(1);
/// The fleet's `boot_grace`.
const GRACE: Duration = Duration::from_mins(10);
/// Instances the queued work needs.
const DEMAND: u32 = 4;
/// Allowed deviation of a measured wait: the pass before and after the instant it names.
const SLACK: Duration = Duration::from_secs(90);

/// Instances the fleet bought at one pass, launched at once as the provisioner would.
#[derive(Debug)]
struct Bought {
    at: Duration,
    instances: Vec<String>,
}

/// The fleet, its provisioner and the passes that connect them.
struct Sim {
    h: Harness,
    elapsed: Duration,
    bought: Vec<Bought>,
    lifecycle: InstanceLifecycle,
    /// Whether the provisioner reports generations, so launched instances run the target.
    targeted: bool,
}

/// The launch generation `version` of the test fleet.
fn generation(version: u64) -> BTreeMap<String, LaunchTemplateVersion> {
    [(
        "gang-x86".to_owned(),
        LaunchTemplateVersion {
            id: "lt".to_owned(),
            version,
        },
    )]
    .into()
}

impl Sim {
    fn new() -> TestResult<Self> {
        let mut policy = fleet("gang-x86", 12, 16)?;
        policy.boot_grace = GRACE;
        let mut h = Harness::with_scaling(vec![policy], settings(50)?);
        h.settle_term()?;
        Ok(Self {
            h,
            elapsed: Duration::ZERO,
            bought: Vec::new(),
            lifecycle: InstanceLifecycle::InService,
            targeted: false,
        })
    }

    /// The fleet's target becomes launch generation `version`; what it launches runs it.
    fn deploy(&mut self, version: u64) -> TestResult {
        self.h.supply_mut(X86)?.target_generation = Some(generation(version));
        self.targeted = true;
        Ok(())
    }

    /// A worker of the target generation serves, as the first of a fleet that then scales to zero.
    fn serve_then_scale_to_zero(&mut self) -> TestResult {
        self.h
            .launch(X86, "serving", InstanceLifecycle::InService, Duration::ZERO)?;
        self.h.supply_mut(X86)?.instances[0].generation = InstanceGeneration::Current;
        self.h.set_desired_capacity(X86, 1);
        self.h.connect(X86, "serving")?;
        self.step()?;
        self.h.disconnect("serving")?;
        self.empty_fleet()
    }

    /// Every instance is gone and nothing is requested.
    fn empty_fleet(&mut self) -> TestResult {
        self.h.supply_mut(X86)?.instances.clear();
        self.h.set_desired_capacity(X86, 0);
        Ok(())
    }

    fn queue(&mut self, count: u32) -> TestResult {
        let whole_instance = ActionResources {
            cpu_millicores: 16_000,
            ..ActionResources::default()
        };
        self.h
            .queue_sized(X86, usize::try_from(count)?, whole_instance)
    }

    /// One pass, then `TICK` passes; what the fleet bought is launched.
    fn step(&mut self) -> TestResult<Vec<Change>> {
        let steps = changes(&self.h.run());
        // What the pass bought is launched after the pass read the wall clock, as on a provider.
        self.h.advance(LAUNCH_DELAY);
        self.elapsed += LAUNCH_DELAY;
        for change in &steps {
            if let Change::Scale(_, from, to, _) = change {
                let round = self.bought.len();
                let instances: Vec<String> = (*from..*to)
                    .map(|index| format!("round-{round}-{index}"))
                    .collect();
                for name in &instances {
                    self.h.launch(X86, name, self.lifecycle, Duration::ZERO)?;
                    if self.targeted
                        && let Some(launched) = self.h.supply_mut(X86)?.instances.last_mut()
                    {
                        launched.generation = InstanceGeneration::Current;
                    }
                }
                self.bought.push(Bought {
                    at: self.elapsed,
                    instances,
                });
            }
        }
        self.h.advance(TICK);
        self.elapsed += TICK;
        Ok(steps)
    }

    fn run_for(&mut self, time: Duration) -> TestResult {
        let end = self.elapsed + time;
        while self.elapsed < end {
            self.step()?;
        }
        Ok(())
    }

    /// Runs passes until the fleet has made `count` purchases.
    fn run_until_bought(&mut self, count: usize) -> TestResult {
        for _ in 0..10_000 {
            if self.bought.len() >= count {
                return Ok(());
            }
            self.step()?;
        }
        Err(format!("the fleet bought {} times, not {count}", self.bought.len()).into())
    }

    /// Registers a worker on each instance of purchase `index`.
    fn register(&mut self, index: usize) -> TestResult {
        for name in self.bought[index].instances.clone() {
            self.h.connect(X86, &name)?;
        }
        Ok(())
    }

    /// The time from purchase `index - 1` to purchase `index`.
    fn gap(&self, index: usize) -> Duration {
        self.bought[index].at.abs_diff(self.bought[index - 1].at)
    }

    fn size(&self, index: usize) -> usize {
        self.bought[index].instances.len()
    }
}

fn near(measured: Duration, expected: Duration) -> bool {
    measured.abs_diff(expected) <= SLACK
}

fn grace_times(times: u32) -> Duration {
    GRACE * times
}

#[test]
fn a_fleet_that_never_serves_buys_at_a_falling_pace() -> TestResult {
    let mut sim = Sim::new()?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(8)?;
    assert_eq!(
        sim.size(0),
        DEMAND as usize,
        "the first attempt buys the demand"
    );
    assert_eq!(
        sim.size(1),
        DEMAND as usize,
        "one failed attempt is routine and buys the demand again"
    );
    // The wait before each purchase: boot_grace until its predecessor is an orphan, then the hold
    // of the strikes so far, 1, 2, 4 and then 6 times boot_grace (the hour cap).
    let waits = [1, 2, 3, 5, 7, 7, 7];
    for (index, times) in waits.into_iter().enumerate().map(|(i, t)| (i + 1, t)) {
        assert!(
            near(sim.gap(index), grace_times(times)),
            "purchase {index} came {:?} after its predecessor, expected {:?}: {:?}",
            sim.gap(index),
            grace_times(times),
            sim.bought
        );
        if index >= 2 {
            assert_eq!(
                sim.size(index),
                1,
                "a held fleet buys one probe: {:?}",
                sim.bought
            );
        }
    }
    Ok(())
}

#[test]
fn a_registration_on_the_probe_restores_the_demand() -> TestResult {
    let mut sim = Sim::new()?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(3)?;
    assert_eq!(sim.size(2), 1, "the probe: {:?}", sim.bought);
    assert!(
        near(sim.gap(2), grace_times(2)),
        "after two failed attempts the hold is boot_grace, not the cap: {:?}",
        sim.bought
    );
    sim.register(2)?;
    sim.run_until_bought(4)?;
    assert_eq!(sim.size(3), (DEMAND - 1) as usize, "{:?}", sim.bought);
    assert!(sim.gap(3) <= SLACK, "{:?}", sim.bought);
    Ok(())
}

#[test]
fn a_failed_probe_doubles_the_hold_and_a_later_registration_ends_it() -> TestResult {
    let mut sim = Sim::new()?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(4)?;
    assert!(near(sim.gap(3), grace_times(3)), "{:?}", sim.bought);
    sim.register(3)?;
    sim.run_until_bought(5)?;
    assert_eq!(sim.size(4), (DEMAND - 1) as usize, "{:?}", sim.bought);
    assert!(sim.gap(4) <= SLACK, "{:?}", sim.bought);
    Ok(())
}

#[test]
fn a_probe_in_flight_buys_nothing_more() -> TestResult {
    let mut sim = Sim::new()?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(3)?;
    let probe = sim.bought.len();
    sim.run_for(GRACE / 2)?;
    assert_eq!(sim.bought.len(), probe, "{:?}", sim.bought);
    Ok(())
}

#[test]
fn instances_that_served_never_strike() -> TestResult {
    let mut sim = Sim::new()?;
    sim.queue(DEMAND)?;
    for round in 0..5 {
        sim.run_until_bought(round + 1)?;
        sim.register(round)?;
        sim.step()?;
        for name in sim.bought[round].instances.clone() {
            sim.h.disconnect(&name)?;
        }
        if round > 0 {
            assert!(
                near(sim.gap(round), GRACE),
                "round {round} waited {:?} for a replacement: {:?}",
                sim.gap(round),
                sim.bought
            );
        }
    }
    Ok(())
}

#[test]
fn a_generation_that_has_served_is_never_held() -> TestResult {
    let mut sim = Sim::new()?;
    // One worker of the fleet's generation serves while every new instance fails to start, as
    // when one instance type of a mixed fleet is bad and the others work.
    sim.h
        .launch(X86, "serving", InstanceLifecycle::InService, Duration::ZERO)?;
    sim.h.set_desired_capacity(X86, 1);
    sim.h.connect(X86, "serving")?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(6)?;
    for index in 1..6 {
        assert!(near(sim.gap(index), GRACE), "{:?}", sim.bought);
        assert_eq!(sim.size(index), (DEMAND - 1) as usize, "{:?}", sim.bought);
    }
    assert!(sim.h.outlook(X86).is_ok());
    assert!(sim.h.passes[X86].startup.is_none());
    Ok(())
}

#[test]
fn a_generation_that_served_stays_proven_when_the_fleet_scales_to_zero() -> TestResult {
    let mut sim = Sim::new()?;
    sim.deploy(1)?;
    sim.serve_then_scale_to_zero()?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(5)?;
    for index in 1..5 {
        assert!(near(sim.gap(index), GRACE), "{:?}", sim.bought);
        assert_eq!(sim.size(index), DEMAND as usize, "{:?}", sim.bought);
    }
    Ok(())
}

#[test]
fn a_target_generation_that_changed_is_unproven() -> TestResult {
    let mut sim = Sim::new()?;
    sim.deploy(1)?;
    sim.serve_then_scale_to_zero()?;
    sim.deploy(2)?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(4)?;
    assert!(
        sim.gap(3) + SLACK >= GRACE * 2,
        "a new generation has not served yet: {:?}",
        sim.bought
    );
    Ok(())
}

/// Version 1 serves, version 2 fails twice and is held, and the target returns to version 1.
fn held_on_version_two(sim: &mut Sim) -> TestResult {
    sim.deploy(1)?;
    sim.serve_then_scale_to_zero()?;
    sim.deploy(2)?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(3)?;
    let hold = sim.h.passes[X86].startup.clone();
    assert!(
        hold.is_some_and(|hold| hold.strikes == 2),
        "version 2 is held: {:?}",
        sim.bought
    );
    sim.empty_fleet()
}

#[test]
fn a_return_to_a_generation_that_served_is_not_held() -> TestResult {
    let mut sim = Sim::new()?;
    held_on_version_two(&mut sim)?;
    sim.deploy(1)?;
    let before = sim.bought.len();
    sim.run_until_bought(before + 1)?;
    assert!(sim.h.passes[X86].startup.is_none(), "{:?}", sim.bought);
    assert_eq!(
        sim.size(before),
        DEMAND as usize,
        "version 1 buys the full demand: {:?}",
        sim.bought
    );
    assert!(sim.gap(before) <= SLACK, "{:?}", sim.bought);
    // The proof is the generation's own: two more waves that never serve still hold nothing.
    sim.run_until_bought(before + 3)?;
    assert!(sim.h.passes[X86].startup.is_none(), "{:?}", sim.bought);
    assert_eq!(sim.size(before + 2), DEMAND as usize, "{:?}", sim.bought);
    Ok(())
}

#[test]
fn a_fix_starts_clean_and_a_return_to_the_failed_generation_finds_its_strikes() -> TestResult {
    let mut sim = Sim::new()?;
    held_on_version_two(&mut sim)?;
    sim.deploy(3)?;
    let before = sim.bought.len();
    sim.run_until_bought(before + 1)?;
    assert!(sim.h.passes[X86].startup.is_none(), "{:?}", sim.bought);
    assert_eq!(sim.size(before), DEMAND as usize, "{:?}", sim.bought);
    sim.empty_fleet()?;
    sim.deploy(2)?;
    let before = sim.bought.len();
    sim.run_until_bought(before + 1)?;
    assert_eq!(
        sim.size(before),
        1,
        "version 2 is still unproven and buys a probe: {:?}",
        sim.bought
    );
    Ok(())
}

#[test]
fn a_target_that_is_briefly_unknown_loses_no_standing() -> TestResult {
    let mut sim = Sim::new()?;
    held_on_version_two(&mut sim)?;
    sim.h.snapshot.queued.clear();
    sim.h.supply_mut(X86)?.target_generation = None;
    sim.step()?;
    sim.deploy(1)?;
    sim.queue(DEMAND)?;
    let before = sim.bought.len();
    sim.run_until_bought(before + 1)?;
    assert_eq!(sim.size(before), DEMAND as usize, "{:?}", sim.bought);
    Ok(())
}

#[test]
fn a_target_that_is_unknown_for_a_while_keeps_the_strikes_of_the_one_it_returns_to() -> TestResult {
    let mut sim = Sim::new()?;
    sim.deploy(1)?;
    sim.serve_then_scale_to_zero()?;
    sim.deploy(2)?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(3)?;
    sim.empty_fleet()?;
    sim.h.snapshot.queued.clear();
    sim.h.supply_mut(X86)?.target_generation = None;
    sim.run_for(Duration::from_hours(1))?;
    sim.deploy(2)?;
    sim.step()?;
    assert_eq!(
        sim.h.passes[X86].startup.as_ref().map(|hold| hold.strikes),
        Some(2),
        "version 2 still has its strikes: {:?}",
        sim.bought
    );
    Ok(())
}

#[test]
fn a_proven_generation_survives_more_than_eight_deploys() -> TestResult {
    let mut sim = Sim::new()?;
    sim.deploy(1)?;
    sim.serve_then_scale_to_zero()?;
    for version in 2..=12 {
        sim.deploy(version)?;
        sim.h
            .launch(X86, "serving", InstanceLifecycle::InService, Duration::ZERO)?;
        sim.h.supply_mut(X86)?.instances[0].generation = InstanceGeneration::Current;
        sim.h.set_desired_capacity(X86, 1);
        sim.h.connect(X86, "serving")?;
        sim.step()?;
        sim.h.disconnect("serving")?;
        sim.empty_fleet()?;
    }
    sim.deploy(1)?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(4)?;
    assert!(sim.h.passes[X86].startup.is_none(), "{:?}", sim.bought);
    assert_eq!(sim.size(3), DEMAND as usize, "{:?}", sim.bought);
    Ok(())
}

#[test]
fn strikes_do_not_expire_while_the_fleet_idles() -> TestResult {
    let mut sim = Sim::new()?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(3)?;
    sim.h.snapshot.queued.clear();
    sim.empty_fleet()?;
    sim.run_for(Duration::from_hours(3))?;
    sim.queue(DEMAND)?;
    let before = sim.bought.len();
    sim.run_until_bought(before + 1)?;
    assert_eq!(
        sim.size(before),
        1,
        "two attempts that never served still hold the fleet: {:?}",
        sim.bought
    );
    Ok(())
}

#[test]
fn an_instance_reported_by_both_removers_is_one_strike() -> TestResult {
    let mut sim = Sim::new()?;
    sim.queue(DEMAND)?;
    // Besides the orphan rule, the provisioner's own removal reports every instance that is past
    // its boot_grace without a worker, as one that removes it for never registering does.
    for _ in 0..10_000 {
        if sim.bought.len() >= 3 {
            break;
        }
        let now = sim.h.clock.wall();
        let reported: Vec<_> = sim
            .h
            .supply(X86)?
            .instances
            .iter()
            .filter(|instance| now.saturating_duration_since(instance.launched_at) >= GRACE)
            .map(|instance| (instance.id.clone(), instance.launched_at))
            .collect();
        for (instance, launched_at) in reported {
            sim.h.reconciler.failed_start(
                X86,
                FailedStart {
                    instance,
                    instance_type: None,
                    launched_at,
                    generation: InstanceGeneration::Unknown,
                    cause: StartupCause::NeverRegistered,
                },
            );
        }
        sim.step()?;
    }
    assert_eq!(
        sim.size(2),
        1,
        "two strikes hold the fleet: {:?}",
        sim.bought
    );
    assert_eq!(
        sim.h.passes[X86].startup.as_ref().map(|hold| hold.strikes),
        Some(2),
        "one attempt is one strike however many removers report its instances"
    );
    Ok(())
}

#[test]
fn one_batch_that_fails_over_several_passes_is_one_strike() -> TestResult {
    let mut h = Harness::with_scaling(vec![fleet("gang-x86", 12, 16)?], settings(50)?);
    h.settle_term()?;
    let failed = |instance: &str, launched_at| -> TestResult<FailedStart> {
        Ok(FailedStart {
            instance: gang_types::InstanceId::try_new(instance)?,
            instance_type: None,
            launched_at,
            generation: InstanceGeneration::Unknown,
            cause: StartupCause::NeverRegistered,
        })
    };
    let batch = h.clock.wall();
    h.reconciler.failed_start(X86, failed("a", batch)?);
    h.run();
    assert_eq!(h.passes[X86].startup, None, "one strike holds nothing");
    // The batch's other instances are reported later, after the first has left the supply.
    h.advance(TICK);
    h.reconciler.failed_start(X86, failed("b", batch)?);
    h.reconciler.failed_start(X86, failed("a", batch)?);
    h.run();
    assert_eq!(
        h.passes[X86].startup, None,
        "the same attempt is one strike"
    );
    h.advance(TICK);
    h.reconciler.failed_start(X86, failed("c", h.clock.wall())?);
    h.run();
    assert_eq!(
        h.passes[X86].startup.as_ref().map(|hold| hold.strikes),
        Some(2),
        "a later launch is the second attempt"
    );
    Ok(())
}

/// Runs passes until the fleet is probing: its hold lapsed and it may buy one instance.
fn run_until_probing(sim: &mut Sim) -> TestResult {
    for _ in 0..10_000 {
        sim.step()?;
        if sim.h.passes[X86]
            .startup
            .as_ref()
            .is_some_and(|hold| !hold.holding())
        {
            return Ok(());
        }
    }
    Err("the fleet never probed".into())
}

#[test]
fn a_sole_candidate_that_is_probing_buys_one_instance_and_its_work_waits() -> TestResult {
    let mut sim = Sim::new()?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(2)?;
    run_until_probing(&mut sim)?;
    assert_eq!(sim.bought.len(), 3, "{:?}", sim.bought);
    assert_eq!(sim.size(2), 1, "exactly the probe: {:?}", sim.bought);
    let outlook = sim.h.outlook(X86)?;
    assert_eq!(
        outlook.queued, DEMAND,
        "the work stays charged to the only fleet that can run it: {outlook:?}"
    );
    sim.run_for(GRACE / 2)?;
    assert_eq!(sim.bought.len(), 3, "{:?}", sim.bought);
    Ok(())
}

/// Two fleets that accept the same work; the first never starts a worker, the second does.
struct Pair {
    h: Harness,
    purchases: Vec<(usize, usize)>,
}

impl Pair {
    fn new() -> TestResult<Self> {
        let mut first = fleet("gang-x86", 12, 16)?;
        let mut second = fleet("gang-x86-second", 12, 16)?;
        first.boot_grace = GRACE;
        second.boot_grace = GRACE;
        let mut h = Harness::with_scaling(vec![first, second], settings(50)?);
        h.settle_term()?;
        let whole_instance = ActionResources {
            cpu_millicores: 16_000,
            ..ActionResources::default()
        };
        h.queue_candidates_sized(
            gang_types::FleetSet::try_from_indices([0, 1])?,
            DEMAND as usize,
            whole_instance,
        );
        Ok(Self {
            h,
            purchases: Vec::new(),
        })
    }

    /// One pass: what each fleet bought is launched, and the second fleet's workers register.
    fn step(&mut self) -> TestResult {
        let round = self.purchases.len();
        let steps = self.h.run();
        self.h.advance(LAUNCH_DELAY);
        for step in steps {
            if let gang_reconciler::Action::ScaleOut { from, to, .. } = step.action {
                for index in from..to {
                    let name = format!("fleet-{}-{round}-{index}", step.fleet);
                    self.h.launch(
                        step.fleet,
                        &name,
                        InstanceLifecycle::InService,
                        Duration::ZERO,
                    )?;
                    if step.fleet == 1 {
                        self.h.connect(1, &name)?;
                    }
                }
                self.purchases.push((step.fleet, (to - from) as usize));
            }
        }
        self.h.advance(TICK);
        Ok(())
    }

    fn first_is_probing(&self) -> bool {
        self.h.passes[0]
            .startup
            .as_ref()
            .is_some_and(|hold| !hold.holding())
    }
}

#[test]
fn a_probing_fleet_gets_the_probe_and_the_other_fleet_the_rest() -> TestResult {
    let mut pair = Pair::new()?;
    for _ in 0..10_000 {
        pair.step()?;
        if pair.first_is_probing() {
            break;
        }
    }
    assert!(pair.first_is_probing(), "{:?}", pair.purchases);
    let (first, second) = (pair.h.outlook(0)?, pair.h.outlook(1)?);
    assert_eq!(
        (first.queued, second.queued),
        (1, DEMAND - 1),
        "the probing fleet is charged what it may buy, the other fleet the rest"
    );
    let probe = pair.purchases.last().copied();
    assert_eq!(
        probe,
        Some((0, 1)),
        "exactly the probe: {:?}",
        pair.purchases
    );
    Ok(())
}

#[test]
fn a_stale_generation_does_not_prove_the_current_one() -> TestResult {
    let mut sim = Sim::new()?;
    sim.deploy(2)?;
    sim.h
        .launch(X86, "old", InstanceLifecycle::InService, Duration::ZERO)?;
    sim.h.supply_mut(X86)?.instances[0].generation = gang_spi::InstanceGeneration::Stale;
    sim.h.set_desired_capacity(X86, 1);
    sim.h.connect(X86, "old")?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(4)?;
    assert!(
        sim.gap(3) + SLACK >= GRACE * 2,
        "a worker of an obsolete generation proves nothing about the new one: {:?}",
        sim.bought
    );
    Ok(())
}

#[test]
fn pending_instances_and_launch_failures_never_strike() -> TestResult {
    let mut sim = Sim::new()?;
    sim.lifecycle = InstanceLifecycle::Pending;
    sim.queue(DEMAND)?;
    sim.run_until_bought(1)?;
    sim.h.supply_mut(X86)?.launch_failure = Some(LaunchFailure {
        reason: "no capacity".into(),
    });
    sim.run_for(grace_times(10))?;
    sim.h.supply_mut(X86)?.launch_failure = None;
    for name in sim.bought[0].instances.clone() {
        sim.h
            .set_lifecycle(X86, &name, InstanceLifecycle::InService, Duration::ZERO)?;
        sim.h.connect(X86, &name)?;
    }
    sim.queue(2)?;
    let before = sim.bought.len();
    sim.run_until_bought(before + 1)?;
    assert_eq!(sim.size(before), 2, "{:?}", sim.bought);
    assert!(
        sim.elapsed.abs_diff(sim.bought[before - 1].at) <= grace_times(10) + SLACK,
        "{:?}",
        sim.bought
    );
    Ok(())
}

#[test]
fn a_new_term_starts_without_strikes() -> TestResult {
    let mut sim = Sim::new()?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(3)?;
    sim.h.restart();
    sim.h.settle_term()?;
    let before = sim.bought.len();
    sim.run_until_bought(before + 1)?;
    assert_eq!(
        sim.size(before),
        (DEMAND - 1) as usize,
        "a new term buys the demand beyond the probe it finds: {:?}",
        sim.bought
    );
    Ok(())
}
