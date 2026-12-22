//! A fleet whose new instances never serve buys at a falling pace until a worker registers.

use std::time::Duration;

use gang_spi::LaunchFailure;
use gang_testkit::TestResult;
use gang_types::{ActionResources, InstanceLifecycle};

use super::work_aware::{fleet, settings};
use super::{Change, changes};
use crate::support::{Harness, X86};

/// Time between passes.
const TICK: Duration = Duration::from_secs(30);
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
        })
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
        for change in &steps {
            if let Change::Scale(_, from, to, _) = change {
                let round = self.bought.len();
                let instances: Vec<String> = (*from..*to)
                    .map(|index| format!("round-{round}-{index}"))
                    .collect();
                for name in &instances {
                    self.h.launch(X86, name, self.lifecycle, Duration::ZERO)?;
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
    sim.h
        .launch(X86, "serving", InstanceLifecycle::InService, Duration::ZERO)?;
    sim.h.set_desired_capacity(X86, 1);
    sim.h.connect(X86, "serving")?;
    sim.step()?;
    // The worker goes, and with it the instance: nothing of the fleet serves any more.
    sim.h.disconnect("serving")?;
    sim.h.supply_mut(X86)?.instances.clear();
    sim.h.set_desired_capacity(X86, 0);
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
    let generation = |version| {
        Some(
            [(
                "gang-x86".to_owned(),
                gang_spi::LaunchTemplateVersion {
                    id: "lt".to_owned(),
                    version,
                },
            )]
            .into(),
        )
    };
    sim.h.supply_mut(X86)?.target_generation = generation(1);
    sim.h
        .launch(X86, "serving", InstanceLifecycle::InService, Duration::ZERO)?;
    sim.h.set_desired_capacity(X86, 1);
    sim.h.connect(X86, "serving")?;
    sim.step()?;
    sim.h.disconnect("serving")?;
    sim.h.supply_mut(X86)?.instances.clear();
    sim.h.set_desired_capacity(X86, 0);
    sim.h.supply_mut(X86)?.target_generation = generation(2);
    sim.queue(DEMAND)?;
    sim.run_until_bought(4)?;
    assert!(
        sim.gap(3) + SLACK >= GRACE * 2,
        "a new generation has not served yet: {:?}",
        sim.bought
    );
    Ok(())
}

#[test]
fn a_lone_failed_start_expires() -> TestResult {
    let mut sim = Sim::new()?;
    sim.queue(1)?;
    sim.run_until_bought(1)?;
    // The attempt fails and the demand goes away; a week later another attempt fails.
    sim.h.snapshot.queued.clear();
    sim.run_for(Duration::from_hours(168))?;
    sim.queue(DEMAND)?;
    sim.run_until_bought(3)?;
    assert_eq!(sim.size(2), DEMAND as usize, "{:?}", sim.bought);
    assert!(
        near(sim.gap(2), GRACE),
        "a strike a week old is no strike: {:?}",
        sim.bought
    );
    Ok(())
}

#[test]
fn a_provisioner_that_removes_never_registered_members_owns_their_failed_starts() -> TestResult {
    let mut sim = Sim::new()?;
    sim.h.reconciler.leave_failed_starts_to_removal();
    sim.queue(DEMAND)?;
    sim.run_until_bought(5)?;
    for index in 1..5 {
        assert!(near(sim.gap(index), GRACE), "{:?}", sim.bought);
        assert_eq!(sim.size(index), DEMAND as usize, "{:?}", sim.bought);
    }
    assert!(sim.h.passes[X86].startup.is_none());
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
        for step in self.h.run() {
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
