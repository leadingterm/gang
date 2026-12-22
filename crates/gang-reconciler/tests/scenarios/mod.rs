mod episodes;
mod rate_history;
mod startup;
mod work_aware;

use std::num::NonZeroU32;
use std::time::Duration;

use gang_clock::{Clock, Timestamp};
use gang_config::{InstanceBounds, Weekday};
use gang_reconciler::{Action, DrainReason, NeedCause, PlanStep, TerminationCause};
use gang_spi::{InstanceGeneration, ScalingEventKind, TerminationMode, WorkerState};
use gang_testkit::{TestResult, scheduled_minimum, worker_id};
use gang_types::health::CLIENT_REROUTE_BOUND;
use gang_types::property::MILLICORES_PER_CORE;
use gang_types::{
    ActionResources, FleetSet, InstanceId, InstanceLifecycle, Isa, ScalingCause, WorkerId,
};

use crate::support::{ARM, Harness, X86, policy, policy_named, x86_resources};
use work_aware::{Workload, fleet, purchases, secs, settings, source};

fn next_generation() -> std::collections::BTreeMap<String, gang_spi::LaunchTemplateVersion> {
    [(
        "gang-x86".to_owned(),
        gang_spi::LaunchTemplateVersion {
            id: "lt-next".to_owned(),
            version: 2,
        },
    )]
    .into()
}

#[test]
fn draining_member_at_cap_does_not_generate_phantom_scale_out() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(12, NonZeroU32::new(12).unwrap())?;
    let mut harness = Harness::with_policy(policy);
    harness.settle_term()?;
    for index in 0..12 {
        serve(&mut harness, &format!("worker-{index}"), secs(60))?;
    }
    harness.set_desired_capacity(X86, 12);
    harness.supply_mut(X86)?.requested = Some(12);
    harness.set_draining("worker-0", true)?;
    harness.snapshot.cordons[0].replacing = Some(gang_spi::ReplacementReason::Rollout);
    harness.queue(X86, 12)?;

    for _ in 0..3 {
        let steps = harness.reconcile();
        assert!(
            steps
                .iter()
                .any(|step| matches!(step.action, Action::Terminate { .. }))
        );
        assert!(
            steps
                .iter()
                .all(|step| !matches!(step.action, Action::ScaleOut { .. })),
            "{steps:?}"
        );
        for step in steps {
            if let Action::Terminate { instance, .. } = step.action {
                harness.reconciler.forget_order(X86, &instance);
            }
        }
        harness.advance(secs(2));
    }
    Ok(())
}

/// Twelve stale machines at the cap of twelve with the rollout's one surge machine requested and
/// refused, as the provider reports it: the failure stands while the request is unmet.
fn refused_surge() -> TestResult<Harness> {
    refused_surge_above(12)
}

/// [`refused_surge`] for a fleet that must keep `minimum` instances.
fn refused_surge_above(minimum: u32) -> TestResult<Harness> {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(minimum, NonZeroU32::new(12).ok_or("invalid cap")?)?;
    let mut harness = Harness::with_policy(policy);
    harness.settle_term()?;
    for index in 0..12 {
        let name = format!("old-{index}");
        serve(&mut harness, &name, secs(60))?;
        harness.set_running(&name, 1)?;
    }
    for instance in &mut harness.supply_mut(X86)?.instances {
        instance.generation = InstanceGeneration::Stale;
    }
    harness.set_desired_capacity(X86, 12);
    harness.supply_mut(X86)?.requested = Some(12);
    harness.queue(X86, 12)?;
    harness.supply_mut(X86)?.target_generation = Some(next_generation());
    Ok(harness)
}

/// Runs a pass the way the provider answers it: the newest launch attempt is reported failed
/// exactly while the request exceeds the instances that exist.
fn run_with_provider_refusal(harness: &mut Harness) -> TestResult<Vec<PlanStep>> {
    let supply = harness.supply_mut(X86)?;
    let live = u32::try_from(supply.instances.len()).unwrap_or(u32::MAX);
    supply.launch_failure = (supply.desired > live).then(|| gang_spi::LaunchFailure {
        reason: "Spot capacity".into(),
    });
    let steps = harness.run();
    harness.advance(secs(4));
    Ok(steps)
}

#[test]
fn a_refused_surge_request_stays_up_for_the_whole_wait() -> TestResult {
    let mut harness = refused_surge()?;
    let mut scale_outs = 0;
    for _ in 0..12 {
        for step in run_with_provider_refusal(&mut harness)? {
            match step.action {
                Action::ScaleOut {
                    need: NeedCause::VersionSkew,
                    ..
                } => scale_outs += 1,
                Action::Withdraw { .. } | Action::ScaleOut { .. } => {
                    return Err(format!("the refused surge was churned: {step:?}").into());
                }
                _ => {}
            }
        }
    }
    assert_eq!(scale_outs, 1, "one purchase, not one per retry");
    assert_eq!(harness.supply(X86)?.desired, 13);
    Ok(())
}

#[test]
fn a_down_spot_groups_abandoned_request_is_still_withdrawn_during_a_surge_wait() -> TestResult {
    let mut harness = refused_surge()?;
    run_with_provider_refusal(&mut harness)?;
    harness.supply_mut(X86)?.abandoned = 1;
    let steps = run_with_provider_refusal(&mut harness)?;
    assert!(
        steps
            .iter()
            .any(|step| matches!(step.action, Action::Withdraw { from: 14, to: 13 })),
        "{steps:?}"
    );
    Ok(())
}

#[test]
fn a_surge_wait_neither_blocks_replacement_purchases_nor_exceeds_the_cap_and_surge() -> TestResult {
    let mut harness = refused_surge()?;
    run_with_provider_refusal(&mut harness)?;
    // A Spot interruption cordons a machine while the surge is still unmet.
    harness.set_draining("old-0", true)?;
    harness.snapshot.cordons[0].replacing = Some(gang_spi::ReplacementReason::SpotInterruption);
    for _ in 0..6 {
        run_with_provider_refusal(&mut harness)?;
        assert!(
            harness.supply(X86)?.desired <= 13,
            "the request {} exceeds the cap and its one surge",
            harness.supply(X86)?.desired
        );
    }
    Ok(())
}

#[test]
fn a_surge_request_left_over_when_the_rollout_ends_is_withdrawn() -> TestResult {
    let mut harness = refused_surge()?;
    run_with_provider_refusal(&mut harness)?;
    assert_eq!(harness.supply(X86)?.desired, 13);
    for instance in &mut harness.supply_mut(X86)?.instances {
        instance.generation = InstanceGeneration::Current;
    }
    let steps = run_with_provider_refusal(&mut harness)?;
    assert!(
        steps
            .iter()
            .any(|step| matches!(step.action, Action::Withdraw { from: 13, to: 12 })),
        "{steps:?}"
    );
    assert_eq!(harness.supply(X86)?.desired, 12);
    Ok(())
}

#[test]
fn a_surge_request_survives_a_new_launch_template_while_it_is_unmet() -> TestResult {
    let mut harness = refused_surge()?;
    run_with_provider_refusal(&mut harness)?;
    for instance in &mut harness.supply_mut(X86)?.instances {
        instance.generation = InstanceGeneration::Current;
    }
    harness.supply_mut(X86)?.target_generation = Some(next_generation());
    for instance in &mut harness.supply_mut(X86)?.instances {
        instance.generation = InstanceGeneration::Stale;
    }
    for _ in 0..4 {
        for step in run_with_provider_refusal(&mut harness)? {
            assert!(
                !matches!(
                    step.action,
                    Action::Withdraw { .. } | Action::ScaleOut { .. }
                ),
                "a new template restarts the rollout, which still wants its surge: {step:?}"
            );
        }
    }
    assert_eq!(harness.supply(X86)?.desired, 13);
    Ok(())
}

/// `live` stale machines, all busy, below the cap of twelve, with the demand to keep them.
fn stale_fleet(live: usize) -> TestResult<Harness> {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(0, NonZeroU32::new(12).ok_or("invalid cap")?)?;
    let mut harness = Harness::with_policy(policy);
    harness.settle_term()?;
    for index in 0..live {
        let name = format!("old-{index}");
        serve(&mut harness, &name, secs(60))?;
        harness.set_running(&name, 1)?;
    }
    for instance in &mut harness.supply_mut(X86)?.instances {
        instance.generation = InstanceGeneration::Stale;
    }
    harness.supply_mut(X86)?.requested = Some(harness.supply(X86)?.desired);
    harness.queue(X86, live)?;
    harness.supply_mut(X86)?.target_generation = Some(next_generation());
    Ok(harness)
}

/// The request the rollout of `harness` buys on its first pass.
fn first_surge(harness: &mut Harness) -> TestResult<u32> {
    let from = harness.supply(X86)?.desired;
    run_with_provider_refusal(harness)?;
    Ok(harness.supply(X86)?.desired - from)
}

#[test]
fn idle_machines_are_still_drained_while_the_surge_is_refused() -> TestResult {
    let mut harness = refused_surge_above(0)?;
    let idle_timeout = harness.passes[X86].policy.idle_timeout;
    run_with_provider_refusal(&mut harness)?;
    assert_eq!(harness.supply(X86)?.desired, 13);
    // The work ends: every machine is idle and nothing is queued.
    harness.snapshot.queued.clear();
    for index in 0..12 {
        harness.set_running(&format!("old-{index}"), 0)?;
    }
    harness.advance(idle_timeout + secs(1));
    let mut drained = 0;
    for _ in 0..40 {
        for step in run_with_provider_refusal(&mut harness)? {
            match step.action {
                Action::StartDrain { .. } => drained += 1,
                Action::ScaleOut { .. } => {
                    return Err(format!("the refused surge was bought again: {step:?}").into());
                }
                _ => {}
            }
        }
    }
    assert!(drained > 0, "idle machines were never drained");
    Ok(())
}

#[test]
fn only_the_rollouts_own_surge_survives_when_a_refused_purchase_loses_its_demand() -> TestResult {
    let mut harness = stale_fleet(6)?;
    let surge = first_surge(&mut harness)?;
    assert!(surge > 0, "the rollout buys a surge");
    // Three more machines were requested for demand and are refused, then the demand ends.
    let requested = harness.supply(X86)?.desired + 3;
    harness.set_desired_capacity(X86, requested);
    harness.supply_mut(X86)?.requested = Some(requested);
    let steps = run_with_provider_refusal(&mut harness)?;
    assert!(
        steps.iter().any(|step| matches!(
            step.action,
            Action::Withdraw { from, to } if from == requested && to == 6 + surge
        )),
        "{steps:?}"
    );
    for _ in 0..8 {
        for step in run_with_provider_refusal(&mut harness)? {
            assert!(
                !matches!(
                    step.action,
                    Action::Withdraw { .. } | Action::ScaleOut { .. }
                ),
                "the request is live + surge and stays there: {step:?}"
            );
        }
    }
    assert_eq!(harness.supply(X86)?.desired, 6 + surge);
    Ok(())
}

#[test]
fn a_startup_hold_withdraws_an_unmet_surge_request() -> TestResult {
    let mut harness = refused_surge()?;
    // The first pass buys the surge and notes the target generation the strikes count for.
    harness.run();
    assert_eq!(harness.supply(X86)?.desired, 13);
    // Two attempts that never served hold the fleet: the provider is not refusing, the new
    // instances start and never serve, so the request must not stay up.
    let mut steps = Vec::new();
    for index in 0..2 {
        harness.advance(secs(61));
        harness.reconciler.failed_start(
            X86,
            gang_reconciler::FailedStart {
                instance: gang_types::InstanceId::try_new(format!("never-{index}"))?,
                instance_type: None,
                launched_at: harness.clock.wall(),
                generation: InstanceGeneration::Current,
                cause: gang_reconciler::StartupCause::NeverRegistered,
            },
        );
        steps = harness.run();
    }
    assert!(
        harness.passes[X86].startup.is_some(),
        "two strikes hold the fleet"
    );
    assert!(
        steps
            .iter()
            .any(|step| matches!(step.action, Action::Withdraw { from: 13, to: 12 })),
        "{steps:?}"
    );
    Ok(())
}

/// Queues `count` actions that each need a whole instance.
fn queue_instances(harness: &mut Harness, count: usize) -> TestResult {
    let cpu = u64::from(harness.passes[X86].policy.vcpus_per_instance.get()) * 1_000;
    harness.queue_sized(X86, count, x86_resources(cpu))
}

/// Passes until one of them buys for demand, as the provider keeps refusing.
fn passes_to_demand_purchase(harness: &mut Harness, limit: u32) -> TestResult<Option<u32>> {
    for pass in 1..=limit {
        let steps = run_with_provider_refusal(harness)?;
        if steps.iter().any(|step| {
            matches!(
                step.action,
                Action::ScaleOut {
                    need: NeedCause::Demand,
                    ..
                }
            )
        }) {
            return Ok(Some(pass));
        }
    }
    Ok(None)
}

#[test]
fn demand_is_bought_below_the_cap_while_a_surge_is_refused() -> TestResult {
    let mut harness = stale_fleet(6)?;
    let surge = first_surge(&mut harness)?;
    assert!(surge > 0, "the rollout buys a surge");
    run_with_provider_refusal(&mut harness)?;
    // Work arrives that the six live machines cannot host.
    queue_instances(&mut harness, 10)?;
    assert_eq!(
        passes_to_demand_purchase(&mut harness, 3)?,
        Some(1),
        "the demand purchase waits for the surge"
    );
    Ok(())
}

#[test]
fn a_long_queue_at_the_cap_keeps_the_refused_surge_requested_once() -> TestResult {
    let mut harness = refused_surge()?;
    queue_instances(&mut harness, 30)?;
    let mut scale_outs = 0;
    for _ in 0..12 {
        for step in run_with_provider_refusal(&mut harness)? {
            match step.action {
                Action::ScaleOut { .. } => scale_outs += 1,
                Action::Withdraw { .. } => {
                    return Err(format!("the refused surge was churned: {step:?}").into());
                }
                _ => {}
            }
        }
    }
    assert_eq!(scale_outs, 1, "one purchase, not one per retry");
    assert_eq!(harness.supply(X86)?.desired, 13);
    Ok(())
}

#[test]
fn a_refused_demand_purchase_stays_requested_while_the_demand_stands() -> TestResult {
    let mut harness = stale_fleet(6)?;
    for instance in &mut harness.supply_mut(X86)?.instances {
        instance.generation = InstanceGeneration::Current;
    }
    queue_instances(&mut harness, 10)?;
    assert_eq!(passes_to_demand_purchase(&mut harness, 3)?, Some(1));
    let requested = harness.supply(X86)?.desired;
    assert!(requested > 6, "the demand was bought");
    for _ in 0..8 {
        for step in run_with_provider_refusal(&mut harness)? {
            assert!(
                !matches!(
                    step.action,
                    Action::Withdraw { .. } | Action::ScaleOut { .. }
                ),
                "a refused demand purchase goes up and down: {step:?}"
            );
        }
    }
    assert_eq!(harness.supply(X86)?.desired, requested);
    Ok(())
}

#[test]
fn rollout_at_cap_waits_for_connected_standby_and_observed_removal() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(12, NonZeroU32::new(12).unwrap())?;
    let max_drain_wait = policy.max_drain_wait;
    let mut harness = Harness::with_policy(policy);
    harness.settle_term()?;
    for index in 0..12 {
        let name = format!("old-{index}");
        serve(&mut harness, &name, secs(60))?;
        harness.set_running(&name, 1)?;
    }
    for instance in &mut harness.supply_mut(X86)?.instances {
        instance.generation = InstanceGeneration::Stale;
    }
    harness.set_desired_capacity(X86, 12);
    harness.supply_mut(X86)?.requested = Some(12);
    harness.queue(X86, 12)?;
    harness.supply_mut(X86)?.target_generation = Some(next_generation());
    assert!(harness.run().iter().any(|step| matches!(
        step.action,
        Action::ScaleOut {
            from: 12,
            to: 13,
            need: NeedCause::VersionSkew,
            ..
        }
    )));

    harness.launch(X86, "surge", InstanceLifecycle::Pending, secs(0))?;
    harness
        .supply_mut(X86)?
        .instances
        .last_mut()
        .unwrap()
        .generation = InstanceGeneration::Current;
    harness.connect(X86, "surge")?;
    harness
        .snapshot
        .workers
        .last_mut()
        .unwrap()
        .placement
        .standby = true;
    assert!(harness.run().iter().all(|step| !matches!(
        step.action,
        Action::SwapInstance { .. } | Action::ReplaceInstance(_)
    )));

    harness.set_lifecycle(X86, "surge", InstanceLifecycle::InService, secs(0))?;
    let steps = harness.run();
    let victim = steps
        .iter()
        .find_map(|step| match &step.action {
            Action::SwapInstance {
                instance, standby, ..
            } if standby.instance_name() == Some("surge") => Some(instance.clone()),
            _ => None,
        })
        .expect("ready surge atomically replaces one old worker");
    assert_eq!(
        harness
            .snapshot
            .workers
            .iter()
            .filter(|worker| !worker.draining && !worker.placement.standby)
            .count(),
        12
    );
    assert_eq!(harness.supply(X86)?.instances.len(), 13);
    harness.run();
    harness.advance(max_drain_wait);
    let stalled = harness.run();
    assert!(stalled.iter().all(|step| !matches!(
        step.action,
        Action::Terminate { .. } | Action::ScaleOut { .. }
    )));

    harness.set_running(victim.as_str(), 0)?;
    assert_termination_mode(
        &harness.reconcile(),
        victim.as_str(),
        TerminationMode::ScaleIn,
    );
    harness.set_lifecycle(
        X86,
        victim.as_str(),
        InstanceLifecycle::Terminating,
        secs(0),
    )?;
    assert!(harness.reconcile().iter().all(|step| !matches!(
        step.action,
        Action::ScaleOut { .. } | Action::SwapInstance { .. }
    )));
    Ok(())
}

#[test]
fn mixed_stale_fleet_prefers_bound_victim_over_idle_role_only_worker() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(2, NonZeroU32::new(2).unwrap())?;
    let mut harness = Harness::with_policy(policy);
    harness.settle_term()?;
    for name in ["bound", "role-only", "surge"] {
        serve(&mut harness, name, secs(60))?;
    }
    for member in &mut harness.supply_mut(X86)?.instances {
        member.generation = if member.id.as_str() == "surge" {
            InstanceGeneration::Current
        } else {
            InstanceGeneration::Stale
        };
    }
    for worker in &mut harness.snapshot.workers {
        worker.placement.standby = worker.id.instance_name() == Some("surge");
        worker.placement.instance_bound = Some(worker.id.instance_name() != Some("role-only"));
    }
    harness.set_running("bound", 1)?;
    harness.set_desired_capacity(X86, 3);
    harness.supply_mut(X86)?.requested = Some(3);
    harness.supply_mut(X86)?.target_generation = Some(next_generation());
    harness.queue(X86, 2)?;
    let steps = harness.reconcile();
    assert!(
        steps.iter().any(|step| matches!(
            &step.action,
            Action::SwapInstance { instance, .. } if instance.as_str() == "bound"
        )),
        "expected bound victim: {steps:?}"
    );
    Ok(())
}

#[test]
fn current_generation_at_cap_needs_no_rollout() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::MIN)?;
    let mut harness = Harness::with_policy(policy);
    harness.settle_term()?;
    serve(&mut harness, "current", secs(60))?;
    harness.supply_mut(X86)?.instances[0].generation = InstanceGeneration::Current;
    harness.set_running("current", 1)?;
    assert!(harness.run().is_empty());
    Ok(())
}

#[test]
fn arm_idle_stale_cordon_replaces_at_cap_in_both_terms() -> TestResult {
    for takeover in [false, true] {
        stale_cordon_rollout(Isa::Aarch64, 4, 81, false, takeover)?;
    }
    Ok(())
}

#[test]
fn x86_idle_stale_cordon_spends_existing_surge_in_both_terms() -> TestResult {
    for takeover in [false, true] {
        stale_cordon_rollout(Isa::X86_64, 12, 81, true, takeover)?;
    }
    Ok(())
}

fn stale_cordon_rollout(
    isa: Isa,
    cap: u32,
    queued: u32,
    surge: bool,
    takeover: bool,
) -> TestResult {
    let mut policy = policy_named("worker-fleet", isa)?;
    policy.instances = InstanceBounds::try_new(cap, NonZeroU32::new(cap).ok_or("invalid cap")?)?;
    let mut scaling = settings(50)?;
    scaling.max_cordons = 1;
    let mut harness = Harness::with_scaling(vec![policy], scaling);
    harness.settle_term()?;
    serve(&mut harness, "stale", secs(60))?;
    harness.set_draining("stale", true)?;
    for index in 1..cap + u32::from(surge) {
        let name = format!("current-{index}");
        serve(&mut harness, &name, secs(60))?;
        harness.set_running(&name, 1)?;
    }
    harness.queue(X86, queued.try_into()?)?;
    let supply = harness.supply_mut(X86)?;
    supply.requested = Some(supply.desired);
    supply.target_generation = Some(next_generation());
    for member in &mut supply.instances {
        member.generation = if member.id.as_str() == "stale" {
            InstanceGeneration::Stale
        } else {
            InstanceGeneration::Current
        };
    }
    if takeover {
        harness.set_draining("stale", false)?;
        if surge {
            harness.set_running(&format!("current-{cap}"), 0)?;
            harness
                .snapshot
                .workers
                .last_mut()
                .ok_or("missing surge")?
                .placement
                .standby = true;
        }
        harness.restart();
        harness.settle_term()?;
    }

    let mut retired = false;
    for _ in 0..6 {
        let steps = harness.run();
        for step in steps {
            match step.action {
                Action::Terminate { instance, mode, .. } => {
                    assert_eq!(instance.as_str(), "stale");
                    assert_eq!(
                        mode,
                        if surge || takeover {
                            TerminationMode::ScaleIn
                        } else {
                            TerminationMode::Replace
                        }
                    );
                    assert!(!retired);
                    retired = true;
                }
                Action::ScaleOut { to, .. } => assert!(to <= cap + 1),
                _ => {}
            }
        }
        complete_rollout_launch(&mut harness, retired)?;
        assert!(
            harness
                .snapshot
                .workers
                .iter()
                .filter(|worker| !worker.draining && !worker.placement.standby)
                .count()
                <= usize::try_from(cap)?
        );
    }
    assert!(
        retired,
        "idle stale member did not retire: {isa:?}, surge={surge}, takeover={takeover}"
    );
    assert_eq!(harness.supply(X86)?.desired, cap);
    assert_eq!(harness.supply(X86)?.instances.len(), usize::try_from(cap)?);
    assert!(
        harness
            .supply(X86)?
            .instances
            .iter()
            .all(|member| member.generation == InstanceGeneration::Current)
    );
    Ok(())
}

fn complete_rollout_launch(harness: &mut Harness, retired: bool) -> TestResult {
    let supply = harness.supply(X86)?;
    if supply.desired <= u32::try_from(supply.instances.len())? {
        return Ok(());
    }
    let name = if retired { "backfill" } else { "replacement" };
    harness.launch(X86, name, InstanceLifecycle::InService, secs(0))?;
    harness
        .supply_mut(X86)?
        .instances
        .last_mut()
        .ok_or("missing launch")?
        .generation = InstanceGeneration::Current;
    harness.connect(X86, name)?;
    if !retired {
        harness
            .snapshot
            .workers
            .last_mut()
            .ok_or("missing launch connection")?
            .placement
            .standby = true;
    }
    Ok(())
}

#[test]
fn spot_loss_of_last_stale_withdraws_unlaunched_capacity_without_removing_standby() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(2, NonZeroU32::new(2).unwrap())?;
    let mut harness = Harness::with_policy(policy);
    harness.settle_term()?;
    for name in ["old", "current", "surge"] {
        serve(&mut harness, name, secs(60))?;
    }
    let supply = harness.supply_mut(X86)?;
    supply.target_generation = Some(next_generation());
    supply
        .instances
        .retain(|member| member.id.as_str() != "old");
    for member in &mut supply.instances {
        member.generation = InstanceGeneration::Current;
    }
    harness.disconnect("old")?;
    harness
        .snapshot
        .workers
        .last_mut()
        .unwrap()
        .placement
        .standby = true;
    harness.set_desired_capacity(X86, 3);
    harness.supply_mut(X86)?.requested = Some(3);
    let steps = harness.run();
    assert!(
        steps
            .iter()
            .any(|step| matches!(step.action, Action::Withdraw { from: 3, to: 2 })),
        "must withdraw unlaunched surplus: {steps:?}"
    );
    assert_eq!(harness.supply(X86)?.instances.len(), 2);
    assert_eq!(harness.supply(X86)?.desired, 2);
    Ok(())
}

#[test]
fn live_surplus_standby_is_drained_not_withdrawn() -> TestResult {
    let mut policy = policy()?;
    let fleet_name = policy.name.clone();
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::MIN)?;
    let mut harness = Harness::with_policy(policy);
    harness.settle_term()?;
    for name in ["current", "surge"] {
        serve(&mut harness, name, secs(60))?;
    }
    let supply = harness.supply_mut(X86)?;
    supply.target_generation = Some(next_generation());
    for member in &mut supply.instances {
        member.generation = InstanceGeneration::Current;
    }
    harness
        .snapshot
        .workers
        .last_mut()
        .unwrap()
        .placement
        .standby = true;
    harness.set_desired_capacity(X86, 2);
    harness.supply_mut(X86)?.requested = Some(2);
    let steps = harness.run();
    let drain = steps.iter().find(|step| matches!(&step.action, Action::StartDrain { worker, .. } if worker.instance_name() == Some("surge"))).ok_or("missing standby drain")?;
    assert_eq!(
        drain
            .audit_event(harness.clock.wall(), &fleet_name)
            .ok_or("missing standby drain audit event")?
            .cause,
        Some(ScalingCause::VersionSkew)
    );
    assert!(steps.iter().all(|step| !matches!(
        step.action,
        Action::Withdraw { .. } | Action::Terminate { .. }
    )));
    assert_termination_mode(&harness.run(), "surge", TerminationMode::ScaleIn);
    assert_eq!(harness.supply(X86)?.desired, 1);
    Ok(())
}

#[test]
fn rollout_budget_refills_without_losing_serving_capacity() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(4, NonZeroU32::new(4).unwrap())?;
    let mut scaling = settings(50)?;
    scaling.max_cordons = 2;
    let mut h = Harness::with_scaling(vec![policy], scaling);
    h.settle_term()?;
    for name in ["old-first", "old-second", "old-third", "old-fourth"] {
        serve(&mut h, name, secs(60))?;
        h.set_running(name, 1)?;
    }
    for instance in &mut h.supply_mut(X86)?.instances {
        instance.generation = InstanceGeneration::Stale;
    }
    for worker in &mut h.snapshot.workers {
        worker.current_build = false;
    }
    h.queue(X86, 2)?;

    let first = h.run();
    assert!(
        first
            .iter()
            .any(|step| matches!(step.action, Action::ScaleOut { to: 6, .. })),
        "expected two surge requests: {first:?}"
    );
    assert!(h.snapshot.cordons.is_empty());
    for name in ["new-first", "new-second"] {
        h.launch(X86, name, InstanceLifecycle::Pending, secs(0))?;
        h.supply_mut(X86)?.instances.last_mut().unwrap().generation = InstanceGeneration::Current;
    }
    h.run();
    assert!(
        h.snapshot.cordons.is_empty(),
        "pending capacity cannot justify a cordon"
    );

    for (name, drains) in [("new-first", 1), ("new-second", 2)] {
        h.set_lifecycle(X86, name, InstanceLifecycle::InService, secs(0))?;
        h.connect(X86, name)?;
        h.run();
        assert_eq!(h.snapshot.cordons.len(), drains);
        assert!(
            h.snapshot
                .cordons
                .iter()
                .all(|cordon| cordon.replacing.is_some())
        );
        assert_eq!(
            h.snapshot
                .workers
                .iter()
                .filter(|worker| !worker.draining)
                .count(),
            4
        );
    }
    assert!(
        h.run().is_empty(),
        "the full budget must block further rollout changes"
    );

    let finished = h.snapshot.cordons[0].instance.to_string();
    h.set_running(&finished, 0)?;
    assert_termination_mode(&h.run(), &finished, TerminationMode::ScaleIn);
    let refill = h.run();
    assert!(
        refill
            .iter()
            .any(|step| matches!(step.action, Action::ScaleOut { to: 6, .. })),
        "one freed slot should request the next surge: {refill:?}"
    );
    h.launch(X86, "new-third", InstanceLifecycle::InService, secs(0))?;
    h.supply_mut(X86)?.instances.last_mut().unwrap().generation = InstanceGeneration::Current;
    h.connect(X86, "new-third")?;
    h.run();
    assert_eq!(
        h.snapshot
            .workers
            .iter()
            .filter(|worker| worker.draining)
            .count(),
        2
    );
    assert_eq!(
        h.snapshot
            .workers
            .iter()
            .filter(|worker| !worker.draining)
            .count(),
        4
    );
    Ok(())
}

#[test]
fn exhausted_rollout_budget_allows_idle_surplus_to_drain() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::new(3).unwrap())?;
    let idle_timeout = policy.idle_timeout;
    let full_cpu = u64::from(policy.vcpus_per_instance.get()) * MILLICORES_PER_CORE;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    for (name, generation) in [
        ("old-draining", InstanceGeneration::Stale),
        ("old-serving", InstanceGeneration::Stale),
        ("current-first", InstanceGeneration::Current),
        ("current-second", InstanceGeneration::Current),
    ] {
        serve(&mut h, name, secs(60))?;
        h.supply_mut(X86)?.instances.last_mut().unwrap().generation = generation;
    }
    h.set_running("old-draining", 1)?;
    h.set_running("old-serving", 1)?;
    h.set_draining("old-draining", true)?;
    h.snapshot.cordons[0].replacing = Some(gang_spi::ReplacementReason::Rollout);
    h.queue_sized(
        X86,
        3,
        ActionResources {
            cpu_millicores: full_cpu,
            ..ActionResources::default()
        },
    )?;
    assert!(h.run().is_empty());
    h.advance(idle_timeout + secs(1));
    assert!(
        h.run().is_empty(),
        "live demand still needs all serving capacity"
    );

    h.snapshot.queued.clear();
    assert_eq!(
        changes(&h.run()),
        vec![
            Change::Drain(X86, "current-first".into(), DrainReason::IdleTimeout),
            Change::Drain(X86, "current-second".into(), DrainReason::IdleTimeout),
        ],
    );
    assert_eq!(
        h.snapshot
            .cordons
            .iter()
            .filter(|cordon| cordon.replacing.is_some())
            .count(),
        1
    );
    Ok(())
}

#[test]
fn compatible_package_mismatch_alone_does_not_start_rollout() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::MIN)?;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "old-build", secs(60))?;
    h.supply_mut(X86)?.instances[0].generation = InstanceGeneration::Current;
    h.snapshot.workers[0].current_build = false;
    h.set_running("old-build", 1)?;

    assert!(h.run().is_empty());
    assert!(!h.snapshot.workers[0].draining);
    Ok(())
}

#[test]
fn zero_cordon_budget_pauses_planned_rollout() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::MIN)?;
    let mut scaling = settings(50)?;
    scaling.max_cordons = 0;
    let mut h = Harness::with_scaling(vec![policy], scaling);
    h.settle_term()?;
    serve(&mut h, "old-build", secs(60))?;
    h.supply_mut(X86)?.instances[0].generation = InstanceGeneration::Stale;
    h.set_running("old-build", 1)?;

    assert!(h.run().is_empty());
    assert!(!h.snapshot.workers[0].draining);
    Ok(())
}

#[test]
fn last_stale_replacement_drain_preserves_healthy_worker_while_current_boots() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::new(2).unwrap())?;
    let idle_timeout = policy.idle_timeout;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "local-draining", secs(60))?;
    serve(&mut h, "local-current", secs(60))?;
    h.set_running("local-draining", 1)?;
    h.supply_mut(X86)?.instances[0].generation = InstanceGeneration::Stale;
    h.supply_mut(X86)?.instances[1].generation = InstanceGeneration::Current;
    h.set_draining("local-draining", true)?;
    h.snapshot.cordons[0].replacing = Some(gang_spi::ReplacementReason::Rollout);
    h.set_desired_capacity(X86, 3);
    h.launch(X86, "local-new", InstanceLifecycle::Pending, secs(0))?;
    h.supply_mut(X86)?.instances[2].generation = InstanceGeneration::Current;
    h.run();
    h.advance(idle_timeout + secs(1));
    let steps = h.run();
    let healthy = h
        .snapshot
        .workers
        .iter()
        .find(|worker| worker.id.instance_name() == Some("local-current"))
        .ok_or("missing healthy current worker")?;
    assert!(
        !healthy.draining,
        "last stale replacement drain with pending current surge must not drain the sole healthy worker: {steps:?}"
    );
    Ok(())
}

#[test]
fn pending_stale_warm_surge_preserves_the_only_serving_stale_worker() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::MIN)?;
    let idle_timeout = policy.idle_timeout;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "local-stale", secs(60))?;
    h.supply_mut(X86)?.instances[0].generation = InstanceGeneration::Stale;
    assert!(
        h.run()
            .iter()
            .any(|step| matches!(step.action, Action::ScaleOut { to: 2, .. }))
    );
    h.set_desired_capacity(X86, 2);
    h.launch(X86, "local-warm-stale", InstanceLifecycle::Pending, secs(0))?;
    h.supply_mut(X86)?.instances[1].generation = InstanceGeneration::Stale;
    h.advance(idle_timeout + secs(1));
    let steps = h.run();
    assert!(
        !h.snapshot.workers[0].draining,
        "booting stale warm surge must not drain the sole serving worker: {steps:?}"
    );
    h.set_lifecycle(
        X86,
        "local-warm-stale",
        InstanceLifecycle::InService,
        secs(0),
    )?;
    let steps = h.run();
    assert!(
        !h.snapshot.workers[0].draining,
        "unconnected InService stale warm surge must not drain the sole serving worker: {steps:?}"
    );
    h.connect(X86, "local-warm-stale")?;
    h.snapshot.workers[1].paused = true;
    let steps = h.run();
    assert!(
        !h.snapshot.workers[0].draining,
        "paused stale warm surge must not drain the sole serving worker: {steps:?}"
    );
    Ok(())
}

#[test]
fn pending_surge_preserves_serving_capacity_during_an_existing_replacement() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::new(2).unwrap())?;
    let idle_timeout = policy.idle_timeout;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "local-draining", secs(60))?;
    serve(&mut h, "local-serving", secs(60))?;
    h.set_running("local-draining", 1)?;
    for instance in &mut h.supply_mut(X86)?.instances {
        instance.generation = InstanceGeneration::Stale;
    }
    h.set_draining("local-draining", true)?;
    h.snapshot.cordons[0].replacing = Some(gang_spi::ReplacementReason::Rollout);
    h.set_desired_capacity(X86, 3);
    h.launch(X86, "local-new", InstanceLifecycle::Pending, secs(0))?;
    h.supply_mut(X86)?.instances.last_mut().unwrap().generation = InstanceGeneration::Current;
    h.run();
    h.advance(idle_timeout + secs(1));
    let steps = h.run();
    let serving = h
        .snapshot
        .workers
        .iter()
        .find(|worker| worker.id.instance_name() == Some("local-serving"))
        .ok_or("missing serving worker")?;
    assert!(
        !serving.draining,
        "pending replacement must not drain remaining capacity: {steps:?}"
    );
    Ok(())
}

#[test]
fn pending_current_surge_preserves_the_only_serving_stale_worker() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::MIN)?;
    let idle_timeout = policy.idle_timeout;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "local-stale", secs(60))?;
    h.supply_mut(X86)?.instances[0].generation = InstanceGeneration::Stale;
    assert!(
        h.run()
            .iter()
            .any(|step| matches!(step.action, Action::ScaleOut { to: 2, .. }))
    );
    h.advance(idle_timeout + secs(1));
    let steps = h.run();
    assert!(
        !h.snapshot.workers[0].draining,
        "unfulfilled surge must preserve serving capacity: {steps:?}"
    );
    h.launch(X86, "local-new", InstanceLifecycle::Pending, secs(0))?;
    h.supply_mut(X86)?.instances[1].generation = InstanceGeneration::Current;
    let steps = h.run();
    assert!(
        !h.snapshot.workers[0].draining,
        "pending surge must preserve serving capacity: {steps:?}"
    );
    assert!(!steps.iter().any(|step| matches!(
        step.action,
        Action::StartDrain { .. } | Action::ReplaceInstance(_) | Action::Terminate { .. }
    )));
    h.supply_mut(X86)?.instances[1].lifecycle = InstanceLifecycle::InService;
    let steps = h.run();
    assert!(
        !h.snapshot.workers[0].draining,
        "unconnected surge must preserve serving capacity: {steps:?}"
    );
    h.connect(X86, "local-new")?;
    let steps = h.run();
    assert!(steps.iter().any(|step| matches!(&step.action, Action::ReplaceInstance(id) if id.as_str() == "local-stale")), "connected surge should permit replacement: {steps:?}");
    assert_eq!(
        h.snapshot
            .workers
            .iter()
            .filter(|worker| !worker.draining)
            .count(),
        1
    );
    Ok(())
}

#[test]
fn mixed_unknown_generation_does_not_prevent_idle_scale_in() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::new(2).unwrap())?;
    let idle_timeout = policy.idle_timeout;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "local-stale", secs(60))?;
    serve(&mut h, "local-unknown", secs(60))?;
    h.supply_mut(X86)?.instances[0].generation = InstanceGeneration::Stale;
    h.run();
    h.advance(idle_timeout + secs(1));
    let steps = h.run();
    assert!(
        steps.iter().any(|step| matches!(
            step.action,
            Action::StartDrain {
                reason: DrainReason::IdleTimeout,
                ..
            }
        )),
        "expected idle scale-in: {steps:?}"
    );
    h.run();
    assert!(h.supply(X86)?.instances.len() < 2);
    Ok(())
}

#[test]
fn stale_warm_pool_surge_is_retired_before_replacing_the_fleet() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(12, NonZeroU32::new(12).unwrap())?;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    for index in 0..12 {
        let old = format!("old-{index:02}");
        serve(&mut h, &old, secs(60))?;
        h.set_running(&old, 1)?;
    }
    for instance in &mut h.supply_mut(X86)?.instances {
        instance.generation = InstanceGeneration::Stale;
    }
    assert!(
        h.run()
            .iter()
            .any(|step| matches!(step.action, Action::ScaleOut { to: 13, .. }))
    );
    h.launch(X86, "warm-old", InstanceLifecycle::InService, secs(0))?;
    h.supply_mut(X86)?.instances.last_mut().unwrap().generation = InstanceGeneration::Stale;
    h.connect(X86, "warm-old")?;
    let steps = h.run();
    assert!(
        steps.iter().any(
            |step| matches!(&step.action, Action::ReplaceInstance(id) if id.as_str() == "warm-old")
        ),
        "expected idle stale surge to drain: {steps:?}"
    );
    assert_eq!(
        h.snapshot
            .workers
            .iter()
            .filter(|worker| !worker.draining)
            .count(),
        12
    );
    assert_termination_mode(&h.run(), "warm-old", TerminationMode::ScaleIn);
    for index in 0..12 {
        assert!(
            h.run()
                .iter()
                .any(|step| matches!(step.action, Action::ScaleOut { to: 13, .. }))
        );
        let new = format!("new-{index:02}");
        h.launch(X86, &new, InstanceLifecycle::InService, secs(0))?;
        h.supply_mut(X86)?.instances.last_mut().unwrap().generation = InstanceGeneration::Current;
        h.connect(X86, &new)?;
        let steps = h.run();
        let old = steps
            .iter()
            .find_map(|step| match &step.action {
                Action::ReplaceInstance(id) => Some(id.as_str().to_owned()),
                _ => None,
            })
            .ok_or("expected stale replacement")?;
        assert_eq!(
            h.snapshot
                .workers
                .iter()
                .filter(|worker| !worker.draining)
                .count(),
            12
        );
        h.set_running(&old, 0)?;
        assert_termination_mode(&h.run(), &old, TerminationMode::ScaleIn);
    }
    assert_eq!(h.supply(X86)?.instances.len(), 12);
    assert!(
        h.supply(X86)?
            .instances
            .iter()
            .all(|instance| instance.generation == InstanceGeneration::Current)
    );
    Ok(())
}

#[test]
fn config_rollout_waits_for_a_healthy_current_generation() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::MIN)?;
    let max_wait = policy.max_drain_wait;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "local-old", secs(60))?;
    h.set_running("local-old", 1)?;
    h.supply_mut(X86)?.instances[0].generation = InstanceGeneration::Stale;
    let first = h.run();
    assert!(
        first
            .iter()
            .any(|s| matches!(s.action, Action::ScaleOut { to: 2, .. }))
    );
    assert!(!h.snapshot.workers[0].draining);
    assert!(
        !h.run()
            .iter()
            .any(|s| matches!(s.action, Action::ReplaceInstance(_)))
    );
    h.launch(X86, "local-new", InstanceLifecycle::Pending, secs(0))?;
    h.supply_mut(X86)?.instances[1].generation = InstanceGeneration::Current;
    assert!(
        !h.run()
            .iter()
            .any(|s| matches!(s.action, Action::ReplaceInstance(_)))
    );
    h.connect(X86, "local-new")?;
    assert!(
        !h.run()
            .iter()
            .any(|step| matches!(step.action, Action::ReplaceInstance(_)))
    );
    h.supply_mut(X86)?.instances[1].lifecycle = InstanceLifecycle::InService;
    h.supply_mut(X86)?.instances[1].generation = InstanceGeneration::Unknown;
    assert!(
        !h.run()
            .iter()
            .any(|step| matches!(step.action, Action::ReplaceInstance(_)))
    );
    h.supply_mut(X86)?.instances[1].generation = InstanceGeneration::Current;
    let steps = h.run();
    assert!(
        steps.iter().any(
            |s| matches!(&s.action, Action::ReplaceInstance(id) if id.as_str() == "local-old")
        )
    );
    assert!(
        h.snapshot
            .workers
            .iter()
            .any(|w| w.id.instance_name() == Some("local-new") && !w.draining)
    );
    h.advance(max_wait + secs(1));
    assert!(
        !h.run()
            .iter()
            .any(|step| matches!(step.action, Action::Terminate { .. }))
    );
    h.set_running("local-old", 0)?;
    assert_termination_mode(&h.run(), "local-old", TerminationMode::ScaleIn);
    Ok(())
}

#[test]
fn configuration_rollout_replaces_two_instances_one_at_a_time() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(2, NonZeroU32::new(2).unwrap())?;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    for name in ["local-old-1", "local-old-2"] {
        serve(&mut h, name, secs(60))?;
        h.set_running(name, 1)?;
    }
    for instance in &mut h.supply_mut(X86)?.instances {
        instance.generation = InstanceGeneration::Stale;
    }
    for (old, new) in [
        ("local-old-1", "local-new-1"),
        ("local-old-2", "local-new-2"),
    ] {
        let purchase = h.run();
        assert!(
            purchase
                .iter()
                .any(|s| matches!(s.action, Action::ScaleOut { to: 3, .. }))
        );
        h.launch(X86, new, InstanceLifecycle::InService, secs(0))?;
        let instance = h
            .supply_mut(X86)?
            .instances
            .iter_mut()
            .find(|i| i.id.as_str() == new)
            .unwrap();
        instance.generation = InstanceGeneration::Current;
        h.connect(X86, new)?;
        let drain = h.run();
        assert!(
            drain
                .iter()
                .any(|s| matches!(&s.action, Action::ReplaceInstance(id) if id.as_str() == old))
        );
        assert_eq!(
            h.snapshot
                .workers
                .iter()
                .filter(|worker| !worker.draining)
                .count(),
            2
        );
        h.set_running(old, 0)?;
        assert_termination_mode(&h.run(), old, TerminationMode::ScaleIn);
    }
    assert!(
        h.supply(X86)?
            .instances
            .iter()
            .all(|instance| instance.generation == InstanceGeneration::Current)
    );
    Ok(())
}

#[test]
fn rollout_restart_does_not_buy_a_second_surge() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::new(3).unwrap())?;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "local-old", secs(60))?;
    h.set_running("local-old", 1)?;
    h.supply_mut(X86)?.instances[0].generation = InstanceGeneration::Stale;
    h.run();
    h.launch(X86, "local-new", InstanceLifecycle::Pending, secs(0))?;
    h.supply_mut(X86)?.instances[1].generation = InstanceGeneration::Current;
    h.restart();
    h.settle_term()?;
    assert!(!h.run().iter().any(|step| matches!(
        step.action,
        Action::ScaleOut { .. } | Action::ReplaceInstance(_)
    )));
    h.supply_mut(X86)?.instances[1].lifecycle = InstanceLifecycle::InService;
    h.connect(X86, "local-new")?;
    h.restart();
    h.settle_term()?;
    let steps = h.run();
    assert!(
        !steps
            .iter()
            .any(|step| matches!(step.action, Action::ScaleOut { .. }))
    );
    Ok(())
}

#[test]
fn unknown_generation_does_not_trigger_replacement() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::MIN)?;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "local-unknown", secs(60))?;
    h.set_running("local-unknown", 1)?;
    for _ in 0..3 {
        let steps = h.run();
        assert!(!steps.iter().any(|step| matches!(
            step.action,
            Action::ReplaceInstance(_) | Action::ScaleOut { .. }
        )));
        assert!(!h.snapshot.workers[0].draining);
    }
    Ok(())
}

#[test]
fn pinned_demand_scales_out_instead_of_queueing_behind_workers_on_another_rootfs() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(0, NonZeroU32::new(4).unwrap())?;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "old-first", secs(60))?;
    serve(&mut h, "old-second", secs(60))?;
    for worker in &mut h.snapshot.workers {
        worker.environment = Some("host:old".parse()?);
    }
    h.queue_pinned(X86, 1, "host:test")?;
    let steps = h.run();
    assert!(
        steps
            .iter()
            .any(|step| matches!(step.action, Action::ScaleOut { .. })),
        "pinned work cannot run on either old worker: {steps:?}"
    );
    Ok(())
}

#[test]
fn pinned_demand_stops_buying_once_matching_instances_are_booting() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(0, NonZeroU32::MIN.saturating_add(7))?;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    h.queue_pinned(X86, 3, "host:test")?;
    let first = purchases(&h.run());
    assert!(!first.is_empty(), "the demand buys instances: {first:?}");
    let bought = first.iter().map(|(_, _, to, _)| *to).max().unwrap_or(0);
    for index in 0..bought {
        h.launch(
            X86,
            &format!("booting-{index}"),
            InstanceLifecycle::Pending,
            secs(1),
        )?;
    }
    for pass in 0..3 {
        let follow = purchases(&h.run());
        assert!(
            follow.is_empty(),
            "pass {pass}: instances still booting the fleet's rootfs cover the pinned demand: {follow:?}"
        );
    }
    Ok(())
}

#[test]
fn idle_workers_on_another_rootfs_are_swapped_for_pinned_work_at_the_cap() -> TestResult {
    for max_cordons in [1_u16, 0] {
        let mut policy = policy()?;
        policy.instances = InstanceBounds::try_new(0, NonZeroU32::new(2).unwrap())?;
        let mut scaling = settings(50)?;
        scaling.max_cordons = max_cordons;
        let mut h = Harness::with_scaling(vec![policy], scaling);
        h.settle_term()?;
        serve(&mut h, "old-first", secs(60))?;
        serve(&mut h, "old-second", secs(60))?;
        for worker in &mut h.snapshot.workers {
            worker.environment = Some("host:old".parse()?);
        }
        h.queue_pinned(X86, 1, "host:test")?;
        let mut drained = false;
        let mut terminated = false;
        for pass in 0..6 {
            let steps = h.run();
            assert!(
                !steps
                    .iter()
                    .any(|step| matches!(step.action, Action::CancelDrain(..))),
                "max_cordons {max_cordons}, pass {pass}: the swap drain must never be resumed: {steps:?}"
            );
            let ending = terminated
                || steps
                    .iter()
                    .any(|step| matches!(step.action, Action::Terminate { .. }));
            assert!(
                ending
                    || !steps
                        .iter()
                        .any(|step| matches!(step.action, Action::ScaleOut { .. })),
                "max_cordons {max_cordons}, pass {pass}: no room to surge before the swap ends"
            );
            drained |= steps.iter().any(|step| {
                matches!(
                    step.action,
                    Action::StartDrain {
                        reason: DrainReason::VersionSkew,
                        ..
                    }
                )
            });
            terminated |= steps
                .iter()
                .any(|step| matches!(step.action, Action::Terminate { .. }));
        }
        assert!(
            drained,
            "max_cordons {max_cordons}: an idle old worker must be drained"
        );
        assert!(
            terminated,
            "max_cordons {max_cordons}: the swap must complete, not be undone"
        );
    }
    Ok(())
}

#[test]
fn expected_wait_never_places_pinned_work_on_a_worker_of_another_rootfs() -> TestResult {
    for (pin, waits) in [("host:test", true), ("host:old", false)] {
        let mut policy = policy()?;
        policy.instances = InstanceBounds::try_new(1, NonZeroU32::MIN)?;
        let mut h = Harness::with_policy(policy);
        h.settle_term()?;
        serve(&mut h, "old", secs(60))?;
        h.snapshot.workers[0].environment = Some("host:old".parse()?);
        h.queue_pinned(X86, 1, pin)?;
        h.run();
        let wait = h.outlook(X86)?.expected_wait;
        assert_eq!(
            wait != Some(Duration::ZERO),
            waits,
            "pin {pin}: the old worker is free, but only its own rootfs may use it ({wait:?})"
        );
    }
    Ok(())
}

#[test]
fn expected_wait_puts_pinned_work_on_a_booting_instance_of_the_fleets_rootfs() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::new(2).unwrap())?;
    let boot_grace = policy.boot_grace;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "old", secs(60))?;
    h.snapshot.workers[0].environment = Some("host:old".parse()?);
    h.launch(X86, "booting", InstanceLifecycle::Pending, Duration::ZERO)?;
    h.set_desired_capacity(X86, 2);
    h.queue_pinned(X86, 1, "host:test")?;
    h.run();
    let wait = h.outlook(X86)?.expected_wait;
    assert!(
        wait.is_some_and(|wait| wait > Duration::ZERO && wait <= boot_grace),
        "the free old worker cannot take it, so it waits for the booting instance: {wait:?}"
    );
    Ok(())
}

#[test]
fn busy_workers_on_another_rootfs_are_not_retired_for_pinned_work() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(0, NonZeroU32::new(1).unwrap())?;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "old", secs(60))?;
    h.set_running("old", 1)?;
    h.snapshot.workers[0].environment = Some("host:old".parse()?);
    h.queue_pinned(X86, 1, "host:test")?;
    assert!(
        !h.run().iter().any(|step| matches!(
            step.action,
            Action::StartDrain { .. } | Action::Terminate { .. }
        )),
        "running work is never cut off for pinned work"
    );
    Ok(())
}

#[test]
fn work_pinned_to_an_old_rootfs_waits_for_its_workers_instead_of_scaling_out() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(0, NonZeroU32::new(4).unwrap())?;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "old", secs(60))?;
    h.set_running("old", 1)?;
    h.snapshot.workers[0].environment = Some("host:old".parse()?);
    h.queue_pinned(X86, 3, "host:old")?;
    assert!(
        !h.run()
            .iter()
            .any(|step| matches!(step.action, Action::ScaleOut { .. })),
        "no launch can run the old rootfs"
    );
    Ok(())
}

#[test]
fn matching_rootfs_workers_supply_capacity_without_scaling_out() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(0, NonZeroU32::new(4).unwrap())?;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "current", secs(60))?;
    h.snapshot.workers[0].environment = Some("host:test".parse()?);
    h.queue_pinned(X86, 1, "host:test")?;
    assert!(
        !h.run()
            .iter()
            .any(|step| matches!(step.action, Action::ScaleOut { .. }))
    );
    Ok(())
}

#[test]
fn stale_busy_instance_is_replaced_at_max_without_duplicate_purchase() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(2, NonZeroU32::new(2).unwrap())?;
    let max_wait = policy.max_drain_wait;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "local-old", secs(60))?;
    serve(&mut h, "local-current", secs(60))?;
    h.set_running("local-old", 1)?;
    h.set_draining("local-old", true)?;
    h.snapshot.cordons[0].replacing = Some(gang_spi::ReplacementReason::Rollout);

    let first = changes(&h.run());
    assert!(
        !first
            .iter()
            .any(|change| matches!(change, Change::Reinforce(..))),
        "a replacement cordon is already in force"
    );
    assert!(first.contains(&Change::Scale(X86, 2, 3, NeedCause::Minimum)));
    assert_eq!(h.outlook(X86)?.workers.running, 1);
    assert!(h.snapshot.cordons[0].replacing.is_some());
    assert!(
        !changes(&h.run())
            .iter()
            .any(|change| matches!(change, Change::Scale(..) | Change::Cancel(..)))
    );

    h.launch(X86, "local-new", InstanceLifecycle::InService, secs(0))?;
    h.connect(X86, "local-new")?;
    h.advance(max_wait + secs(1));
    assert!(!changes(&h.run()).iter().any(|change| matches!(
        change,
        Change::Terminate(..) | Change::Scale(..) | Change::Cancel(..)
    )));
    h.set_running("local-old", 0)?;
    let finished_steps = h.run();
    assert_termination_mode(&finished_steps, "local-old", TerminationMode::ScaleIn);
    let finished = changes(&finished_steps);
    assert!(finished.contains(&Change::Terminate(
        X86,
        "local-old".into(),
        TerminationCause::DrainFinished
    )));
    assert!(
        !finished
            .iter()
            .any(|change| matches!(change, Change::Scale(..)))
    );
    assert_eq!(h.supply(X86)?.desired, 2);
    assert!(h.snapshot.workers.iter().all(|worker| worker.current_build));
    assert!(
        !changes(&h.run())
            .iter()
            .any(|change| matches!(change, Change::Scale(..)))
    );
    Ok(())
}

#[test]
fn busy_stale_work_creates_replacement_demand_without_a_minimum() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(0, NonZeroU32::MIN)?;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "local-old", secs(60))?;
    h.set_running("local-old", 1)?;
    h.set_draining("local-old", true)?;
    h.snapshot.cordons[0].replacing = Some(gang_spi::ReplacementReason::Rollout);

    let first = changes(&h.run());
    assert!(
        !first
            .iter()
            .any(|change| matches!(change, Change::Reinforce(..))),
        "a replacement cordon is already in force"
    );
    assert!(first.contains(&Change::Scale(X86, 1, 2, NeedCause::Demand)));
    assert_eq!(h.outlook(X86)?.needed, 1);
    assert!(
        !changes(&h.run())
            .iter()
            .any(|change| matches!(change, Change::Scale(..)))
    );

    h.launch(X86, "local-new", InstanceLifecycle::InService, secs(0))?;
    h.connect(X86, "local-new")?;
    assert!(
        !changes(&h.run())
            .iter()
            .any(|change| matches!(change, Change::Scale(..)))
    );
    assert_eq!(h.outlook(X86)?.needed, 1);
    h.set_running("local-old", 0)?;
    let finished_steps = h.run();
    assert_termination_mode(&finished_steps, "local-old", TerminationMode::ScaleIn);
    let finished = changes(&finished_steps);
    assert!(finished.contains(&Change::Terminate(
        X86,
        "local-old".into(),
        TerminationCause::DrainFinished
    )));
    assert!(
        !finished
            .iter()
            .any(|change| matches!(change, Change::Scale(..)))
    );
    assert_eq!(h.outlook(X86)?.needed, 0);
    assert_eq!(h.supply(X86)?.desired, 1);
    Ok(())
}

#[test]
fn replacement_intent_survives_current_reconnect_and_model_restart() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::MIN)?;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "local-old", secs(60))?;
    h.set_running("local-old", 1)?;
    h.set_draining("local-old", true)?;
    h.snapshot.cordons[0].replacing = Some(gang_spi::ReplacementReason::Rollout);
    h.run();
    h.disconnect("local-old")?;
    h.connect(X86, "local-old")?;
    h.snapshot.workers[0].draining = false;
    h.set_running("local-old", 1)?;
    h.restart();
    let steps = changes(&h.run());
    assert!(
        !steps
            .iter()
            .any(|change| matches!(change, Change::Cancel(..) | Change::Scale(..)))
    );
    assert!(steps.contains(&Change::Reinforce(X86, "local-old".into())));
    assert!(h.snapshot.workers[0].current_build);
    h.advance(CLIENT_REROUTE_BOUND);
    h.launch(X86, "local-new", InstanceLifecycle::InService, secs(0))?;
    h.connect(X86, "local-new")?;
    h.set_running("local-old", 0)?;
    let finished = h.run();
    assert_termination_mode(&finished, "local-old", TerminationMode::ScaleIn);
    Ok(())
}

#[test]
fn disconnected_replacement_terminates_after_connection_grace_without_rebuying() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::MIN)?;
    let grace = policy.boot_grace;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "local-old", grace + secs(1))?;
    h.set_running("local-old", 1)?;
    h.set_draining("local-old", true)?;
    h.snapshot.cordons[0].replacing = Some(gang_spi::ReplacementReason::Rollout);
    h.run();
    h.disconnect("local-old")?;
    h.launch(X86, "local-new", InstanceLifecycle::InService, secs(0))?;
    h.connect(X86, "local-new")?;
    assert!(
        !changes(&h.run())
            .iter()
            .any(|change| matches!(change, Change::Terminate(..)))
    );
    h.advance(grace);
    let retirement = h.run();
    assert_termination_mode(&retirement, "local-old", TerminationMode::ScaleIn);
    let steps = changes(&retirement);
    assert!(steps.contains(&Change::Terminate(
        X86,
        "local-old".into(),
        TerminationCause::Orphan
    )));
    assert!(
        !steps
            .iter()
            .any(|change| matches!(change, Change::Scale(..)))
    );
    assert_eq!(h.supply(X86)?.desired, 1);
    Ok(())
}

/// A replacement the fleet already bought must not be bought twice: when the replaced machine
/// finishes, the surge that replaced it is serving, so the finish lowers the request instead of
/// asking the provider for another machine. The cause of the cordon and the machine's launch
/// generation do not matter.
#[test]
fn a_finished_replacement_whose_replacement_serves_lowers_the_request() -> TestResult {
    for reason in [
        gang_spi::ReplacementReason::SpotInterruption,
        gang_spi::ReplacementReason::Retirement,
        gang_spi::ReplacementReason::Rollout,
    ] {
        let mut policy = policy()?;
        policy.instances = InstanceBounds::try_new(0, NonZeroU32::MIN)?;
        let mut h = Harness::with_policy(policy);
        h.settle_term()?;
        serve(&mut h, "local-old", secs(60))?;
        let desired = h.supply(X86)?.desired;
        h.supply_mut(X86)?.requested = Some(desired);
        h.set_running("local-old", 1)?;
        h.set_draining("local-old", true)?;
        h.snapshot.cordons[0].replacing = Some(reason);
        assert!(changes(&h.run()).contains(&Change::Scale(X86, 1, 2, NeedCause::Demand)));
        h.launch(X86, "local-new", InstanceLifecycle::InService, secs(0))?;
        h.connect(X86, "local-new")?;
        h.set_running("local-old", 0)?;
        let finished = h.run();
        assert_termination_mode(&finished, "local-old", TerminationMode::ScaleIn);
        assert_eq!(h.supply(X86)?.desired, 1, "{reason:?}");
    }
    Ok(())
}

#[test]
fn replacing_cordon_covers_every_connection_of_the_physical_instance() -> TestResult {
    for (old_running, current_running) in [(1, 0), (0, 1), (1, 1)] {
        let mut policy = policy()?;
        policy.instances = InstanceBounds::try_new(1, NonZeroU32::MIN)?;
        let mut h = Harness::with_policy(policy);
        h.settle_term()?;
        serve(&mut h, "local-old", secs(60))?;
        h.set_running("local-old", old_running)?;
        let mut current = renewed(&h.snapshot.workers[0], 1)?;
        current.running_actions = current_running;
        h.snapshot.workers.push(current);
        h.set_draining("local-old", true)?;
        h.snapshot.cordons[0].replacing = Some(gang_spi::ReplacementReason::Rollout);

        let plan = h.run();
        let steps = changes(&plan);
        assert!(
            steps.contains(&Change::Scale(X86, 1, 2, NeedCause::Demand)),
            "expected one replacement for the physical instance: {plan:?}"
        );
        assert!(h.snapshot.workers.iter().all(|worker| worker.draining));
        assert!(h.snapshot.cordons[0].replacing.is_some());
        let outlook = h.outlook(X86)?;
        assert_eq!(outlook.workers.running, old_running + current_running);
        assert_eq!(
            outlook.demand.actions(),
            u64::from(old_running + current_running)
        );
        assert_eq!(outlook.needed, 1);
        assert!(
            !steps
                .iter()
                .any(|change| matches!(change, Change::Cancel(..) | Change::Terminate(..))),
            "busy replacement must keep draining: {plan:?}"
        );
    }
    Ok(())
}

#[test]
fn idle_replacing_instance_is_destroyed() -> TestResult {
    let mut policy = policy()?;
    policy.instances = InstanceBounds::try_new(1, NonZeroU32::MIN)?;
    let mut h = Harness::with_policy(policy);
    h.settle_term()?;
    serve(&mut h, "local-old", secs(60))?;
    h.set_draining("local-old", true)?;
    h.snapshot.cordons[0].replacing = Some(gang_spi::ReplacementReason::Rollout);

    let retirement = h.run();
    assert_termination_mode(&retirement, "local-old", TerminationMode::Replace);
    Ok(())
}

fn serve(h: &mut Harness, name: &str, launched_ago: Duration) -> TestResult {
    let desired = h.supply(X86)?.desired;
    h.launch(X86, name, InstanceLifecycle::InService, launched_ago)?;
    h.set_desired_capacity(X86, desired + 1);
    h.connect(X86, name)
}

// Legacy lifecycle scenarios intentionally compare decisions, not newly added diagnostics.
// The rate scenarios inspect ScaleDecision and CordonDecision directly.
#[derive(Debug, PartialEq, Eq)]
enum Change {
    Scale(usize, u32, u32, NeedCause),
    Withdraw(usize, u32, u32),
    Drain(usize, String, DrainReason),
    Cancel(usize, String, NeedCause),
    Terminate(usize, String, TerminationCause),
    Reinforce(usize, String),
    Replace(usize, String),
}

fn changes(steps: &[PlanStep]) -> Vec<Change> {
    steps
        .iter()
        .map(|step| match &step.action {
            Action::ScaleOut { from, to, need, .. } => Change::Scale(step.fleet, *from, *to, *need),
            Action::Withdraw { from, to } => Change::Withdraw(step.fleet, *from, *to),
            Action::StartDrain { worker, reason, .. } => Change::Drain(
                step.fleet,
                worker.instance_name().unwrap_or(worker.as_str()).to_owned(),
                *reason,
            ),
            Action::CancelDrain(worker, need) => Change::Cancel(
                step.fleet,
                worker.instance_name().unwrap_or(worker.as_str()).to_owned(),
                *need,
            ),
            Action::Terminate {
                instance, cause, ..
            } => Change::Terminate(step.fleet, instance.as_str().to_owned(), *cause),
            Action::ReinforceDrain(worker) => Change::Reinforce(
                step.fleet,
                worker.instance_name().unwrap_or(worker.as_str()).to_owned(),
            ),
            Action::ReplaceInstance(instance) | Action::SwapInstance { instance, .. } => {
                Change::Replace(step.fleet, instance.as_str().to_owned())
            }
        })
        .collect()
}

fn assert_termination_mode(steps: &[PlanStep], name: &str, expected: TerminationMode) {
    assert!(
        steps.iter().any(|step| matches!(
            &step.action,
            Action::Terminate { instance, mode, .. }
                if instance.as_str() == name && *mode == expected
        )),
        "missing {expected:?} termination for {name}: {steps:?}"
    );
}

fn idle_world(minimum: u32, timeout: u64) -> TestResult<Workload> {
    let mut p = fleet("gang-x86", 6, 16)?;
    p.instances = InstanceBounds::try_new(minimum, p.instances.max())?;
    p.idle_timeout = secs(timeout);
    let mut scaling = settings(50)?;
    scaling.max_cordons = 0;
    Ok(Workload {
        h: Harness::with_scaling(vec![p], scaling),
    })
}

fn renewed(old: &WorkerState, ordinal: u32) -> TestResult<WorkerState> {
    let mut worker = old.clone();
    worker.id = WorkerId::try_new(format!(
        "{}6c5e4f3a-9b1d-4e2a-8f7c-{ordinal:012}",
        old.id
            .instance_name()
            .ok_or("missing physical id")?
            .to_owned()
            + "-"
    ))?;
    Ok(worker)
}

fn settle_low(w: &mut Workload) {
    w.pass();
    w.h.advance(CLIENT_REROUTE_BOUND);
    w.pass();
}

#[test]
fn minimum_scales_and_rescues_before_buying_with_audited_cause() -> TestResult {
    let mut w = idle_world(1, 600)?;
    assert_eq!(
        changes(&w.run()),
        vec![Change::Scale(X86, 0, 1, NeedCause::Minimum)]
    );
    let events = w.h.audit_events()?;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].cause, Some(ScalingCause::Minimum));
    assert!(
        matches!(&events[0].kind, ScalingEventKind::ScaledOut { from: 0, to: 1, detail: Some(detail) } if !detail.is_empty())
    );
    w.h.launch(X86, "local-1", InstanceLifecycle::InService, secs(60))?;
    w.h.connect(X86, "local-1")?;
    w.h.set_draining("local-1", true)?;
    assert_eq!(
        changes(&w.run()),
        vec![Change::Cancel(X86, "local-1".into(), NeedCause::Minimum)]
    );
    assert_eq!(w.h.audit_events()?[0].cause, Some(ScalingCause::Minimum));
    assert!(w.h.snapshot.cordons.is_empty());
    Ok(())
}

#[test]
fn scheduled_minimum_opens_closes_and_observes_daylight_saving() -> TestResult {
    for start in [
        "2026-03-27T06:59:00Z",
        "2026-03-30T05:59:00Z",
        "2026-11-16T06:59:00Z",
    ] {
        let mut p = fleet("gang-x86", 6, 16)?;
        p.instances = InstanceBounds::try_new(0, p.instances.max())?.with_schedule(vec![
            scheduled_minimum(1, &Weekday::ALL[..5], "08:00", "19:00", "Europe/Paris")?,
        ])?;
        let mut h = Harness::with_scaling(vec![p], settings(50)?);
        h.clock = gang_clock::TestClock::new(Timestamp::from_rfc3339(start)?);
        assert!(h.reconcile().is_empty());
        h.advance(secs(60));
        assert_eq!(purchases(&h.run()), vec![(X86, 0, 1, NeedCause::Minimum)]);
        h.launch(X86, "local-1", InstanceLifecycle::InService, secs(60))?;
        h.connect(X86, "local-1")?;
        h.reconcile();
        h.advance(secs(11 * 3600 - 1));
        assert!(h.reconcile().is_empty());
        h.advance(secs(1));
        assert_eq!(
            changes(&h.reconcile()),
            vec![Change::Drain(
                X86,
                "local-1".into(),
                DrainReason::IdleTimeout
            )]
        );
    }
    Ok(())
}

#[test]
fn demand_equal_to_minimum_has_demand_cause_and_maximum_is_respected() -> TestResult {
    let mut w = idle_world(1, 600)?;
    w.queue(Some(source(1)?), X86, 1, None)?;
    assert_eq!(purchases(&w.pass()), vec![(X86, 0, 1, NeedCause::Demand)]);
    let mut bounded = Workload::new(4, 16, 50)?;
    bounded.queue(Some(source(1)?), X86, 2000, Some(secs(3600)))?;
    assert_eq!(
        purchases(&bounded.pass()),
        vec![(X86, 0, 4, NeedCause::Demand)]
    );
    Ok(())
}

#[test]
fn idle_timeout_drain_terminates_once_and_records_original_causes() -> TestResult {
    let mut w = idle_world(0, 600)?;
    w.h.settle_term()?;
    w.serve(X86, "local-1")?;
    assert!(w.run().is_empty());
    w.h.advance(secs(599));
    assert!(w.run().is_empty());
    w.h.advance(secs(1));
    assert_eq!(
        changes(&w.run()),
        vec![Change::Drain(
            X86,
            "local-1".into(),
            DrainReason::IdleTimeout
        )]
    );
    assert_eq!(
        w.h.audit_events()?[0].cause,
        Some(ScalingCause::IdleTimeout)
    );
    let retirement = w.run();
    assert_termination_mode(&retirement, "local-1", TerminationMode::ScaleIn);
    assert_eq!(
        changes(&retirement),
        vec![Change::Terminate(
            X86,
            "local-1".into(),
            TerminationCause::DrainFinished
        )]
    );
    assert_eq!(
        w.h.audit_events()?[0].cause,
        Some(ScalingCause::DrainFinished)
    );
    assert_eq!(w.h.supply(X86)?.desired, 0);
    assert!(w.run().is_empty());
    Ok(())
}

#[test]
fn activity_disconnect_and_new_term_restart_idle_timer() -> TestResult {
    for reset in ["busy", "disconnect", "term"] {
        let mut w = idle_world(0, 600)?;
        w.h.settle_term()?;
        w.serve(X86, "local-1")?;
        w.pass();
        w.h.advance(secs(599));
        match reset {
            "busy" => {
                w.running("local-1", 1, None, Duration::ZERO, None)?;
                w.pass();
                w.running("local-1", 0, None, Duration::ZERO, None)?;
            }
            "disconnect" => {
                w.h.disconnect("local-1")?;
                w.pass();
                w.h.connect(X86, "local-1")?;
            }
            _ => w.h.restart(),
        }
        assert!(w.pass().is_empty());
        w.h.advance(secs(599));
        assert!(w.pass().is_empty());
        w.h.advance(secs(1));
        assert!(w.pass().iter().any(|step| matches!(
            step.action,
            Action::StartDrain {
                reason: DrainReason::IdleTimeout,
                ..
            }
        )));
    }
    Ok(())
}

#[test]
fn term_settle_protects_previous_leaders_unseen_demand() -> TestResult {
    let mut w = idle_world(1, 15)?;
    w.serve(X86, "local-1")?;
    w.h.set_desired_capacity(X86, 2);
    assert!(w.run().is_empty());
    w.h.advance(CLIENT_REROUTE_BOUND.saturating_sub(Duration::from_millis(1)));
    assert!(w.run().is_empty());
    w.queue(Some(source(1)?), X86, 32, None)?;
    assert!(
        w.run()
            .iter()
            .all(|step| !matches!(step.action, Action::StartDrain { .. }))
    );
    assert_eq!(w.h.supply(X86)?.desired, 2);
    Ok(())
}

#[test]
fn busy_owned_drain_finishes_or_times_out_and_term_replacement_keeps_intent() -> TestResult {
    for (finish, restart) in [(true, false), (false, false), (true, true), (false, true)] {
        let mut w = idle_world(0, 600)?;
        w.h.passes[X86].policy.max_drain_wait = secs(60);
        w.serve(X86, "local-1")?;
        // A sole busy cordon must be resumed by the waterline rule. Keep one
        // healthy instance so this case isolates completion/max-drain lifetime.
        w.serve(X86, "local-2")?;
        w.running(
            "local-1",
            2,
            Some(source(1)?),
            Duration::ZERO,
            Some(secs(600)),
        )?;
        w.h.set_draining("local-1", true)?;
        assert!(w.pass().is_empty());
        if restart {
            w.h.advance(secs(30));
            w.h.restart();
            w.pass();
        }
        w.h.advance(secs(59));
        assert!(w.pass().is_empty());
        if finish {
            w.running("local-1", 0, Some(source(1)?), Duration::ZERO, None)?;
        }
        w.h.advance(secs(1));
        let cause = if finish {
            TerminationCause::DrainFinished
        } else {
            TerminationCause::MaxDrainWait
        };
        assert_eq!(
            changes(&w.pass()),
            vec![Change::Terminate(X86, "local-1".into(), cause)]
        );
    }
    Ok(())
}

#[test]
fn orphan_grace_starts_on_observed_inservice_or_disconnect_not_launch() -> TestResult {
    for from_pending in [false, true] {
        let mut w = idle_world(0, 600)?;
        w.h.passes[X86].policy.boot_grace = secs(30);
        w.h.set_desired_capacity(X86, 1);
        if from_pending {
            w.h.launch(X86, "local-1", InstanceLifecycle::Pending, secs(3600))?;
            w.pass();
            w.h.advance(secs(600));
            assert!(w.pass().is_empty());
            w.h.set_lifecycle(X86, "local-1", InstanceLifecycle::InService, secs(4200))?;
        } else {
            w.h.launch(X86, "local-1", InstanceLifecycle::InService, secs(3600))?;
            w.h.connect(X86, "local-1")?;
            w.pass();
            w.h.disconnect("local-1")?;
        }
        assert!(w.pass().is_empty());
        w.h.advance(secs(29));
        assert!(w.pass().is_empty());
        w.h.advance(secs(1));
        assert_eq!(
            changes(&w.run()),
            vec![Change::Terminate(
                X86,
                "local-1".into(),
                TerminationCause::Orphan
            )]
        );
        assert!(w.h.supply(X86)?.instances.is_empty());
    }
    Ok(())
}

#[test]
fn pending_and_terminating_members_are_not_orphans() -> TestResult {
    let mut w = idle_world(0, 600)?;
    w.h.set_desired_capacity(X86, 1);
    w.h.launch(X86, "local-1", InstanceLifecycle::Pending, secs(7200))?;
    w.h.launch(X86, "local-2", InstanceLifecycle::Terminating, secs(7200))?;
    for _ in 0..5 {
        assert!(w.pass().is_empty());
        w.h.advance(secs(600));
    }
    Ok(())
}

#[test]
fn ordered_termination_not_repeated_recounted_or_kept_after_forget() -> TestResult {
    let mut w = idle_world(0, 600)?;
    w.serve(X86, "local-1")?;
    w.h.set_draining("local-1", true)?;
    let expected = vec![Change::Terminate(
        X86,
        "local-1".into(),
        TerminationCause::DrainFinished,
    )];
    assert_eq!(changes(&w.pass()), expected);
    assert!(
        w.pass().is_empty(),
        "eventually consistent census still lists the ordered host"
    );
    w.h.reconciler
        .forget_order(X86, &InstanceId::try_new("local-1")?);
    assert_eq!(changes(&w.pass()), expected);
    w.h.advance(secs(600));
    assert_eq!(
        changes(&w.pass()),
        expected,
        "a lost order expires at boot_grace"
    );
    Ok(())
}

#[test]
fn failed_unborn_withdraws_cancelled_burst_with_and_without_serving_worker() -> TestResult {
    for serving in [0, 1] {
        let mut w = idle_world(0, 600)?;
        if serving == 1 {
            w.serve(X86, "local-1")?;
        }
        w.h.set_desired_capacity(X86, 6);
        w.h.supply_mut(X86)?.launch_failure = Some(gang_spi::LaunchFailure {
            reason: "Spot capacity".into(),
        });
        assert_eq!(changes(&w.pass()), vec![Change::Withdraw(X86, 6, serving)]);
    }
    Ok(())
}

#[test]
fn failed_unborn_surplus_is_withdrawn_even_when_usable_is_below_needed() -> TestResult {
    let mut w = Workload::new(6, 16, 50)?;
    w.learn_profile(source(1)?, secs(1800))?;
    w.serve(X86, "local-1")?;
    w.running(
        "local-1",
        16,
        Some(source(1)?),
        Duration::ZERO,
        Some(secs(30)),
    )?;
    w.h.set_desired_capacity(X86, 6);
    w.h.supply_mut(X86)?.launch_failure = Some(gang_spi::LaunchFailure {
        reason: "Spot capacity".into(),
    });
    // Forty-eight CPU reservations require three 16-vCPU workers; failed unborn hosts
    // provide no usable capacity or booting credit.
    w.queue(Some(source(1)?), X86, 32, Some(secs(330)))?;
    assert_eq!(w.h.supply(X86)?.desired, 6);
    assert_eq!(changes(&w.pass()), vec![Change::Withdraw(X86, 6, 3)]);
    assert_eq!(w.h.outlook(X86)?.needed, 3);
    Ok(())
}

#[test]
fn spot_abandoned_withdrawal_precedes_exact_twin_raise() -> TestResult {
    let mut w = Workload {
        h: Harness::with_scaling(
            vec![fleet("gang-spot", 2, 1)?, fleet("gang-twin", 4, 1)?],
            settings(50)?,
        ),
    };
    w.learn_profile(source(1)?, secs(1800))?;
    w.h.supply_mut(0)?.abandoned = 3;
    w.h.queue_candidates(FleetSet::prefix(2)?, 3);
    for row in &mut w.h.snapshot.queued {
        row.resources.cpu_millicores = 1000;
        row.source = Some(source(1)?);
        row.expected = Some(secs(3600));
    }
    assert_eq!(
        changes(&w.pass()),
        vec![
            Change::Withdraw(0, 3, 0),
            Change::Scale(0, 0, 2, NeedCause::Demand),
            Change::Scale(1, 0, 1, NeedCause::Demand)
        ]
    );
    Ok(())
}

/// Queues `count` one-core actions whose candidates the real catalog derives from `request`.
fn queue_admitted(
    w: &mut Workload,
    catalog: &gang_types::FleetCatalog,
    request: &[(&str, &str)],
    count: usize,
) -> TestResult {
    let candidates = catalog
        .admit(request.iter().copied())
        .map_err(|refusal| format!("{refusal:?}"))?;
    let start = w.h.snapshot.queued.len();
    w.h.queue_candidates(candidates, count);
    for row in &mut w.h.snapshot.queued[start..] {
        row.resources.cpu_millicores = 1000;
        row.source = Some(source(1)?);
        row.expected = Some(secs(3600));
    }
    Ok(())
}

fn perf_workload() -> TestResult<(Workload, gang_types::FleetCatalog)> {
    let main = fleet("gang-main", 2, 1)?;
    let mut perf = fleet("gang-perf", 2, 1)?;
    perf.actions
        .grants
        .insert(gang_types::Capability::PerfCounters);
    let catalog = gang_types::FleetCatalog::try_new(vec![
        gang_testkit::fleet_of(&main),
        gang_testkit::fleet_of(&perf),
    ])?;
    let mut w = Workload {
        h: Harness::with_scaling(vec![main, perf], settings(50)?),
    };
    w.learn_profile(source(1)?, secs(1800))?;
    Ok((w, catalog))
}

#[test]
fn ordinary_demand_overflows_into_a_later_perf_fleet() -> TestResult {
    let (mut w, catalog) = perf_workload()?;
    // Three one-core actions with no capability request: both fleets accept them, and the main
    // fleet (declared first, at its cap of two) takes what fits before the perf fleet.
    queue_admitted(&mut w, &catalog, &[], 3)?;
    assert_eq!(
        changes(&w.pass()),
        vec![
            Change::Scale(0, 0, 2, NeedCause::Demand),
            Change::Scale(1, 0, 1, NeedCause::Demand)
        ]
    );
    Ok(())
}

#[test]
fn perf_counters_demand_never_reaches_the_main_fleet() -> TestResult {
    let (mut w, catalog) = perf_workload()?;
    queue_admitted(&mut w, &catalog, &[("perf_counters", "requested")], 3)?;
    assert_eq!(
        changes(&w.pass()),
        vec![Change::Scale(1, 0, 2, NeedCause::Demand)],
        "only the granting fleet scales, to its cap, and the main fleet buys nothing"
    );
    Ok(())
}

#[test]
fn failed_launch_request_is_not_repeated_or_abandoned_by_a_timer() -> TestResult {
    let mut w = Workload::new(6, 16, 50)?;
    w.queue(Some(source(1)?), X86, 1, None)?;
    assert_eq!(purchases(&w.run()), vec![(X86, 0, 1, NeedCause::Demand)]);
    w.h.supply_mut(X86)?.launch_failure = Some(gang_spi::LaunchFailure {
        reason: "capacity".into(),
    });
    for _ in 0..30 {
        w.h.advance(secs(86400));
        assert!(w.pass().is_empty());
        assert_eq!(w.h.outlook(X86)?.needed, 1);
    }
    Ok(())
}

#[test]
fn busy_drains_rescue_before_purchase_and_cancel_suppresses_withdraw() -> TestResult {
    let mut w = Workload::new(6, 16, 50)?;
    w.learn_profile(source(1)?, secs(1800))?;
    for (name, running) in [("local-1", 1), ("local-2", 3)] {
        w.serve(X86, name)?;
        w.running(
            name,
            running,
            Some(source(1)?),
            Duration::ZERO,
            Some(secs(600)),
        )?;
        w.h.set_draining(name, true)?;
    }
    w.h.set_desired_capacity(X86, 4);
    w.h.supply_mut(X86)?.launch_failure = Some(gang_spi::LaunchFailure {
        reason: "capacity".into(),
    });
    w.queue(Some(source(1)?), X86, 48, None)?;
    let decisions = changes(&w.run());
    assert_eq!(
        decisions.first(),
        Some(&Change::Cancel(X86, "local-2".into(), NeedCause::Demand))
    );
    assert!(decisions.contains(&Change::Cancel(X86, "local-1".into(), NeedCause::Demand)));
    assert!(
        !decisions
            .iter()
            .any(|change| matches!(change, Change::Withdraw(..) | Change::Drain(..)))
    );
    Ok(())
}

#[test]
fn empty_drain_is_rescued_for_ordinary_demand_not_waterline_alone() -> TestResult {
    let mut w = idle_world(0, 600)?;
    w.serve(X86, "local-1")?;
    w.h.set_draining("local-1", true)?;
    w.queue(Some(source(1)?), X86, 1, None)?;
    assert_eq!(
        changes(&w.run()),
        vec![Change::Cancel(X86, "local-1".into(), NeedCause::Demand)]
    );
    w.h.snapshot.queued.clear();
    w.h.set_draining("local-1", true)?;
    assert_eq!(
        changes(&w.pass()),
        vec![Change::Terminate(
            X86,
            "local-1".into(),
            TerminationCause::DrainFinished
        )]
    );
    Ok(())
}

#[test]
fn zero_horizon_fractional_demand_reopens_busy_drain_above_waterline() -> TestResult {
    let mut w = idle_world(0, 0)?;
    w.h.passes[X86].policy.vcpus_per_instance = NonZeroU32::new(10).ok_or("zero vcpus")?;
    for name in ["local-serving", "local-draining"] {
        serve(&mut w.h, name, Duration::ZERO)?;
    }
    w.running("local-draining", 1, None, Duration::ZERO, Some(secs(30)))?;
    w.h.set_draining("local-draining", true)?;
    w.h.queue_sized(
        X86,
        1,
        gang_types::ActionResources {
            cpu_millicores: 8000,
            ..gang_types::ActionResources::default()
        },
    )?;
    let steps = w.pass();
    assert_eq!(w.h.outlook(X86)?.readiness, Some(Duration::ZERO));
    assert_eq!(w.h.outlook(X86)?.needed, 1);
    assert_eq!(
        changes(&steps),
        vec![Change::Cancel(
            X86,
            "local-draining".into(),
            NeedCause::Demand
        )]
    );
    Ok(())
}

#[test]
fn projected_wait_resumes_only_owned_unordered_nonterminating_workers() -> TestResult {
    for excluded in ["unowned", "ordered", "terminating"] {
        let mut w = idle_world(0, 600)?;
        w.serve(X86, "local-excluded")?;
        match excluded {
            "ordered" => {
                w.h.set_draining("local-excluded", true)?;
                assert!(changes(&w.pass()).contains(&Change::Terminate(
                    X86,
                    "local-excluded".into(),
                    TerminationCause::DrainFinished,
                )));
            }
            "terminating" => {
                w.h.supply_mut(X86)?.instances[0].lifecycle = InstanceLifecycle::Terminating;
            }
            _ => w.h.snapshot.workers[0].draining = true,
        }
        w.serve(X86, "local-owned")?;
        w.running("local-owned", 1, None, Duration::ZERO, Some(secs(30)))?;
        let memory = w.h.passes[X86].policy.memory_per_instance.get();
        w.h.snapshot.executing[0].resources.memory = memory;
        w.h.set_draining("local-owned", true)?;
        w.h.supply_mut(X86)?.launch_failure = Some(gang_spi::LaunchFailure {
            reason: "capacity".into(),
        });
        w.h.queue_sized(
            X86,
            1,
            gang_types::ActionResources {
                memory,
                ..gang_types::ActionResources::default()
            },
        )?;
        let steps = w.pass();
        let resumed: Vec<_> = steps
            .iter()
            .filter_map(|step| match &step.action {
                Action::CancelDrain(worker, _) => worker.instance_name(),
                _ => None,
            })
            .collect();
        assert_eq!(resumed, vec!["local-owned"], "{excluded}");
        assert_eq!(
            w.h.outlook(X86)?.expected_wait,
            Some(secs(30)),
            "{excluded}"
        );
    }
    Ok(())
}

#[test]
fn projected_wait_and_rescue_share_busiest_release_and_worker_id_order() -> TestResult {
    for priority in ["running", "release-first", "worker-id"] {
        let mut w = idle_world(0, 600)?;
        for name in ["local-2", "local-1"] {
            w.serve(X86, name)?;
        }
        w.running("local-2", 1, None, Duration::ZERO, Some(secs(5)))?;
        let busiest = if priority == "running" { 2 } else { 1 };
        w.running("local-1", busiest, None, Duration::ZERO, Some(secs(30)))?;
        let memory = w.h.passes[X86].policy.memory_per_instance.get();
        for execution in &mut w.h.snapshot.executing {
            execution.resources.memory = gang_types::Bytes::new(memory.get() / 10);
        }
        if priority != "worker-id" {
            // Busiest wins even when it is release-first; release-first breaks equal loads.
            let release = usize::from(priority == "running");
            w.h.supply_mut(X86)?.instances[release].release_first = true;
        }
        for name in ["local-2", "local-1"] {
            w.h.set_draining(name, true)?;
        }
        w.h.queue_sized(
            X86,
            1,
            gang_types::ActionResources {
                memory,
                ..gang_types::ActionResources::default()
            },
        )?;
        let steps = w.pass();
        assert_eq!(
            changes(&steps),
            vec![Change::Cancel(X86, "local-1".into(), NeedCause::Demand)],
            "{priority}",
        );
        assert_eq!(
            w.h.outlook(X86)?.expected_wait,
            Some(secs(30)),
            "{priority}"
        );
    }
    Ok(())
}

#[test]
fn resume_order_prefers_non_release_first_then_running_then_worker_id() -> TestResult {
    let mut w = idle_world(1, 600)?;
    for name in ["local-2", "local-1"] {
        w.serve(X86, name)?;
        w.h.set_draining(name, true)?;
    }
    w.h.supply_mut(X86)?.instances[1].release_first = true;
    let steps = changes(&w.run());
    assert!(steps.contains(&Change::Cancel(X86, "local-2".into(), NeedCause::Minimum)));
    assert!(!steps.contains(&Change::Cancel(X86, "local-1".into(), NeedCause::Minimum)));
    Ok(())
}

#[test]
fn idle_drain_order_release_first_then_longest_idle_then_worker_id() -> TestResult {
    let mut w = idle_world(1, 600)?;
    w.h.settle_term()?;
    w.serve(X86, "local-3")?;
    w.pass();
    w.h.advance(secs(5));
    w.serve(X86, "local-2")?;
    w.serve(X86, "local-1")?;
    w.h.supply_mut(X86)?.instances[1].release_first = true;
    w.pass();
    w.h.advance(secs(600));
    assert_eq!(
        changes(&w.run()),
        vec![
            Change::Drain(X86, "local-2".into(), DrainReason::IdleTimeout),
            Change::Drain(X86, "local-3".into(), DrainReason::IdleTimeout)
        ]
    );
    Ok(())
}

#[test]
fn release_first_busy_or_booting_member_holds_back_idle_spot() -> TestResult {
    for booting in [false, true] {
        let mut w = idle_world(0, 600)?;
        w.h.settle_term()?;
        w.serve(X86, "local-1")?;
        if booting {
            w.h.launch_release_first(X86, "local-2", InstanceLifecycle::Pending, Duration::ZERO)?;
            w.h.set_desired_capacity(X86, 2);
        } else {
            w.serve(X86, "local-2")?;
            w.h.supply_mut(X86)?.instances[1].release_first = true;
            w.running("local-2", 1, None, Duration::ZERO, Some(secs(3600)))?;
        }
        w.queue(None, X86, 1, None)?;
        w.pass();
        w.h.advance(secs(600));
        assert!(
            !w.pass()
                .iter()
                .any(|step| matches!(step.action, Action::StartDrain { .. }))
        );
    }
    Ok(())
}

fn spread() -> TestResult<Workload> {
    let mut w = Workload::new(6, 16, 50)?;
    w.h.passes[X86].policy.idle_timeout = secs(3600);
    for name in ["local-1", "local-2", "local-3", "local-4"] {
        w.serve(X86, name)?;
        w.running(name, 2, Some(source(1)?), Duration::ZERO, Some(secs(600)))?;
    }
    Ok(w)
}

#[test]
fn n_minus_one_dwell_cordons_one_busy_physical_instance() -> TestResult {
    let mut w = spread()?;
    settle_low(&mut w);
    w.h.advance(secs(299));
    assert!(w.pass().is_empty());
    w.h.advance(secs(1));
    let steps = w.run();
    assert_eq!(
        changes(&steps),
        vec![Change::Drain(
            X86,
            "local-1".into(),
            DrainReason::Utilization
        )]
    );
    let Action::StartDrain {
        summary: Some(summary),
        ..
    } = steps[0].action
    else {
        return Err("missing cordon summary".into());
    };
    assert_eq!(summary.dwell, secs(300));
    assert_eq!(summary.serving_instances, 4);
    assert_eq!(summary.waterline_percent, 70);
    assert_eq!(
        w.h.audit_events()?[0].cause,
        Some(ScalingCause::Utilization)
    );
    w.h.advance(secs(300));
    assert!(!w.pass().iter().any(|step| matches!(
        step.action,
        Action::StartDrain {
            reason: DrainReason::Utilization,
            ..
        }
    )));
    Ok(())
}

#[test]
fn cordon_victim_order_empty_time_release_first_running_then_id() -> TestResult {
    for tie in ["empty", "release", "running", "id"] {
        let mut w = spread()?;
        for name in ["local-1", "local-2", "local-3", "local-4"] {
            w.running(name, 2, Some(source(1)?), Duration::ZERO, Some(secs(1200)))?;
        }
        w.running(
            "local-2",
            if tie == "running" { 1 } else { 2 },
            Some(source(1)?),
            Duration::ZERO,
            Some(secs(if tie == "empty" { 900 } else { 1200 })),
        )?;
        if tie == "release" {
            w.h.supply_mut(X86)?.instances[1].release_first = true;
        }
        settle_low(&mut w);
        w.h.advance(secs(300));
        let victim = if tie == "id" { "local-1" } else { "local-2" };
        assert_eq!(
            changes(&w.pass()),
            vec![Change::Drain(X86, victim.into(), DrainReason::Utilization)],
            "tie={tie}"
        );
    }
    Ok(())
}

#[test]
fn skipped_pass_resets_dwell_and_keeps_existing_cordons() -> TestResult {
    let mut w = spread()?;
    settle_low(&mut w);
    w.h.advance(secs(299));
    w.pass();
    w.h.reconciler.interrupt();
    w.h.advance(secs(100));
    assert!(w.pass().is_empty());
    w.h.advance(secs(299));
    assert!(w.pass().is_empty());
    w.h.advance(secs(1));
    assert_eq!(
        changes(&w.run()),
        vec![Change::Drain(
            X86,
            "local-1".into(),
            DrainReason::Utilization
        )]
    );
    w.h.reconciler.interrupt();
    assert_eq!(w.h.snapshot.cordons.len(), 1);
    Ok(())
}

#[test]
fn max_cordons_zero_soak_keeps_idle_timeout_drains_enabled() -> TestResult {
    let mut w = spread()?;
    let mut scaling = *w.h.scaling;
    scaling.max_cordons = 0;
    let policies = w.h.passes.iter().map(|pass| pass.policy.clone()).collect();
    let mut h = Harness::with_scaling(policies, scaling);
    h.snapshot = w.h.snapshot;
    for (to, from) in h.passes.iter_mut().zip(w.h.passes) {
        to.supply = from.supply;
    }
    w.h = h;
    settle_low(&mut w);
    w.h.advance(secs(300));
    assert!(w.pass().is_empty());
    for name in ["local-1", "local-2", "local-3", "local-4"] {
        w.running(name, 0, None, Duration::ZERO, None)?;
    }
    w.pass();
    w.h.advance(secs(3600));
    let steps = w.pass();
    assert!(steps.iter().any(|step| matches!(
        step.action,
        Action::StartDrain {
            reason: DrainReason::IdleTimeout,
            ..
        }
    )));
    assert!(steps.iter().all(|step| !matches!(
        step.action,
        Action::StartDrain {
            reason: DrainReason::Utilization,
            ..
        }
    )));
    Ok(())
}

#[test]
fn n_one_to_zero_after_observed_quiet_before_idle_timeout() -> TestResult {
    let mut w = Workload::new(6, 16, 50)?;
    w.h.passes[X86].policy.idle_timeout = secs(3600);
    w.serve(X86, "local-1")?;
    w.running(
        "local-1",
        1,
        Some(source(1)?),
        Duration::ZERO,
        Some(secs(10)),
    )?;
    w.pass();
    w.h.advance(secs(10));
    w.running("local-1", 0, Some(source(1)?), Duration::ZERO, None)?;
    w.complete(
        Some(source(1)?),
        X86,
        1,
        Some(secs(10)),
        gang_types::ActionResources::default(),
    );
    w.pass();
    w.h.advance(secs(1));
    w.pass();
    w.h.advance(secs(60));
    w.pass();
    assert_eq!(w.h.outlook(X86)?.load, Some(0));
    // Settle must have elapsed before N−1 begins proving its dwell.
    w.h.advance(CLIENT_REROUTE_BOUND);
    w.pass();
    w.h.advance(secs(300));
    assert_eq!(
        changes(&w.run()),
        vec![Change::Drain(
            X86,
            "local-1".into(),
            DrainReason::Utilization
        )]
    );
    assert!(w.h.clock.monotonic().elapsed() < secs(3600));
    Ok(())
}

#[test]
fn returning_busy_load_uncordons_before_buying_and_resets_dwell() -> TestResult {
    let mut w = spread()?;
    settle_low(&mut w);
    w.h.advance(secs(300));
    w.run();
    for name in ["local-1", "local-2", "local-3", "local-4"] {
        w.running(name, 12, Some(source(1)?), Duration::ZERO, Some(secs(600)))?;
    }
    let steps = w.run();
    assert!(
        steps
            .iter()
            .any(|step| matches!(step.action, Action::CancelDrain(..)))
    );
    assert!(purchases(&steps).is_empty());
    assert!(steps.iter().all(|step| !matches!(
        step.action,
        Action::Withdraw { .. } | Action::StartDrain { .. }
    )));
    for name in ["local-1", "local-2", "local-3", "local-4"] {
        w.running(name, 2, Some(source(1)?), Duration::ZERO, Some(secs(600)))?;
    }
    assert!(
        w.pass()
            .iter()
            .all(|step| !matches!(step.action, Action::StartDrain { .. }))
    );
    Ok(())
}

#[test]
fn all_generation_cordon_and_partial_reinforcement_are_physical_and_silent() -> TestResult {
    let mut w = spread()?;
    let mut next = renewed(&w.h.snapshot.workers[0], 2)?;
    next.running_actions = 0;
    w.h.snapshot.workers.push(next);
    settle_low(&mut w);
    w.h.advance(secs(300));
    w.run();
    let id = InstanceId::try_new("local-1")?;
    assert!(
        w.h.snapshot
            .workers
            .iter()
            .filter(|worker| id.hosts(&worker.id))
            .all(|worker| worker.draining)
    );
    let connected = worker_id("local-1")?;
    let index =
        w.h.snapshot
            .workers
            .iter()
            .position(|worker| worker.id == connected)
            .ok_or("missing worker")?;
    w.h.snapshot.workers[index].draining = false;
    for _ in 0..5 {
        let steps = w.pass();
        assert!(
            steps
                .iter()
                .any(|step| matches!(step.action, Action::ReinforceDrain(_)))
        );
        assert!(steps.iter().all(|step| !matches!(
            step.action,
            Action::Terminate { .. } | Action::StartDrain { .. }
        )));
        assert!(
            w.h.audit_events()?.is_empty(),
            "repair writes zero audit rows"
        );
    }
    w.h.apply();
    assert!(
        w.pass()
            .iter()
            .all(|step| !matches!(step.action, Action::ReinforceDrain(_)))
    );
    Ok(())
}

#[test]
fn unowned_self_drain_refresh_overlap_and_gap_never_resume_terminate_or_buy() -> TestResult {
    let mut w = idle_world(1, 600)?;
    w.serve(X86, "local-1")?;
    w.pass();
    w.h.snapshot.workers[0].draining = true;
    assert!(w.h.snapshot.cordons.is_empty());
    assert!(w.pass().is_empty(), "all-draining refresh gap is transient");
    w.h.advance(secs(30));
    let mut next = renewed(&w.h.snapshot.workers[0], 2)?;
    next.draining = false;
    next.running_actions = 1;
    w.h.snapshot.workers.push(next);
    assert!(
        w.pass().is_empty(),
        "overlapping generations are one physical instance"
    );
    w.h.snapshot.workers.remove(0);
    assert!(w.pass().is_empty());
    Ok(())
}

#[test]
fn unowned_drain_after_grace_terminates_and_replaces_exactly_once() -> TestResult {
    let mut w = idle_world(2, 600)?;
    for name in ["local-1", "local-2"] {
        w.serve(X86, name)?;
    }
    w.h.snapshot.workers[1].draining = true;
    assert!(w.pass().is_empty());
    w.h.advance(secs(600));
    assert_eq!(
        changes(&w.pass()),
        vec![
            Change::Terminate(X86, "local-2".into(), TerminationCause::DrainFinished),
            Change::Scale(X86, 1, 2, NeedCause::Minimum)
        ]
    );
    // Provider desired reflects the commands but the census still contains the ordered member.
    w.h.supply_mut(X86)?.desired = 2;
    assert!(w.pass().is_empty());
    Ok(())
}

#[test]
fn needed_at_max_with_retained_busy_drain_never_requests_over_maximum() -> TestResult {
    let mut w = idle_world(6, 600)?;
    for i in 1..=6 {
        w.serve(X86, &format!("local-{i}"))?;
    }
    w.running("local-1", 1, None, Duration::ZERO, Some(secs(3600)))?;
    // A self-drain remains retained after grace, not rescuable controller capacity.
    w.h.snapshot.workers[0].draining = true;
    w.pass();
    w.h.advance(secs(600));
    assert!(purchases(&w.pass()).is_empty());
    assert_eq!(w.h.supply(X86)?.desired, 6);
    Ok(())
}

#[test]
fn transient_neighbour_never_justifies_draining_healthy_minimum_or_rescuing_unrelated_cordon()
-> TestResult {
    let mut w = idle_world(1, 600)?;
    w.h.settle_term()?;
    w.serve(X86, "local-1")?;
    w.serve(X86, "local-2")?;
    w.h.snapshot.workers[1].draining = true;
    w.pass();
    w.h.advance(secs(599));
    assert!(
        w.pass().is_empty(),
        "transient is need coverage, not surplus coverage"
    );
    let mut other = idle_world(2, 600)?;
    for name in ["local-1", "local-2", "local-3"] {
        other.serve(X86, name)?;
    }
    other.h.snapshot.workers[1].draining = true;
    other.running("local-3", 1, None, Duration::ZERO, Some(secs(3600)))?;
    other.h.set_draining("local-3", true)?;
    assert!(
        !other
            .pass()
            .iter()
            .any(|step| matches!(step.action, Action::CancelDrain(..)))
    );
    Ok(())
}

#[test]
fn zero_connection_owned_cordon_is_not_capacity_and_rescues_only_after_reconnect() -> TestResult {
    let mut w = idle_world(1, 600)?;
    w.serve(X86, "local-1")?;
    w.h.set_draining("local-1", true)?;
    w.h.disconnect("local-1")?;
    assert!(w.pass().is_empty());
    assert_eq!(w.h.outlook(X86)?.utilization, None);
    w.h.connect(X86, "local-1")?;
    assert!(w.h.snapshot.workers[0].draining);
    assert_eq!(
        changes(&w.run()),
        vec![Change::Cancel(X86, "local-1".into(), NeedCause::Minimum)]
    );
    assert_eq!(w.h.audit_events()?.len(), 1);
    Ok(())
}

#[test]
fn absent_and_ordered_cordon_registry_entries_do_not_consume_live_budget() -> TestResult {
    let mut w = spread()?;
    w.h.snapshot.cordons.push(gang_spi::InstanceCordon {
        fleet: X86,
        instance: std::sync::Arc::new(InstanceId::try_new("local-absent")?),
        replacing: None,
    });
    settle_low(&mut w);
    w.h.advance(secs(300));
    assert!(w.pass().iter().any(|step| matches!(
        step.action,
        Action::StartDrain {
            reason: DrainReason::Utilization,
            ..
        }
    )));
    Ok(())
}

#[test]
fn distinct_fleets_candidate_attribution_and_unknown_workers_stay_isolated() -> TestResult {
    let mut w = Workload {
        h: Harness::with_fleets(vec![policy()?, policy_named("gang-arm", Isa::Aarch64)?]),
    };
    w.serve(ARM, "local-2")?;
    w.running("local-2", 4, None, Duration::ZERO, None)?;
    w.h.connect_as(gang_types::FleetName::try_new("gang-unknown")?, "local-9")?;
    w.h.set_running("local-9", 4)?;
    w.queue(None, X86, 1, None)?;
    assert_eq!(purchases(&w.run()), vec![(X86, 0, 1, NeedCause::Demand)]);
    assert_eq!(w.h.supply(ARM)?.desired, 1);
    w.h.snapshot.queued.clear();
    w.h.queue_candidates(FleetSet::EMPTY, 3);
    w.h.queue_candidates(FleetSet::try_from_indices([5])?, 3);
    assert!(purchases(&w.pass()).is_empty());
    Ok(())
}

#[test]
fn removing_workers_remaps_executing_without_losing_sources_or_resources() -> TestResult {
    let mut w = Workload::new(6, 16, 50)?;
    for name in ["local-1", "local-2", "local-3"] {
        w.serve(X86, name)?;
    }
    w.running("local-1", 1, Some(source(1)?), secs(1), Some(secs(3)))?;
    w.running("local-2", 1, Some(source(2)?), secs(2), Some(secs(5)))?;
    w.h.disconnect("local-1")?;
    assert_eq!(w.h.snapshot.executing.len(), 1);
    assert_eq!(w.h.snapshot.executing[0].worker, 0);
    assert_eq!(w.h.snapshot.executing[0].source, Some(source(2)?));
    w.h.plan.steps = vec![PlanStep {
        fleet: X86,
        action: Action::Terminate {
            instance: InstanceId::try_new("local-2")?,
            cause: TerminationCause::DrainFinished,
            mode: TerminationMode::ScaleIn,
        },
    }];
    w.h.apply();
    assert!(w.h.snapshot.executing.is_empty());
    Ok(())
}

#[test]
fn same_inputs_in_new_term_produce_same_decision() -> TestResult {
    let mut w = Workload::new(6, 16, 50)?;
    w.queue(Some(source(1)?), X86, 1, None)?;
    let first = w.pass();
    w.h.restart();
    assert_eq!(w.pass(), first);
    Ok(())
}

#[test]
fn ordered_live_cordon_does_not_consume_busy_cordon_budget() -> TestResult {
    let mut w = spread()?;
    w.serve(X86, "local-5")?;
    w.h.set_draining("local-5", true)?;
    assert!(
        w.pass()
            .iter()
            .any(|step| matches!(step.action, Action::Terminate { .. }))
    );
    // Successful provider command, eventually consistent listing retains local-5.
    w.h.supply_mut(X86)?.desired = 4;
    w.h.advance(CLIENT_REROUTE_BOUND);
    w.pass();
    w.h.advance(secs(300));
    assert!(w.pass().iter().any(|step| matches!(
        step.action,
        Action::StartDrain {
            reason: DrainReason::Utilization,
            ..
        }
    )));
    Ok(())
}

#[test]
fn pending_unborn_and_zero_connection_capacity_block_n_minus_one() -> TestResult {
    for class in ["pending", "unborn", "unconnected", "owned-empty"] {
        let mut w = spread()?;
        w.h.set_desired_capacity(X86, 5);
        if class != "unborn" {
            let lifecycle = if class == "pending" {
                InstanceLifecycle::Pending
            } else {
                InstanceLifecycle::InService
            };
            w.h.launch(X86, "local-5", lifecycle, Duration::ZERO)?;
        }
        if class == "owned-empty" {
            w.h.connect(X86, "local-5")?;
            w.h.set_draining("local-5", true)?;
            w.h.disconnect("local-5")?;
        }
        settle_low(&mut w);
        w.h.advance(secs(300));
        assert!(
            w.pass().iter().all(|step| !matches!(
                step.action,
                Action::StartDrain {
                    reason: DrainReason::Utilization,
                    ..
                }
            )),
            "unreliable class {class}"
        );
    }
    Ok(())
}

#[test]
fn scale_out_resets_utilization_dwell() -> TestResult {
    let mut w = spread()?;
    settle_low(&mut w);
    w.h.advance(secs(299));
    w.pass();
    w.queue(Some(source(2)?), X86, 2000, Some(secs(3600)))?;
    assert!(!purchases(&w.pass()).is_empty());
    w.h.snapshot.queued.clear();
    w.h.advance(secs(1));
    assert!(
        w.pass()
            .iter()
            .all(|step| !matches!(step.action, Action::StartDrain { .. }))
    );
    Ok(())
}

#[test]
fn fresh_engine_has_no_controller_intent_but_same_engine_model_replacement_does() -> TestResult {
    let mut w = idle_world(1, 600)?;
    w.serve(X86, "local-1")?;
    w.h.set_draining("local-1", true)?;
    w.h.restart();
    assert!(
        w.pass()
            .iter()
            .any(|step| matches!(step.action, Action::CancelDrain(..)))
    );
    w.h.snapshot.cordons.clear();
    w.h.restart();
    assert!(w.pass().iter().all(|step| !matches!(
        step.action,
        Action::CancelDrain(..) | Action::ReinforceDrain(_)
    )));
    Ok(())
}
