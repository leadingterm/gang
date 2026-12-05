use std::sync::Arc;
use std::time::Duration;

use gang_clock::{Clock, Timestamp};
use gang_spi::{
    Fence, FleetIncarnation, FleetSupply, LeaseEpoch, RecordVersion, RemovalCause, RemovalIntent,
    RemovalProgress, TerminationMode, WorkerRetirementApproval, WorkerRetirementPath,
};
use gang_types::{Ec2InstanceArn, InstanceId, NonZeroDuration};

use crate::config::{AwsFleetOptions, Capacity, SpotFallback};
use crate::errors::AwsError;
use crate::fake_aws::FakeFailure;
use crate::fleet_harness::{FLEET, Harness, fleet, fleet_with};

#[tokio::test]
async fn late_scale_out_is_observed_before_another_capacity_decision() -> gang_testkit::TestResult {
    let harness = Harness::start().await?;
    let fleet = fleet(FLEET)?;
    harness.add_group(FLEET, 1, &[]);
    let (held, release, applied) = {
        let mut state = harness.fake.state();
        state.hold_write = Some("SetDesiredCapacity");
        (
            Arc::clone(&state.write_held),
            Arc::clone(&state.release_write),
            Arc::clone(&state.write_applied),
        )
    };
    let (fence, keeper) = Fence::lease(harness.clock.clone(), NonZeroDuration::from_secs(1));
    keeper.extend_to(harness.clock.monotonic() + Duration::from_secs(20));
    let call = harness.fleets.set_desired_capacity(&fence, fleet.view(), 2);
    let elapsed = async {
        held.notified().await;
        harness.clock.advance(Duration::from_secs(5));
    };
    let (result, ()) = tokio::join!(call, elapsed);
    assert!(matches!(result, Err(AwsError::UnknownMutation { .. })));
    assert_eq!(harness.desired(FLEET), Some(1));
    assert!(matches!(
        harness
            .fleets
            .set_desired_capacity(&fence, fleet.view(), 2)
            .await,
        Err(AwsError::MutationUnsettled)
    ));
    release.notify_one();
    applied.notified().await;
    assert_eq!(harness.desired(FLEET), Some(2));
    harness.clock.advance(Duration::from_secs(2));
    let mut observed = FleetSupply::default();
    harness.fleets.supply(fleet.view(), &mut observed).await?;
    assert_eq!(observed.requested, Some(2));
    harness
        .fleets
        .set_desired_capacity(&fence, fleet.view(), 2)
        .await?;
    assert_eq!(harness.requests("SetDesiredCapacity"), 1);
    Ok(())
}

#[tokio::test]
async fn successor_resumes_after_ambiguous_marker_before_detach() -> gang_testkit::TestResult {
    removal_survives_timeout("CreateTags", TerminationMode::ScaleIn).await
}

#[tokio::test]
async fn successor_terminates_one_orphan_after_ambiguous_detach() -> gang_testkit::TestResult {
    removal_survives_timeout("DetachInstances", TerminationMode::Replace).await
}

#[tokio::test]
async fn ec2_not_found_detaches_without_decrementing_or_terminating() -> gang_testkit::TestResult {
    let harness = Harness::start().await?;
    let fleet = fleet(FLEET)?;
    let instance = "i-0123456789abcdef0";
    let worker = FleetIncarnation {
        fleet: fleet.view().name.clone(),
        instance: InstanceId::try_new(instance)?,
        launched_at: Timestamp::from_rfc3339("2027-01-15T07:58:00Z")?,
    };
    harness.add_group(FLEET, 1, &[(instance, "InService")]);
    let fence = gang_testkit::fence::valid_fence();
    let intent = RemovalIntent {
        epoch: LeaseEpoch::new(1),
        mode: TerminationMode::ScaleIn,
        cause: RemovalCause::Acknowledged,
    };
    assert_eq!(
        harness
            .fleets
            .reconcile_removal(&fence, fleet.view(), &worker, intent)
            .await?,
        RemovalProgress::Pending
    );
    assert_eq!(harness.requests("DetachInstances"), 0);

    harness.fail(
        "DescribeInstances",
        FakeFailure {
            status: 400,
            code: "InvalidInstanceID.NotFound",
            message: "instance has been reclaimed",
        },
    );
    assert_eq!(
        harness
            .fleets
            .reconcile_removal(&fence, fleet.view(), &worker, intent)
            .await?,
        RemovalProgress::Pending
    );
    assert_eq!(harness.requests("DetachInstances"), 1);
    assert_eq!(harness.desired(FLEET), Some(1));
    assert_eq!(harness.requests("CreateTags"), 0);
    assert_eq!(harness.requests("TerminateInstances"), 0);
    assert_eq!(
        harness
            .fleets
            .reconcile_removal(&fence, fleet.view(), &worker, intent)
            .await?,
        RemovalProgress::Removed
    );
    Ok(())
}

async fn removal_survives_timeout(
    operation: &'static str,
    mode: TerminationMode,
) -> gang_testkit::TestResult {
    let mut harness = Harness::start().await?;
    let fleet = fleet(FLEET)?;
    let instance = "i-0123456789abcdef0";
    let launch = "2027-01-15T07:58:00Z";
    let worker = FleetIncarnation {
        fleet: fleet.view().name.clone(),
        instance: InstanceId::try_new(instance)?,
        launched_at: Timestamp::from_rfc3339(launch)?,
    };
    harness.add_group(FLEET, 1, &[(instance, "InService")]);
    harness.add_launch(instance, launch);
    let (held, release) = {
        let mut state = harness.fake.state();
        state.hold_response = Some(operation);
        (
            Arc::clone(&state.response_held),
            Arc::clone(&state.release_response),
        )
    };
    let (fence, keeper) = Fence::lease(harness.clock.clone(), NonZeroDuration::from_secs(1));
    let epoch = LeaseEpoch::new(1);
    keeper.bind_epoch(epoch);
    keeper.extend_to(harness.clock.monotonic() + Duration::from_secs(20));
    let intent = RemovalIntent {
        epoch,
        mode,
        cause: RemovalCause::Acknowledged,
    };
    let mutation = harness
        .fleets
        .reconcile_removal(&fence, fleet.view(), &worker, intent);
    let expire = async {
        held.notified().await;
        harness.clock.advance(Duration::from_secs(5));
    };
    let (result, ()) = tokio::join!(mutation, expire);
    assert_eq!(result?, RemovalProgress::Pending);
    keeper.revoke();
    release.notify_one();
    assert_eq!(harness.requests("TerminateInstances"), 0);
    assert!(harness.fake.state().removal_markers.contains(instance));
    harness.restart();
    let (successor, keeper) = Fence::lease(harness.clock.clone(), NonZeroDuration::from_secs(1));
    keeper.bind_epoch(LeaseEpoch::new(2));
    keeper.extend_to(harness.clock.monotonic() + Duration::from_secs(40));
    for _ in 0..3 {
        let _ = harness
            .fleets
            .reconcile_removal(&successor, fleet.view(), &worker, intent)
            .await?;
    }
    assert_eq!(
        harness
            .fleets
            .reconcile_removal(&successor, fleet.view(), &worker, intent)
            .await?,
        RemovalProgress::Removed
    );
    assert_eq!(harness.requests("DetachInstances"), 1);
    assert_eq!(harness.requests("TerminateInstances"), 1);
    assert_eq!(
        harness.desired(FLEET),
        Some(i32::from(mode == TerminationMode::Replace))
    );
    Ok(())
}

#[tokio::test]
async fn unsafe_group_allows_reads_and_blocks_writes_until_repaired() -> gang_testkit::TestResult {
    for setting in 0..4 {
        let harness = Harness::start().await?;
        let fleet = fleet(FLEET)?;
        harness.add_group(FLEET, 1, &[]);
        {
            let mut state = harness.fake.state();
            let group = &mut state.groups[0];
            match setting {
                0 => group.suspended_processes.retain(|name| name != "Terminate"),
                1 => group
                    .suspended_processes
                    .retain(|name| name != "AZRebalance"),
                2 => group.capacity_rebalance = Some(true),
                _ => group.new_instances_protected = false,
            }
        }
        let mut supply = FleetSupply::default();
        harness.fleets.supply(fleet.view(), &mut supply).await?;
        assert_eq!(supply.requested, Some(1));
        let (fence, keeper) = Fence::lease(harness.clock.clone(), NonZeroDuration::from_secs(1));
        keeper.extend_to(harness.clock.monotonic() + Duration::from_secs(20));
        assert!(matches!(
            harness
                .fleets
                .set_desired_capacity(&fence, fleet.view(), 2)
                .await,
            Err(AwsError::UnsafeFleetGroup { .. })
        ));
        assert_eq!(harness.requests("SetDesiredCapacity"), 0);
        assert_eq!(harness.requests("UpdateAutoScalingGroup"), 0);
        {
            let mut state = harness.fake.state();
            let group = &mut state.groups[0];
            group.suspended_processes = vec!["Terminate".into(), "AZRebalance".into()];
            group.capacity_rebalance = Some(false);
            group.new_instances_protected = true;
        }
        harness
            .fleets
            .set_desired_capacity(&fence, fleet.view(), 2)
            .await?;
        assert_eq!(harness.desired(FLEET), Some(2));
    }
    Ok(())
}

#[tokio::test]
async fn withdrawal_counts_pending_and_terminating_members() -> gang_testkit::TestResult {
    for (desired, expected, writes) in [(5, 3, 1), (2, 2, 0)] {
        let harness = Harness::start().await?;
        let fleet = fleet(FLEET)?;
        harness.add_group(
            FLEET,
            desired,
            &[
                ("i-1", "InService"),
                ("i-2", "Pending"),
                ("i-3", "Terminating:Wait"),
            ],
        );
        let (fence, keeper) = Fence::lease(harness.clock.clone(), NonZeroDuration::from_secs(1));
        keeper.extend_to(harness.clock.monotonic() + Duration::from_secs(20));
        harness
            .fleets
            .set_desired_capacity(&fence, fleet.view(), 0)
            .await?;
        assert_eq!(harness.desired(FLEET), Some(expected));
        assert_eq!(harness.requests("SetDesiredCapacity"), writes);
    }
    Ok(())
}

#[tokio::test]
async fn unsafe_group_blocks_detached_instance_cleanup() -> gang_testkit::TestResult {
    let harness = Harness::start().await?;
    let fleet = fleet(FLEET)?;
    let instance = "i-0123456789abcdef0";
    let launch = "2027-01-15T07:58:00Z";
    harness.add_group(FLEET, 1, &[]);
    harness.add_launch(instance, launch);
    harness.fake.state().groups[0].capacity_rebalance = Some(true);
    let worker = FleetIncarnation {
        fleet: fleet.view().name.clone(),
        instance: InstanceId::try_new(instance)?,
        launched_at: Timestamp::from_rfc3339(launch)?,
    };
    let (fence, keeper) = Fence::lease(harness.clock.clone(), NonZeroDuration::from_secs(1));
    let epoch = LeaseEpoch::new(1);
    keeper.bind_epoch(epoch);
    keeper.extend_to(harness.clock.monotonic() + Duration::from_secs(20));
    let intent = RemovalIntent {
        epoch,
        mode: TerminationMode::Replace,
        cause: RemovalCause::Acknowledged,
    };
    assert!(matches!(
        harness
            .fleets
            .reconcile_removal(&fence, fleet.view(), &worker, intent)
            .await,
        Err(AwsError::UnsafeFleetGroup { .. })
    ));
    assert_eq!(harness.requests("CreateTags"), 0);
    assert_eq!(harness.requests("DetachInstances"), 0);
    assert_eq!(harness.requests("TerminateInstances"), 0);
    Ok(())
}

#[tokio::test]
async fn unsafe_twin_blocks_all_fleet_writes() -> gang_testkit::TestResult {
    let harness = Harness::start().await?;
    harness.add_group(FLEET, 1, &[]);
    harness.add_group("gang-fleet-on-demand", 0, &[]);
    harness.fake.state().groups[1].new_instances_protected = false;
    let fleet = fleet_with(
        FLEET,
        AwsFleetOptions {
            capacity: Capacity::Spot,
            machine_class: None,
            fallback: Some(SpotFallback::default()),
        },
    )?;
    let mut supply = FleetSupply::default();
    harness.fleets.supply(fleet.view(), &mut supply).await?;
    let (fence, keeper) = Fence::lease(harness.clock.clone(), NonZeroDuration::from_secs(1));
    keeper.extend_to(harness.clock.monotonic() + Duration::from_secs(20));
    assert!(
        matches!(harness.fleets.set_desired_capacity(&fence, fleet.view(), 3).await, Err(AwsError::UnsafeFleetGroup { group, .. }) if group == "gang-fleet-on-demand")
    );
    assert_eq!(harness.requests("SetDesiredCapacity"), 0);
    assert_eq!(harness.requests("UpdateAutoScalingGroup"), 0);
    Ok(())
}

#[tokio::test]
async fn unsafe_group_blocks_retirement_verification() -> gang_testkit::TestResult {
    let harness = Harness::start().await?;
    let fleet = fleet(FLEET)?;
    harness.add_group(FLEET, 1, &[("i-0123456789abcdef0", "InService")]);
    harness.fake.state().groups[0].new_instances_protected = false;
    let epoch = LeaseEpoch::new(1);
    let (fence, keeper) = Fence::lease(harness.clock.clone(), NonZeroDuration::from_secs(1));
    keeper.bind_epoch(epoch);
    keeper.extend_to(harness.clock.monotonic() + Duration::from_secs(20));
    let approval = WorkerRetirementApproval {
        instance: Ec2InstanceArn::try_from(
            "arn:aws:ec2:us-east-1:123456789012:instance/i-0123456789abcdef0",
        )?,
        incarnation: Timestamp::from_rfc3339("2027-01-15T07:58:00Z")?,
        epoch,
        path: WorkerRetirementPath::Acknowledged,
        session_version: RecordVersion::new(1),
        evacuation: None,
    };
    assert!(matches!(
        harness
            .fleets
            .verify_retirement(&fence, fleet.view(), &approval)
            .await,
        Err(AwsError::UnsafeFleetGroup { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn removal_accounts_for_the_owning_spot_or_twin_group() -> gang_testkit::TestResult {
    const TWIN: &str = "gang-fleet-on-demand";
    const INSTANCE: &str = "i-0123456789abcdef0";
    const LAUNCH: &str = "2027-01-15T07:58:00Z";
    for group in [FLEET, TWIN] {
        for mode in [TerminationMode::ScaleIn, TerminationMode::Replace] {
            let harness = Harness::start().await?;
            for name in [FLEET, TWIN] {
                let members = if name == group {
                    vec![(INSTANCE, "InService")]
                } else {
                    vec![]
                };
                harness.add_group(name, 1, &members);
            }
            harness.add_launch(INSTANCE, LAUNCH);
            let fleet = fleet_with(
                FLEET,
                AwsFleetOptions {
                    capacity: Capacity::Spot,
                    machine_class: None,
                    fallback: Some(SpotFallback::default()),
                },
            )?;
            let worker = FleetIncarnation {
                fleet: fleet.view().name.clone(),
                instance: InstanceId::try_new(INSTANCE)?,
                launched_at: Timestamp::from_rfc3339(LAUNCH)?,
            };
            let (fence, keeper) =
                Fence::lease(harness.clock.clone(), NonZeroDuration::from_secs(1));
            let epoch = LeaseEpoch::new(1);
            keeper.bind_epoch(epoch);
            keeper.extend_to(harness.clock.monotonic() + Duration::from_secs(20));
            let intent = RemovalIntent {
                epoch,
                mode,
                cause: RemovalCause::Acknowledged,
            };
            for _ in 0..3 {
                let _ = harness
                    .fleets
                    .reconcile_removal(&fence, fleet.view(), &worker, intent)
                    .await?;
            }
            assert_eq!(
                harness
                    .fleets
                    .reconcile_removal(&fence, fleet.view(), &worker, intent)
                    .await?,
                RemovalProgress::Removed
            );
            assert_eq!(
                harness.desired(group),
                Some(i32::from(mode == TerminationMode::Replace))
            );
            let other = if group == FLEET { TWIN } else { FLEET };
            assert_eq!(harness.desired(other), Some(1));
            assert_eq!(harness.requests("DetachInstances"), 1);
            assert_eq!(harness.requests("TerminateInstances"), 1);
        }
    }
    Ok(())
}
