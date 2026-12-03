use std::sync::Arc;
use std::time::Duration;

use gang_clock::{Clock, Timestamp};
use gang_spi::{
    Fence, FleetIncarnation, FleetSupply, LeaseEpoch, RemovalCause, RemovalIntent, RemovalProgress,
    TerminationMode,
};
use gang_types::{InstanceId, NonZeroDuration};

use crate::errors::AwsError;
use crate::fleet_harness::{FLEET, Harness, fleet};
use crate::mutation::WriteScope;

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
    let scope = WriteScope::Prepared(&fence);
    let call = harness.fleets.set_desired_capacity(scope, fleet.view(), 2);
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
            .set_desired_capacity(scope, fleet.view(), 2)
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
        .set_desired_capacity(scope, fleet.view(), 2)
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
