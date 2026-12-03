//! Warm-pool behaviour (ADR-22) through `Fleets` against the fake AWS account.

use std::error::Error;

use gang_spi::FleetSupply;
use gang_types::InstanceLifecycle;

use crate::fake_aws::{FakeGroup, FakeInstance};
use crate::fleet_harness::{FLEET, Harness, fleet};

type TestResult = Result<(), Box<dyn Error>>;

const SET_PROTECTION: &str = "SetInstanceProtection";
/// A group that releases into its warm pool: members as `(id, state, protected)`, and new
/// instances protected from scale-in, as the Terraform-owned groups are.
fn reuse_group(desired: i32, members: &[(&str, &str, bool)], simulate: bool) -> FakeGroup {
    let mut group = FakeGroup::new(FLEET, desired, &[]);
    group.instances = members
        .iter()
        .map(|&(instance_id, state, protected)| FakeInstance {
            id: instance_id.to_owned(),
            lifecycle_state: state.to_owned(),
            protected,
        })
        .collect();
    group.reuse_on_scale_in = Some(true);
    group.new_instances_protected = true;
    group.simulate = simulate;
    group
}

/// The supply the adapter reports for the test fleet.
async fn supply_of(harness: &Harness) -> Result<FleetSupply, Box<dyn Error>> {
    let mut into = FleetSupply::default();
    let test_fleet = fleet(FLEET)?;
    harness.fleets.supply(test_fleet.view(), &mut into).await?;
    Ok(into)
}

#[tokio::test]
async fn plain_group_supply_reports_the_larger_of_desired_and_live() -> TestResult {
    let harness = Harness::start().await?;
    harness.add_group(
        FLEET,
        2,
        &[
            ("i-1", "InService"),
            ("i-2", "Pending"),
            ("i-3", "InService"),
        ],
    );

    let supply = supply_of(&harness).await?;

    assert_eq!(supply.desired, 3);
    assert_eq!(supply.instances.len(), 3);
    assert_eq!(harness.requests(SET_PROTECTION), 0);
    assert_eq!(harness.activity_probes(), 0);
    Ok(())
}

#[tokio::test]
async fn supply_reports_no_warm_instances_for_a_group_without_a_warm_pool() -> TestResult {
    let harness = Harness::start().await?;
    harness.add_group(FLEET, 1, &[("i-1", "InService")]);

    let supply = supply_of(&harness).await?;

    assert_eq!(supply.warm, 0);
    Ok(())
}

#[tokio::test]
async fn supply_reports_the_instances_parked_in_the_warm_pool() -> TestResult {
    let harness = Harness::start().await?;
    let mut group = reuse_group(1, &[("i-1", "InService", true)], false);
    group.warm_pool = vec!["i-w1".to_owned(), "i-w2".to_owned()];
    harness.add_group_with(group);

    let supply = supply_of(&harness).await?;

    assert_eq!(supply.warm, 2);
    assert_eq!(supply.desired, 1);
    assert_eq!(supply.instances.len(), 1);
    Ok(())
}

#[tokio::test]
async fn warm_instances_are_never_counted_as_capacity() -> TestResult {
    let harness = Harness::start().await?;
    let mut group = reuse_group(
        1,
        &[
            ("i-1", "InService", true),
            ("i-warming", "Warmed:Stopped", false),
        ],
        false,
    );
    group.warm_pool = vec!["i-pool".to_owned()];
    harness.add_group_with(group);

    let supply = supply_of(&harness).await?;

    assert_eq!(supply.desired, 1);
    assert!(
        supply
            .instances
            .iter()
            .all(|instance| instance.id.as_str() != "i-pool")
    );
    let counted = supply
        .instances
        .iter()
        .filter(|instance| {
            matches!(
                instance.lifecycle,
                InstanceLifecycle::Pending | InstanceLifecycle::InService
            )
        })
        .count();
    assert_eq!(counted, 1);
    Ok(())
}

#[tokio::test]
async fn warm_start_is_counted_as_capacity_after_a_raise_draws_the_pool_first() -> TestResult {
    let harness = Harness::start().await?;
    let mut group = reuse_group(
        2,
        &[("i-1", "InService", true), ("i-2", "InService", true)],
        true,
    );
    group.warm_pool = vec!["i-warm".to_owned()];
    harness.add_group_with(group);
    let test_fleet = fleet(FLEET)?;

    gang_testkit::fence::with_held(async |_held| {
        harness
            .fleets
            .set_desired_capacity(&gang_testkit::fence::valid_fence(), test_fleet.view(), 3)
            .await
    })
    .await?;

    assert_eq!(harness.desired(FLEET), Some(3));
    assert!(harness.warm_ids(FLEET).is_empty());
    assert_eq!(harness.instance_ids(FLEET), ["i-1", "i-2", "i-warm"]);
    let supply = supply_of(&harness).await?;
    assert_eq!(supply.desired, 3);
    assert!(supply.instances.iter().any(|instance| {
        instance.id.as_str() == "i-warm" && instance.lifecycle == InstanceLifecycle::Pending
    }));

    harness.fake.state().promote(FLEET, "i-warm");
    harness.clock.advance(std::time::Duration::from_secs(1));

    assert_eq!(harness.is_protected(FLEET, "i-warm"), Some(true));
    let promoted = supply_of(&harness).await?;
    assert_eq!(promoted.desired, 3);
    assert!(promoted.instances.iter().any(|instance| {
        instance.id.as_str() == "i-warm" && instance.lifecycle == InstanceLifecycle::InService
    }));
    Ok(())
}
