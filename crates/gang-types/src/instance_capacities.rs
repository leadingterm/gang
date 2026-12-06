//! The per-instance capacity of a fleet whose instance types may differ.

use std::sync::Arc;

use crate::{InstanceType, Percent, Resources};

/// The usable per-instance capacity a fleet is sized by, from the last capacity each of its
/// instance types advertised.
///
/// The sizing capacity is the per-dimension minimum over the observed types. The declared types of
/// a fleet share one nominal size (ADR-69), so an unseen declared type is sized like the observed
/// ones, and the configured estimate applies only until a worker of some declared type is observed.
/// A fleet that declares no types always contributes the estimate, because any type may launch.
/// Observations of declared types outlive the workers that made them; an undeclared type, or
/// workers that report no type, contribute only while a connected worker reports them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceCapacities {
    estimate: Resources,
    declared: Arc<[InstanceType]>,
    /// Last observation per instance type, ordered by type; `None` stands for workers that did
    /// not report one.
    observed: Vec<(Option<Arc<InstanceType>>, Resources)>,
    sizing: Resources,
}

impl InstanceCapacities {
    /// A fleet sized by its configured `estimate` until the `declared` types are observed.
    #[must_use]
    pub fn new(estimate: Resources, declared: Arc<[InstanceType]>) -> Self {
        Self {
            estimate,
            declared,
            observed: Vec::new(),
            sizing: estimate,
        }
    }

    /// The per-instance capacity the fleet is sized by.
    #[must_use]
    pub const fn sizing(&self) -> Resources {
        self.sizing
    }

    /// Whether the observed instance types advertise different vCPU counts, which the types of a
    /// homogeneous fleet never do (ADR-69). Sizing still takes the minimum.
    #[must_use]
    pub fn vcpu_mismatch(&self) -> bool {
        let mut vcpus = self.observed.iter().map(|(_, capacity)| capacity.vcpus);
        let first = vcpus.next();
        vcpus.any(|other| Some(other) != first)
    }

    /// Whether an observed instance type sets the memory the fleet is sized by, rather than the
    /// configured estimate. An estimate may be low, so only an observed size excludes a demand.
    #[must_use]
    pub fn memory_observed(&self) -> bool {
        self.observed
            .iter()
            .any(|(_, capacity)| capacity.memory == self.sizing.memory)
    }

    /// Whether the smallest observed usable memory is below `ratio` of the largest, which the
    /// types of one nominal size never are (ADR-69): their usable memory differs by about 1%.
    #[must_use]
    pub fn memory_mismatch(&self, ratio: Percent) -> bool {
        let memories = self
            .observed
            .iter()
            .map(|(_, capacity)| capacity.memory.get());
        let (Some(smallest), Some(largest)) = (memories.clone().min(), memories.max()) else {
            return false;
        };
        smallest < ratio.of_u64(largest)
    }

    /// Each observed instance type with its last capacity, ordered by type.
    pub fn observed(&self) -> impl Iterator<Item = (Option<&Arc<InstanceType>>, Resources)> {
        self.observed
            .iter()
            .map(|(instance_type, capacity)| (instance_type.as_ref(), *capacity))
    }

    /// Records the capacity of each instance type that connected workers report as its last
    /// observation and forgets the undeclared ones they no longer report, returning whether the
    /// sizing capacity changed. `connected` names each instance type at most once.
    pub fn refresh<'a>(
        &mut self,
        connected: impl IntoIterator<Item = (Option<&'a Arc<InstanceType>>, Resources)>,
    ) -> bool {
        let declared = &self.declared;
        self.observed
            .retain(|(instance_type, _)| declares(declared, instance_type.as_deref()));
        for (instance_type, capacity) in connected {
            match self.position(instance_type.map(Arc::as_ref)) {
                Ok(index) => self.observed[index].1 = capacity,
                Err(index) => self
                    .observed
                    .insert(index, (instance_type.cloned(), capacity)),
            }
        }
        let sizing = self.compute_sizing();
        let changed = sizing != self.sizing;
        self.sizing = sizing;
        changed
    }

    fn position(&self, instance_type: Option<&InstanceType>) -> Result<usize, usize> {
        self.observed
            .binary_search_by(|(known, _)| known.as_deref().cmp(&instance_type))
    }

    fn compute_sizing(&self) -> Resources {
        let declared_observed = self
            .observed
            .iter()
            .any(|(instance_type, _)| declares(&self.declared, instance_type.as_deref()));
        let mut sizing = (!declared_observed).then_some(self.estimate);
        for &(_, capacity) in &self.observed {
            sizing = Some(sizing.map_or(capacity, |sizing| minimum(sizing, capacity)));
        }
        sizing.unwrap_or(self.estimate)
    }
}

fn declares(declared: &[InstanceType], instance_type: Option<&InstanceType>) -> bool {
    instance_type.is_some_and(|instance_type| declared.contains(instance_type))
}

fn minimum(left: Resources, right: Resources) -> Resources {
    Resources {
        vcpus: left.vcpus.min(right.vcpus),
        memory: left.memory.min(right.memory),
        disk: left.disk.min(right.disk),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Bytes;

    fn instance_type(name: &str) -> Arc<InstanceType> {
        Arc::new(InstanceType::try_new(name).expect("instance type"))
    }

    fn resources(vcpus: u32, memory: Bytes) -> Resources {
        Resources {
            vcpus,
            memory,
            disk: Bytes::gib(200),
        }
    }

    fn declared(names: &[&str]) -> Arc<[InstanceType]> {
        names
            .iter()
            .map(|name| InstanceType::try_new(*name).expect("instance type"))
            .collect()
    }

    #[test]
    fn a_fleet_without_declared_types_is_never_sized_above_its_estimate() {
        let estimate = resources(16, Bytes::gib(63));
        let mut fleet = InstanceCapacities::new(estimate, declared(&[]));
        let large = (
            Some(instance_type("r7gd.4xlarge")),
            resources(16, Bytes::mib(125_460)),
        );
        assert!(!fleet.refresh([(large.0.as_ref(), large.1)]));
        assert_eq!(fleet.sizing(), estimate, "an unknown type may launch");
        let small = resources(8, Bytes::gib(90));
        assert!(fleet.refresh([(large.0.as_ref(), large.1), (None, small)]));
        assert_eq!(fleet.sizing(), resources(8, Bytes::gib(63)));
    }

    #[test]
    fn an_unseen_declared_type_is_sized_like_the_observed_ones() {
        let estimate = resources(16, Bytes::gib(63));
        let types = declared(&["r7gd.4xlarge", "r8gd.4xlarge"]);
        let unobserved = InstanceCapacities::new(estimate, Arc::clone(&types));
        assert_eq!(
            unobserved.sizing(),
            estimate,
            "no declared type observed yet"
        );

        let mut fleet = InstanceCapacities::new(estimate, types);
        let advertised = resources(16, Bytes::mib(125_460));
        assert!(fleet.refresh([(Some(&instance_type("r7gd.4xlarge")), advertised)]));
        assert_eq!(
            fleet.sizing(),
            advertised,
            "the unseen r8gd.4xlarge must not hold sizing at the estimate"
        );
    }

    #[test]
    fn undeclared_observations_end_with_their_workers_and_declared_ones_remain() {
        let r7gd = instance_type("r7gd.4xlarge");
        let declared_capacity = resources(16, Bytes::mib(125_460));
        let mut fleet =
            InstanceCapacities::new(resources(16, Bytes::gib(63)), declared(&["r7gd.4xlarge"]));
        assert!(fleet.refresh([(Some(&r7gd), declared_capacity)]));
        for stray in [Some(instance_type("m7gd.4xlarge")), None] {
            let small = resources(8, Bytes::gib(62));
            assert!(fleet.refresh([(Some(&r7gd), declared_capacity), (stray.as_ref(), small)]));
            assert_eq!(
                fleet.sizing(),
                small,
                "a connected stray worker bounds the fleet"
            );
            assert!(fleet.refresh([]), "the stray worker left");
            assert_eq!(fleet.sizing(), declared_capacity);
            let observed: Vec<_> = fleet.observed().collect();
            assert_eq!(observed, [(Some(&r7gd), declared_capacity)]);
        }
    }

    #[test]
    fn a_type_advertising_other_vcpus_is_a_mismatch_that_sizing_still_bounds() {
        let r7gd = instance_type("r7gd.4xlarge");
        let r8gd = instance_type("r8gd.4xlarge");
        let mut fleet = InstanceCapacities::new(
            resources(16, Bytes::gib(63)),
            declared(&["r7gd.4xlarge", "r8gd.4xlarge"]),
        );
        assert!(!fleet.vcpu_mismatch(), "nothing observed");
        let sixteen = resources(16, Bytes::mib(125_460));
        fleet.refresh([(Some(&r7gd), sixteen)]);
        fleet.refresh([(Some(&r8gd), resources(16, Bytes::mib(124_000)))]);
        assert!(!fleet.vcpu_mismatch(), "memory alone differs by type");
        let eight = resources(8, Bytes::mib(124_000));
        fleet.refresh([(Some(&r8gd), eight)]);
        assert!(fleet.vcpu_mismatch());
        assert_eq!(fleet.sizing(), eight, "the minimum still sizes the fleet");
        fleet.refresh([(Some(&r8gd), resources(16, Bytes::mib(124_000)))]);
        assert!(!fleet.vcpu_mismatch(), "a later observation clears it");
    }

    #[test]
    fn only_an_observation_that_sets_the_memory_counts_as_observed_sizing() {
        let estimate = resources(16, Bytes::gib(63));
        let r7gd = instance_type("r7gd.4xlarge");
        let mut declared_fleet = InstanceCapacities::new(estimate, declared(&["r7gd.4xlarge"]));
        assert!(!declared_fleet.memory_observed(), "sized by the estimate");
        declared_fleet.refresh([(Some(&r7gd), resources(16, Bytes::mib(125_460)))]);
        assert!(declared_fleet.memory_observed());

        let mut undeclared_fleet = InstanceCapacities::new(estimate, declared(&[]));
        undeclared_fleet.refresh([(None, resources(16, Bytes::gib(90)))]);
        assert!(
            !undeclared_fleet.memory_observed(),
            "the estimate still bounds a fleet that declares no types"
        );
        undeclared_fleet.refresh([(None, resources(16, Bytes::gib(40)))]);
        assert!(undeclared_fleet.memory_observed());
    }

    #[test]
    fn memory_mismatch_flags_a_memory_only_mix_but_not_one_nominal_size() {
        let ratio = Percent::from_percent(90);
        let r8id = instance_type("r8id.4xlarge");
        let m8id = instance_type("m8id.4xlarge");
        let mut fleet = InstanceCapacities::new(
            resources(16, Bytes::gib(63)),
            declared(&["r8id.4xlarge", "m8id.4xlarge"]),
        );
        assert!(!fleet.memory_mismatch(ratio), "nothing observed");
        // 122.52 GiB and a 1.2% smaller sibling of the same nominal 128 GiB.
        fleet.refresh([
            (Some(&r8id), resources(16, Bytes::mib(125_460))),
            (Some(&m8id), resources(16, Bytes::mib(123_955))),
        ]);
        assert!(!fleet.memory_mismatch(ratio));
        assert!(!fleet.vcpu_mismatch());
        // The 64 GiB vs 128 GiB production mix has equal vCPU counts.
        fleet.refresh([(Some(&m8id), resources(16, Bytes::mib(62_229)))]);
        assert!(fleet.memory_mismatch(ratio));
        assert!(!fleet.vcpu_mismatch(), "only memory differs");
    }

    #[test]
    fn the_last_observation_of_a_type_replaces_the_previous_one() {
        let r7gd = instance_type("r7gd.4xlarge");
        let mut fleet =
            InstanceCapacities::new(resources(16, Bytes::gib(63)), declared(&["r7gd.4xlarge"]));
        fleet.refresh([(Some(&r7gd), resources(16, Bytes::gib(120)))]);
        assert!(fleet.refresh([(Some(&r7gd), resources(16, Bytes::gib(110)))]));
        assert!(!fleet.refresh([(Some(&r7gd), resources(16, Bytes::gib(110)))]));
        let observed: Vec<_> = fleet.observed().collect();
        assert_eq!(observed, [(Some(&r7gd), resources(16, Bytes::gib(110)))]);
    }
}
