//! Observed physical fleet capacity facts and effective per-action resource ceilings (`§5.3`).
//!
//! Connected workers advertise their usable physical capacity and their instance type. The
//! catalog keeps the last capacity each declared instance type advertised, also after its workers
//! leave, and sizes each fleet by [`InstanceCapacities`]: the minimum over its observed instance types,
//! with the configured estimate applying until a declared type is observed. Configured
//! per-action ceilings stay independent of observed capacity.

use std::sync::Arc;

use gang_spi::ObservedCapacity;
use gang_types::Bytes;
use gang_types::FleetCatalog;
use gang_types::FleetProperties;
use gang_types::FleetSet;
use gang_types::InstanceCapacities;
use gang_types::InstanceType;
use gang_types::Percent;
use gang_types::Resources;
use gang_types::property;

use crate::workers::WorkerRegistry;

/// Physical capacities and effective per-action ceilings for one fleet at a point in time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FleetCapacity {
    /// Catalog index of the fleet.
    pub fleet: usize,
    /// Physical `vCPU` count per instance.
    pub physical_vcpus: u32,
    /// Physical per-instance CPU in millicores (`physical_vcpus * 1000`).
    pub physical_cpu_millicores: u64,
    /// Physical CPU ledger capacity in millicores.
    pub ledger_cpu_millicores: u64,
    /// Effective per-action CPU ceiling in millicores.
    pub cpu_ceiling_millicores: u64,
    /// Post-reserve memory capacity the fleet is sized by, in `KiB`.
    pub physical_memory_kb: u64,
    /// Effective per-action memory ceiling in `KiB`.
    pub memory_ceiling_kb: u64,
    /// Physical action disk capacity per instance the fleet is sized by, in `KiB`.
    pub physical_disk_kb: u64,
    /// Effective per-action disk ceiling in `KiB`.
    pub disk_ceiling_kb: u64,
}

impl FleetCapacity {
    /// Returns `true` when the fleet's memory ceiling is strictly below physical memory capacity.
    #[must_use]
    pub const fn memory_limited_by_policy(self) -> bool {
        self.memory_ceiling_kb < self.physical_memory_kb
    }

    /// Returns `true` when the fleet's disk ceiling is strictly below physical disk capacity.
    #[must_use]
    pub const fn disk_limited_by_policy(self) -> bool {
        self.disk_ceiling_kb < self.physical_disk_kb
    }
}

/// Maintains the current [`FleetCatalog`], sized from configured estimates and the last capacity
/// each observed instance type advertised.
#[derive(Debug, Clone)]
pub struct CapacityCatalog {
    estimates: FleetCatalog,
    current: FleetCatalog,
    fleets: Vec<InstanceCapacities>,
    /// The minimum capacity of the connected workers of each `(fleet, instance type)`, rebuilt by
    /// every refresh.
    connected: Vec<(usize, Option<Arc<InstanceType>>, Resources)>,
    /// Fleets whose observed instance types advertise different vCPU counts, rebuilt by every
    /// refresh.
    vcpu_mismatches: FleetSet,
    /// Smallest observed usable memory, as a share of the largest, below which a fleet's observed
    /// types do not share one nominal size (`[scaling] capacity_mismatch_percent`).
    memory_mismatch: Percent,
    /// Fleets whose observed usable memory spreads below [`Self::memory_mismatch`], rebuilt by
    /// every refresh.
    memory_mismatches: FleetSet,
    /// Fleets whose sizing memory an observed instance type sets, rebuilt by every refresh.
    memory_observed: FleetSet,
}

impl CapacityCatalog {
    /// Creates a capacity catalog initialized with the configured prelaunch `estimates`, flagging
    /// a fleet whose smallest observed usable memory is below `memory_mismatch` of its largest.
    #[must_use]
    pub fn new(estimates: FleetCatalog, memory_mismatch: Percent) -> Self {
        let fleets = estimates
            .fleets()
            .iter()
            .map(|fleet| {
                InstanceCapacities::new(
                    physical_resources(fleet),
                    Arc::clone(fleet.instance_types()),
                )
            })
            .collect();
        Self {
            current: estimates.clone(),
            estimates,
            fleets,
            connected: Vec::new(),
            vcpu_mismatches: FleetSet::EMPTY,
            memory_mismatch,
            memory_mismatches: FleetSet::EMPTY,
            memory_observed: FleetSet::EMPTY,
        }
    }

    /// Returns the immutable prelaunch estimate catalog.
    #[must_use]
    pub const fn estimates(&self) -> &FleetCatalog {
        &self.estimates
    }

    /// Returns the current catalog, sized by observed capacity facts.
    #[must_use]
    pub const fn current(&self) -> &FleetCatalog {
        &self.current
    }

    /// Fleets whose observed instance types advertise different vCPU counts, which a homogeneous
    /// fleet never does (ADR-69). Their workers keep serving and the minimum still sizes them.
    #[must_use]
    pub const fn vcpu_mismatches(&self) -> FleetSet {
        self.vcpu_mismatches
    }

    /// Fleets whose smallest observed usable memory is below `[scaling] capacity_mismatch_percent`
    /// of their largest (ADR-69). Their workers keep serving and the minimum still sizes them.
    #[must_use]
    pub const fn memory_mismatches(&self) -> FleetSet {
        self.memory_mismatches
    }

    /// Fleets whose sizing memory comes from an observed instance type rather than the configured
    /// estimate ([`InstanceCapacities::memory_observed`]).
    #[must_use]
    pub const fn memory_observed(&self) -> FleetSet {
        self.memory_observed
    }

    /// Returns the current physical capacities and effective ceilings for `fleet`.
    #[must_use]
    pub fn fleet(&self, fleet: usize) -> Option<FleetCapacity> {
        let props = self.current.fleets().get(fleet)?;
        let physical_vcpus = props
            .capacity(property::CPU_COUNT)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(0);
        let physical_cpu_millicores = props.capacity(property::CPU_MILLICORES).unwrap_or(0);
        let ledger_cpu_millicores = physical_cpu_millicores;
        let cpu_ceiling_millicores = props
            .limit(property::CPU_MILLICORES)
            .unwrap_or(physical_cpu_millicores);
        let physical_memory_kb = props.capacity(property::MEMORY_KB).unwrap_or(0);
        let memory_ceiling_kb = props
            .limit(property::MEMORY_KB)
            .unwrap_or(physical_memory_kb);
        let physical_disk_kb = props.capacity(property::DISK_KB).unwrap_or(0);
        let disk_ceiling_kb = props.limit(property::DISK_KB).unwrap_or(physical_disk_kb);
        Some(FleetCapacity {
            fleet,
            physical_vcpus,
            physical_cpu_millicores,
            ledger_cpu_millicores,
            cpu_ceiling_millicores,
            physical_memory_kb,
            memory_ceiling_kb,
            physical_disk_kb,
            disk_ceiling_kb,
        })
    }

    /// Records the capacity of each instance type with connected workers as its last
    /// observation, returning the fleets whose sizing, or whether an observation sets their
    /// memory ([`Self::memory_observed`]), changed. Workers of one type combine by dimension
    /// minimum. Declared types without connected workers keep their last observation; undeclared
    /// ones, and workers that report no type, are forgotten ([`InstanceCapacities::refresh`]).
    pub fn refresh_local(&mut self, workers: &WorkerRegistry) -> FleetSet {
        self.connected.clear();
        for (_, worker) in workers.workers_sorted() {
            if worker.fleet >= self.fleets.len() {
                continue;
            }
            let capacity = worker.ledger.capacity();
            let instance_state = workers.instance_state(worker.fleet, &worker.instance);
            let cpu_millicores = instance_state
                .and_then(|state| state.cpu_capacity_millicores)
                .unwrap_or(capacity.cpu_millicores);
            let memory = instance_state
                .and_then(|state| state.memory_capacity)
                .unwrap_or(capacity.memory);
            let disk = instance_state
                .and_then(|state| state.disk_capacity)
                .unwrap_or(capacity.disk);
            let vcpus =
                u32::try_from(cpu_millicores / property::MILLICORES_PER_CORE).unwrap_or(u32::MAX);
            let actual = normalize(Resources {
                vcpus,
                memory,
                disk,
            });
            if actual.vcpus == 0 || actual.memory.get() < 1024 || actual.disk.get() < 1024 {
                continue;
            }
            let same_type = self.connected.iter_mut().find(|(fleet, instance_type, _)| {
                *fleet == worker.fleet && *instance_type == worker.instance_type
            });
            match same_type {
                Some((_, _, observed)) => *observed = minimum(*observed, actual),
                None => {
                    self.connected
                        .push((worker.fleet, worker.instance_type.clone(), actual));
                }
            }
        }
        let mut changed = FleetSet::EMPTY;
        let memory_observed_before = self.memory_observed;
        self.vcpu_mismatches = FleetSet::EMPTY;
        self.memory_mismatches = FleetSet::EMPTY;
        self.memory_observed = FleetSet::EMPTY;
        for (fleet, capacities) in self.fleets.iter_mut().enumerate() {
            let connected = self
                .connected
                .iter()
                .filter(|(of, _, _)| *of == fleet)
                .map(|(_, instance_type, capacity)| (instance_type.as_ref(), *capacity));
            if capacities.refresh(connected) {
                self.current.set_capacity(fleet, capacities.sizing());
                changed.insert(fleet);
            }
            if capacities.vcpu_mismatch() {
                self.vcpu_mismatches.insert(fleet);
            }
            if capacities.memory_mismatch(self.memory_mismatch) {
                self.memory_mismatches.insert(fleet);
            }
            if capacities.memory_observed() != memory_observed_before.contains(fleet) {
                changed.insert(fleet);
            }
            if capacities.memory_observed() {
                self.memory_observed.insert(fleet);
            }
        }
        changed
    }

    /// Writes the last capacity of every observed instance type, sorted by `(fleet,
    /// instance_type)`.
    pub fn observed_capacity(&self, into: &mut Vec<ObservedCapacity>) {
        into.clear();
        for (fleet, capacities) in self.fleets.iter().enumerate() {
            into.extend(
                capacities
                    .observed()
                    .map(|(instance_type, capacity)| ObservedCapacity {
                        fleet,
                        instance_type: instance_type.cloned(),
                        capacity,
                    }),
            );
        }
    }
}

fn physical_resources(fleet: &FleetProperties) -> Resources {
    Resources {
        vcpus: fleet
            .capacity(property::CPU_COUNT)
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(0),
        memory: Bytes::new(
            fleet
                .capacity(property::MEMORY_KB)
                .unwrap_or(0)
                .saturating_mul(1024),
        ),
        disk: Bytes::new(
            fleet
                .capacity(property::DISK_KB)
                .unwrap_or(0)
                .saturating_mul(1024),
        ),
    }
}

fn normalize(mut capacity: Resources) -> Resources {
    capacity.memory = Bytes::new(capacity.memory.get() / 1024 * 1024);
    capacity.disk = Bytes::new(capacity.disk.get() / 1024 * 1024);
    capacity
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
    use std::collections::BTreeMap;
    use std::time::Duration;

    use gang_clock::{Tick, Timestamp};
    use gang_types::ActionResources;
    use gang_types::FleetActionPolicy;
    use gang_types::FleetName;
    use gang_types::InstanceId;
    use gang_types::Isa;
    use gang_types::NonZeroBytes;

    use super::*;
    use crate::operations::Now;
    use crate::workers::{WorkerKey, WorkerRegistration};

    const R8ID: &str = "r8id.4xlarge";
    const R6ID: &str = "r6id.4xlarge";
    const R7GD: &str = "r7gd.4xlarge";

    fn now(secs: u64) -> Now {
        Now {
            tick: Tick::from_elapsed(Duration::from_secs(secs)),
            wall: Timestamp::from_unix_millis(secs * 1_000),
        }
    }

    fn fleet_props(
        name: &str,
        mem_gib: u64,
        ceiling_gib: Option<u64>,
        instance_types: &[&str],
    ) -> FleetProperties {
        let mut actions = FleetActionPolicy::default();
        actions.resources.memory = ceiling_gib.map(NonZeroBytes::gib);
        let mut properties = FleetProperties::new(
            &FleetName::try_new(name).expect("fleet"),
            Isa::X86_64,
            &"bwrap",
            &"host:test".parse().expect("env"),
            resources(16, Bytes::gib(mem_gib)),
            &actions,
            std::iter::empty(),
        );
        properties.set_instance_types(
            instance_types
                .iter()
                .map(|name| InstanceType::try_new(*name).expect("instance type"))
                .collect(),
        );
        properties
    }

    /// An undeclared fleet with a 4 GiB action ceiling, an x86 fleet of two 128 GiB types
    /// estimated at 128 GiB, and an ARM fleet of one type estimated at 63 GiB.
    fn catalog() -> FleetCatalog {
        FleetCatalog::try_new(vec![
            fleet_props("alpha", 63, Some(4), &[]),
            fleet_props("x86", 128, None, &[R8ID, R6ID]),
            fleet_props("arm", 63, None, &[R7GD]),
        ])
        .expect("catalog")
    }

    fn resources(vcpus: u32, memory: Bytes) -> Resources {
        Resources {
            vcpus,
            memory,
            disk: Bytes::gib(100),
        }
    }

    fn registration(
        fleet: &str,
        instance: &str,
        seed: u8,
        instance_type: Option<&str>,
        capacity: Resources,
    ) -> WorkerRegistration {
        let capacity = ActionResources {
            cpu_millicores: u64::from(capacity.vcpus) * property::MILLICORES_PER_CORE,
            memory: capacity.memory,
            disk: capacity.disk,
        };
        WorkerRegistration {
            effective_max_inflight: None,
            instance: Arc::new(InstanceId::try_new(instance).expect("instance")),
            instance_type: instance_type
                .map(|name| Arc::new(InstanceType::try_new(name).expect("instance type"))),
            fleet: FleetName::try_new(fleet).expect("fleet"),
            gang_version: "0.3.9".to_owned(),
            properties: BTreeMap::new(),
            capacity,
            ceilings: capacity,
            max_inflight: None,
            single_use: false,
            environment: Some("host:test".parse().expect("identity")),
            uuid_bytes: [seed; 16],
        }
    }

    fn register(
        workers: &mut WorkerRegistry,
        registration: WorkerRegistration,
        at: u64,
    ) -> WorkerKey {
        workers
            .register(now(at), "0.3.9", false, registration)
            .expect("register")
    }

    fn fleets(set: FleetSet) -> Vec<usize> {
        set.iter().collect()
    }

    fn sizing_memory(cap: &CapacityCatalog, fleet: usize) -> Bytes {
        Bytes::kib(cap.fleet(fleet).expect("fleet").physical_memory_kb)
    }

    #[test]
    fn a_fleet_is_sized_by_the_minimum_its_declared_types_advertised() {
        let mut cap = CapacityCatalog::new(catalog(), Percent::from_percent(90));
        let mut workers = WorkerRegistry::from_catalog(cap.estimates()).expect("workers");
        let first = register(
            &mut workers,
            registration(
                "x86",
                "i-r8id",
                1,
                Some(R8ID),
                resources(16, Bytes::mib(125_460)),
            ),
            1,
        );
        assert_eq!(
            fleets(cap.refresh_local(&workers)),
            [1],
            "the unseen r6id type is sized like r8id, not by the estimate"
        );
        assert_eq!(sizing_memory(&cap, 1), Bytes::mib(125_460));

        let second = register(
            &mut workers,
            registration(
                "x86",
                "i-r6id",
                2,
                Some(R6ID),
                resources(16, Bytes::mib(124_000)),
            ),
            2,
        );
        assert!(!cap.refresh_local(&workers).is_empty());
        assert_eq!(sizing_memory(&cap, 1), Bytes::mib(124_000));

        // Observations of declared types outlive their workers.
        workers.disconnect(first);
        workers.disconnect(second);
        assert!(cap.refresh_local(&workers).is_empty());
        assert_eq!(sizing_memory(&cap, 1), Bytes::mib(124_000));
        let mut observed = Vec::new();
        cap.observed_capacity(&mut observed);
        let rows: Vec<(usize, Option<&str>, Bytes)> = observed
            .iter()
            .map(|row| {
                (
                    row.fleet,
                    row.instance_type.as_deref().map(InstanceType::as_str),
                    row.capacity.memory,
                )
            })
            .collect();
        assert_eq!(
            rows,
            [
                (1, Some(R6ID), Bytes::mib(124_000)),
                (1, Some(R8ID), Bytes::mib(125_460))
            ]
        );
    }

    #[test]
    fn a_stray_worker_bounds_its_fleet_only_while_connected() {
        let mut cap = CapacityCatalog::new(catalog(), Percent::from_percent(90));
        let mut workers = WorkerRegistry::from_catalog(cap.estimates()).expect("workers");
        let advertised = Bytes::mib(125_460);
        register(
            &mut workers,
            registration("arm", "i-r7gd", 1, Some(R7GD), resources(16, advertised)),
            1,
        );
        assert!(!cap.refresh_local(&workers).is_empty());
        for (seed, stray) in [(2, Some(R8ID)), (3, None)] {
            let instance = format!("i-stray-{seed}");
            let worker = register(
                &mut workers,
                registration("arm", &instance, seed, stray, resources(16, Bytes::gib(40))),
                2,
            );
            assert!(!cap.refresh_local(&workers).is_empty());
            assert_eq!(sizing_memory(&cap, 2), Bytes::gib(40), "{stray:?}");

            workers.disconnect(worker);
            assert!(!cap.refresh_local(&workers).is_empty());
            assert_eq!(
                sizing_memory(&cap, 2),
                advertised,
                "{stray:?} must not size the fleet after its worker left"
            );
        }
    }

    #[test]
    fn a_registered_type_with_other_vcpus_flags_its_fleet_and_keeps_serving() {
        let mut cap = CapacityCatalog::new(catalog(), Percent::from_percent(90));
        let mut workers = WorkerRegistry::from_catalog(cap.estimates()).expect("workers");
        register(
            &mut workers,
            registration(
                "x86",
                "i-r8id",
                1,
                Some(R8ID),
                resources(16, Bytes::gib(120)),
            ),
            1,
        );
        cap.refresh_local(&workers);
        assert!(cap.vcpu_mismatches().is_empty());
        let odd = register(
            &mut workers,
            registration(
                "x86",
                "i-r6id",
                2,
                Some(R6ID),
                resources(32, Bytes::gib(120)),
            ),
            2,
        );
        cap.refresh_local(&workers);
        assert_eq!(
            cap.vcpu_mismatches().iter().collect::<Vec<_>>(),
            [1],
            "only the x86 fleet mixes vCPU counts"
        );
        assert_eq!(cap.fleet(1).expect("x86").physical_vcpus, 16);
        assert!(cap.memory_mismatches().is_empty(), "memory is equal");
        assert!(
            workers.get(odd).is_some(),
            "capacity is capacity: the worker stays"
        );
    }

    #[test]
    fn a_registered_type_with_other_memory_flags_its_fleet_and_keeps_serving() {
        let mut cap = CapacityCatalog::new(catalog(), Percent::from_percent(90));
        let mut workers = WorkerRegistry::from_catalog(cap.estimates()).expect("workers");
        for (seed, instance, instance_type, memory) in [
            (1, "i-r8id", R8ID, Bytes::mib(125_460)),
            (2, "i-r6id", R6ID, Bytes::mib(62_229)),
        ] {
            register(
                &mut workers,
                registration(
                    "x86",
                    instance,
                    seed,
                    Some(instance_type),
                    resources(16, memory),
                ),
                1,
            );
        }
        cap.refresh_local(&workers);
        assert_eq!(
            cap.memory_mismatches().iter().collect::<Vec<_>>(),
            [1],
            "128 GiB and 64 GiB types of 16 vCPUs do not share a size"
        );
        assert!(cap.vcpu_mismatches().is_empty(), "vCPU counts are equal");
        assert_eq!(sizing_memory(&cap, 1), Bytes::mib(62_229));
    }

    #[test]
    fn a_homogeneous_fleet_keeps_its_advertised_capacity_after_its_last_worker_leaves() {
        let mut cap = CapacityCatalog::new(catalog(), Percent::from_percent(90));
        let mut workers = WorkerRegistry::from_catalog(cap.estimates()).expect("workers");
        let advertised = Bytes::mib(125_460);
        let worker = register(
            &mut workers,
            registration("arm", "i-r7gd", 1, Some(R7GD), resources(16, advertised)),
            1,
        );
        assert!(!cap.refresh_local(&workers).is_empty());
        assert_eq!(
            sizing_memory(&cap, 2),
            advertised,
            "not the 63 GiB estimate"
        );

        workers.disconnect(worker);
        assert!(cap.refresh_local(&workers).is_empty());
        assert_eq!(sizing_memory(&cap, 2), advertised);
    }

    #[test]
    fn an_undeclared_fleet_lowers_but_never_raises_its_estimate_and_keeps_ceilings() {
        let mut cap = CapacityCatalog::new(catalog(), Percent::from_percent(90));
        let alpha = cap.fleet(0).expect("alpha");
        assert_eq!(alpha.physical_memory_kb, 63 * 1024 * 1024);
        assert_eq!(alpha.memory_ceiling_kb, 4 * 1024 * 1024);
        assert!(alpha.memory_limited_by_policy());
        assert_eq!(alpha.ledger_cpu_millicores, 16_000);
        assert_eq!(alpha.cpu_ceiling_millicores, 16_000);

        let mut workers = WorkerRegistry::from_catalog(cap.estimates()).expect("workers");
        let large = registration("alpha", "i-large", 1, None, resources(16, Bytes::gib(122)));
        register(&mut workers, large, 1);
        assert!(
            cap.refresh_local(&workers).is_empty(),
            "an unknown type may launch"
        );
        assert_eq!(sizing_memory(&cap, 0), Bytes::gib(63));

        let small = registration(
            "alpha",
            "i-small",
            2,
            Some(R8ID),
            resources(16, Bytes::mib(62_229)),
        );
        register(&mut workers, small, 2);
        assert_eq!(
            fleets(cap.refresh_local(&workers)),
            [0],
            "only alpha's sizing changed"
        );
        assert!(cap.refresh_local(&workers).is_empty());
        let alpha = cap.fleet(0).expect("alpha");
        assert_eq!(alpha.physical_memory_kb, 62_229 * 1024);
        assert_eq!(
            alpha.memory_ceiling_kb,
            4 * 1024 * 1024,
            "the configured action ceiling stays independent of observed capacity"
        );
    }

    #[test]
    fn workers_of_one_type_combine_by_dimension_minimum() {
        let mut cap = CapacityCatalog::new(catalog(), Percent::from_percent(90));
        let mut workers = WorkerRegistry::from_catalog(cap.estimates()).expect("workers");
        for (seed, vcpus, memory, disk) in [(1, 12, 120, 80), (2, 8, 124, 50), (3, 10, 118, 70)] {
            let mut capacity = resources(vcpus, Bytes::gib(memory));
            capacity.disk = Bytes::gib(disk);
            let instance = format!("i-{seed}");
            register(
                &mut workers,
                registration("arm", &instance, seed, Some(R7GD), capacity),
                1,
            );
        }
        assert!(!cap.refresh_local(&workers).is_empty());
        let arm = cap.fleet(2).expect("arm");
        assert_eq!(
            (
                arm.physical_vcpus,
                arm.physical_memory_kb,
                arm.physical_disk_kb
            ),
            (8, 118 * 1024 * 1024, 50 * 1024 * 1024)
        );
    }

    #[test]
    fn refresh_local_derives_cpu_and_disk_from_registered_capacity_and_preserves_generation_order()
    {
        let mut cap = CapacityCatalog::new(catalog(), Percent::from_percent(90));
        let mut workers = WorkerRegistry::from_catalog(cap.estimates()).expect("workers");

        // Generation 1 registers 8 vCPUs, 40 GiB memory, and 50 GiB disk.
        let mut first = resources(8, Bytes::gib(40));
        first.disk = Bytes::gib(50);
        register(
            &mut workers,
            registration("arm", "i-1", 1, Some(R7GD), first),
            1,
        );
        assert!(!cap.refresh_local(&workers).is_empty());
        let arm = cap.fleet(2).expect("arm");
        assert_eq!(arm.physical_vcpus, 8);
        assert_eq!(arm.physical_cpu_millicores, 8_000);
        assert_eq!(arm.ledger_cpu_millicores, 8_000);
        assert_eq!(arm.physical_memory_kb, 40 * 1024 * 1024);
        assert_eq!(arm.physical_disk_kb, 50 * 1024 * 1024);

        // An overlapping newer generation 2 on the same instance supersedes generation 1.
        let mut second = resources(12, Bytes::gib(48));
        second.disk = Bytes::gib(80);
        register(
            &mut workers,
            registration("arm", "i-1", 2, Some(R7GD), second),
            2,
        );
        assert!(!cap.refresh_local(&workers).is_empty());
        let arm = cap.fleet(2).expect("arm");
        assert_eq!(arm.physical_vcpus, 12);
        assert_eq!(arm.physical_memory_kb, 48 * 1024 * 1024);
        assert_eq!(arm.physical_disk_kb, 80 * 1024 * 1024);
    }
}
