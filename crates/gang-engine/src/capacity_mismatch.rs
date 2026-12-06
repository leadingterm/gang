//! The `gang.scheduler.fleet.capacity_mismatch` observable gauge (ADR-69).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use gang_scheduler::CapacityCatalog;
use gang_types::FleetSet;
use opentelemetry::KeyValue;
use opentelemetry::metrics::Meter;

/// One fleet's published mismatch flags and the attributes they are observed under.
struct FleetFlags {
    vcpu: AtomicBool,
    memory: AtomicBool,
    vcpu_attributes: [KeyValue; 2],
    memory_attributes: [KeyValue; 2],
}

/// Publishes the scheduler's capacity mismatches for an observable gauge read at collection.
///
/// The actor publishes after each batch only when the mismatch sets change; the collection
/// callback reads the flags without touching the scheduler.
pub(crate) struct CapacityMismatchGauge {
    fleets: Arc<[FleetFlags]>,
    published: Option<(FleetSet, FleetSet)>,
}

impl CapacityMismatchGauge {
    /// Registers the gauge for every fleet of `capacity`'s catalog, observing zero until the first
    /// [`Self::publish`].
    pub(crate) fn register(meter: &Meter, capacity: &CapacityCatalog) -> Self {
        let fleets: Arc<[FleetFlags]> = capacity
            .current()
            .fleets()
            .iter()
            .map(|fleet| {
                let name = KeyValue::new("fleet", fleet.name().to_owned());
                FleetFlags {
                    vcpu: AtomicBool::new(false),
                    memory: AtomicBool::new(false),
                    vcpu_attributes: [name.clone(), KeyValue::new("resource", "vcpu")],
                    memory_attributes: [name, KeyValue::new("resource", "memory")],
                }
            })
            .collect();
        let observed = Arc::clone(&fleets);
        meter
            .u64_observable_gauge("gang.scheduler.fleet.capacity_mismatch")
            .with_description(
                "1 when a fleet's instance types differ in vCPU count or usable memory, else 0",
            )
            .with_callback(move |observer| {
                for fleet in observed.iter() {
                    let vcpu = fleet.vcpu.load(Ordering::Relaxed);
                    observer.observe(u64::from(vcpu), &fleet.vcpu_attributes);
                    let memory = fleet.memory.load(Ordering::Relaxed);
                    observer.observe(u64::from(memory), &fleet.memory_attributes);
                }
            })
            .build();
        Self {
            fleets,
            published: None,
        }
    }

    /// Publishes `capacity`'s current mismatch sets when they changed since the last call.
    pub(crate) fn publish(&mut self, capacity: &CapacityCatalog) {
        let current = (capacity.vcpu_mismatches(), capacity.memory_mismatches());
        if self.published == Some(current) {
            return;
        }
        self.published = Some(current);
        let (vcpu, memory) = current;
        for (index, fleet) in self.fleets.iter().enumerate() {
            fleet.vcpu.store(vcpu.contains(index), Ordering::Relaxed);
            fleet
                .memory
                .store(memory.contains(index), Ordering::Relaxed);
        }
    }

    /// The flags the collection callback reads for `fleet`: `(vcpu, memory)`.
    #[cfg(test)]
    fn observed(&self, fleet: usize) -> Option<(bool, bool)> {
        let flags = self.fleets.get(fleet)?;
        Some((
            flags.vcpu.load(Ordering::Relaxed),
            flags.memory.load(Ordering::Relaxed),
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use gang_clock::{Tick, Timestamp};
    use gang_scheduler::{Now, WorkerRegistration, WorkerRegistry};
    use gang_types::{
        ActionResources, Bytes, FleetActionPolicy, FleetCatalog, FleetName, FleetProperties,
        InstanceId, InstanceType, Isa, Percent, Resources,
    };

    use super::*;

    fn catalog() -> FleetCatalog {
        let fleet = FleetProperties::new(
            &FleetName::try_new("x86").expect("fleet"),
            Isa::X86_64,
            &"bwrap",
            &"host:test".parse().expect("environment"),
            Resources {
                vcpus: 16,
                memory: Bytes::gib(128),
                disk: Bytes::gib(100),
            },
            &FleetActionPolicy::default(),
            std::iter::empty(),
        );
        FleetCatalog::try_new(vec![fleet]).expect("catalog")
    }

    fn register(workers: &mut WorkerRegistry, instance: &str, seed: u8, memory: Bytes) {
        let capacity = ActionResources {
            cpu_millicores: 16_000,
            memory,
            disk: Bytes::gib(100),
        };
        let registration = WorkerRegistration {
            effective_max_inflight: None,
            instance: Arc::new(InstanceId::try_new(instance).expect("instance")),
            instance_type: Some(Arc::new(
                InstanceType::try_new(format!("t{seed}.4xlarge")).expect("instance type"),
            )),
            fleet: FleetName::try_new("x86").expect("fleet"),
            gang_version: "0.3.9".to_owned(),
            properties: BTreeMap::new(),
            capacity,
            ceilings: capacity,
            max_inflight: None,
            single_use: false,
            environment: None,
            uuid_bytes: [seed; 16],
        };
        let now = Now {
            tick: Tick::from_elapsed(Duration::from_secs(1)),
            wall: Timestamp::from_unix_millis(1_000),
        };
        workers
            .register(now, "0.3.9", false, registration)
            .expect("register");
    }

    #[test]
    fn publishes_a_memory_only_mismatch_for_collection() {
        let meter = opentelemetry::global::meter("capacity-mismatch-test");
        let mut capacity = CapacityCatalog::new(catalog(), Percent::from_percent(90));
        let mut gauge = CapacityMismatchGauge::register(&meter, &capacity);
        assert_eq!(gauge.observed(0), Some((false, false)));

        let mut workers = WorkerRegistry::from_catalog(capacity.estimates()).expect("workers");
        register(&mut workers, "i-large", 1, Bytes::mib(125_460));
        register(&mut workers, "i-small", 2, Bytes::mib(62_229));
        capacity.refresh_local(&workers);
        gauge.publish(&capacity);
        assert_eq!(gauge.observed(0), Some((false, true)));
    }
}
