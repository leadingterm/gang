//! Per-fleet queue depth, queue wait and CPU use, exported through the `gang.scheduler` meter.
//!
//! Every label is a configured fleet name or a fixed [`PriorityTier`], so the series count is
//! bounded by the catalog.
//!
//! Fleet names and their order are fixed for the life of a scheduler: the capacity catalog only
//! rewrites capacities, and the queue and worker registry are sized by the fleet count at
//! construction. The label sets are therefore built once, indexed by fleet index, and recording
//! never allocates.

use std::sync::Arc;
use std::time::Duration;

use gang_scheduler::{FleetCpu, IdleKind, PriorityTier, Scheduler};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Gauge, Histogram, Meter};

/// Cadence of the gauge samples on the actor's injected clock.
pub(crate) const SAMPLE_INTERVAL: Duration = Duration::from_secs(10);

/// Queue wait bucket upper bounds in seconds, from sub-second to two hours.
const WAIT_BOUNDS_SECONDS: [f64; 14] = [
    0.1, 0.5, 1., 2., 5., 10., 30., 60., 120., 300., 600., 1800., 3600., 7200.,
];

/// Pre-built attribute sets of one fleet.
struct FleetLabels {
    fleet: [KeyValue; 1],
    /// Indexed by [`PriorityTier::dispatch_index`].
    tiers: [[KeyValue; 2]; PriorityTier::DISPATCH_ORDER.len()],
    /// Indexed by position in [`IdleKind::ALL`].
    idle: [[KeyValue; 2]; IdleKind::ALL.len()],
}

impl FleetLabels {
    fn new(name: &str) -> Self {
        let name: Arc<str> = Arc::from(name);
        let fleet = KeyValue::new("fleet", Arc::clone(&name));
        Self {
            tiers: PriorityTier::DISPATCH_ORDER
                .map(|tier| [fleet.clone(), KeyValue::new("tier", tier.as_str())]),
            idle: IdleKind::ALL.map(|kind| [fleet.clone(), KeyValue::new("kind", kind.as_str())]),
            fleet: [fleet],
        }
    }
}

pub(crate) struct QueueMetrics {
    labels: Vec<FleetLabels>,
    depth: Gauge<u64>,
    wait: Histogram<f64>,
    cpu_reserved: Gauge<u64>,
    cpu_observed: Gauge<u64>,
    cpu_capacity: Gauge<u64>,
    cpu_idle: Gauge<u64>,
    memory_idle: Gauge<u64>,
    workers_idle: Gauge<u64>,
}

impl QueueMetrics {
    /// Instruments for the fleets named `fleets`, in fleet-index order.
    pub(crate) fn new<'a>(meter: &Meter, fleets: impl IntoIterator<Item = &'a str>) -> Self {
        Self {
            labels: fleets.into_iter().map(FleetLabels::new).collect(),
            depth: meter
                .u64_gauge("gang.scheduler.queue.depth")
                .with_description("Queued, not yet assigned actions eligible for a fleet, by tier")
                .build(),
            wait: meter
                .f64_histogram("gang.scheduler.queue.wait")
                .with_unit("s")
                .with_description("Time from entering the queue until assignment to a worker")
                .with_boundaries(WAIT_BOUNDS_SECONDS.into())
                .build(),
            cpu_reserved: meter
                .u64_gauge("gang.scheduler.cpu.reserved")
                .with_description("CPU millicores reserved by the fleet's worker ledgers")
                .build(),
            cpu_observed: meter
                .u64_gauge("gang.scheduler.cpu.observed")
                .with_description(
                    "CPU millicores measured in use by the fleet's sampled workers (a lower bound while any worker is unsampled)",
                )
                .build(),
            cpu_capacity: meter
                .u64_gauge("gang.scheduler.cpu.capacity")
                .with_description("Physical CPU millicores of the fleet's connected workers")
                .build(),
            cpu_idle: meter
                .u64_gauge("gang.scheduler.cpu.idle")
                .with_description(
                    "Unreserved CPU millicores across connected workers, split into free, held, and draining",
                )
                .build(),
            memory_idle: meter
                .u64_gauge("gang.scheduler.memory.idle")
                .with_unit("By")
                .with_description(
                    "Unreserved memory bytes across connected workers, split into free, held, and draining",
                )
                .build(),
            workers_idle: meter
                .u64_gauge("gang.scheduler.workers.idle")
                .with_description(
                    "Connected workers with zero inflight attempts, split into free, held, and draining",
                )
                .build(),
        }
    }

    /// Records the wait of an assignment to a worker of fleet `fleet`.
    pub(crate) fn record_wait(&self, fleet: usize, tier: PriorityTier, wait: Duration) {
        let Some(labels) = self.labels.get(fleet) else {
            return;
        };
        self.wait
            .record(wait.as_secs_f64(), &labels.tiers[tier.dispatch_index()]);
    }

    /// Records every configured fleet, so an empty fleet reports zero rather than no sample.
    pub(crate) fn sample(&self, scheduler: &Scheduler) {
        let queue = scheduler.queue();
        for (index, labels) in self.labels.iter().enumerate() {
            for tier in PriorityTier::DISPATCH_ORDER {
                self.depth.record(
                    count(queue.tier_len(index, tier)),
                    &labels.tiers[tier.dispatch_index()],
                );
            }
            let FleetCpu {
                capacity,
                reserved,
                observed,
            } = scheduler.workers().fleet_cpu(index);
            self.cpu_reserved.record(reserved, &labels.fleet);
            self.cpu_observed.record(observed, &labels.fleet);
            self.cpu_capacity.record(capacity, &labels.fleet);
            let idle = scheduler.fleet_idle_capacity(index);
            for (kind_index, kind) in IdleKind::ALL.into_iter().enumerate() {
                let slice = idle.slice(kind);
                let attrs = &labels.idle[kind_index];
                self.cpu_idle.record(slice.cpu_millicores, attrs);
                self.memory_idle.record(slice.memory_bytes, attrs);
                self.workers_idle.record(slice.idle_workers, attrs);
            }
        }
    }
}

fn count(len: usize) -> u64 {
    u64::try_from(len).unwrap_or(u64::MAX)
}

#[cfg(test)]
pub(crate) mod probe {
    //! In-memory reader for the metrics of one test meter.

    use std::collections::BTreeMap;
    use std::future;
    use std::sync::Arc;
    use std::time::Duration;

    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry_sdk::error::OTelSdkResult;
    use opentelemetry_sdk::metrics::data::{
        AggregatedMetrics, MetricData, ResourceMetrics, ScopeMetrics,
    };
    use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
    use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};
    use parking_lot::Mutex;

    use super::QueueMetrics;

    type Labels = BTreeMap<String, String>;

    /// Waits recorded since the probe was created.
    #[derive(Debug, Default, PartialEq)]
    pub(crate) struct Waits {
        pub(crate) count: u64,
        pub(crate) sum: f64,
    }

    #[derive(Default)]
    struct Samples {
        gauges: BTreeMap<(String, Labels), u64>,
        waits: BTreeMap<(String, Labels), Waits>,
    }

    #[derive(Clone, Default)]
    struct Exporter(Arc<Mutex<Samples>>);

    impl PushMetricExporter for Exporter {
        fn export(&self, metrics: &ResourceMetrics) -> impl Future<Output = OTelSdkResult> + Send {
            let mut samples = self.0.lock();
            for metric in metrics.scope_metrics().flat_map(ScopeMetrics::metrics) {
                let name = metric.name().to_owned();
                match metric.data() {
                    AggregatedMetrics::U64(MetricData::Gauge(gauge)) => {
                        for point in gauge.data_points() {
                            samples
                                .gauges
                                .insert((name.clone(), labels(point.attributes())), point.value());
                        }
                    }
                    AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
                        for point in histogram.data_points() {
                            let waits = samples
                                .waits
                                .entry((name.clone(), labels(point.attributes())))
                                .or_default();
                            waits.count += point.count();
                            waits.sum += point.sum();
                        }
                    }
                    _ => {}
                }
            }
            future::ready(Ok(()))
        }

        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }

        fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
            Ok(())
        }

        fn temporality(&self) -> Temporality {
            Temporality::Delta
        }
    }

    fn labels<'a>(attributes: impl Iterator<Item = &'a opentelemetry::KeyValue>) -> Labels {
        attributes
            .map(|attr| (attr.key.to_string(), attr.value.to_string()))
            .collect()
    }

    fn key(name: &str, labels: &[(&str, &str)]) -> (String, Labels) {
        (
            name.to_owned(),
            labels
                .iter()
                .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                .collect(),
        )
    }

    pub(crate) struct Probe {
        samples: Arc<Mutex<Samples>>,
        provider: SdkMeterProvider,
    }

    impl Probe {
        /// A probe and the instruments it reads.
        pub(crate) fn new<'a>(fleets: impl IntoIterator<Item = &'a str>) -> (Self, QueueMetrics) {
            let exporter = Exporter::default();
            let provider = SdkMeterProvider::builder()
                .with_reader(
                    PeriodicReader::builder(exporter.clone())
                        .with_interval(Duration::from_hours(1))
                        .build(),
                )
                .build();
            let metrics = QueueMetrics::new(&provider.meter("gang.scheduler.test"), fleets);
            let probe = Self {
                samples: exporter.0,
                provider,
            };
            (probe, metrics)
        }

        fn flush(&self) -> parking_lot::MutexGuard<'_, Samples> {
            self.provider.force_flush().expect("metrics flushed");
            self.samples.lock()
        }

        /// The latest value of a gauge series, if it was ever recorded.
        pub(crate) fn gauge(&self, name: &str, labels: &[(&str, &str)]) -> Option<u64> {
            self.flush().gauges.get(&key(name, labels)).copied()
        }

        /// Everything recorded to a histogram series since the previous call.
        pub(crate) fn waits(&self, name: &str, labels: &[(&str, &str)]) -> Option<Waits> {
            self.flush().waits.remove(&key(name, labels))
        }
    }
}

#[cfg(test)]
mod emf {
    //! The queue series as the production EMF exporter renders them.

    use std::io::{self, Write};
    use std::sync::Arc;
    use std::time::Duration;

    use gang_aws::EmfExporter;
    use gang_scheduler::PriorityTier;
    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
    use parking_lot::Mutex;
    use serde_json::{Value, json};

    use super::QueueMetrics;

    #[derive(Clone, Default)]
    struct Lines(Arc<Mutex<Vec<u8>>>);

    impl Write for Lines {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn queue_and_cpu_series_are_valid_fleet_and_tier_emf() {
        let lines = Lines::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(
                PeriodicReader::builder(EmfExporter::new("Gang/contract", lines.clone()))
                    .with_interval(Duration::from_hours(1))
                    .build(),
            )
            .build();
        let metrics = QueueMetrics::new(&provider.meter("gang.scheduler"), ["small"]);
        let labels = &metrics.labels[0];
        metrics.depth.record(0, &labels.tiers[0]);
        metrics.cpu_capacity.record(16_000, &labels.fleet);
        metrics.cpu_idle.record(6_000, &labels.idle[1]);
        metrics.memory_idle.record(4_294_967_296, &labels.idle[1]);
        metrics.workers_idle.record(1, &labels.idle[1]);
        for seconds in [0.25, 15.0, 20.0] {
            metrics.record_wait(0, PriorityTier::Gate, Duration::from_secs_f64(seconds));
        }
        provider.shutdown().expect("exported");

        let bytes = lines.0.lock();
        let records: Vec<Value> = std::str::from_utf8(&bytes)
            .expect("UTF-8 EMF records")
            .lines()
            .map(|line| serde_json::from_str(line).expect("one JSON EMF record per line"))
            .collect();
        assert!(
            records
                .iter()
                .all(|record| record.get("gang.metrics.export.dropped").is_none()),
            "the exporter dropped a queue or CPU series: {records:?}"
        );
        let find = |name: &str| {
            records
                .iter()
                .find(|record| record.get(name).is_some())
                .unwrap_or_else(|| panic!("no EMF record for {name}"))
        };
        let metric = |record: &Value| record["_aws"]["CloudWatchMetrics"][0].clone();

        let depth = find("gang.scheduler.queue.depth");
        assert_eq!(depth["aggregation"], "gauge");
        assert_eq!(depth["gang.scheduler.queue.depth"], 0, "zero is exported");
        assert_eq!(metric(depth)["Dimensions"], json!([["fleet", "tier"]]));
        assert_eq!(metric(depth)["Metrics"][0]["Unit"], "Count");

        let capacity = find("gang.scheduler.cpu.capacity");
        assert_eq!(metric(capacity)["Dimensions"], json!([["fleet"]]));
        assert_eq!(capacity["gang.scheduler.cpu.capacity"], 16_000);

        let cpu_idle = find("gang.scheduler.cpu.idle");
        assert_eq!(metric(cpu_idle)["Dimensions"], json!([["fleet", "kind"]]));
        assert_eq!(metric(cpu_idle)["Metrics"][0]["Unit"], "Count");
        assert_eq!(cpu_idle["kind"], "held");
        assert_eq!(cpu_idle["gang.scheduler.cpu.idle"], 6_000);

        let memory_idle = find("gang.scheduler.memory.idle");
        assert_eq!(
            metric(memory_idle)["Dimensions"],
            json!([["fleet", "kind"]])
        );
        assert_eq!(metric(memory_idle)["Metrics"][0]["Unit"], "Bytes");
        assert_eq!(memory_idle["kind"], "held");
        assert_eq!(memory_idle["gang.scheduler.memory.idle"], 4_294_967_296_u64);

        let workers_idle = find("gang.scheduler.workers.idle");
        assert_eq!(
            metric(workers_idle)["Dimensions"],
            json!([["fleet", "kind"]])
        );
        assert_eq!(metric(workers_idle)["Metrics"][0]["Unit"], "Count");
        assert_eq!(workers_idle["kind"], "held");
        assert_eq!(workers_idle["gang.scheduler.workers.idle"], 1);

        let wait = find("gang.scheduler.queue.wait");
        assert_eq!(wait["aggregation"], "histogram");
        assert_eq!(metric(wait)["Dimensions"], json!([["fleet", "tier"]]));
        assert_eq!(metric(wait)["Metrics"][0]["Unit"], "Seconds");
        assert_eq!(
            wait["gang.scheduler.queue.wait"],
            json!({
                "Values": [0.5, 20.0], "Counts": [1, 2],
                "Min": 0.25, "Max": 20.0, "Sum": 35.25, "Count": 3
            })
        );
        assert!(
            records
                .iter()
                .all(|record| record.get("gang.metrics.export.dropped").is_none()),
            "no series was dropped by the exporter"
        );
    }
}
