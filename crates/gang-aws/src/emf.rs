//! `CloudWatch` Embedded Metric Format over a newline-delimited log sink.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::io::{self, Write};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry::{KeyValue, Value};
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::metrics::Temporality;
use opentelemetry_sdk::metrics::data::{
    AggregatedMetrics, HistogramDataPoint, Metric, MetricData, ResourceMetrics,
};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::Number;

/// The only attribute keys exported as `CloudWatch` dimensions. Each names a bounded enumeration
/// or a configured fleet, so no dimension set grows per worker, instance or operation, and each
/// distinct value combination is one billed custom metric. Adding a key is a review decision
/// about its value set. Every other attribute is written as an EMF property: searchable in Logs
/// Insights, neither a dimension nor billed, and never a reason to drop its series.
const DIMENSIONS: &[&str] = &[
    "action", "class", "fleet", "helper", "kind", "outcome", "reason", "resource", "result",
    "role", "tier",
];
/// Top-level record keys the exporter writes itself. An attribute with one of these keys, or
/// with the metric's own name, is skipped so it cannot overwrite them; its series is kept.
const RESERVED: &[&str] = &["_aws", "aggregation", "overflow", "Timestamp"];
/// The EMF limit on dimensions in one metric directive.
const MAX_DIMENSIONS: usize = 30;
// Every declared key plus the SDK's `overflow` dimension fits one directive.
const _: () = assert!(DIMENSIONS.len() < MAX_DIMENSIONS);
const MAX_BUCKETS: usize = 100;

/// Exports Gang metrics as raw EMF log records without making AWS API calls.
pub struct EmfExporter<W> {
    namespace: String,
    output: Mutex<Output<W>>,
}

struct Output<W> {
    writer: Option<W>,
    warned: HashSet<String>,
    skipped: HashSet<String>,
    adjusted: HashSet<String>,
}

impl<W: Write + Send + 'static> EmfExporter<W> {
    /// Writes one complete JSON line per time series or histogram to `writer`.
    pub fn new(namespace: &str, writer: W) -> Self {
        Self {
            namespace: namespace.into(),
            output: Mutex::new(Output {
                writer: Some(writer),
                warned: HashSet::new(),
                skipped: HashSet::new(),
                adjusted: HashSet::new(),
            }),
        }
    }
}

impl<W: Write + Send + 'static> PushMetricExporter for EmfExporter<W> {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        let mut output = self.output.lock();
        let Output {
            writer,
            warned,
            skipped,
            adjusted,
        } = &mut *output;
        let mut batch = Batch {
            namespace: &self.namespace,
            writer: writer.as_mut().ok_or(OTelSdkError::AlreadyShutdown)?,
            warned,
            skipped,
            adjusted,
            line: Vec::new(),
            dropped: BTreeMap::new(),
        };
        for scope in metrics.scope_metrics() {
            for metric in scope.metrics() {
                let result = match metric.data() {
                    AggregatedMetrics::F64(data) => batch.metric(metric, data),
                    AggregatedMetrics::U64(data) => batch.metric(metric, data),
                    AggregatedMetrics::I64(data) => batch.metric(metric, data),
                };
                sdk_result(result)?;
            }
        }
        sdk_result(batch.finish())
    }

    fn force_flush(&self) -> OTelSdkResult {
        sdk_result(
            self.output
                .lock()
                .writer
                .as_mut()
                .ok_or(OTelSdkError::AlreadyShutdown)?
                .flush(),
        )
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        sdk_result(
            self.output
                .lock()
                .writer
                .take()
                .ok_or(OTelSdkError::AlreadyShutdown)?
                .flush(),
        )
    }

    /// Counters and histograms export per-interval deltas; gauges, up-down counters and
    /// observable counters export their current value every interval (`Delta` would clear
    /// a gauge after one export, so a value recorded only on change disappears).
    fn temporality(&self) -> Temporality {
        Temporality::LowMemory
    }
}

fn sdk_result(result: io::Result<()>) -> OTelSdkResult {
    result.map_err(|error| OTelSdkError::InternalFailure(error.to_string()))
}

#[derive(Serialize)]
struct Record<'a> {
    #[serde(rename = "_aws")]
    aws: Metadata<'a>,
    aggregation: Aggregation,
    #[serde(flatten)]
    dimensions: BTreeMap<&'a str, &'a str>,
    #[serde(flatten)]
    properties: BTreeMap<&'a str, Cow<'a, str>>,
    #[serde(flatten)]
    value: BTreeMap<&'a str, Sample>,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Metadata<'a> {
    timestamp: u128,
    cloud_watch_metrics: [Directive<'a>; 1],
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Directive<'a> {
    namespace: &'a str,
    dimensions: [Vec<&'a str>; 1],
    metrics: [Definition<'a>; 1],
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Definition<'a> {
    name: &'a str,
    unit: &'static str,
    storage_resolution: u8,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Aggregation {
    Counter,
    Gauge,
    Histogram,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Sample {
    Number(Number),
    Histogram(Buckets),
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct Buckets {
    values: Vec<Number>,
    counts: Vec<u64>,
    min: Number,
    max: Number,
    sum: Number,
    count: u64,
}

impl Buckets {
    fn from_point<T: Copy + Serialize>(point: &HistogramDataPoint<T>) -> Option<Self> {
        let min = number(point.min()?)?;
        let max = number(point.max()?)?;
        let lower = min.as_f64()?;
        let upper = max.as_f64()?;
        let sum = number(point.sum())?;
        let mut bounds = point.bounds();
        let mut values = Vec::new();
        let mut counts = Vec::new();
        for count in point.bucket_counts() {
            let bound = bounds.next();
            if count == 0 {
                continue;
            }
            if values.len() == MAX_BUCKETS {
                return None;
            }
            values.push(match bound {
                Some(bound) if bound.is_nan() => return None,
                Some(bound) if bound <= lower => min.clone(),
                Some(bound) if bound < upper => number(bound)?,
                _ => max.clone(),
            });
            counts.push(count);
        }
        Some(Self {
            values,
            counts,
            min,
            max,
            sum,
            count: point.count(),
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum DropReason {
    InvalidDimensions,
    InvalidValue,
    UnsupportedAggregation,
}

impl DropReason {
    fn label(self) -> &'static str {
        match self {
            Self::InvalidDimensions => "invalid_dimensions",
            Self::InvalidValue => "invalid_value",
            Self::UnsupportedAggregation => "unsupported_aggregation",
        }
    }
}

struct Batch<'a, W> {
    namespace: &'a str,
    writer: &'a mut W,
    warned: &'a mut HashSet<String>,
    skipped: &'a mut HashSet<String>,
    adjusted: &'a mut HashSet<String>,
    line: Vec<u8>,
    dropped: BTreeMap<DropReason, u64>,
}

impl<W: Write> Batch<'_, W> {
    fn metric<T: Copy + Serialize>(
        &mut self,
        metric: &Metric,
        data: &MetricData<T>,
    ) -> io::Result<()> {
        match data {
            MetricData::Gauge(data) => {
                for point in data.data_points() {
                    self.series(
                        metric,
                        data.time(),
                        point.attributes(),
                        Aggregation::Gauge,
                        number(point.value()).map(Sample::Number),
                    )?;
                }
            }
            MetricData::Sum(data) => {
                for point in data.data_points() {
                    let aggregation =
                        if data.is_monotonic() && data.temporality() == Temporality::Delta {
                            Aggregation::Counter
                        } else {
                            Aggregation::Gauge
                        };
                    self.series(
                        metric,
                        data.time(),
                        point.attributes(),
                        aggregation,
                        number(point.value()).map(Sample::Number),
                    )?;
                }
            }
            MetricData::Histogram(data) => {
                for point in data.data_points() {
                    self.series(
                        metric,
                        data.time(),
                        point.attributes(),
                        Aggregation::Histogram,
                        Buckets::from_point(point).map(Sample::Histogram),
                    )?;
                }
            }
            MetricData::ExponentialHistogram(data) => {
                for _ in data.data_points() {
                    self.drop_series(metric.name(), DropReason::UnsupportedAggregation);
                }
            }
        }
        Ok(())
    }

    fn drop_series(&mut self, name: &str, reason: DropReason) {
        *self.dropped.entry(reason).or_default() += 1;
        if !self.warned.contains(name) {
            self.warned.insert(name.into());
            tracing::warn!(
                metric = name,
                reason = reason.label(),
                "EMF rejected metric series"
            );
        }
    }

    fn series<'a>(
        &mut self,
        metric: &Metric,
        time: SystemTime,
        attributes: impl Iterator<Item = &'a KeyValue>,
        aggregation: Aggregation,
        value: Option<Sample>,
    ) -> io::Result<()> {
        let Some(identity) = series_identity(metric.name(), attributes) else {
            self.drop_series(metric.name(), DropReason::InvalidDimensions);
            return Ok(());
        };
        if identity.skipped_reserved && !self.skipped.contains(metric.name()) {
            self.skipped.insert(metric.name().into());
            tracing::warn!(
                metric = metric.name(),
                "EMF skipped attributes named like reserved record keys"
            );
        }
        if identity.adjusted_property && self.adjusted.insert(metric.name().into()) {
            tracing::warn!(
                metric = metric.name(),
                "EMF skipped empty and truncated oversized attribute properties"
            );
        }
        let Some(value) = value else {
            self.drop_series(metric.name(), DropReason::InvalidValue);
            return Ok(());
        };
        self.record(
            time,
            metric.name(),
            cloudwatch_unit(metric.unit()),
            identity,
            aggregation,
            value,
        )
    }

    fn record(
        &mut self,
        time: SystemTime,
        name: &str,
        unit: &'static str,
        identity: SeriesIdentity<'_>,
        aggregation: Aggregation,
        value: Sample,
    ) -> io::Result<()> {
        let record = Record {
            aws: Metadata {
                timestamp: time
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis(),
                cloud_watch_metrics: [Directive {
                    namespace: self.namespace,
                    dimensions: [identity.dimensions.keys().copied().collect()],
                    metrics: [Definition {
                        name,
                        unit,
                        storage_resolution: 1,
                    }],
                }],
            },
            aggregation,
            dimensions: identity.dimensions,
            properties: identity.properties,
            value: BTreeMap::from([(name, value)]),
        };
        self.line.clear();
        serde_json::to_writer(&mut self.line, &record)?;
        self.line.push(b'\n');
        self.writer.write_all(&self.line)
    }

    fn finish(mut self) -> io::Result<()> {
        let time = SystemTime::now();
        for (reason, count) in std::mem::take(&mut self.dropped) {
            self.record(
                time,
                "gang.metrics.export.dropped",
                "Count",
                SeriesIdentity {
                    dimensions: BTreeMap::from([("reason", reason.label())]),
                    ..SeriesIdentity::default()
                },
                Aggregation::Counter,
                Sample::Number(count.into()),
            )?;
        }
        self.writer.flush()
    }
}

fn number(value: impl Serialize) -> Option<Number> {
    let serde_json::Value::Number(number) = serde_json::to_value(value).ok()? else {
        return None;
    };
    number
        .as_f64()
        .filter(|value| value.abs() <= 2_f64.powi(360))?;
    Some(number)
}

fn cloudwatch_unit(unit: &str) -> &'static str {
    match unit {
        "By" => "Bytes",
        "ms" => "Milliseconds",
        "s" => "Seconds",
        "" => "Count",
        _ => "None",
    }
}

#[derive(Default)]
struct SeriesIdentity<'a> {
    dimensions: BTreeMap<&'a str, &'a str>,
    properties: BTreeMap<&'a str, Cow<'a, str>>,
    skipped_reserved: bool,
    adjusted_property: bool,
}

/// Splits a series' attributes into declared dimensions and properties. Returns `None` when a
/// dimension value is not bounded text, since it cannot be keyed. A property never invalidates
/// the series: an empty one is skipped and an oversized one is truncated.
fn series_identity<'a>(
    metric: &str,
    attributes: impl Iterator<Item = &'a KeyValue>,
) -> Option<SeriesIdentity<'a>> {
    let mut identity = SeriesIdentity::default();
    for attr in attributes {
        let key = attr.key.as_str();
        if key == "otel.metric.overflow" && matches!(attr.value, Value::Bool(true)) {
            identity.dimensions.insert("overflow", "true");
        } else if RESERVED.contains(&key) || key == metric {
            identity.skipped_reserved = true;
        } else if DIMENSIONS.contains(&key) {
            let Value::String(value) = &attr.value else {
                return None;
            };
            if !is_bounded_text(value.as_str()) {
                return None;
            }
            identity.dimensions.insert(key, value.as_str());
        } else {
            let value = attr.value.as_str();
            if value.trim().is_empty() {
                identity.adjusted_property = true;
            } else if value.len() > MAX_TEXT {
                identity.adjusted_property = true;
                let end = (0..=MAX_TEXT)
                    .rev()
                    .find(|&end| value.is_char_boundary(end))
                    .unwrap_or_default();
                identity
                    .properties
                    .insert(key, Cow::Owned(value[..end].to_owned()));
            } else {
                identity.properties.insert(key, value);
            }
        }
    }
    (identity.dimensions.len() <= MAX_DIMENSIONS).then_some(identity)
}

/// The longest dimension or property value, in bytes.
const MAX_TEXT: usize = 1024;

fn is_bounded_text(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= MAX_TEXT
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
    use serde_json::json;

    use super::*;

    const NAMESPACE: &str = "Gang/contract";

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

    fn provider(lines: &Lines) -> SdkMeterProvider {
        SdkMeterProvider::builder()
            .with_reader(
                PeriodicReader::builder(EmfExporter::new(NAMESPACE, lines.clone()))
                    .with_interval(Duration::from_hours(1))
                    .build(),
            )
            .build()
    }

    fn read_records(lines: &Lines) -> Vec<serde_json::Value> {
        let bytes = lines.0.lock();
        assert!(bytes.ends_with(b"\n"));
        std::str::from_utf8(&bytes)
            .expect("UTF-8 EMF records")
            .lines()
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()
            .expect("one JSON EMF record per line")
    }

    /// Fails loudly when the exporter rejected a series, so positive tests cannot pass by losing data.
    fn assert_no_drops(records: &[serde_json::Value]) {
        let dropped: Vec<_> = records
            .iter()
            .filter(|record| record.get("gang.metrics.export.dropped").is_some())
            .collect();
        assert!(dropped.is_empty(), "EMF dropped series: {dropped:?}");
    }

    fn dimensions(record: &serde_json::Value) -> &serde_json::Value {
        &record["_aws"]["CloudWatchMetrics"][0]["Dimensions"]
    }

    #[test]
    fn declared_dimensions_are_not_reserved() {
        for key in DIMENSIONS {
            assert!(
                !RESERVED.contains(key),
                "dimension {key} is a reserved record key"
            );
        }
    }

    #[test]
    fn instance_is_a_log_property_independent_of_metric_name() {
        let lines = Lines::default();
        let provider = provider(&lines);
        provider
            .meter("gang.control")
            .u64_gauge("gang.test.instance_status")
            .build()
            .record(
                1,
                &[
                    KeyValue::new("fleet", "workers"),
                    KeyValue::new("reason", "drain_stalled"),
                    KeyValue::new("instance", "i-stalled"),
                ],
            );
        provider.force_flush().expect("exported");
        let records = read_records(&lines);
        assert_eq!(
            records[0]["_aws"]["CloudWatchMetrics"][0]["Dimensions"],
            json!([["fleet", "reason"]])
        );
        assert_eq!(records[0]["instance"], "i-stalled");
        assert_eq!(records[0]["gang.test.instance_status"], 1);
        assert_no_drops(&records);
    }

    #[test]
    fn sdk_counter_gauge_and_histogram_have_exact_emf_fields() {
        let lines = Lines::default();
        let provider = provider(&lines);
        let meter = provider.meter("gang.test");
        let counter = meter.u64_counter("gang.test.counter").build();
        counter.add(7, &[KeyValue::new("reason", "budget")]);
        counter.add(12, &[KeyValue::new("reason", " ")]);
        meter
            .f64_gauge("gang.test.gauge")
            .with_unit("s")
            .build()
            .record(1.25, &[]);
        let hist = meter
            .f64_histogram("gang.test.hist")
            .with_unit("ms")
            .with_boundaries(vec![1.0, 10.0])
            .build();
        let attributes = [
            KeyValue::new("class", "unary"),
            KeyValue::new("resource", "bytes"),
        ];
        hist.record(0.5, &attributes);
        hist.record(0.75, &attributes);
        hist.record(12.0, &attributes);
        provider.shutdown().expect("final export");

        let mut records = read_records(&lines);
        records.sort_by_key(|record| {
            record["_aws"]["CloudWatchMetrics"][0]["Metrics"][0]["Name"]
                .as_str()
                .expect("metric name")
                .to_owned()
        });
        for record in &mut records {
            assert!(
                record["_aws"]["Timestamp"]
                    .as_u64()
                    .is_some_and(|time| time > 0)
            );
            record["_aws"]["Timestamp"] = json!(0);
        }
        assert_eq!(
            records,
            [
                json!({"_aws": {"Timestamp": 0, "CloudWatchMetrics": [{
                "Namespace": NAMESPACE, "Dimensions": [["reason"]], "Metrics": [
                    {"Name": "gang.metrics.export.dropped", "Unit": "Count", "StorageResolution": 1}
                ]
            }]}, "aggregation": "counter", "reason": "invalid_dimensions", "gang.metrics.export.dropped": 1}),
                json!({"_aws": {"Timestamp": 0, "CloudWatchMetrics": [{
                "Namespace": NAMESPACE, "Dimensions": [["reason"]], "Metrics": [
                    {"Name": "gang.test.counter", "Unit": "Count", "StorageResolution": 1}
                ]
            }]}, "aggregation": "counter", "reason": "budget", "gang.test.counter": 7}),
                json!({"_aws": {"Timestamp": 0, "CloudWatchMetrics": [{
                "Namespace": NAMESPACE, "Dimensions": [[]], "Metrics": [
                    {"Name": "gang.test.gauge", "Unit": "Seconds", "StorageResolution": 1}
                ]
            }]}, "aggregation": "gauge", "gang.test.gauge": 1.25}),
                json!({"_aws": {"Timestamp": 0, "CloudWatchMetrics": [{
                    "Namespace": NAMESPACE, "Dimensions": [["class", "resource"]], "Metrics": [
                            {"Name": "gang.test.hist", "Unit": "Milliseconds", "StorageResolution": 1}
                        ]
                }]}, "aggregation": "histogram", "class": "unary", "resource": "bytes", "gang.test.hist": {
                        "Values": [1.0, 12.0], "Counts": [2, 1], "Min": 0.5, "Max": 12.0,
                        "Sum": 13.25, "Count": 3
                    }}),
            ]
        );
    }

    #[test]
    fn histogram_bucket_representative_stays_within_observed_range() {
        let lines = Lines::default();
        let provider = provider(&lines);
        let histogram = provider
            .meter("gang.test")
            .f64_histogram("gang.test.hist")
            .with_unit("ms")
            .with_boundaries(vec![10.0, 25.0])
            .build();
        histogram.record(12.0, &[]);
        histogram.record(12.0, &[]);
        provider.shutdown().unwrap();

        let records = read_records(&lines);
        assert_eq!(records.len(), 1);
        assert_no_drops(&records);
        assert_eq!(
            records[0]["gang.test.hist"],
            json!({
                "Values": [12.0], "Counts": [2], "Min": 12.0, "Max": 12.0,
                "Sum": 24.0, "Count": 2
            })
        );
    }

    #[test]
    fn scheduler_queue_and_cpu_series_are_valid_fleet_and_tier_emf() {
        let lines = Lines::default();
        let provider = provider(&lines);
        let meter = provider.meter("gang.scheduler");
        let labels = [
            KeyValue::new("fleet", "small"),
            KeyValue::new("tier", "gate"),
        ];
        meter
            .u64_gauge("gang.scheduler.queue.depth")
            .build()
            .record(0, &labels);
        meter
            .u64_gauge("gang.scheduler.cpu.capacity")
            .build()
            .record(16_000, &labels[..1]);
        let wait = meter
            .f64_histogram("gang.scheduler.queue.wait")
            .with_unit("s")
            .with_boundaries(vec![0.1, 0.5, 1., 2., 5., 10., 30., 60., 120., 300.])
            .build();
        wait.record(0.25, &labels);
        wait.record(15.0, &labels);
        wait.record(20.0, &labels);
        provider.shutdown().expect("exported");

        let mut records = read_records(&lines);
        records.sort_by_key(|record| record["aggregation"].as_str().map(str::to_owned));
        let metric = |record: &serde_json::Value| record["_aws"]["CloudWatchMetrics"][0].clone();
        let find = |name: &str| {
            records
                .iter()
                .find(|record| record.get(name).is_some())
                .unwrap_or_else(|| panic!("no EMF record for {name}"))
        };

        let depth = find("gang.scheduler.queue.depth");
        assert_eq!(depth["aggregation"], "gauge");
        assert_eq!(depth["gang.scheduler.queue.depth"], 0, "zero is exported");
        assert_eq!(metric(depth)["Dimensions"], json!([["fleet", "tier"]]));
        assert_eq!(metric(depth)["Metrics"][0]["Unit"], "Count");

        let capacity = find("gang.scheduler.cpu.capacity");
        assert_eq!(metric(capacity)["Dimensions"], json!([["fleet"]]));
        assert_eq!(capacity["gang.scheduler.cpu.capacity"], 16_000);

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
                .all(|record| record.get("gang.metrics.export.dropped").is_none())
        );
    }

    #[test]
    fn up_down_counter_reports_absolute_gauge_values() {
        let lines = Lines::default();
        let provider = provider(&lines);
        let counter = provider
            .meter("gang.test")
            .i64_up_down_counter("gang.test.queued")
            .build();
        counter.add(7, &[]);
        provider.force_flush().unwrap();
        counter.add(-3, &[]);
        provider.shutdown().unwrap();
        let records = read_records(&lines);
        assert_no_drops(&records);
        assert_eq!(records.len(), 2);
        for (record, count) in records.iter().zip([7, 4]) {
            assert_eq!(record["aggregation"], "gauge");
            assert_eq!(record["gang.test.queued"], count);
        }
    }

    #[test]
    fn gauge_recorded_once_is_reexported_with_its_last_value() {
        let lines = Lines::default();
        let provider = provider(&lines);
        provider
            .meter("gang.test")
            .u64_gauge("gang.test.startup")
            .build()
            .record(5, &[]);
        for _ in 0..3 {
            provider.force_flush().unwrap();
        }
        let records = read_records(&lines);
        assert_no_drops(&records);
        assert_eq!(records.len(), 3);
        for record in &records {
            assert_eq!(record["aggregation"], "gauge");
            assert_eq!(record["gang.test.startup"], 5);
        }
    }

    #[test]
    fn counter_exports_per_interval_deltas() {
        let lines = Lines::default();
        let provider = provider(&lines);
        let counter = provider
            .meter("gang.test")
            .u64_counter("gang.test.bytes")
            .build();
        counter.add(3, &[]);
        provider.force_flush().unwrap();
        counter.add(4, &[]);
        provider.force_flush().unwrap();
        provider.force_flush().unwrap();
        let records = read_records(&lines);
        assert_no_drops(&records);
        assert_eq!(records.len(), 2);
        for (record, value) in records.iter().zip([3, 4]) {
            assert_eq!(record["aggregation"], "counter");
            assert_eq!(record["gang.test.bytes"], value);
        }
    }

    #[test]
    fn histogram_exports_only_each_intervals_values() {
        let lines = Lines::default();
        let provider = provider(&lines);
        let histogram = provider
            .meter("gang.test")
            .f64_histogram("gang.test.latency")
            .with_boundaries(vec![10.0])
            .build();
        histogram.record(1.0, &[]);
        provider.force_flush().unwrap();
        histogram.record(20.0, &[]);
        provider.force_flush().unwrap();
        let records = read_records(&lines);
        assert_no_drops(&records);
        assert_eq!(records.len(), 2);
        assert_eq!(
            records[0]["gang.test.latency"],
            json!({"Values": [1.0], "Counts": [1], "Min": 1.0, "Max": 1.0, "Sum": 1.0, "Count": 1})
        );
        assert_eq!(
            records[1]["gang.test.latency"],
            json!({"Values": [20.0], "Counts": [1], "Min": 20.0, "Max": 20.0, "Sum": 20.0, "Count": 1})
        );
    }

    #[test]
    fn counter_with_reason_exports_each_intervals_refusals_per_reason() {
        let lines = Lines::default();
        let provider = provider(&lines);
        let refusals = provider
            .meter("gang.test")
            .u64_counter("gang.test.reservation_refusals")
            .build();
        refusals.add(1, &[KeyValue::new("reason", "oversized")]);
        refusals.add(1, &[KeyValue::new("reason", "oversized")]);
        provider.force_flush().unwrap();
        refusals.add(1, &[KeyValue::new("reason", "resident_full")]);
        provider.force_flush().unwrap();
        provider.force_flush().unwrap();
        let records = read_records(&lines);
        assert_no_drops(&records);
        assert_eq!(records.len(), 2);
        let expected = [("oversized", 2), ("resident_full", 1)];
        for (record, (reason, value)) in records.iter().zip(expected) {
            assert_eq!(record["aggregation"], "counter");
            assert_eq!(
                record["_aws"]["CloudWatchMetrics"][0]["Dimensions"],
                json!([["reason"]])
            );
            assert_eq!(record["reason"], reason);
            assert_eq!(record["gang.test.reservation_refusals"], value);
        }
    }

    #[test]
    fn sdk_cardinality_overflow_keeps_one_fixed_series() {
        let lines = Lines::default();
        let provider = provider(&lines);
        let counter = provider
            .meter("gang.test")
            .u64_counter("gang.test.series")
            .build();
        for index in 0..2100 {
            counter.add(1, &[KeyValue::new("fleet", format!("test-{index}"))]);
        }
        provider.shutdown().unwrap();
        let records = read_records(&lines);
        let mut overflow = records.iter().filter(|record| record["overflow"] == "true");
        let record = overflow.next().expect("SDK overflow series");
        assert!(overflow.next().is_none());
        assert_eq!(
            record["_aws"]["CloudWatchMetrics"][0]["Dimensions"],
            json!([["overflow"]])
        );
        assert!(record["gang.test.series"].as_u64().unwrap() > 1);
        assert!(
            records
                .iter()
                .all(|record| record.get("gang.metrics.export.dropped").is_none())
        );
    }

    #[test]
    fn label_kind_is_exported_as_a_dimension() {
        let lines = Lines::default();
        let provider = provider(&lines);
        provider
            .meter("gang.test")
            .u64_counter("gang.test.assignments")
            .build()
            .add(1, &[KeyValue::new("kind", "extra")]);
        provider.shutdown().unwrap();
        let records = read_records(&lines);
        assert_no_drops(&records);
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0]["_aws"]["CloudWatchMetrics"][0]["Dimensions"],
            json!([["kind"]])
        );
        assert_eq!(records[0]["kind"], "extra");
    }

    #[test]
    fn every_declared_key_is_a_dimension_and_nothing_is_dropped() {
        let lines = Lines::default();
        let provider = provider(&lines);
        let attributes: Vec<KeyValue> = DIMENSIONS
            .iter()
            .map(|key| KeyValue::new(*key, format!("{key}-value")))
            .collect();
        provider
            .meter("gang.test")
            .u64_counter("gang.test.declared")
            .build()
            .add(1, &attributes);
        provider.shutdown().unwrap();
        let records = read_records(&lines);
        assert_no_drops(&records);
        assert_eq!(records.len(), 1);
        assert_eq!(dimensions(&records[0]), &json!([DIMENSIONS]));
        for key in DIMENSIONS {
            assert_eq!(records[0][*key], format!("{key}-value"));
        }
    }

    #[test]
    fn undeclared_key_is_a_property_and_keeps_its_series() {
        let lines = Lines::default();
        let provider = provider(&lines);
        provider
            .meter("gang.test")
            .u64_counter("gang.test.custom")
            .build()
            .add(
                1,
                &[
                    KeyValue::new("reason", "budget"),
                    KeyValue::new("custom_key", "anything"),
                    KeyValue::new("attempt", 3_i64),
                ],
            );
        provider.shutdown().unwrap();
        let records = read_records(&lines);
        assert_no_drops(&records);
        assert_eq!(records.len(), 1);
        assert_eq!(dimensions(&records[0]), &json!([["reason"]]));
        assert_eq!(records[0]["custom_key"], "anything");
        assert_eq!(records[0]["attempt"], "3");
        assert_eq!(records[0]["gang.test.custom"], 1);
    }

    #[test]
    fn empty_property_is_skipped_and_oversized_property_is_truncated_on_a_char_boundary() {
        let lines = Lines::default();
        let provider = provider(&lines);
        // 1023 ASCII bytes then a two-byte character straddling the 1024-byte limit.
        let oversized = format!("{}é{}", "a".repeat(1023), "b".repeat(10));
        provider
            .meter("gang.test")
            .u64_counter("gang.test.custom")
            .build()
            .add(
                1,
                &[
                    KeyValue::new("reason", "budget"),
                    KeyValue::new("blank", " "),
                    KeyValue::new("long", oversized),
                    KeyValue::new("kept", "yes"),
                ],
            );
        provider.shutdown().unwrap();
        let records = read_records(&lines);
        assert_no_drops(&records);
        assert_eq!(records.len(), 1);
        assert_eq!(dimensions(&records[0]), &json!([["reason"]]));
        assert!(records[0].get("blank").is_none());
        assert_eq!(records[0]["long"], "a".repeat(1023));
        assert_eq!(records[0]["kept"], "yes");
        assert_eq!(records[0]["gang.test.custom"], 1);
    }

    #[test]
    fn identity_keys_are_properties_never_dimensions() {
        let identities = [
            "attempt",
            "build",
            "instance",
            "operation",
            "principal",
            "worker",
            "worker_id",
        ];
        let lines = Lines::default();
        let provider = provider(&lines);
        let mut attributes = vec![KeyValue::new("fleet", "workers")];
        attributes.extend(identities.map(|key| KeyValue::new(key, format!("{key}-1"))));
        provider
            .meter("gang.test")
            .u64_counter("gang.test.by_identity")
            .build()
            .add(1, &attributes);
        provider.shutdown().unwrap();
        let records = read_records(&lines);
        assert_no_drops(&records);
        assert_eq!(records.len(), 1);
        assert_eq!(dimensions(&records[0]), &json!([["fleet"]]));
        for key in identities {
            assert_eq!(records[0][key], format!("{key}-1"));
        }
        assert_eq!(records[0]["gang.test.by_identity"], 1);
    }

    #[test]
    fn reserved_keys_are_skipped_without_overwriting_the_record() {
        let lines = Lines::default();
        let provider = provider(&lines);
        provider
            .meter("gang.test")
            .u64_counter("gang.test.reserved")
            .build()
            .add(
                5,
                &[
                    KeyValue::new("reason", "budget"),
                    KeyValue::new("_aws", "forged"),
                    KeyValue::new("aggregation", "gauge"),
                    KeyValue::new("overflow", "true"),
                    KeyValue::new("Timestamp", "0"),
                    KeyValue::new("gang.test.reserved", "forged"),
                ],
            );
        provider.shutdown().unwrap();
        let records = read_records(&lines);
        assert_no_drops(&records);
        assert_eq!(records.len(), 1);
        let record = &records[0];
        assert_eq!(dimensions(record), &json!([["reason"]]));
        assert_eq!(record["aggregation"], "counter");
        assert_eq!(record["gang.test.reserved"], 5);
        assert!(
            record["_aws"]["Timestamp"]
                .as_u64()
                .is_some_and(|time| time > 0)
        );
        let mut keys: Vec<&str> = record
            .as_object()
            .expect("EMF record is an object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            ["_aws", "aggregation", "gang.test.reserved", "reason"]
        );
    }
}
