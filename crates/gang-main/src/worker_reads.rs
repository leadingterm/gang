//! What `gang worker` reads from `gang.toml`, pinned three ways. The fleet projection a worker is
//! sent changes only with the keys of its own fleet that it reads; every `[[fleets]]` key and
//! `FleetPolicy` field is classified, so a new one fails to compile here until it is classified;
//! and the Terraform list of worker reads is pinned to the view.

use std::collections::BTreeSet;
use std::error::Error;

use gang_config::{Document, FleetPolicy, RawFleet, WorkerFleet, WorkerView};
use gang_types::FleetName;

use crate::checked_in_configs::aws_text;
use crate::plugins::{Plugins, SandboxKey};

/// Whether a configuration key is read by a worker, through its fleet projection or its view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    /// Some worker reads the key.
    Worker,
    /// Only the controller reads the key.
    Controller,
    /// A `[fleets.options]` table: its non-launch keys are worker reads.
    Options,
}

/// Classifies every field of a `[[fleets]]` entry. The pattern names every field, so a new field
/// fails to compile until it is listed here with its role.
fn classify_entry(raw: &RawFleet<SandboxKey>) -> Vec<(&'static str, Role)> {
    let RawFleet {
        name: _,
        isa: _,
        action_environment: _,
        instance_types: _,
        min_instances: _,
        max_instances: _,
        vcpus_per_instance: _,
        memory_per_instance: _,
        disk_per_instance: _,
        idle_timeout: _,
        max_drain_wait: _,
        boot_grace: _,
        sandbox: _,
        actions: _,
        options: _,
        scheduled_minimum: _,
    } = raw;
    vec![
        ("name", Role::Worker),
        ("isa", Role::Worker),
        ("action_environment", Role::Worker),
        ("instance_types", Role::Controller),
        ("min_instances", Role::Controller),
        ("max_instances", Role::Controller),
        ("vcpus_per_instance", Role::Worker),
        ("memory_per_instance", Role::Worker),
        ("disk_per_instance", Role::Worker),
        ("idle_timeout", Role::Controller),
        ("max_drain_wait", Role::Controller),
        ("boot_grace", Role::Controller),
        ("sandbox", Role::Worker),
        ("actions", Role::Worker),
        ("options", Role::Options),
        ("scheduled_minimum", Role::Controller),
    ]
}

/// Classifies every field of a fleet's policy. The pattern names every field, so a new field
/// fails to compile until it is listed here with its role.
fn classify_policy(policy: &FleetPolicy) -> Vec<(&'static str, Role)> {
    let FleetPolicy {
        name: _,
        isa: _,
        action_environment: _,
        instance_types: _,
        instances: _,
        vcpus_per_instance: _,
        memory_per_instance: _,
        disk_per_instance: _,
        idle_timeout: _,
        max_drain_wait: _,
        boot_grace: _,
        actions: _,
    } = policy;
    vec![
        ("name", Role::Worker),
        ("isa", Role::Worker),
        ("action_environment", Role::Worker),
        ("instance_types", Role::Controller),
        ("instances", Role::Controller),
        ("vcpus_per_instance", Role::Worker),
        ("memory_per_instance", Role::Worker),
        ("disk_per_instance", Role::Worker),
        ("idle_timeout", Role::Controller),
        ("max_drain_wait", Role::Controller),
        ("boot_grace", Role::Controller),
        ("actions", Role::Worker),
    ]
}

/// The fields of `classified` with `role`.
fn keys_with(classified: &[(&'static str, Role)], role: Role) -> BTreeSet<&'static str> {
    classified
        .iter()
        .filter(|(_, key_role)| *key_role == role)
        .map(|(key, _)| *key)
        .collect()
}

#[test]
fn fleet_entry_keys_are_classified() -> Result<(), Box<dyn Error>> {
    let document = Document::<Plugins>::parse(&aws_text()?)?;
    let entry = document
        .fleets
        .first()
        .ok_or("the aws config has a fleet")?;
    let classified = classify_entry(entry);
    let worker_keys = keys_with(&classified, Role::Worker);
    let view_keys: BTreeSet<&str> = WorkerFleet::<Plugins>::READS.iter().copied().collect();
    assert_eq!(
        worker_keys, view_keys,
        "WorkerFleet::READS must list exactly the entry keys that workers read"
    );
    Ok(())
}

#[test]
fn fleet_policy_fields_are_classified() -> Result<(), Box<dyn Error>> {
    let config = Document::<Plugins>::parse(&aws_text()?)?.resolve()?;
    let policy = config
        .fleets
        .policies()
        .first()
        .ok_or("the aws config has a fleet")?;
    let classified = classify_policy(policy);
    let worker_fields = keys_with(&classified, Role::Worker);
    let view_keys: BTreeSet<&str> = WorkerFleet::<Plugins>::READS
        .iter()
        .copied()
        .filter(|key| *key != "sandbox")
        .collect();
    assert_eq!(
        worker_fields, view_keys,
        "a worker reads a policy field exactly when WorkerFleet::READS lists its key"
    );
    Ok(())
}

/// The fixture for the projection tests: `configs/gang.aws.toml` with the default ISA set to
/// aarch64, so the first fleet may move to aarch64, and a `noop` sandbox section for the sandbox
/// edit. Its first fleet is `gang-worker-x86-64`, its second `gang-worker-aarch64`.
fn projection_base() -> Result<String, Box<dyn Error>> {
    let text = replace_once(
        &aws_text()?,
        "default_isa = \"x86-64\"",
        "default_isa = \"aarch64\"",
    )?;
    Ok(format!(
        "{text}\n[sandbox.noop]\nenvironment = \"{}\"\n",
        "0".repeat(64)
    ))
}

/// `text` with the first occurrence of `from` replaced by `to`; an absent `from` is an error, so
/// an edit cannot silently do nothing.
fn replace_once(text: &str, from: &str, to: &str) -> Result<String, Box<dyn Error>> {
    if !text.contains(from) {
        return Err(format!("the fixture has no `{from}` to edit").into());
    }
    Ok(text.replacen(from, to, 1))
}

/// Edits to the first fleet that change only keys a worker does not read.
const CONTROLLER_EDITS: &[(&str, &str)] = &[
    ("max_instances = 4", "max_instances = 6"),
    ("min_instances = 0", "min_instances = 1"),
    ("idle_timeout = \"10m\"", "idle_timeout = \"20m\""),
    ("max_drain_wait = \"25m\"", "max_drain_wait = \"30m\""),
    ("boot_grace = \"10m\"", "boot_grace = \"15m\""),
    (
        "\n[fleets.options]",
        "\n[[fleets.scheduled_minimum]]\ninstances = 2\n\
         days = [\"mon\", \"tue\", \"wed\", \"thu\", \"fri\"]\nstart = \"08:00\"\n\
         end = \"19:00\"\ntime_zone = \"Europe/Paris\"\n\n[fleets.options]",
    ),
    (
        "capacity = \"spot\"",
        "capacity = \"spot\"\n\n[fleets.options.fallback]\nretry_spot_after = \"5m\"",
    ),
];

/// Edits to the first fleet that change a key a worker reads.
const WORKER_EDITS: &[(&str, &str)] = &[
    ("\nisa = \"x86-64\"", "\nisa = \"aarch64\""),
    ("vcpus_per_instance = 15", "vcpus_per_instance = 8"),
    (
        "memory_per_instance = \"65536MiB\"",
        "memory_per_instance = \"32768MiB\"",
    ),
    (
        "disk_per_instance = \"200GiB\"",
        "disk_per_instance = \"100GiB\"",
    ),
    ("sandbox = \"bwrap\"", "sandbox = \"noop\""),
    (
        "\n[fleets.options]",
        "\n[fleets.actions.resources]\nmemory = \"8GiB\"\n\n[fleets.options]",
    ),
    ("capacity = \"spot\"", "capacity = \"on-demand\""),
    (
        "capacity = \"spot\"",
        "capacity = \"spot\"\nmachine_class = \"gpu\"",
    ),
];

/// The Debug rendering of the worker's projection of each named fleet, from `text`.
fn projections(text: &str, names: [&FleetName; 2]) -> Result<[String; 2], Box<dyn Error>> {
    let config = Document::<Plugins>::parse(text)?.resolve()?;
    let fleets = config.fleets.worker_fleets();
    let mut rendered = Vec::with_capacity(names.len());
    for name in names {
        let fleet = fleets
            .by_name(name)
            .ok_or_else(|| format!("the fixture has no fleet `{name}`"))?;
        rendered.push(format!("{fleet:#?}"));
    }
    let [first, second]: [String; 2] = rendered
        .try_into()
        .map_err(|_| "two fleets were requested")?;
    Ok([first, second])
}

#[test]
fn a_fleet_projection_moves_with_its_own_worker_keys() -> Result<(), Box<dyn Error>> {
    let base = projection_base()?;
    let first = FleetName::try_new("gang-worker-x86-64")?;
    let second = FleetName::try_new("gang-worker-aarch64")?;
    let names = [&first, &second];
    let [before_first, before_second] = projections(&base, names)?;
    for (from, to) in CONTROLLER_EDITS {
        let edited = replace_once(&base, from, to)?;
        let [after_first, after_second] = projections(&edited, names)?;
        assert_eq!(
            after_first, before_first,
            "`{from}` is not worker-read: fleet A's projection must not change"
        );
        assert_eq!(
            after_second, before_second,
            "`{from}` changes fleet B, which it does not edit"
        );
    }
    for (from, to) in WORKER_EDITS {
        let edited = replace_once(&base, from, to)?;
        let [after_first, after_second] = projections(&edited, names)?;
        assert_ne!(
            after_first, before_first,
            "`{from}` is worker-read: fleet A's projection must change"
        );
        assert_eq!(
            after_second, before_second,
            "`{from}` changes fleet A, so fleet B's projection must not change"
        );
    }
    Ok(())
}

#[test]
fn config_readers_json_pins_the_worker_view() -> Result<(), Box<dyn Error>> {
    let actual: serde_json::Value = serde_json::from_str(include_str!(
        "../../../infra/terraform/modules/deployment/config-readers.json"
    ))?;
    let mut worker_reads = WorkerView::<Plugins>::reads();
    for (_, options) in Plugins::provisioner_options() {
        worker_reads.extend(
            options
                .iter()
                .filter(|option| !option.launch)
                .map(|option| format!("fleets.options.{}", option.key)),
        );
    }
    worker_reads.sort_unstable();
    let expected = serde_json::json!({
        "worker_reads": worker_reads,
        "worker_present": WorkerView::<Plugins>::present(),
    });
    assert_eq!(
        actual,
        expected,
        "config-readers.json must render the worker view:\n{}",
        serde_json::to_string_pretty(&expected)?
    );
    Ok(())
}

#[test]
fn reads_are_sorted_leaves_that_classification_decides() {
    let reads = WorkerView::<Plugins>::reads();
    let mut sorted = reads.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(reads, sorted, "reads() is sorted and deduplicated");
    for worker_read in [
        "provisioner.aws.region",
        "actions.timeout",
        "cache.s3.bucket",
        "limits.cgroup.cpu_period",
        "authentication.workers.mtls.provider",
    ] {
        assert!(
            reads.iter().any(|read| read == worker_read),
            "{worker_read} is read by a worker"
        );
    }
    for controller_only in [
        "provisioner.aws.mutation_deadline",
        "actions.max_job_retries",
        "cache.s3.tuning.small_blob_cache_bytes",
        "authentication.workers.mtls.certificate_ttl",
    ] {
        assert!(
            !reads.iter().any(|read| read == controller_only),
            "{controller_only} is read only by the controller"
        );
    }
    for whole_section in [
        "provisioner",
        "cache",
        "signer",
        "sandbox",
        "limits",
        "authentication.workers",
        "actions",
        "execution",
        "worker",
        "metrics",
    ] {
        assert!(
            !reads.iter().any(|read| read == whole_section),
            "{whole_section} is classified key by key, never read whole"
        );
    }
}

#[test]
fn selecting_a_worker_plugin_and_enabling_an_egress_table_are_reads() {
    let present = WorkerView::<Plugins>::present();
    let mut sorted = present.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(present, sorted, "present() is sorted and deduplicated");
    for table in [
        "provisioner.aws",
        "provisioner.local",
        "cache.s3",
        "cache.filesystem",
        "signer.kms",
        "signer.file",
        "sandbox.bwrap",
        "sandbox.noop",
        "limits.cgroup",
        "authentication.workers.mtls",
        "authentication.workers.none",
        "sandbox.bwrap.egress",
        "execution.egress",
    ] {
        assert!(present.iter().any(|path| path == table), "{table}");
    }
    for controller_domain in ["database", "identity", "authentication.clients"] {
        assert!(
            !present
                .iter()
                .any(|path| path.starts_with(controller_domain)),
            "{controller_domain} is read only by the controller"
        );
    }
    assert_eq!(present.len(), 13, "{present:?}");
}
