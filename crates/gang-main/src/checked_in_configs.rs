//! Every checked-in `configs/*.toml` loads through the plugin set the `gang` binary composes, and
//! the plaintext and TLS files keep the transport their names promise. Each one also round-trips
//! through its rendered document, which is how `gang local up` writes the copy the server reads.
//! The test lives in the crate because the composed plugin set is crate-private. The files reach
//! it through the `test_env` that `crates/gang-main/BUILD.bazel` sets.

use std::error::Error;
use std::path::{Path, PathBuf};

use gang_aws::{S3CacheConfig, S3Tuning};
use gang_config::{ClientSecretSource, Document, Transport, WorkerView};
use gang_types::{Bytes, ClientSecret, MemorySettings as _};

use crate::config_file::LoadedConfig;
use crate::errors::MainError;
use crate::plugins::{IdentityProviderConfig, Plugins};

/// The runfiles variable that lists the checked-in config files, space separated.
const CONFIGS_VAR: &str = "GANG_CHECKED_IN_CONFIGS";

/// The one checked-in file that must run over plaintext.
const PLAINTEXT_CONFIG: &str = "gang.local.plaintext.toml";

/// The one checked-in file that must run with TLS terminated by Gang.
const TLS_CONFIG: &str = "gang.local.toml";

/// The checked-in file the example deployment renders, `[actions]` section included.
const AWS_CONFIG: &str = "gang.aws.toml";

/// The runfiles variable naming the `[actions]` block that the deployment module renders for
/// its `cpu_and_headroom_settings_render_the_checked_in_actions_block` contract test.
const RENDERED_ACTIONS_VAR: &str = "GANG_RENDERED_ACTIONS";

/// Every checked-in config file, sorted.
fn checked_in_configs() -> Result<Vec<PathBuf>, Box<dyn Error>> {
    let listed = std::env::var(CONFIGS_VAR)
        .map_err(|_| format!("{CONFIGS_VAR} must be set by the Bazel test_env"))?;
    let root = std::env::current_dir()?;
    let mut paths: Vec<PathBuf> = listed
        .split_whitespace()
        .map(|raw| root.join(raw))
        .collect();
    paths.sort();
    Ok(paths)
}

/// The checked-in config file called `name`.
pub(crate) fn checked_in_config(name: &str) -> Result<PathBuf, Box<dyn Error>> {
    checked_in_configs()?
        .into_iter()
        .find(|path| file_name(path) == name)
        .ok_or_else(|| format!("no checked-in config is called {name}").into())
}

/// The file name of `path`, lossily converted; empty when it has none.
fn file_name(path: &Path) -> String {
    path.file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn secrets(document: &Document<Plugins>) -> Vec<(String, &ClientSecret)> {
    let mut secrets = Vec::new();
    for (name, provider) in &document.identity.providers {
        match provider {
            IdentityProviderConfig::Oidc(oidc) => {
                if let Some(secret) = oidc
                    .login
                    .as_ref()
                    .and_then(|login| login.client_secret.as_ref())
                {
                    secrets.push((
                        format!("identity.providers.{name}.oidc.login.client_secret"),
                        secret,
                    ));
                }
            }
        }
    }
    if let Some(login) = &document.dashboard.login
        && let ClientSecretSource::Inline(secret) = &login.client_secret
    {
        secrets.push(("dashboard.login.client_secret".to_owned(), secret));
    }
    secrets
}

fn secret_mismatches(original: &Document<Plugins>, reparsed: &Document<Plugins>) -> Vec<String> {
    let original = secrets(original);
    let reparsed = secrets(reparsed);
    let mut mismatches = Vec::new();
    for (path, secret) in &original {
        match reparsed.iter().find(|(other_path, _)| other_path == path) {
            Some((_, other)) if secret.matches(other.expose()) => {}
            _ => mismatches.push(path.clone()),
        }
    }
    for (path, _) in &reparsed {
        if !original.iter().any(|(other_path, _)| other_path == path) {
            mismatches.push(path.clone());
        }
    }
    mismatches
}

#[test]
fn checked_in_configs_are_present() -> Result<(), Box<dyn Error>> {
    let names: Vec<String> = checked_in_configs()?
        .iter()
        .map(|path| file_name(path))
        .collect();
    assert!(
        names.iter().any(|name| name == TLS_CONFIG)
            && names.iter().any(|name| name == PLAINTEXT_CONFIG),
        "the checked-in configs are missing: {names:?}"
    );
    Ok(())
}

#[test]
fn checked_in_configs_load_through_the_composed_plugins() -> Result<(), Box<dyn Error>> {
    let mut failures = Vec::new();
    for path in checked_in_configs()? {
        let loaded = match LoadedConfig::load(&path) {
            Ok(loaded) => loaded,
            Err(error) => {
                failures.push(format!("{}: {error}", path.display()));
                continue;
            }
        };
        let is_tls = matches!(loaded.config.server.transport, Transport::Tls { .. });
        let name = file_name(&path);
        if name == PLAINTEXT_CONFIG && is_tls {
            failures.push(format!(
                "{}: expected a plaintext transport",
                path.display()
            ));
        }
        if name == TLS_CONFIG && !is_tls {
            failures.push(format!("{}: expected a tls transport", path.display()));
        }
    }
    assert!(
        failures.is_empty(),
        "checked-in configs that do not load:\n{}",
        failures.join("\n")
    );
    Ok(())
}

#[test]
fn aws_mutation_deadline_must_fit_between_renewal_and_lapse() -> Result<(), Box<dyn Error>> {
    let original = checked_in_configs()?
        .into_iter()
        .find(|path| file_name(path) == "gang.aws.toml")
        .ok_or("missing AWS config")?;
    let loaded = LoadedConfig::load(&original)?;
    let mut document = Document::<Plugins>::parse(&std::fs::read_to_string(original)?)?;
    let crate::plugins::ProvisionerConfig::Aws(aws) = &mut document.provisioner else {
        return Err("expected AWS config".into());
    };
    let lease = &loaded.config.server.leadership;
    let budget = lease
        .ttl
        .get()
        .checked_sub(lease.clock_skew + lease.renew_interval.get())
        .ok_or("AWS lease settings leave no mutation budget")?;
    aws.mutation_deadline = gang_types::NonZeroDuration::try_new(budget)?;
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("gang.toml");
    std::fs::write(&path, document.to_toml()?)?;
    LoadedConfig::load(&path)?;

    let crate::plugins::ProvisionerConfig::Aws(aws) = &mut document.provisioner else {
        return Err("expected AWS config".into());
    };
    let deadline = budget + std::time::Duration::from_millis(1);
    aws.mutation_deadline = gang_types::NonZeroDuration::try_new(deadline)?;
    std::fs::write(&path, document.to_toml()?)?;
    assert!(
        matches!(LoadedConfig::load(&path), Err(MainError::ParseConfig {
        source: gang_config::ConfigError::FleetMutationExceedsLease { deadline: actual, budget: available },
        ..
    }) if actual == deadline && available == budget)
    );
    Ok(())
}

/// Whether the dot-separated `path` names a key in `node`. An array (the `[[fleets]]` entries)
/// matches when one of its elements has the rest of the path.
fn has_path(node: &serde_json::Value, path: &str) -> bool {
    if let serde_json::Value::Array(items) = node {
        return items.iter().any(|item| has_path(item, path));
    }
    let (head, rest) = match path.split_once('.') {
        Some((head, rest)) => (head, Some(rest)),
        None => (path, None),
    };
    match (node.get(head), rest) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(child), Some(rest)) => has_path(child, rest),
    }
}

#[test]
fn worker_reads_are_unique_paths() {
    let reads = WorkerView::<Plugins>::reads();
    let mut sorted = reads.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(
        sorted.len(),
        reads.len(),
        "duplicate worker reads in {reads:?}"
    );
}

/// The sections whose keys `WorkerReads` classifies: a read under them is checked by the parser.
const CLASSIFIED_SECTIONS: &[&str] = &[
    "actions",
    "execution",
    "worker",
    "metrics",
    "provisioner",
    "cache",
    "signer",
    "sandbox",
    "limits",
    "authentication.workers",
];

/// The sections with exactly one plugin: a probe replaces the selected plugin.
const ONE_PLUGIN_SECTIONS: &[&str] = &["provisioner", "cache", "signer"];

/// `base` with `path` set to a boolean, creating the tables on the way. A section with exactly one
/// plugin keeps only the probed plugin.
fn probed(base: &str, path: &str) -> Result<String, Box<dyn Error>> {
    let mut root: toml::Table = toml::from_str(base)?;
    let section = path.split('.').next().unwrap_or(path);
    if ONE_PLUGIN_SECTIONS.contains(&section) {
        root.remove(section);
    }
    if path.starts_with("authentication.workers.")
        && let Some(toml::Value::Table(authentication)) = root.get_mut("authentication")
    {
        authentication.remove("workers");
    }
    let mut keys: Vec<&str> = path.split('.').collect();
    let leaf = keys.pop().ok_or("a read names a key")?;
    let mut table = &mut root;
    for key in keys {
        let entry = table
            .entry(key)
            .or_insert_with(|| toml::Value::Table(toml::Table::new()));
        if !entry.is_table() {
            *entry = toml::Value::Table(toml::Table::new());
        }
        let toml::Value::Table(next) = entry else {
            return Err("the probe walks tables".into());
        };
        table = next;
    }
    table.insert(leaf.to_owned(), toml::Value::Boolean(true));
    Ok(toml::to_string(&root)?)
}

/// The reads that name no key of the configuration. A read under a classified section is a key
/// when the parser, given a boolean there, fails on its type and not on an unknown field; any
/// other read must be in a rendered checked-in config.
fn unknown_reads(
    reads: &[String],
    base: &str,
    documents: &[serde_json::Value],
) -> Result<Vec<String>, Box<dyn Error>> {
    let mut unknown = Vec::new();
    for read in reads {
        let classified = CLASSIFIED_SECTIONS.iter().any(|section| {
            read.strip_prefix(section)
                .is_some_and(|rest| rest.starts_with('.'))
        });
        let real = if classified {
            match Document::<Plugins>::parse(&probed(base, read)?) {
                Ok(_) => true,
                Err(error) => !gang_types::error_chain(&error)
                    .to_string()
                    .contains("unknown field"),
            }
        } else {
            documents.iter().any(|document| has_path(document, read))
        };
        if !real {
            unknown.push(read.clone());
        }
    }
    Ok(unknown)
}

fn rendered_documents() -> Result<Vec<serde_json::Value>, Box<dyn Error>> {
    let mut documents = Vec::new();
    for path in checked_in_configs()? {
        let document = Document::<Plugins>::parse(&std::fs::read_to_string(&path)?)?;
        documents.push(serde_json::to_value(&document)?);
    }
    Ok(documents)
}

#[test]
fn worker_reads_name_keys_of_the_configuration() -> Result<(), Box<dyn Error>> {
    let unknown = unknown_reads(
        &WorkerView::<Plugins>::reads(),
        &aws_text()?,
        &rendered_documents()?,
    )?;
    assert!(
        unknown.is_empty(),
        "worker reads that are no key of the configuration: {unknown:?}"
    );
    Ok(())
}

#[test]
fn a_mistyped_worker_read_is_unknown() -> Result<(), Box<dyn Error>> {
    let reads: Vec<String> = [
        "provisioner.aws.regoin",
        "actions.cpu.headroom_percnt",
        "limits.cgroup.max_pidz",
        "sandbox.bwrap.egress.progam",
        "worker.vfs.max_lease",
        "fleets.isaa",
        "provisioner.aws.region",
        "actions.cpu.headroom_percent",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let unknown = unknown_reads(&reads, &aws_text()?, &rendered_documents()?)?;
    assert_eq!(
        unknown,
        [
            "provisioner.aws.regoin",
            "actions.cpu.headroom_percnt",
            "limits.cgroup.max_pidz",
            "sandbox.bwrap.egress.progam",
            "worker.vfs.max_lease",
            "fleets.isaa",
        ]
    );
    Ok(())
}

/// The text of `configs/gang.aws.toml`.
pub(crate) fn aws_text() -> Result<String, Box<dyn Error>> {
    let path = checked_in_configs()?
        .into_iter()
        .find(|path| file_name(path) == "gang.aws.toml")
        .ok_or("missing AWS config")?;
    Ok(std::fs::read_to_string(path)?)
}

/// The Debug rendering of the worker view that `text` loads to.
fn worker_view_debug(text: &str) -> Result<String, Box<dyn Error>> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("gang.toml");
    std::fs::write(&path, text)?;
    let loaded = LoadedConfig::load(&path)?;
    Ok(format!("{:#?}", loaded.config.into_worker_view()))
}

#[test]
fn controller_only_changes_leave_the_worker_view_unchanged() -> Result<(), Box<dyn Error>> {
    let base = aws_text()?;
    let controller_only = base.replace("poll_interval = \"2s\"", "poll_interval = \"3s\"")
        + "\n[server.cache_admission]\nmax_unary_rpcs = 1024\n"
        + "\n[server.leadership]\nrenew_interval = \"1s\"\n"
        + "\n[scaling]\nmax_cordons = 8\n"
        + "\n[dashboard]\ndetail_interval = \"30s\"\n";
    assert!(
        controller_only.contains("poll_interval = \"3s\""),
        "the poll_interval perturbation must apply"
    );
    let original = worker_view_debug(&base)?;
    assert_eq!(
        worker_view_debug(&controller_only)?,
        original,
        "a controller-only change must not change what a worker reads"
    );
    let worker_changed = base + "\n[worker]\nenrollment_request_timeout = \"23s\"\n";
    assert_ne!(
        worker_view_debug(&worker_changed)?,
        original,
        "a [worker] change must reach the worker view"
    );
    Ok(())
}

#[test]
fn aws_controller_only_sections_are_an_explicit_set() -> Result<(), Box<dyn Error>> {
    let path = checked_in_configs()?
        .into_iter()
        .find(|path| file_name(path) == "gang.aws.toml")
        .ok_or("missing AWS config")?;
    let document = Document::<Plugins>::parse(&std::fs::read_to_string(path)?)?;
    let rendered = serde_json::to_value(&document)?;
    let reads = WorkerView::<Plugins>::reads();
    let covers = |section: &str| {
        reads
            .iter()
            .any(|read| read == section || read.starts_with(&format!("{section}.")))
    };
    let uncovered: std::collections::BTreeSet<&str> = rendered
        .as_object()
        .ok_or("a configuration renders as a table")?
        .keys()
        .map(String::as_str)
        .filter(|section| !covers(section))
        .collect();
    let expected = [
        "builds",
        "client_action_timeout",
        "dashboard",
        "database",
        "default_isa",
        "health_listen",
        "identity",
        "listen",
        "poll_interval",
        "scaling",
        "worker_listen",
    ]
    .into_iter()
    .collect();
    assert_eq!(
        uncovered, expected,
        "a new top-level key must decide whether workers read it"
    );
    for controller_only in ["authentication.clients", "server.http2"] {
        assert!(
            has_path(&rendered, controller_only)
                && !reads.iter().any(|read| read == controller_only),
            "{controller_only} must stay controller-only"
        );
    }
    Ok(())
}

#[test]
fn checked_in_configs_round_trip_through_the_document() -> Result<(), Box<dyn Error>> {
    for path in checked_in_configs()? {
        let text = std::fs::read_to_string(&path)?;
        let document = Document::<Plugins>::parse(&text)?;
        let rendered = document.to_toml()?;
        let reparsed = Document::<Plugins>::parse(&rendered)?;
        let mismatches = secret_mismatches(&document, &reparsed);
        assert!(mismatches.is_empty(), "{}: {mismatches:?}", path.display());
        assert_eq!(reparsed.to_toml()?, rendered, "{}", path.display());
    }
    Ok(())
}

#[test]
fn a_dropped_or_corrupted_secret_fails_the_round_trip() -> Result<(), Box<dyn Error>> {
    let path = checked_in_configs()?
        .into_iter()
        .find(|path| file_name(path) == "gang.aws.toml")
        .expect("gang.aws.toml is among the checked-in configs");
    let text = std::fs::read_to_string(path)?;
    let document = Document::<Plugins>::parse(&text)?;
    let secrets = secrets(&document);
    assert!(!secrets.is_empty(), "gang.aws.toml must contain a secret");
    let (secret_path, secret) = &secrets[0];
    let rendered = document.to_toml()?;
    let value = secret.expose();
    let replacement = if value.chars().all(|character| character == 'x') {
        "y".repeat(value.len())
    } else {
        "x".repeat(value.len())
    };
    let corrupted = rendered.replace(value, &replacement);
    let reparsed = Document::<Plugins>::parse(&corrupted)?;
    assert!(secret_mismatches(&document, &reparsed).contains(secret_path));

    let line = rendered
        .lines()
        .find(|line| line.trim_start().starts_with("client_secret =") && line.contains(value))
        .expect("the rendered document contains the secret line");
    let dropped = rendered.replace(line, "");
    let reparsed = Document::<Plugins>::parse(&dropped)?;
    assert!(secret_mismatches(&document, &reparsed).contains(secret_path));
    Ok(())
}

/// The deployment module refuses at plan time an `upload_buffer_bytes` the controller would refuse
/// at start, computing the largest upload from the constants in `memory.json`. That computation,
/// ported here from the module, must agree with the controller's for tunings across the range.
#[test]
fn terraform_computes_the_largest_upload_as_the_controller_does() -> Result<(), Box<dyn Error>> {
    let memory: serde_json::Value = serde_json::from_str(include_str!(
        "../../../infra/terraform/modules/deployment/memory.json"
    ))?;
    let limit = |key: &str| memory["upload"][key].as_u64().ok_or(format!("no {key}"));
    let module = |single_put_max: u64,
                  concurrency: u64,
                  small_blob_max: u64|
     -> Result<u64, Box<dyn Error>> {
        let chunk = limit("max_chunk_bytes")?;
        let entries = limit("max_manifest_bytes")? / limit("manifest_entry_bytes")?;
        let buckets = (entries * 8 / 7).next_power_of_two();
        let queued = concurrency + 1;
        let chunked = 2 * chunk
            + 2 * queued * chunk
            + queued * (chunk + chunk / 256 + limit("one_shot_zstd_context_bytes")?)
            + entries * limit("manifest_vec_entry_bytes")?
            + buckets * (limit("set_bucket_bytes")? + limit("map_bucket_bytes")?)
            + entries * limit("manifest_entry_bytes")?
            + 20;
        let unit = limit("unit_bytes")?;
        let whole = |bytes: u64| bytes.div_ceil(unit) * unit;
        let max_parts = limit("max_parts")?;
        let capped = single_put_max * max_parts;
        let compressed_part = whole(
            (capped + capped / 256)
                .div_ceil(max_parts)
                .max(single_put_max)
                .min(limit("max_part_bytes")?),
        );
        let plain_part = whole(single_put_max.min(limit("max_part_bytes")?));
        let list = whole(max_parts * limit("completed_part_bytes")?);
        let sampled = whole(single_put_max)
            + limit("stream_zstd_context_bytes")?
            + 2 * compressed_part
            + list;
        let multipart = 2 * plain_part + list;
        let bound = |len: u64| {
            len + len / 256
                + if len < 131_072 {
                    (131_072 - len) / 2048
                } else {
                    0
                }
        };
        let small = small_blob_max.min(single_put_max);
        let small_path = 2 * small + bound(small) + limit("one_shot_zstd_context_bytes")?;
        Ok(chunked.max(sampled).max(multipart).max(small_path))
    };
    let defaults = S3Tuning::default();
    assert_eq!(
        (
            memory["single_put_max"].as_u64(),
            memory["multipart_max_concurrent_uploads"].as_u64(),
            memory["small_blob_max_bytes"].as_u64(),
        ),
        (
            Some(defaults.single_put_max.as_u64()),
            Some(u64::from(defaults.multipart_max_concurrent_uploads.get())),
            Some(defaults.small_blob_max_bytes.get()),
        ),
        "memory.json must state the controller's defaults"
    );
    for (single_put_max, concurrency, small_blob_max) in [
        (5 << 20, 10, 256 << 10),
        ((5 << 20) + 1, 10, 256 << 10),
        (64 << 20, 1, 256 << 10),
        (5 << 20, 1, 0),
        (5 << 20, 64, 5 << 20),
        (16 << 20, 10, 100),
        (512 << 20, 4, 512 << 20),
        (1 << 30, 100, 1 << 30),
    ] {
        let tuning: S3Tuning = serde_json::from_value(serde_json::json!({
            "single_put_max": format!("{single_put_max}B"),
            "multipart_max_concurrent_uploads": concurrency,
            "upload_buffer_bytes": "1TiB",
            "small_blob_max_bytes": format!("{small_blob_max}B"),
        }))?;
        assert_eq!(
            tuning.minimum_upload_buffer_bytes(),
            module(single_put_max, concurrency, small_blob_max)?,
            "single_put_max {single_put_max}, concurrency {concurrency}, small {small_blob_max}"
        );
    }
    Ok(())
}

/// The deployment module's plan-time check of the controller task's memory reads `memory.json`.
/// It must state the Rust owner's defaults: the budgets the production example (`gang.aws.toml`)
/// declares at startup (the module renders none of them but the transport budget and, when it sets
/// them, the S3 cache's), the unbudgeted reserve, and the layout of the existence cache that turns
/// its entry count into bytes.
#[test]
fn terraform_memory_json_renders_the_declared_defaults() -> Result<(), Box<dyn Error>> {
    let loaded = LoadedConfig::load(&checked_in_config("gang.aws.toml")?)?;
    let declared = loaded.config.declared_memory();
    let s3 = |tuning: serde_json::Value| -> Result<S3CacheConfig, serde_json::Error> {
        serde_json::from_value(serde_json::json!({
            "region": "eu-north-1", "bucket": "example-gang-cache", "tuning": tuning,
        }))
    };
    let defaults = s3(serde_json::json!({}))?.tuning;
    assert_eq!(
        declared.plugins,
        s3(serde_json::json!({}))?.declared_memory(),
        "gang.aws.toml declares no controller-side memory besides the S3 cache"
    );
    // The existence cache costs `entries x node + buckets x bucket`: two entry counts with a known
    // bucket count give the layout.
    let bytes_with = |entries: u32| -> Result<u64, Box<dyn Error>> {
        let config = s3(serde_json::json!({
            "small_blob_cache_bytes": "0B", "small_blob_max_bytes": "0B",
            "upload_buffer_bytes": "160MiB", "existence_cache_entries": entries,
        }))?;
        Ok(config.declared_memory().get() - Bytes::mib(160).get())
    };
    let (one, four) = (bytes_with(1)?, bytes_with(4)?);
    // one = node + 4 buckets; four = 4 nodes + 8 buckets.
    let bucket = (4 * one - four) / 8;
    let node = one - 4 * bucket;
    let expected = serde_json::json!({
        "max_inflight_blob_bytes": declared.inflight_blobs.get(),
        "history_memory_budget": declared.history.get(),
        "retained_operations_memory_budget": declared.retained_operations.get(),
        "small_blob_cache_bytes": defaults.small_blob_cache_bytes.get(),
        "upload_buffer_bytes": defaults.upload_buffer_bytes.get().get(),
        "existence_cache_entries": defaults.existence_cache_entries.get(),
        "single_put_max": defaults.single_put_max.as_u64(),
        "multipart_max_concurrent_uploads": defaults.multipart_max_concurrent_uploads.get(),
        "small_blob_max_bytes": defaults.small_blob_max_bytes.get(),
        "existence_node_bytes": node,
        "existence_bucket_bytes": bucket,
        "unbudgeted_memory_reserve": loaded.config.server.unbudgeted_memory_reserve.as_u64(),
    });
    let mut rendered: serde_json::Value = serde_json::from_str(include_str!(
        "../../../infra/terraform/modules/deployment/memory.json"
    ))?;
    // The constants of the largest-upload computation are pinned by their own test.
    rendered
        .as_object_mut()
        .ok_or("memory.json is an object")?
        .remove("upload");
    assert_eq!(
        rendered, expected,
        "memory.json must render these constants"
    );
    Ok(())
}

/// The deployment module's plan-time check that every instance type can give its fleet's
/// `disk_per_instance` after the fast CAS's share reads `worker-defaults.json`, so the share has
/// one owner: the worker's own default.
#[test]
fn terraform_worker_defaults_json_renders_the_declared_defaults() -> Result<(), Box<dyn Error>> {
    let expected = serde_json::json!({
        "fast_cas_percent": gang_config::WorkerConfig::default().fast_cas_percent.get(),
    });
    let rendered: serde_json::Value = serde_json::from_str(include_str!(
        "../../../infra/terraform/modules/deployment/worker-defaults.json"
    ))?;
    assert_eq!(
        rendered, expected,
        "worker-defaults.json must render the worker's defaults"
    );
    Ok(())
}

#[test]
fn deployment_rendered_actions_load_with_their_values() -> Result<(), Box<dyn Error>> {
    let rendered = std::env::var(RENDERED_ACTIONS_VAR)
        .map_err(|_| format!("{RENDERED_ACTIONS_VAR} must be set by the Bazel test_env"))?;
    let actions = std::fs::read_to_string(std::env::current_dir()?.join(rendered))?;
    let aws_config = checked_in_configs()?
        .into_iter()
        .find(|path| file_name(path) == AWS_CONFIG)
        .ok_or("missing gang.aws.toml")?;
    let text = std::fs::read_to_string(aws_config)?;
    // The example deployment renders a bare `[actions]` section; with the tested settings the
    // module renders the block in its place, up to the same blank line before the next table.
    let bare_actions = "[actions]\n\n";
    assert_eq!(
        text.matches(bare_actions).count(),
        1,
        "{AWS_CONFIG} renders one bare [actions]"
    );
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("gang.toml");
    std::fs::write(&path, text.replacen(bare_actions, &actions, 1))?;

    let loaded = LoadedConfig::load(&path)?;
    let cpu = &loaded.config.actions.cpu;
    assert_eq!(
        (cpu.headroom_percent, cpu.max_reclaimed_cpu_ratio.get()),
        (20, 2)
    );
    let headroom = &loaded.config.actions.headroom;
    let seconds = |duration: gang_types::NonZeroDuration| duration.get().as_secs();
    assert_eq!(
        (
            seconds(headroom.wait),
            headroom.max_backfill_preemptions.get(),
            headroom.min_backfill_samples.get(),
            seconds(headroom.backfill_cleanup_grace),
            seconds(headroom.overdue_horizon),
        ),
        (45, 2, 8, 20, 90)
    );
    Ok(())
}
