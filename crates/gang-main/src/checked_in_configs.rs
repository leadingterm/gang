//! Every checked-in `configs/*.toml` loads through the plugin set the `gang` binary composes, and
//! the plaintext and TLS files keep the transport their names promise. Each one also round-trips
//! through its rendered document, which is how `gang local up` writes the copy the server reads.
//! The test lives in the crate because the composed plugin set is crate-private. The files reach
//! it through the `test_env` that `crates/gang-main/BUILD.bazel` sets.

use std::error::Error;
use std::path::{Path, PathBuf};

use gang_config::{ClientSecretSource, Document, Transport, WorkerView};
use gang_types::ClientSecret;

use crate::config_file::LoadedConfig;
use crate::errors::MainError;
use crate::plugins::{IdentityProviderConfig, Plugins};

/// The runfiles variable that lists the checked-in config files, space separated.
const CONFIGS_VAR: &str = "GANG_CHECKED_IN_CONFIGS";

/// The one checked-in file that must run over plaintext.
const PLAINTEXT_CONFIG: &str = "gang.local.plaintext.toml";

/// The one checked-in file that must run with TLS terminated by Gang.
const TLS_CONFIG: &str = "gang.local.toml";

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
