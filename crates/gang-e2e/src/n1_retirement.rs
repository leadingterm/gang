//! Retirement across mixed releases, qualified in both directions through one scripted provider.
//!
//! A worker retires through the irreversible acknowledgment its release negotiates (ADR-67); the
//! controller has no other retirement path. The candidate controller must retire a published
//! N-1 worker (upgrade), and the published N-1 controller must retire a candidate worker
//! (rollback, or a handoff in progress).

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use gang_types::health::CLIENT_REROUTE_BOUND;

use crate::check::Check;
use crate::cluster::{adapt_fleet, adapt_local_plugins, adapt_server, copy_local_fields};
use crate::errors::{E2eError, Result};
use crate::gang_cli::GangCli;
use crate::issuer::{AUDIENCE, TestIssuer};
use crate::n1_fleet::{Fleet, KEPT, Mode, RETIRING};
use crate::process::Supervised;
use crate::settings::DeploymentInputs;
use crate::stack::Stack;
use crate::system::{Sandbox, Variant};
use crate::template::{Transport, template_error};
use crate::upgrade_fixture::ReleaseFixture;

const TIMEOUT: Duration = Duration::from_secs(45);
const RETIREMENT_TIMEOUT: Duration = CLIENT_REROUTE_BOUND.saturating_add(TIMEOUT);
const RETIREMENTS: &str = "gang.control.worker.retirements";
/// Counter of worker sessions a managed controller admitted without retirement negotiation.
const UNSUPPORTED: &str = "gang.control.worker.retirement_unsupported";

/// One of the two releases of the mixed fleet.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Release {
    /// The published N-1 release.
    Previous,
    /// The release under qualification.
    Candidate,
}

impl Release {
    const fn other(self) -> Self {
        match self {
            Self::Previous => Self::Candidate,
            Self::Candidate => Self::Previous,
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Previous => "published N-1",
            Self::Candidate => "candidate",
        }
    }
}

/// The `gang` binaries of the two releases.
#[derive(Clone, Copy)]
struct Binaries<'a> {
    previous: &'a Path,
    candidate: &'a Path,
}

impl<'a> Binaries<'a> {
    const fn of(self, release: Release) -> &'a Path {
        match release {
            Release::Previous => self.previous,
            Release::Candidate => self.candidate,
        }
    }
}

/// Requires exactly one acknowledged retirement and, when `controller` exports it, no worker
/// that cannot be retired.
///
/// The controller retires only workers that negotiated irreversible retirement, so a session
/// admitted without negotiation is a qualification failure on its own. The published release
/// predates the unsupported-session counter, so its absence proves nothing.
fn verify_retirement(log: &str, controller: Release) -> Result<()> {
    let acknowledged = metric(log, RETIREMENTS, "ack");
    if acknowledged != Some(1) {
        return Err(E2eError::system(format!(
            "the ack retirement counter is {acknowledged:?}, expected Some(1)"
        )));
    }
    if controller == Release::Candidate && log.contains(UNSUPPORTED) {
        return Err(E2eError::system(
            "a worker was admitted without retirement negotiation",
        ));
    }
    Ok(())
}

pub(crate) fn qualify(
    inputs: &DeploymentInputs,
    variant: &Variant,
    issuer: &TestIssuer,
) -> Result<Vec<Check>> {
    let previous = &inputs
        .upgrade
        .as_ref()
        .ok_or_else(|| E2eError::system("N-1 retirement requires the published pair"))?
        .previous;
    let fixture = ReleaseFixture::read(&previous.fixture)?;
    let binaries = Binaries {
        previous: &previous.binary,
        candidate: &inputs.gang,
    };
    let variant = Variant {
        sandbox: Sandbox::Bwrap,
        ..*variant
    };
    let cases = [Release::Candidate, Release::Previous]
        .into_iter()
        .flat_map(|controller| [Mode::ScaleIn, Mode::Replace].map(|mode| (controller, mode)));
    cases
        .map(|(controller, mode)| {
            let mut controller_inputs = inputs.clone();
            controller_inputs.gang = binaries.of(controller).to_path_buf();
            let stack = Stack::create(&controller_inputs, &variant, Transport::Tls, issuer)?;
            run(&stack, issuer, controller, binaries, &fixture, mode).map_err(|error| {
                E2eError::system(format!(
                    "{} controller, {} worker, {mode:?}: {}\nserver log: {}\nretiring worker log: {}\nreplacement log: {}",
                    controller.name(),
                    controller.other().name(),
                    gang_types::error_chain(&error),
                    log_tail(&stack.placement().server_log()),
                    log_tail(&stack.placement().root().join("retiring.log")),
                    log_tail(&stack.placement().root().join("replacement.log")),
                ))
            })
        })
        .collect()
}

/// Runs one retirement scenario: `controller` serves the fleet over the scripted provider and
/// retires a worker of the other release, beside a replacement of its own release in
/// [`Mode::Replace`].
fn run(
    stack: &Stack<'_>,
    issuer: &TestIssuer,
    controller: Release,
    binaries: Binaries<'_>,
    fixture: &ReleaseFixture,
    mode: Mode,
) -> Result<Check> {
    let retiring = controller.other();
    let path = stack.placement().config_file();
    let staged = fs::read_to_string(&path).map_err(E2eError::io("reading the staged config"))?;
    // The staged configuration is the candidate's; the published release reads its own shape.
    let worker_config = |release: Release| match release {
        Release::Previous => fixture.local_config.as_str(),
        Release::Candidate => staged.as_str(),
    };
    let mut config: toml::Table = match controller {
        Release::Candidate => toml::from_str(&staged).map_err(template_error)?,
        Release::Previous => previous_controller(&fixture.local_config, &staged)?,
    };
    let fleet = first_fleet(&mut config)?;
    let name = required_string(fleet, "name")?.to_owned();
    let isa = required_string(fleet, "isa")?.to_owned();
    let retiring_template = worker_template(worker_config(retiring), fleet)?;
    let replacement_template = worker_template(worker_config(controller), fleet)?;
    let cloud = Fleet::start(name.clone(), isa, mode, issuer)?;
    configure_controller(&mut config, issuer, mode)?;
    write_config(&path, &config)?;
    let mut server = stack.gang_cli().server();
    crate::cluster::configure_fake_aws(&mut server);
    let endpoint = format!("http://{}", cloud.address());
    server
        .env("AWS_ENDPOINT_URL", &endpoint)
        .env("AWS_EC2_METADATA_SERVICE_ENDPOINT", &endpoint)
        .env("GANG_LOG", "info,gang_engine::worker_service=debug");
    stack.start_server_command(server)?;

    let mut retiring_worker = spawn_worker(
        stack,
        binaries.of(retiring),
        &retiring_template,
        &cloud,
        &name,
        RETIRING,
        "retiring",
    )?;
    let mut replacement = if matches!(mode, Mode::Replace) {
        Some(spawn_worker(
            stack,
            binaries.of(controller),
            &replacement_template,
            &cloud,
            &name,
            KEPT,
            "replacement",
        )?)
    } else {
        None
    };
    let server_log = stack.placement().server_log();
    if matches!(mode, Mode::ScaleIn) {
        wait_for_pause(&server_log)?;
        cloud.converge_safety()?;
    }
    cloud.await_retirement(RETIREMENT_TIMEOUT)?;
    retiring_worker.wait_within(TIMEOUT, "provider-controlled retiring worker exit")?;
    if let Some(replacement) = &mut replacement
        && replacement.has_exited()?
    {
        return Err(E2eError::system("the replacement worker exited"));
    }
    stack.terminate_server(TIMEOUT)?;
    let log = fs::read_to_string(&server_log)
        .map_err(E2eError::io("reading exported retirement metrics"))?;
    verify_retirement(&log, controller)?;
    Ok(Check::passed(format!(
        "{} worker retired by the {} controller: {mode:?} settled over NativeV1, then provider tagged, detached and terminated exactly the admitted retiring member; desired={}, ack retirement metric=1",
        retiring.name(),
        controller.name(),
        mode.minimum(),
    )))
}

/// The published release's own local configuration, placed into the deployment `staged` describes.
///
/// The harness stages the candidate's configuration, which the published release need not parse;
/// only the deployment-specific values (addresses, state paths, signer, sandbox, identity) are
/// carried over, exactly as the rolling upgrade adapts the published controller.
fn previous_controller(local: &str, staged: &str) -> Result<toml::Table> {
    let local: toml::Value = toml::from_str(local).map_err(template_error)?;
    let staged: toml::Value = toml::from_str(staged).map_err(template_error)?;
    let mut document = local.clone();
    adapt_local_plugins(&mut document, &local, &staged)?;
    let root = document
        .as_table_mut()
        .ok_or_else(|| template_error("the published local configuration is not a table"))?;
    adapt_fleet(root, &local, &staged)?;
    adapt_server(root, &local, &staged)?;
    let fleet = first_fleet(root)?;
    let staged_fleet = staged
        .get("fleets")
        .and_then(toml::Value::as_array)
        .and_then(|fleets| fleets.first())
        .and_then(toml::Value::as_table)
        .ok_or_else(|| template_error("missing fleet in the staged configuration"))?;
    for key in ["name", "isa", "vcpus_per_instance", "memory_per_instance"] {
        if let Some(value) = staged_fleet.get(key) {
            fleet.insert(key.into(), value.clone());
        }
    }
    copy_local_fields(&mut document, &staged, &[], &["listen", "worker_listen"])?;
    copy_local_fields(&mut document, &staged, &["cache", "filesystem"], &["path"])?;
    copy_local_fields(&mut document, &staged, &["database", "sqlite"], &["path"])?;
    copy_local_fields(&mut document, &staged, &["server"], &["ca_pin"])?;
    let toml::Value::Table(mut table) = document else {
        return Err(template_error(
            "the published local configuration is not a table",
        ));
    };
    // Like the staged deployment, derive the endpoints from the placed listeners: the ports of
    // the published local configuration belong to no deployment of this run.
    table.remove("endpoint");
    table.remove("worker_endpoint");
    Ok(table)
}

fn wait_for_pause(path: &Path) -> Result<()> {
    let started = Instant::now();
    loop {
        let log = fs::read_to_string(path).map_err(E2eError::io("reading fleet pause metrics"))?;
        if metric(
            &log,
            "gang.control.fleet_mutation.pauses",
            "group_configuration",
        )
        .is_some()
        {
            return Ok(());
        }
        let Some(remaining) = TIMEOUT.checked_sub(started.elapsed()) else {
            return Err(E2eError::timeout(
                "the serving controller to pause fleet mutations",
                TIMEOUT,
            ));
        };
        std::thread::sleep(remaining.min(Duration::from_millis(100)));
    }
}

fn metric(log: &str, name: &str, reason: &str) -> Option<u64> {
    log.lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|value| value["reason"] == reason)
        .filter_map(|value| value[name].as_u64())
        .max()
}

fn configure_controller(config: &mut toml::Table, issuer: &TestIssuer, mode: Mode) -> Result<()> {
    let fleet = first_fleet(config)?;
    fleet.insert("min_instances".into(), i64::from(mode.minimum()).into());
    fleet.insert("max_instances".into(), 2_i64.into());
    let idle_timeout = match mode {
        Mode::ScaleIn => "1s",
        Mode::Replace => "1h",
    };
    fleet.insert("idle_timeout".into(), idle_timeout.into());
    fleet.insert(
        "options".into(),
        toml::Value::Table(toml::from_str("capacity = 'on-demand'").map_err(template_error)?),
    );
    config.insert("provisioner".into(), toml::from_str(
        "[aws]\nregion = 'us-east-1'\nscratch_mount_point = '/mnt/qualification'\nautoscaling_request_interval = '25ms'\nregistration_grace = '5m'",
    ).map_err(template_error)?);
    config.insert(
        "metrics".into(),
        toml::from_str("interval = '1s'").map_err(template_error)?,
    );
    let provider = at(config, &["authentication", "workers", "mtls"])?;
    let name = required_string(provider, "provider")?.to_owned();
    provider.insert("instance_identity".into(), "aws_ec2".into());
    let oidc = at(config, &["identity", "providers", &name, "oidc"])?;
    oidc.insert("issuer_url".into(), issuer.url().as_str().into());
    oidc.insert("audience".into(), AUDIENCE.into());
    Ok(())
}

fn worker_template(previous: &str, staged_fleet: &toml::Table) -> Result<String> {
    let mut config: toml::Table = toml::from_str(previous).map_err(template_error)?;
    let fleet = first_fleet(&mut config)?;
    for key in [
        "vcpus_per_instance",
        "memory_per_instance",
        "disk_per_instance",
    ] {
        let value = staged_fleet
            .get(key)
            .ok_or_else(|| template_error(format!("missing {key} in the staged fleet")))?;
        fleet.insert(key.into(), value.clone());
    }
    toml::to_string(&config).map_err(template_error)
}

fn spawn_worker(
    stack: &Stack<'_>,
    binary: &Path,
    template: &str,
    cloud: &Fleet,
    fleet_name: &str,
    instance: &str,
    label: &str,
) -> Result<Supervised> {
    let mut config: toml::Table = toml::from_str(template).map_err(template_error)?;
    let fleet = first_fleet(&mut config)?;
    fleet.insert("name".into(), fleet_name.into());
    let root = stack.placement().root();
    let local = at(&mut config, &["provisioner", "local"])?;
    let state = root.join(format!("{label}-local"));
    local.insert("state_dir".into(), state.display().to_string().into());
    local.insert(
        "mock_imds_listen".into(),
        cloud.address().to_string().into(),
    );
    let cache = at(&mut config, &["cache", "filesystem"])?;
    cache.insert(
        "path".into(),
        root.join(format!("{label}-cache"))
            .display()
            .to_string()
            .into(),
    );
    let server = at(&mut config, &["server"])?;
    server.insert("ca_pin".into(), stack.ca_pin()?.to_string().into());
    config.insert("endpoint".into(), stack.endpoint()?.as_str().into());
    config.insert(
        "worker_endpoint".into(),
        format!("grpcs://{}", stack.worker_endpoint()?).into(),
    );
    let config_path = root.join(format!("{label}.toml"));
    write_config(&config_path, &config)?;
    let home = root.join(label);
    gang_os::fs::ensure_private_dir(&home)
        .map_err(E2eError::system_from("creating the worker home"))?;
    let cli = GangCli::new(binary.to_path_buf(), config_path, home);
    let mut command = cli.worker();
    command.env("GANG_LOCAL_INSTANCE", instance).env(
        "GANG_LOCAL_INSTANCE_SECRET",
        crate::n1_fleet::worker_secret(),
    );
    let worker = Supervised::spawn(&mut command, &root.join(format!("{label}.log")))?;
    cloud.worker(instance, worker.pid())?;
    Ok(worker)
}

fn first_fleet(config: &mut toml::Table) -> Result<&mut toml::Table> {
    config
        .get_mut("fleets")
        .and_then(toml::Value::as_array_mut)
        .and_then(|fleets| fleets.first_mut())
        .and_then(toml::Value::as_table_mut)
        .ok_or_else(|| template_error("missing fleet in the retirement fixture"))
}

fn at<'a>(mut root: &'a mut toml::Table, path: &[&str]) -> Result<&'a mut toml::Table> {
    for component in path {
        root = root
            .get_mut(*component)
            .and_then(toml::Value::as_table_mut)
            .ok_or_else(|| {
                template_error(format!(
                    "missing {} in the retirement fixture",
                    path.join(".")
                ))
            })?;
    }
    Ok(root)
}

fn required_string<'a>(table: &'a toml::Table, key: &str) -> Result<&'a str> {
    table
        .get(key)
        .and_then(toml::Value::as_str)
        .ok_or_else(|| template_error(format!("missing {key} in the retirement fixture")))
}

fn write_config(path: &Path, config: &toml::Table) -> Result<()> {
    let text = toml::to_string(config).map_err(template_error)?;
    fs::write(path, text).map_err(E2eError::io(format!("writing {}", path.display())))
}

fn log_tail(path: &Path) -> String {
    fs::read_to_string(path).map_or_else(
        |error| error.to_string(),
        |log| {
            let diagnostics = log
                .lines()
                .filter(|line| !line.starts_with("{\"_aws\":"))
                .collect::<Vec<_>>()
                .join("\n");
            crate::observer::tail(diagnostics.as_bytes(), 8192)
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn export(reason: &str, count: u64) -> String {
        format!(
            r#"{{"_aws":{{}},"aggregation":"counter","reason":"{reason}","{RETIREMENTS}":{count}}}"#
        )
    }

    fn log(lines: &[String]) -> String {
        let noise = r#"{"aggregation":"counter","reason":"invalid_dimensions","gang.metrics.export.dropped":4}"#;
        format!("{noise}\nnot json\n{}\n", lines.join("\n"))
    }

    fn unsupported() -> String {
        format!(r#"{{"_aws":{{}},"aggregation":"counter","{UNSUPPORTED}":1}}"#)
    }

    #[test]
    fn exactly_one_acknowledged_retirement_passes() {
        for controller in [Release::Previous, Release::Candidate] {
            assert!(verify_retirement(&log(&[export("ack", 1)]), controller).is_ok());
        }
    }

    #[test]
    fn a_missing_repeated_or_other_retirement_fails() {
        for controller in [Release::Previous, Release::Candidate] {
            for exported in [
                log(&[]),
                log(&[export("ack", 2)]),
                log(&[export("legacy", 1)]),
            ] {
                assert!(verify_retirement(&exported, controller).is_err());
            }
        }
    }

    #[test]
    fn a_worker_admitted_without_negotiation_fails_the_candidate_controller() {
        let exported = log(&[export("ack", 1), unsupported()]);
        assert!(verify_retirement(&exported, Release::Candidate).is_err());
    }

    #[test]
    fn the_published_controller_is_not_judged_by_a_counter_it_never_exports() {
        let exported = log(&[export("ack", 1), unsupported()]);
        assert!(verify_retirement(&exported, Release::Previous).is_ok());
    }

    const LOCAL: &str = r#"
listen = "127.0.0.1:50051"
endpoint = "https://127.0.0.1:50051"
worker_listen = "127.0.0.1:9090"
worker_endpoint = "grpcs://127.0.0.1:9090"
[[fleets]]
name = "local-worker-x86-64"
isa = "x86-64"
sandbox = "noop"
action_environment = "host:local"
min_instances = 0
max_instances = 4
vcpus_per_instance = 4
memory_per_instance = "8GiB"
disk_per_instance = "20GiB"
[provisioner.local]
state_dir = "/tmp/gang-local"
mock_imds_listen = "127.0.0.1:16925"
[cache.filesystem]
path = "/tmp/gang-local/cache"
[signer.file]
key_file = "/tmp/gang-local/ca.key"
[database.sqlite]
path = "/tmp/gang-local/gang.db"
[sandbox.noop]
environment = "host:local"
[sandbox.bwrap]
root = "/etc/gang/action-rootfs"
[server]
transport = "tls"
trust_domain = "gang.local"
[identity.providers.local-workers.oidc]
issuer_url = "http://127.0.0.1:16925"
audience = "gang"
[authentication.clients.token]
providers = ["local-workers"]
[authentication.workers.mtls]
provider = "local-workers"
"#;

    const STAGED: &str = r#"
listen = "127.0.0.1:41001"
worker_listen = "127.0.0.1:41002"
[[fleets]]
name = "staged-fleet"
isa = "x86-64"
vcpus_per_instance = 2
memory_per_instance = "6GiB"
sandbox = "bwrap"
action_environment = "sha256:staged"
disk_per_instance = "2GiB"
[provisioner.local]
state_dir = "/placement/state"
mock_imds_listen = "127.0.0.1:41003"
[cache.filesystem]
path = "/placement/cache"
[signer.file]
key_file = "/placement/ca.key"
[database.sqlite]
path = "/placement/gang.db"
[sandbox.noop]
environment = "host:local"
scratch_dir = "/placement/scratch"
[sandbox.bwrap]
program = "/placement/bwrap"
root = "/staged/rootfs"
[actions.cold_start]
memory = "1GiB"
[server]
transport = "tls"
ca_pin = "signer"
[identity.providers.local-workers.oidc]
issuer_url = "http://127.0.0.1:41003"
audience = "gang"
[identity.providers.e2e.oidc]
issuer_url = "http://127.0.0.1:41004"
audience = "e2e"
[authentication.clients.token]
providers = ["e2e"]
"#;

    fn text<'a>(value: &'a toml::Value, path: &[&str]) -> &'a str {
        let mut value = value;
        for key in path {
            value = &value[*key];
        }
        value
            .as_str()
            .unwrap_or_else(|| panic!("{path:?} is not a string"))
    }

    #[test]
    fn the_published_controller_keeps_its_own_shape_inside_the_staged_deployment() {
        let table = toml::Value::Table(previous_controller(LOCAL, STAGED).expect("adapts"));
        for (path, expected) in [
            (&["listen"][..], "127.0.0.1:41001"),
            (&["worker_listen"], "127.0.0.1:41002"),
            (&["cache", "filesystem", "path"], "/placement/cache"),
            (&["database", "sqlite", "path"], "/placement/gang.db"),
            (&["signer", "file", "key_file"], "/placement/ca.key"),
            (&["sandbox", "bwrap", "program"], "/placement/bwrap"),
            (&["sandbox", "bwrap", "root"], "/staged/rootfs"),
            (&["server", "ca_pin"], "signer"),
        ] {
            assert_eq!(text(&table, path), expected);
        }
        assert_eq!(text(&table["fleets"][0], &["name"]), "staged-fleet");
        assert_eq!(text(&table["fleets"][0], &["memory_per_instance"]), "6GiB");
        assert_eq!(text(&table["fleets"][0], &["disk_per_instance"]), "2GiB");
        assert_eq!(text(&table, &["server", "trust_domain"]), "gang.local");
        assert!(table.get("endpoint").is_none() && table.get("worker_endpoint").is_none());
        assert!(
            table.get("actions").is_none(),
            "no candidate-only section leaks"
        );
    }
}
