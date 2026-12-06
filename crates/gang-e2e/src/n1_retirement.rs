//! Real published `NativeV1` workers against the managed retirement controller.
//!
//! The published N-1 worker retires through the irreversible acknowledgment its release
//! negotiates (ADR-67); the controller has no other retirement path.

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use gang_types::health::CLIENT_REROUTE_BOUND;

use crate::check::Check;
use crate::errors::{E2eError, Result};
use crate::gang_cli::GangCli;
use crate::issuer::{AUDIENCE, TestIssuer};
use crate::n1_fleet::{CURRENT, Fleet, Mode, PREVIOUS};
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

/// Requires exactly one acknowledged retirement and no worker that cannot be retired.
///
/// The controller retires only workers that negotiated irreversible retirement, so a session
/// admitted without negotiation is a qualification failure on its own.
fn verify_retirement(log: &str) -> Result<()> {
    let acknowledged = metric(log, RETIREMENTS, "ack");
    if acknowledged != Some(1) {
        return Err(E2eError::system(format!(
            "the ack retirement counter is {acknowledged:?}, expected Some(1)"
        )));
    }
    if log.contains(UNSUPPORTED) {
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
    [Mode::ScaleIn, Mode::Replace]
        .into_iter()
        .map(|mode| {
            let variant = Variant {
                sandbox: Sandbox::Bwrap,
                ..*variant
            };
            let stack = Stack::create(inputs, &variant, Transport::Tls, issuer)?;
            run(
                &stack,
                issuer,
                &previous.binary,
                &inputs.gang,
                &fixture,
                mode,
            )
            .map_err(|error| {
                E2eError::system(format!(
                    "N-1 {mode:?}: {}\nserver log: {}\nN-1 worker log: {}\nreplacement log: {}",
                    gang_types::error_chain(&error),
                    log_tail(&stack.placement().server_log()),
                    log_tail(&stack.placement().root().join("previous.log")),
                    log_tail(&stack.placement().root().join("replacement.log")),
                ))
            })
        })
        .collect()
}

fn run(
    stack: &Stack<'_>,
    issuer: &TestIssuer,
    previous: &Path,
    candidate: &Path,
    fixture: &ReleaseFixture,
    mode: Mode,
) -> Result<Check> {
    let path = stack.placement().config_file();
    let staged = fs::read_to_string(&path).map_err(E2eError::io("reading the staged config"))?;
    let mut controller: toml::Table = toml::from_str(&staged).map_err(template_error)?;
    let fleet = first_fleet(&mut controller)?;
    let name = required_string(fleet, "name")?.to_owned();
    let isa = required_string(fleet, "isa")?.to_owned();
    let old = worker_template(&fixture.local_config, fleet)?;
    let cloud = Fleet::start(name.clone(), isa, mode, issuer)?;
    configure_controller(&mut controller, issuer, mode)?;
    write_config(&path, &controller)?;
    let mut server = stack.gang_cli().server();
    crate::cluster::configure_fake_aws(&mut server);
    let endpoint = format!("http://{}", cloud.address());
    server
        .env("AWS_ENDPOINT_URL", &endpoint)
        .env("AWS_EC2_METADATA_SERVICE_ENDPOINT", &endpoint)
        .env("GANG_LOG", "info,gang_engine::worker_service=debug");
    stack.start_server_command(server)?;

    let mut previous_worker =
        spawn_worker(stack, previous, &old, &cloud, &name, PREVIOUS, "previous")?;
    let mut replacement = if matches!(mode, Mode::Replace) {
        Some(spawn_worker(
            stack,
            candidate,
            &staged,
            &cloud,
            &name,
            CURRENT,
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
    previous_worker.wait_within(TIMEOUT, "provider-controlled N-1 worker exit")?;
    if let Some(replacement) = &mut replacement
        && replacement.has_exited()?
    {
        return Err(E2eError::system("the current-generation worker exited"));
    }
    stack.terminate_server(TIMEOUT)?;
    let log = fs::read_to_string(&server_log)
        .map_err(E2eError::io("reading exported retirement metrics"))?;
    verify_retirement(&log)?;
    Ok(Check::passed(format!(
        "published N-1 worker: {mode:?} settled over NativeV1, then provider tagged, detached and terminated exactly the admitted N-1 member; desired={}, ack retirement metric=1",
        mode.minimum(),
    )))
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

    #[test]
    fn exactly_one_acknowledged_retirement_passes() {
        assert!(verify_retirement(&log(&[export("ack", 1)])).is_ok());
    }

    #[test]
    fn a_missing_repeated_or_other_retirement_fails() {
        for exported in [
            log(&[]),
            log(&[export("ack", 2)]),
            log(&[export("legacy", 1)]),
        ] {
            assert!(verify_retirement(&exported).is_err());
        }
    }

    #[test]
    fn a_worker_admitted_without_negotiation_fails() {
        let unsupported = format!(r#"{{"_aws":{{}},"aggregation":"counter","{UNSUPPORTED}":1}}"#);
        assert!(verify_retirement(&log(&[export("ack", 1), unsupported])).is_err());
    }
}
