//! Real published `NativeV1` workers against the managed retirement controller.
//!
//! The published N-1 worker retires through the approval path its release negotiates (ADR-67):
//! irreversible acknowledgment from the first release that carries it, legacy drain before.

use std::fs;
use std::path::Path;
use std::str::Split;
use std::time::{Duration, Instant};

use gang_types::health::CLIENT_REROUTE_BOUND;

use crate::check::Check;
use crate::errors::{E2eError, Result};
use crate::gang_cli::GangCli;
use crate::issuer::{AUDIENCE, TestIssuer};
use crate::n1_fleet::{CURRENT, Fleet, Mode, PREVIOUS};
use crate::process::Supervised;
use crate::rolling_upgrade::version;
use crate::settings::DeploymentInputs;
use crate::stack::Stack;
use crate::system::{Sandbox, Variant};
use crate::template::{Transport, template_error};
use crate::upgrade_fixture::ReleaseFixture;

const TIMEOUT: Duration = Duration::from_secs(45);
const RETIREMENT_TIMEOUT: Duration = CLIENT_REROUTE_BOUND.saturating_add(TIMEOUT);
const RETIREMENTS: &str = "gang.control.worker.retirements";
/// First release whose workers negotiate irreversible retirement at registration.
const FIRST_ACKNOWLEDGING_RELEASE: [u64; 3] = [0, 4, 10];

/// How the controller approves a voluntary retirement, the `reason` of the retirement counter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Approval {
    /// The worker durably stopped admission and acknowledged.
    Acknowledged,
    /// The controller drained a worker that cannot acknowledge.
    Legacy,
}

impl Approval {
    const fn reason(self) -> &'static str {
        match self {
            Self::Acknowledged => "ack",
            Self::Legacy => "legacy",
        }
    }

    /// The approval a worker of `version` (`gang --version` output) negotiates.
    fn of_release(version: &str) -> Result<Self> {
        let number = version.strip_prefix("gang ").unwrap_or(version).trim();
        let Some(release) = release_triple(number) else {
            return Err(E2eError::system(format!(
                "unrecognized N-1 release version {version:?}"
            )));
        };
        Ok(if release >= FIRST_ACKNOWLEDGING_RELEASE {
            Self::Acknowledged
        } else {
            Self::Legacy
        })
    }
}

fn release_triple(number: &str) -> Option<[u64; 3]> {
    let mut fields = number.split('.');
    let release = [
        next_number(&mut fields)?,
        next_number(&mut fields)?,
        next_number(&mut fields)?,
    ];
    fields.next().is_none().then_some(release)
}

fn next_number(fields: &mut Split<'_, char>) -> Option<u64> {
    fields.next()?.parse().ok()
}

/// Requires exactly one retirement, through `approval` and no other path.
fn verify_retirement(log: &str, approval: Approval) -> Result<()> {
    for path in [Approval::Acknowledged, Approval::Legacy] {
        let counted = metric(log, RETIREMENTS, path.reason());
        let wanted = (path == approval).then_some(1);
        if counted != wanted {
            return Err(E2eError::system(format!(
                "the {} retirement counter is {counted:?}, expected {wanted:?} for a {} N-1 worker",
                path.reason(),
                approval.reason(),
            )));
        }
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
    let approval =
        Approval::of_release(&version(&previous.binary, inputs.settings.command_timeout)?)?;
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
                approval,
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
    approval: Approval,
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
    verify_retirement(&log, approval)?;
    Ok(Check::passed(format!(
        "published N-1 worker: {mode:?} settled over NativeV1, then provider tagged, detached and terminated exactly the admitted N-1 member; desired={}, {} retirement metric=1",
        mode.minimum(),
        approval.reason(),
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
    fn releases_before_acknowledgment_retire_through_the_legacy_path() {
        for version in ["gang 0.4.9", "gang 0.3.9", "0.4.9\n"] {
            assert_eq!(
                Approval::of_release(version).ok(),
                Some(Approval::Legacy),
                "{version}"
            );
        }
    }

    #[test]
    fn acknowledging_releases_compare_numerically_not_textually() {
        for version in ["gang 0.4.10", "gang 0.4.11", "gang 0.10.0", "gang 1.0.0"] {
            assert_eq!(
                Approval::of_release(version).ok(),
                Some(Approval::Acknowledged),
                "{version}"
            );
        }
    }

    #[test]
    fn unrecognized_versions_fail_closed() {
        for version in ["", "gang", "gang 0.4", "gang 0.4.10-rc.1", "gang 0.4.10.1"] {
            assert!(Approval::of_release(version).is_err(), "{version:?}");
        }
    }

    #[test]
    fn acknowledged_worker_must_retire_by_acknowledgment_once() {
        let exported = log(&[export("ack", 1)]);
        assert!(verify_retirement(&exported, Approval::Acknowledged).is_ok());
        assert!(verify_retirement(&exported, Approval::Legacy).is_err());
    }

    #[test]
    fn legacy_worker_must_retire_by_legacy_drain_once() {
        let exported = log(&[export("legacy", 1)]);
        assert!(verify_retirement(&exported, Approval::Legacy).is_ok());
        assert!(verify_retirement(&exported, Approval::Acknowledged).is_err());
    }

    #[test]
    fn a_missing_repeated_or_doubly_approved_retirement_fails() {
        for exported in [
            log(&[]),
            log(&[export("ack", 2)]),
            log(&[export("ack", 1), export("legacy", 1)]),
        ] {
            assert!(verify_retirement(&exported, Approval::Acknowledged).is_err());
        }
    }
}
