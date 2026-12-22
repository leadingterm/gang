//! Real worker-cgroup and gang-exec driver for the NixOS action-network VM.
#[cfg(target_os = "linux")]
mod linux {
    use std::collections::HashMap;
    use std::error::Error;
    use std::fs;
    use std::num::NonZeroUsize;
    use std::os::unix::fs::symlink;
    use std::path::{Path, PathBuf};
    use std::process::{ExitStatus, Stdio};
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixListener;
    use tokio::process::{Child, Command};

    use gang_clock::SystemClock;
    use gang_engine::{
        CapturedOutput, Graveyard, GraveyardPending, RunSpec, SideChannelInputs, kill_channel,
    };
    use gang_main::plugins::Plugins;
    use gang_os::fs::{PRIVATE_FILE, ensure_private_dir};
    use gang_spi::{
        ActionLimitsPort, ActionMemoryPool, ActionReport, CGROUP_POOL_FILE, EXEC_LINK_NAME,
        GUARD_LINK_NAME, JOIN_LINK_NAME, Plugin, PluginContext, ReportedAction,
        SIDE_CHANNEL_FILE_ENV,
    };
    use gang_types::{AttemptId, Bytes, NonZeroDuration};

    type Result<T, E = Box<dyn Error>> = std::result::Result<T, E>;

    struct Probe {
        child: Child,
        report: PathBuf,
    }

    impl Probe {
        async fn reap(&mut self) -> Result<ExitStatus> {
            Ok(tokio::time::timeout(Duration::from_secs(30), self.child.wait()).await??)
        }

        fn outcome(&self) -> Result<ReportedAction> {
            Ok(ActionReport::decode(&fs::read(&self.report)?)?.outcome)
        }

        fn check_exit(&self, status: ExitStatus, code: u8) -> Result<()> {
            let outcome = self.outcome()?;
            if !status.success() || outcome != (ReportedAction::ActionExited { code }) {
                return Err(format!(
                    "{}: wrapper exited {status}, reported {outcome:?}; expected wrapper success and action code {code}",
                    self.report.display()
                )
                .into());
            }
            Ok(())
        }

        async fn wait(mut self, code: u8) -> Result<()> {
            let status = self.reap().await?;
            self.check_exit(status, code)
        }

        async fn wait_rejected(mut self) -> Result<()> {
            let status = self.reap().await?;
            let outcome = self.outcome()?;
            if status.success() || !matches!(outcome, ReportedAction::WrapperFailed { .. }) {
                return Err(format!(
                    "{}: wrapper exited {status}, reported {outcome:?}; expected wrapper rejection",
                    self.report.display()
                )
                .into());
            }
            Ok(())
        }
    }

    fn start(
        root: &Path,
        pool: &Path,
        name: &str,
        network: bool,
        mode: &str,
        address: &str,
    ) -> Result<Probe> {
        let action_root = root.join("work");
        let work = action_root.join(name).join("work");
        fs::create_dir_all(&work)?;
        let channel = action_root.join(gang_engine::SIDE_CHANNELS_DIR).join(name);
        ensure_private_dir(&channel)?.write_atomic(
            CGROUP_POOL_FILE,
            pool.as_os_str().as_encoded_bytes(),
            PRIVATE_FILE,
        )?;
        let report = channel.join("report");
        let mut command = Command::new(root.join(EXEC_LINK_NAME));
        command
            .current_dir(&work)
            .process_group(0)
            .arg("./probe")
            .arg(mode)
            .arg(address)
            .env_clear()
            .env("GANG_MEMORY_KB", "65536")
            .env(SIDE_CHANNEL_FILE_ENV, &report)
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
        if network {
            command.env("GANG_NETWORK", "requested");
        }
        command.kill_on_drop(true);
        fs::copy(std::env::var("PROBE")?, work.join("probe"))?;
        Ok(Probe {
            child: command.spawn()?,
            report,
        })
    }

    async fn signal(listener: &UnixListener) -> Result<()> {
        tokio::time::timeout(Duration::from_mins(1), async {
            let (mut stream, _) = listener.accept().await?;
            stream.read_exact(&mut [0]).await?;
            Ok::<(), std::io::Error>(())
        })
        .await??;
        Ok(())
    }

    /// Two simultaneous actions each bind `127.0.0.1:30000`, connect to themselves and then wait
    /// for the other to have done the same: both being bound at once proves their loopbacks are
    /// distinct, with or without a network grant.
    async fn check_private_loopback(
        root: &Path,
        pool: &Path,
        network: bool,
        names: [&str; 2],
    ) -> Result<()> {
        let dirs = names.map(|name| root.join("work").join(name).join("work"));
        for dir in &dirs {
            fs::create_dir_all(dir)?;
        }
        let first = UnixListener::bind(dirs[0].join("control.sock"))?;
        let second = UnixListener::bind(dirs[1].join("control.sock"))?;
        let a = start(root, pool, names[0], network, "barrier", "127.0.0.1")?;
        let b = start(root, pool, names[1], network, "barrier", "127.0.0.1")?;
        let both_bound = format!(
            "{} and {} did not both bind 127.0.0.1:30000 in time",
            names[0], names[1]
        );
        let ((mut a_control, _), (mut b_control, _)) =
            tokio::time::timeout(Duration::from_secs(30), async {
                tokio::try_join!(first.accept(), second.accept())
            })
            .await
            .map_err(|_| both_bound.clone())??;
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut a_ready = [0];
            let mut b_ready = [0];
            tokio::try_join!(
                a_control.read_exact(&mut a_ready),
                b_control.read_exact(&mut b_ready)
            )?;
            a_control.write_all(b"x").await?;
            b_control.write_all(b"x").await
        })
        .await
        .map_err(|_| both_bound)??;
        a.wait(0).await?;
        b.wait(0).await?;
        eprintln!(
            "action network: {} and {} each bound 127.0.0.1:30000 at once and connected to themselves ({})",
            names[0],
            names[1],
            if network { "granted" } else { "offline" },
        );
        Ok(())
    }

    async fn check_granted_termination(root: &Path, pool: &Path) -> Result<()> {
        let work = root.join("work/granted-termination/work");
        fs::create_dir_all(&work)?;
        let listener = UnixListener::bind(work.join("control.sock"))?;
        let mut probe = start(
            root,
            pool,
            "granted-termination",
            true,
            "termination",
            "127.0.0.1",
        )?;
        let group = gang_os::ProcessGroup::of(&probe.child).ok_or("action has no process group")?;
        signal(&listener).await?;
        // Signal the worker's original `gang exec` group, not the payload's guest group.
        group.terminate()?;
        let status = probe.reap().await?;
        group.disarm();
        probe.check_exit(status, 42)
    }

    fn install_entrypoints(directory: &Path) -> Result<PathBuf> {
        let executable = std::env::var_os("GANG").ok_or("GANG is not set")?;
        for name in [EXEC_LINK_NAME, JOIN_LINK_NAME, GUARD_LINK_NAME] {
            symlink(&executable, directory.join(name))?;
        }
        Ok(directory.join(EXEC_LINK_NAME))
    }

    pub async fn run() -> Result<()> {
        let root = PathBuf::from("/var/lib/gang-home/network-test");
        if root.exists() {
            fs::remove_dir_all(&root)?;
        }
        fs::create_dir_all(root.join("work"))?;
        install_entrypoints(&root)?;
        let config = gang_cgroup::CgroupConfig::default();
        let config_path = root.join("sandbox.toml");
        let cgroup = gang_cgroup::Cgroup::build(
            config,
            &PluginContext {
                config_path: &config_path,
            },
        )?;
        let text = format!(
            "work_directory = \"{}\"\nselected = \"bwrap\"\ncontroller_endpoints = [\"http://127.0.0.1:50051\", \"grpc://127.0.0.1:9090\"]\n[actions]\ngrants = [\"network\"]\n[sandbox.bwrap]\nroot = \"{}\"\nprogram = \"{}\"\n[sandbox.bwrap.egress]\nprogram = \"{}\"\n[execution.egress]\nprotected_networks = [\"10.0.0.0/8\", \"11.0.0.1/32\", \"169.254.0.0/16\", \"2001:db8::/32\"]\ndns_servers = [\"1.1.1.1\"]\n[limits.cgroup]\n",
            root.join("work").display(),
            std::env::var("ROOTFS")?,
            std::env::var("BWRAP")?,
            std::env::var("PASTA")?
        );
        let _: gang_config::SandboxFile<Plugins> = text.parse()?;
        fs::write(&config_path, &text)?;
        let prepared = cgroup
            .prepare(Bytes::new(128 * 1024 * 1024))
            .await?
            .ok_or("missing action pool")?;
        let pool = prepared.cgroup.as_path();
        if std::env::var_os("ACTION_NETWORK_RESTART").is_some() {
            start(&root, pool, "restart", true, "connect", "11.0.0.2")?
                .wait(0)
                .await?;
            fs::write(root.join("restart-done"), b"done")?;
            return Ok(());
        }
        check_noop_pipe_holder(&root, &prepared).await?;
        for pass in 0..2 {
            for (name, network, address, expected) in [
                ("public-granted", true, "11.0.0.2", 0),
                ("public-offline", false, "11.0.0.2", 1),
                ("imds-granted", true, "169.254.169.254", 1),
                ("imds-offline", false, "169.254.169.254", 1),
            ] {
                let name = format!("{name}-{pass}");
                start(&root, pool, &name, network, "connect", address)?
                    .wait(expected)
                    .await?;
                if !root.join("work").join(&name).join("work/started").exists() {
                    return Err(format!("{name}: payload did not execute").into());
                }
            }
            if pass == 0 {
                let listener = UnixListener::bind(root.join("reload.sock"))?;
                fs::write(root.join("first-done"), b"done")?;
                signal(&listener).await?;
            }
        }
        for (network, names) in [
            (true, ["parallel-granted-a", "parallel-granted-b"]),
            (false, ["parallel-offline-a", "parallel-offline-b"]),
        ] {
            check_private_loopback(&root, pool, network, names).await?;
        }
        check_granted_termination(&root, pool).await?;
        check_prerequisites(&root, pool, &config_path, &text).await?;
        fs::write(root.join("all-done"), b"done")?;
        Ok(())
    }

    async fn check_noop_pipe_holder(root: &Path, pool: &ActionMemoryPool) -> Result<()> {
        let fixture = root.join("noop");
        let work_directory = fixture.join("work");
        fs::create_dir_all(&work_directory)?;
        let entrypoint = install_entrypoints(&fixture)?;
        fs::write(
            gang_config::SandboxFile::<Plugins>::beside(&entrypoint),
            format!(
                "work_directory = \"{}\"\nselected = \"noop\"\n[sandbox.noop]\nenvironment = \"host:test\"\n[limits.cgroup]\n",
                work_directory.display()
            ),
        )?;
        let graveyard = Graveyard::open(
            &work_directory,
            NonZeroUsize::MIN,
            Arc::new(GraveyardPending::new()),
            None,
            pool.cleanup,
        )
        .await?;
        // A pinned shell leaves a background process holding the real action pipes open.
        let spec = RunSpec {
            attempt: AttemptId::try_new("noop-pipe-holder")?,
            entrypoint,
            argv: [
                std::env::var("NOOP_SHELL")?,
                "-c".into(),
                "\"$1\" 20 & printf 'pipe-ready\\n'".into(),
                "noop-pipe-holder".into(),
                std::env::var("NOOP_SLEEP")?,
            ]
            .into_iter()
            .map(Into::into)
            .collect(),
            work_directory,
            working_directory: PathBuf::new(),
            environment: Vec::new(),
            output_paths: Vec::new(),
            platform: HashMap::new(),
            side_channel: SideChannelInputs::default(),
            reserved_memory_bytes: 0,
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_disk_bytes: 0,
            timeout: None,
            attempt_deadline: None,
            kill_grace: NonZeroDuration::from_secs(1),
            max_output_bytes: gang_engine::DEFAULT_MAX_OUTPUT_BYTES,
        };
        let (trigger, waiter) = kill_channel();
        let outcome = tokio::time::timeout(
            Duration::from_secs(15),
            gang_engine::run_attempt(
                &spec,
                &SystemClock::new(),
                None,
                waiter,
                trigger,
                Some((&graveyard, pool)),
            ),
        )
        .await??;
        if outcome.exit_code != 0
            || !matches!(outcome.stdout, CapturedOutput::Bytes(bytes) if bytes.as_slice() == b"pipe-ready\n")
        {
            return Err(
                "noop action with a pipe-holding stray did not complete successfully".into(),
            );
        }
        tokio::time::timeout(Duration::from_secs(15), graveyard.drain()).await?;
        for entry in fs::read_dir(&pool.cgroup)? {
            if entry?.file_type()?.is_dir() {
                return Err("noop action scope remained after graveyard drain".into());
            }
        }
        Ok(())
    }

    async fn check_prerequisites(
        root: &Path,
        pool: &Path,
        config_path: &Path,
        text: &str,
    ) -> Result<()> {
        fs::write(
            config_path,
            text.replace("127.0.0.1:50051", "deadline.invalid:50051"),
        )?;
        let probe = start(root, pool, "stalled-host-dns", true, "connect", "11.0.0.2")?;
        // Reap gang-exec itself, including runtime shutdown with a blocked DNS lookup.
        tokio::time::timeout(Duration::from_secs(15), probe.wait_rejected()).await??;
        if root.join("work/stalled-host-dns/work/started").exists() {
            return Err("stalled-host-dns payload executed".into());
        }
        fs::write(config_path, text)?;
        fs::write(
            config_path,
            text.replace("127.0.0.1:50051", "localhost:50052"),
        )?;
        start(
            root,
            pool,
            "protected-override",
            true,
            "connect",
            "11.0.0.2",
        )?
        .wait(0)
        .await?;
        if !root.join("work/protected-override/work/started").exists() {
            return Err("protected-override payload did not execute".into());
        }
        fs::write(
            config_path,
            text.replace("127.0.0.1:50051", "1.1.1.2:50051"),
        )?;
        start(
            root,
            pool,
            "unprotected-override",
            true,
            "connect",
            "11.0.0.2",
        )?
        .wait_rejected()
        .await?;
        if root.join("work/unprotected-override/work/started").exists() {
            return Err("unprotected-override payload executed".into());
        }
        fs::write(config_path, text)?;
        fs::write(config_path, text.replace("[limits.cgroup]\n", ""))?;
        start(root, pool, "no-scope", true, "connect", "11.0.0.2")?
            .wait_rejected()
            .await?;
        if root.join("work/no-scope/work/started").exists() {
            return Err("no-scope payload executed".into());
        }
        fs::write(config_path, text.replace("1.1.1.1", "8.8.8.8"))?;
        start(root, pool, "mismatch", true, "connect", "11.0.0.2")?
            .wait_rejected()
            .await?;
        if root.join("work/mismatch/work/started").exists() {
            return Err("mismatched-policy payload executed".into());
        }
        fs::write(config_path, text)?;
        let listener = UnixListener::bind(root.join("stamp.sock"))?;
        fs::write(root.join("remove-stamp"), b"ready")?;
        signal(&listener).await?;
        start(root, pool, "missing-stamp", true, "connect", "11.0.0.2")?
            .wait_rejected()
            .await?;
        if root.join("work/missing-stamp/work/started").exists() {
            return Err("missing-stamp payload executed".into());
        }
        start(root, pool, "offline-no-stamp", false, "connect", "11.0.0.2")?
            .wait(1)
            .await?;
        if !root.join("work/offline-no-stamp/work/started").exists() {
            return Err("offline payload did not execute without stamp".into());
        }
        Ok(())
    }
}

/// Runs the Linux action-network VM fixture.
///
/// # Errors
///
/// Returns a diagnostic if the fixture fails or the platform is unsupported.
pub fn run_action_network() -> std::result::Result<(), String> {
    #[cfg(target_os = "linux")]
    {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| error.to_string())?;
        runtime
            .block_on(linux::run())
            .map_err(|error| error.to_string())
    }
    #[cfg(not(target_os = "linux"))]
    {
        Err("action network requires Linux".into())
    }
}
