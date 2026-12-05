//! Private multicall entry points for the VFS supervisor and action launcher.

use std::ffi::{OsStr, OsString};
use std::path::Path;
use std::process::ExitCode;

use gang_types::error_chain;
use rustix::process::Pid;

use crate::exec_command;

enum Command<'a> {
    Supervisor {
        parent: Pid,
        root: &'a Path,
    },
    Enter {
        parent: Pid,
        entrypoint: &'a Path,
        cwd: &'a Path,
        argv: &'a [OsString],
    },
}

fn pid(value: &OsStr) -> Option<Pid> {
    let value = value.to_str()?;
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    Pid::from_raw(value.parse().ok()?)
}

fn absolute(value: &OsStr) -> Option<&Path> {
    let path = Path::new(value);
    path.is_absolute().then_some(path)
}

fn parse(args: &[OsString]) -> Option<Result<Command<'_>, ()>> {
    let (argv0, args) = args.split_first()?;
    let name = Path::new(argv0).file_name()?;
    if name == "gang-vfs-supervisor" {
        return Some(match args {
            [parent, root] => pid(parent)
                .zip(absolute(root))
                .map(|(parent, root)| Command::Supervisor { parent, root })
                .ok_or(()),
            _ => Err(()),
        });
    }
    if name == "gang-vfs-enter" {
        return Some(match args {
            [parent, entrypoint, cwd, action_args @ ..] if !action_args.is_empty() => pid(parent)
                .zip(absolute(entrypoint))
                .zip(absolute(cwd))
                .map(|((parent, entrypoint), cwd)| Command::Enter {
                    parent,
                    entrypoint,
                    cwd,
                    argv: action_args,
                })
                .ok_or(()),
            _ => Err(()),
        });
    }
    None
}

pub(crate) fn dispatch(args: &[OsString]) -> Option<ExitCode> {
    let Ok(command) = parse(args)? else {
        eprintln!("invalid VFS invocation");
        return Some(ExitCode::from(2));
    };
    let code = match command {
        Command::Supervisor { parent, root } => {
            if let Err(error) = gang_engine::run_vfs_supervisor(parent, root) {
                eprintln!("VFS supervisor failed: {}", error_chain(&error));
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            }
        }
        Command::Enter {
            parent,
            entrypoint,
            cwd,
            argv,
        } => {
            if let Err(error) = gang_engine::enter_vfs_mounts(parent, cwd) {
                eprintln!("VFS mount entry failed: {}", error_chain(&error));
                ExitCode::FAILURE
            } else {
                exec_command::run_mounted(entrypoint, argv).unwrap_or_else(|error| {
                    eprintln!("VFS action failed: {}", error_chain(&error));
                    ExitCode::FAILURE
                })
            }
        }
    };
    Some(code)
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    use std::path::Path;

    use super::{Command, parse};

    fn args(values: &[&str]) -> Vec<OsString> {
        values.iter().map(OsString::from).collect()
    }

    #[test]
    fn recognizes_only_exact_link_names_and_preserves_arguments() {
        assert!(parse(&[]).is_none());
        assert!(parse(&args(&["gang-vfs-enter-extra"])).is_none());
        assert!(parse(&args(&["gang", "gang-vfs-enter"])).is_none());
        let supervisor = args(&["/bin/gang-vfs-supervisor", "42", "/attempt"]);
        assert!(
            matches!(parse(&supervisor), Some(Ok(Command::Supervisor { parent, root })) if parent.as_raw_nonzero().get() == 42 && root == Path::new("/attempt"))
        );
        let enter = args(&[
            "/bin/gang-vfs-enter",
            "42",
            "/bin/gang-exec",
            "/work",
            "cmd",
            "--flag",
        ]);
        assert!(
            matches!(parse(&enter), Some(Ok(Command::Enter { parent, entrypoint, cwd, argv })) if parent.as_raw_nonzero().get() == 42 && entrypoint == Path::new("/bin/gang-exec") && cwd == Path::new("/work") && argv == &enter[4..])
        );
    }

    #[test]
    fn rejects_malformed_invocations() {
        for values in [
            vec!["gang-vfs-supervisor"],
            vec!["gang-vfs-supervisor", "0", "/root"],
            vec!["gang-vfs-supervisor", "-1", "/root"],
            vec!["gang-vfs-supervisor", "+1", "/root"],
            vec!["gang-vfs-supervisor", "2147483648", "/root"],
            vec!["gang-vfs-supervisor", "1", "relative"],
            vec!["gang-vfs-supervisor", "1", "/root", "extra"],
            vec!["gang-vfs-enter", "1", "/exec", "/cwd"],
            vec!["gang-vfs-enter", "1", "exec", "/cwd", "cmd"],
            vec!["gang-vfs-enter", "1", "/exec", "cwd", "cmd"],
        ] {
            assert!(matches!(parse(&args(&values)), Some(Err(()))), "{values:?}");
        }
        let non_utf8_pid = vec![
            OsString::from("gang-vfs-supervisor"),
            OsString::from_vec(vec![0xff]),
            OsString::from("/root"),
        ];
        assert!(matches!(parse(&non_utf8_pid), Some(Err(()))));
    }
}
