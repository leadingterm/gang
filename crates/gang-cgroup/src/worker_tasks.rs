use std::io;
use std::num::NonZeroU32;
use std::path::Path;

use crate::errors::CgroupError;
use crate::fs::{Cgroupfs, PIDS_CURRENT, PIDS_MAX};

pub(crate) fn reset(fs: &impl Cgroupfs, leaf: &Path) -> Result<(), CgroupError> {
    if read(fs, leaf, PIDS_MAX)?.trim() != "max" {
        write(fs, leaf, "max")?;
    }
    Ok(())
}

pub(crate) fn enforce(
    fs: &impl Cgroupfs,
    leaf: &Path,
    ceiling: NonZeroU32,
) -> Result<(), CgroupError> {
    let actual = fs.own_cgroup().map_err(CgroupError::io(leaf))?;
    if actual != leaf {
        return Err(CgroupError::NotPrepared {
            cgroup: fs.absolute(leaf),
        });
    }
    let ceiling = ceiling.get();
    for ancestor in leaf.ancestors().skip(1) {
        let limit = match fs.read(ancestor, PIDS_MAX) {
            Ok(text) if text.trim() == "max" => continue,
            Ok(text) => parse_count(PIDS_MAX, text)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(CgroupError::io(&fs.absolute(ancestor).join(PIDS_MAX))(
                    error,
                ));
            }
        };
        if limit < u64::from(ceiling) {
            return Err(CgroupError::AncestorTasks {
                cgroup: fs.absolute(ancestor),
                limit,
                required: ceiling,
            });
        }
    }
    let current = parse_count(PIDS_CURRENT, read(fs, leaf, PIDS_CURRENT)?)?;
    if current > u64::from(ceiling) {
        return Err(CgroupError::LiveWorkerTasks { current, ceiling });
    }
    write(fs, leaf, &ceiling.to_string())?;
    let actual = read(fs, leaf, PIDS_MAX)?;
    if actual.trim() == "max" || parse_count(PIDS_MAX, actual)? != u64::from(ceiling) {
        return Err(CgroupError::WorkerTaskReadback { ceiling });
    }
    Ok(())
}

fn parse_count(file: &'static str, text: String) -> Result<u64, CgroupError> {
    text.trim().parse().map_err(|_| CgroupError::Malformed {
        what: file,
        content: text,
    })
}

fn read(fs: &impl Cgroupfs, scope: &Path, file: &'static str) -> Result<String, CgroupError> {
    fs.read(scope, file)
        .map_err(CgroupError::io(&fs.absolute(scope).join(file)))
}

fn write(fs: &impl Cgroupfs, scope: &Path, limit: &str) -> Result<(), CgroupError> {
    fs.write(scope, PIDS_MAX, limit)
        .map_err(CgroupError::io(&fs.absolute(scope).join(PIDS_MAX)))
}
