use std::fs;
use std::io;
use std::path::PathBuf;

use gang_os::PathIo;
use gang_os::fs::{PRIVATE_FILE, write_atomic};
use gang_reapi::leadingterm::gang::worker::v1::Retirement;

pub(crate) struct WorkerRetirement {
    marker: Option<PathBuf>,
    retiring: bool,
    persisted: bool,
    pending: Option<Retirement>,
}

impl WorkerRetirement {
    pub(crate) fn load(marker: Option<PathBuf>) -> Result<Self, PathIo> {
        let retiring =
            marker
                .as_ref()
                .map_or(Ok(false), |path| match fs::symlink_metadata(path) {
                    Ok(_) => Ok(true),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
                    Err(error) => Err(PathIo::new("read retirement marker", path, error)),
                })?;
        Ok(Self {
            marker,
            retiring,
            persisted: false,
            pending: None,
        })
    }

    pub(crate) const fn retiring(&self) -> bool {
        self.retiring
    }

    pub(crate) fn disconnect(&mut self) {
        self.pending = None;
    }

    pub(crate) fn request(
        &mut self,
        epoch: Option<u64>,
        retirement: Retirement,
    ) -> Result<(), PathIo> {
        let Some(path) = &self.marker else {
            return Ok(());
        };
        if epoch != Some(retirement.epoch) || retirement.incarnation.is_none() {
            return Ok(());
        }
        if !self.persisted {
            write_atomic(path, b"", PRIVATE_FILE)?;
            self.retiring = true;
            self.persisted = true;
        }
        self.pending = Some(retirement);
        Ok(())
    }

    pub(crate) fn take_ack(&mut self, drained: bool) -> Option<Retirement> {
        if !drained {
            return None;
        }
        self.pending.take()
    }
}

#[cfg(test)]
mod tests {
    use prost_types::Timestamp;

    use super::*;

    fn command(epoch: u64) -> Retirement {
        Retirement {
            epoch,
            incarnation: Some(Timestamp {
                seconds: 1,
                nanos: 0,
            }),
        }
    }

    #[test]
    fn wrong_epoch_does_not_stop_admission_or_acknowledge() -> gang_testkit::TestResult {
        let directory = tempfile::tempdir()?;
        let marker = directory.path().join("retired");
        let mut state = WorkerRetirement::load(Some(marker.clone()))?;
        state.request(Some(2), command(1))?;
        assert!(!state.retiring());
        assert!(!marker.exists());
        assert!(state.take_ack(true).is_none());
        Ok(())
    }

    #[test]
    fn retirement_survives_worker_restart_and_never_acks_undrained() -> gang_testkit::TestResult {
        let directory = tempfile::tempdir()?;
        let marker = directory.path().join("retired");
        let mut state = WorkerRetirement::load(Some(marker.clone()))?;
        state.request(Some(1), command(1))?;
        assert!(state.retiring());
        assert!(state.take_ack(false).is_none());
        state.disconnect();
        assert!(state.take_ack(true).is_none());
        let mut restarted = WorkerRetirement::load(Some(marker))?;
        assert!(restarted.retiring());
        restarted.request(Some(2), command(2))?;
        assert_eq!(restarted.take_ack(true), Some(command(2)));
        assert!(restarted.take_ack(true).is_none());
        Ok(())
    }
}
