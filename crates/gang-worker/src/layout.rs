use std::fs::{self, DirBuilder};
use std::path::{Path, PathBuf};

use gang_config::SANDBOX_FILE_NAME;
use gang_os::fs::{
    PRIVATE_FILE, PUBLIC_FILE, ensure_private_dir, remove_dir_optional, replace_symlink,
    write_atomic,
};
use gang_os::{DirectoryLock, PathIo};
use gang_spi::{EXEC_LINK_NAME, GUARD_LINK_NAME, JOIN_LINK_NAME, PortError};
use gang_types::CertificatePem;

use crate::credentials::Credentials;
use crate::errors::WorkerError;

/// On-disk layout of a worker under its mounted scratch volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    root: PathBuf,
}

/// Paths of the identity files written for one generation of credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityFiles {
    /// The directory holding this generation's files; removing it removes all of them.
    pub directory: PathBuf,
    /// The worker's certificate, presented on its mutual TLS connections.
    pub certificate: PathBuf,
    /// The private key matching `certificate`.
    pub private_key: PathBuf,
    /// The certificate authority that signed `certificate`.
    pub server_ca: PathBuf,
}

impl Layout {
    /// Creates the layout rooted at the mounted scratch volume `scratch`.
    #[must_use]
    pub fn new(scratch: &Path) -> Self {
        Self {
            root: scratch.to_path_buf(),
        }
    }

    /// Returns the directory where action work is staged.
    #[must_use]
    pub fn work_directory(&self) -> PathBuf {
        self.root.join("work")
    }

    pub(crate) fn retirement_marker(&self) -> PathBuf {
        self.bin_directory().join("retired")
    }

    /// Returns the directory of the fast content-addressed store.
    #[must_use]
    pub fn fast_cas_directory(&self) -> PathBuf {
        self.root.join("fast-cas")
    }

    /// Returns the directory where read-only cached input trees are materialized.
    #[must_use]
    pub fn trees_directory(&self) -> PathBuf {
        self.root.join("trees")
    }

    /// Returns the path of the rendered sandbox configuration, beside the entrypoint link.
    #[must_use]
    pub fn sandbox_file(&self) -> PathBuf {
        self.entrypoint().with_file_name(SANDBOX_FILE_NAME)
    }

    /// Returns the path of the `gang-exec` entrypoint link.
    #[must_use]
    pub fn entrypoint(&self) -> PathBuf {
        self.bin_directory().join(EXEC_LINK_NAME)
    }

    /// Returns the path of the `gang-join` link, through which a command starts inside an
    /// action's limits scope.
    #[must_use]
    pub fn join_link(&self) -> PathBuf {
        self.bin_directory().join(JOIN_LINK_NAME)
    }

    fn bin_directory(&self) -> PathBuf {
        self.root.join("bin")
    }

    fn identity_directory(&self) -> PathBuf {
        self.root.join("identity")
    }

    /// Acquires the exclusive process-lifetime lock on the fast CAS directory before any scratch
    /// directory is prepared or wiped.
    ///
    /// The directory is created non-destructively if missing. Ownership of the returned lock
    /// transfers to [`gang_spi::SchedulerPort::open_worker`] so the lock stays held without gap
    /// for the lifetime of the worker.
    ///
    /// # Errors
    ///
    /// Returns [`WorkerError::Scheduler`] with [`gang_spi::Rejection::CacheDirectoryLocked`] when
    /// another live worker holds the exclusive lock on this directory, or [`WorkerError::Io`] when
    /// the directory cannot be created or opened.
    pub fn lock_fast_cas(&self) -> Result<DirectoryLock, WorkerError> {
        let path = self.fast_cas_directory();
        DirectoryLock::try_exclusive(&path)?
            .ok_or_else(|| WorkerError::Scheduler(PortError::cache_directory_locked(path)))
    }

    /// Creates the directories, writes the sandbox configuration, and links the multicall entrypoints.
    ///
    /// Abandoned work and identity generations from an earlier process are removed, while the
    /// warm fast CAS is retained. The identity and action side-channel directories are private.
    /// An existing sandbox file or multicall entrypoint is replaced.
    ///
    /// # Errors
    ///
    /// Returns [`WorkerError::Io`] when a directory, the sandbox file, or the link cannot be
    /// created or written.
    pub fn prepare(&self, sandbox_file: &str, executable: &Path) -> Result<(), WorkerError> {
        remove_dir_optional(&self.work_directory())?;
        create_directory(&self.work_directory())?;
        ensure_private_dir(&self.work_directory().join(".side_channels"))?;
        remove_dir_optional(&self.trees_directory())?;
        create_directory(&self.fast_cas_directory())?;
        create_directory(&self.bin_directory())?;
        remove_dir_optional(&self.identity_directory())?;
        ensure_private_dir(&self.identity_directory())?;
        write_atomic(&self.sandbox_file(), sandbox_file.as_bytes(), PUBLIC_FILE)?;
        replace_symlink(executable, &self.entrypoint())?;
        replace_symlink(executable, &self.join_link())?;
        replace_symlink(executable, &self.bin_directory().join(GUARD_LINK_NAME))?;
        Ok(())
    }

    /// Writes the server CA used by server-only TLS.
    ///
    /// # Errors
    ///
    /// Returns an error if the CA file cannot be written.
    pub fn write_server_ca(&self, ca: &CertificatePem) -> Result<PathBuf, PathIo> {
        let path = self.identity_directory().join("server-ca.pem");
        ensure_private_dir(&self.identity_directory())?.write_atomic(
            "server-ca.pem",
            ca.as_str().as_bytes(),
            PUBLIC_FILE,
        )?;
        Ok(path)
    }

    /// Writes the certificate, private key, and server CA of `credentials` into the directory of
    /// `generation`. The private key is written with mode `0600`.
    ///
    /// The files of a generation are written once and never rewritten. A directory left behind by
    /// an earlier failed attempt at the same generation is removed first; if this write fails, the
    /// partial directory is removed.
    ///
    /// # Errors
    ///
    /// Returns [`WorkerError::Io`] when the generation's directory or a file cannot be written.
    pub fn write_credentials(
        &self,
        generation: u64,
        credentials: &Credentials,
    ) -> Result<IdentityFiles, WorkerError> {
        let directory = self.generation_directory(generation);
        remove_dir_optional(&directory)?;
        let private_dir = ensure_private_dir(&directory)?;
        let files = IdentityFiles {
            directory: directory.clone(),
            certificate: directory.join("certificate.pem"),
            private_key: directory.join("private-key.pem"),
            server_ca: directory.join("ca.pem"),
        };
        let written = private_dir
            .write_atomic(
                "certificate.pem",
                credentials.certificate.as_str().as_bytes(),
                PUBLIC_FILE,
            )
            .and_then(|()| {
                private_dir.write_atomic(
                    "private-key.pem",
                    credentials.private_key.expose().as_bytes(),
                    PRIVATE_FILE,
                )
            })
            .and_then(|()| {
                private_dir.write_atomic(
                    "ca.pem",
                    credentials.ca_certificate.as_str().as_bytes(),
                    PUBLIC_FILE,
                )
            });
        match written {
            Ok(()) => Ok(files),
            Err(error) => {
                // Best-effort cleanup; the failure that caused the error is the one to report.
                let _ = fs::remove_dir_all(&directory);
                Err(error.into())
            }
        }
    }

    /// Removes the directory of one generation's credentials, with every file in it.
    ///
    /// # Errors
    ///
    /// Returns [`WorkerError::Io`] when the directory exists and cannot be removed.
    pub fn remove_credentials(&self, files: &IdentityFiles) -> Result<(), WorkerError> {
        remove_dir_optional(&files.directory).map_err(WorkerError::from)
    }

    fn generation_directory(&self, generation: u64) -> PathBuf {
        self.identity_directory().join(generation.to_string())
    }
}

/// Creates `path` and any missing parents with the default directory mode.
fn create_directory(path: &Path) -> Result<(), PathIo> {
    DirBuilder::new()
        .recursive(true)
        .create(path)
        .map_err(PathIo::at("create directory", path))
}
