//! The composed plugin set: the one place the binary names its concrete plugin crates.

use std::path::Path;

use gang_authn::NoneConfig;
use gang_config::AuthenticationConfig;

gang_spi::compose! {
    provisioner: Provisioner { aws: gang_aws::Aws, local: gang_local::Local },
    cache: Cache { s3: gang_aws::S3Cache, filesystem: gang_local::FilesystemCache },
    signer: Signer { kms: gang_aws::KmsSigner, file: gang_local::FileSigner },
    database: Database { sqlite: gang_sqlite::Sqlite, postgres: gang_postgres::Postgres, dynamodb: gang_dynamodb::DynamoDb },
    sandbox: Sandbox { noop: gang_noop::Noop, bwrap: gang_bwrap::Bwrap },
    identity_provider: IdentityProvider { oidc: gang_oidc::Provider },
    client_authentication: ClientAuthentication { token: gang_authn::Token, none: gang_authn::Anonymous },
    worker_authentication: WorkerAuthentication { mtls: gang_authn::Mtls, none: gang_authn::Anonymous },
    limits: Limits { cgroup: gang_cgroup::Cgroup },
}

/// Returns the local provisioner's state directory, or `None` for another provisioner.
#[must_use]
pub(crate) fn local_state_dir(provisioner: &ProvisionerConfig) -> Option<&Path> {
    match provisioner {
        ProvisionerConfig::Local(local) => Some(&local.state_dir),
        ProvisionerConfig::Aws(_) => None,
    }
}

/// Configures anonymous authentication for both clients and workers.
#[must_use]
pub(crate) fn anonymous_authentication()
-> AuthenticationConfig<ClientAuthenticationConfig, WorkerAuthenticationConfig> {
    AuthenticationConfig {
        clients: ClientAuthenticationConfig::None(NoneConfig::default()),
        workers: WorkerAuthenticationConfig::None(NoneConfig::default()),
    }
}

/// Builds the controller's database with explicit ownership of shared backend transports.
pub(crate) fn server_database(
    config: DatabaseConfig,
    context: &gang_spi::PluginContext<'_>,
    control: tokio::runtime::Handle,
) -> Result<Database, gang_spi::BuildError> {
    match config {
        DatabaseConfig::Dynamodb(config) => {
            gang_dynamodb::DynamoDb::build_on(config, context, control)
                .map(Database::Dynamodb)
                .map_err(|source| gang_spi::BuildError::new("database", source))
        }
        config => Database::build(config, context),
    }
}

/// Builds shared cache stores with separate public and worker transport pools.
pub(crate) fn server_cache(
    config: CacheConfig,
    context: &gang_spi::PluginContext<'_>,
    control: tokio::runtime::Handle,
    data: tokio::runtime::Handle,
) -> Result<Cache, gang_spi::BuildError> {
    match config {
        CacheConfig::S3(config) => Ok(Cache::S3(gang_aws::S3Cache::on_runtimes(
            config, control, data,
        ))),
        config @ CacheConfig::Filesystem(_) => Cache::build(config, context),
    }
}
