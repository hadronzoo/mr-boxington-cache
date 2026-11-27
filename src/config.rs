use clap::{Parser, ValueEnum};
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum StorageKind {
    Azure,
    Filesystem,
    Gcs,
    S3,
}

#[derive(Debug, Parser)]
#[command(version, about)]
pub struct Config {
    #[arg(long, env = "MBX_CACHE_LISTEN", default_value = "0.0.0.0:8080")]
    pub listen: SocketAddr,

    /// Path to a PEM certificate chain file. With `--tls-key`, serve HTTPS
    /// instead of HTTP.
    #[arg(long, env = "MBX_CACHE_TLS_CERT", requires = "tls_key")]
    pub tls_cert: Option<PathBuf>,

    /// Path to the PEM private key file for `--tls-cert`.
    #[arg(long, env = "MBX_CACHE_TLS_KEY", requires = "tls_cert")]
    pub tls_key: Option<PathBuf>,

    #[arg(
        long,
        env = "MBX_CACHE_STORAGE",
        value_enum,
        default_value = "filesystem"
    )]
    pub storage: StorageKind,

    #[arg(long, env = "MBX_CACHE_DATA_DIR", default_value = "/var/lib/mbx-cache")]
    pub data_dir: PathBuf,

    #[arg(long, env = "MBX_CACHE_DATABASE_URL", default_value = "memory://")]
    pub database_url: String,

    /// Maximum concurrent PostgreSQL connections used for metadata requests.
    #[arg(
        long,
        env = "MBX_CACHE_DATABASE_MAX_CONNECTIONS",
        default_value_t = 32,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub database_max_connections: u32,

    /// Seconds a metadata request waits for a free PostgreSQL connection
    /// before it fails. It also bounds the first connection at startup.
    #[arg(
        long,
        env = "MBX_CACHE_DATABASE_ACQUIRE_TIMEOUT",
        default_value_t = 30,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub database_acquire_timeout: u64,

    /// Seconds after which a PostgreSQL connection is closed and replaced.
    /// 0 keeps connections open until the process exits.
    #[arg(long, env = "MBX_CACHE_DATABASE_MAX_LIFETIME", default_value_t = 1800)]
    pub database_max_lifetime: u64,

    /// Sweep metadata older than this many days, then exit without serving.
    ///
    /// Object storage expires blobs through a lifecycle rule, which leaves
    /// their rows behind. Keep this longer than the lifecycle age so storage
    /// deletes first and metadata follows; the reverse drops rows for objects
    /// that still exist and costs needless recompiles.
    #[arg(long, env = "MBX_CACHE_SWEEP_METADATA_OLDER_THAN_DAYS")]
    pub sweep_metadata_older_than_days: Option<u32>,

    #[arg(long, env = "MBX_CACHE_AZURE_ACCOUNT")]
    pub azure_account: Option<String>,

    #[arg(long, env = "MBX_CACHE_AZURE_CONTAINER")]
    pub azure_container: Option<String>,

    #[arg(long, env = "MBX_CACHE_AZURE_PREFIX", default_value = "v1")]
    pub azure_prefix: String,

    /// Azure credential type. `auto` discovers credentials; production VMs use
    /// `managed_identity` so no storage key is present in the service environment.
    #[arg(long, env = "MBX_CACHE_AZURE_CREDENTIAL_TYPE", default_value = "auto")]
    pub azure_credential_type: String,

    /// Override the Azure Blob endpoint, primarily for compatible emulators.
    #[arg(long, env = "MBX_CACHE_AZURE_ENDPOINT")]
    pub azure_endpoint: Option<String>,

    #[arg(long, env = "MBX_CACHE_AZURE_ALLOW_HTTP", default_value_t = false)]
    pub azure_allow_http: bool,

    #[arg(long, env = "MBX_CACHE_GCS_BUCKET")]
    pub gcs_bucket: Option<String>,

    #[arg(long, env = "MBX_CACHE_GCS_PREFIX", default_value = "v1")]
    pub gcs_prefix: String,

    #[arg(long, env = "MBX_CACHE_S3_BUCKET")]
    pub s3_bucket: Option<String>,

    #[arg(long, env = "MBX_CACHE_S3_PREFIX", default_value = "v1")]
    pub s3_prefix: String,

    #[arg(long, env = "MBX_CACHE_S3_ENDPOINT")]
    pub s3_endpoint: Option<String>,

    #[arg(long, env = "MBX_CACHE_S3_REGION", default_value = "us-east-1")]
    pub s3_region: String,

    #[arg(long, env = "MBX_CACHE_S3_PATH_STYLE", default_value_t = false)]
    pub s3_path_style: bool,

    /// JSON array of token grants. See README.md for the schema.
    #[arg(long, env = "MBX_CACHE_TOKENS_JSON", hide_env_values = true)]
    pub tokens_json: Option<String>,

    /// JSON array of trusted OIDC providers and authorization rules. See README.md.
    #[arg(long, env = "MBX_CACHE_OIDC_PROVIDERS_JSON", hide_env_values = true)]
    pub oidc_providers_json: Option<String>,

    #[arg(long, env = "MBX_CACHE_ALLOW_ANONYMOUS", default_value_t = false)]
    pub allow_anonymous: bool,

    /// JSON array of namespace patterns that may be read without authentication.
    #[arg(
        long,
        env = "MBX_CACHE_ANONYMOUS_READ_NAMESPACES_JSON",
        hide_env_values = true
    )]
    pub anonymous_read_namespaces_json: Option<String>,

    #[arg(long, env = "MBX_CACHE_MAX_BLOB_BYTES", default_value_t = 5 * 1024 * 1024 * 1024_u64)]
    pub max_blob_bytes: u64,

    /// Blobs of one uploaded pack stored at the same time. Each store is a
    /// round trip to object storage, so storing them in turn leaves a large
    /// pack waiting on latency rather than bandwidth.
    #[arg(
        long,
        env = "MBX_CACHE_PACK_STORE_CONCURRENCY",
        default_value_t = 8,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub pack_store_concurrency: u32,

    /// Bytes all uploads may hold spooled in the temp directory at once; 0
    /// leaves it unbounded. An upload past it gets 503 and Retry-After.
    #[arg(long, env = "MBX_CACHE_MAX_SPOOL_BYTES", default_value_t = 0)]
    pub max_spool_bytes: u64,

    /// Bytes of blobs the store may hold before the server evicts some; 0
    /// never evicts. Eviction needs PostgreSQL metadata. See README.md.
    #[arg(long, env = "MBX_CACHE_MAX_STORE_BYTES", default_value_t = 0)]
    pub max_store_bytes: u64,

    /// Bytes an eviction brings the store down to, so that eviction runs in
    /// bursts rather than on every upload. Defaults to 90% of
    /// `--max-store-bytes`.
    #[arg(long, env = "MBX_CACHE_EVICT_TO_BYTES")]
    pub evict_to_bytes: Option<u64>,

    /// Percent of `--max-store-bytes` that the small queue of new blobs holds.
    #[arg(
        long,
        env = "MBX_CACHE_EVICT_SMALL_QUEUE_PERCENT",
        default_value_t = 10,
        value_parser = clap::value_parser!(u8).range(1..=90)
    )]
    pub evict_small_queue_percent: u8,

    /// Seconds between eviction passes.
    #[arg(
        long,
        env = "MBX_CACHE_EVICT_INTERVAL",
        default_value_t = 60,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub evict_interval: u64,
}

impl Config {
    /// The eviction budget, or `None` when the store is unbounded.
    pub fn eviction_budget(&self) -> anyhow::Result<Option<crate::evict::Budget>> {
        if self.max_store_bytes == 0 {
            return Ok(None);
        }
        anyhow::ensure!(
            self.database_url != "memory://",
            "--max-store-bytes needs PostgreSQL metadata (--database-url)"
        );
        let evict_to_bytes = self.evict_to_bytes.unwrap_or(self.max_store_bytes / 10 * 9);
        anyhow::ensure!(
            evict_to_bytes <= self.max_store_bytes,
            "--evict-to-bytes must not exceed --max-store-bytes"
        );
        Ok(Some(crate::evict::Budget {
            max_store_bytes: self.max_store_bytes,
            evict_to_bytes,
            small_queue_bytes: self.max_store_bytes / 100
                * u64::from(self.evict_small_queue_percent),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_an_empty_database_pool() {
        assert!(Config::try_parse_from(["mbx-cache", "--database-max-connections", "0"]).is_err());
    }

    #[test]
    fn rejects_a_zero_database_acquire_timeout() {
        assert!(Config::try_parse_from(["mbx-cache", "--database-acquire-timeout", "0"]).is_err());
    }

    #[test]
    fn rejects_a_tls_cert_without_a_key() {
        assert!(Config::try_parse_from(["mbx-cache", "--tls-cert", "cert.pem"]).is_err());
        assert!(Config::try_parse_from(["mbx-cache", "--tls-key", "key.pem"]).is_err());
    }

    #[test]
    fn derives_the_eviction_budget() {
        let parse = |args: &[&str]| {
            Config::try_parse_from(
                ["mbx-cache", "--database-url", "postgres://cache/cache"]
                    .iter()
                    .chain(args),
            )
            .unwrap()
            .eviction_budget()
        };
        assert!(parse(&[]).unwrap().is_none());
        let budget = parse(&["--max-store-bytes", "1000"]).unwrap().unwrap();
        assert_eq!(
            (budget.evict_to_bytes, budget.small_queue_bytes),
            (900, 100)
        );
        assert!(parse(&["--max-store-bytes", "1000", "--evict-to-bytes", "1001"]).is_err());
        assert!(
            Config::try_parse_from(["mbx-cache", "--max-store-bytes", "1000"])
                .unwrap()
                .eviction_budget()
                .is_err(),
            "memory metadata cannot evict"
        );
    }

    #[test]
    fn rejects_a_zero_pack_store_concurrency() {
        assert!(Config::try_parse_from(["mbx-cache", "--pack-store-concurrency", "0"]).is_err());
    }
}
