use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Result;
use clap::{Parser, Subcommand};
use http::uri::Authority;
use rand::RngCore;
use tokio::sync::watch;
use tracing::{info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use ferropod::config::{
    BlobBackend, Config, LocalApiConfig, OtlpConfig, PitrConfig, Profile, S3StorageConfig,
    SearchVectorQuantization, StartupFeatures, TlsConfig,
};
use ferropod::core::model::{Caller, TokenScope};
use ferropod::core::service::{PlatformDeps, PlatformService};
use ferropod::core::traits::ObjectStore;
use ferropod::dispatcher::{
    maintenance::run_maintenance_loop,
    shutdown::{shutdown_or_reload_signal, ShutdownReason},
};
use ferropod::gateway::{fd_handoff, resp, router::build_router, tls::serve_http_and_https};
use ferropod::storage::{
    blob_fs::FsBlobStore, core_store::TursoCoreStore, kv_store::TursoKvStore,
    log_store::DailyLogStore, pitr::PitrManager, queue_store::TursoQueueStore,
    s3_blob_store::S3BlobStore, user_db::TursoUserDbManager,
};
use ferropod::telemetry::{self, OtlpExporter};
use ferropod::update;

const MIN_MASTER_KEY_BYTES: usize = 16;

#[derive(Debug, Parser)]
#[command(
    name = "ferropod",
    version,
    about = "AI-Native lightweight self-hosted PaaS"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
#[allow(clippy::large_enum_variant)]
enum Commands {
    /// Start the ferropod server.
    Serve {
        #[arg(long, env = "FERROPOD_PROFILE", default_value = "auto")]
        profile: Profile,
        /// Encoding used by the disk-backed search vector cache.
        #[arg(
            long,
            env = "FERROPOD_SEARCH_VECTOR_QUANTIZATION",
            default_value = "int8"
        )]
        search_vector_quantization: SearchVectorQuantization,
        /// HTTP listen address (e.g. `0.0.0.0:80` or `127.0.0.1:8080`).
        #[arg(long, env = "FERROPOD_BIND", default_value = "127.0.0.1:8080")]
        bind: SocketAddr,
        /// Optional HTTPS listen address (e.g. `0.0.0.0:443`). Defaults to `0.0.0.0:443` when TLS/ACME flags are set.
        #[arg(long, env = "FERROPOD_HTTPS_BIND")]
        https_bind: Option<SocketAddr>,
        /// PEM certificate chain path for manual HTTPS mode.
        #[arg(long, env = "FERROPOD_TLS_CERT")]
        tls_cert: Option<PathBuf>,
        /// PEM private key path for manual HTTPS mode.
        #[arg(long, env = "FERROPOD_TLS_KEY")]
        tls_key: Option<PathBuf>,
        /// Domain(s) for automatic Let's Encrypt HTTPS (repeatable or comma-separated).
        #[arg(long, env = "FERROPOD_ACME_DOMAINS", value_delimiter = ',')]
        acme_domain: Vec<String>,
        /// Contact email for Let's Encrypt ACME registration.
        #[arg(long, env = "FERROPOD_ACME_EMAIL")]
        acme_email: Option<String>,
        /// Use Let's Encrypt staging directory (for testing without hitting rate limits).
        #[arg(long, env = "FERROPOD_ACME_STAGING", default_value_t = false)]
        acme_staging: bool,
        /// Redirect HTTP requests on `--bind` to HTTPS (`308 Permanent Redirect`), keeping `/_healthz` on HTTP.
        #[arg(long, env = "FERROPOD_HTTP_REDIRECT_HTTPS", default_value_t = false)]
        http_redirect_https: bool,
        /// Site hostname whose API requests are forwarded to the local backend.
        #[arg(long, env = "FERROPOD_LOCAL_API_HOST", requires = "local_api_upstream")]
        local_api_host: Option<Authority>,
        /// HTTP backend address (e.g. 127.0.0.1:3000).
        #[arg(long, env = "FERROPOD_LOCAL_API_UPSTREAM", requires = "local_api_host")]
        local_api_upstream: Option<SocketAddr>,
        /// Path prefix to forward, preserving the full request path and query.
        #[arg(
            long,
            env = "FERROPOD_LOCAL_API_PREFIX",
            requires = "local_api_upstream"
        )]
        local_api_prefix: Option<String>,
        /// Allow WASM workers to connect to private/loopback/local-network IPs via outbound HTTP.
        #[arg(
            long,
            env = "FERROPOD_WASM_ALLOW_PRIVATE_OUTBOUND",
            default_value_t = false
        )]
        wasm_allow_private_outbound: bool,
        #[arg(long, env = "FERROPOD_DATA_DIR", default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, env = "FERROPOD_MASTER_KEY")]
        master_key: Option<String>,
        /// Optional OTLP/HTTP JSON collector base endpoint (e.g. `http://127.0.0.1:4318`).
        #[arg(long, env = "FERROPOD_OTLP_ENDPOINT")]
        otlp_endpoint: Option<String>,
        /// Optional comma-separated `key=value` HTTP headers sent with OTLP exports.
        #[arg(long, env = "FERROPOD_OTLP_HEADERS")]
        otlp_headers: Option<String>,
        /// Logical OpenTelemetry `service.name` resource attribute (defaults to `ferropod`).
        #[arg(long, env = "FERROPOD_OTLP_SERVICE_NAME")]
        otlp_service_name: Option<String>,
        /// Optional Redis RESP2/RESP3 TCP listen address (disabled when unset).
        #[arg(long, env = "FERROPOD_REDIS_BIND")]
        redis_bind: Option<SocketAddr>,
        /// Default KV namespace selected upon Redis RESP connection.
        #[arg(long, env = "FERROPOD_REDIS_DEFAULT_NS", default_value = "default")]
        redis_default_ns: String,
        /// Optional dedicated path-style S3 TCP listen address (disabled by default).
        #[arg(long, env = "FERROPOD_S3_BIND")]
        s3_bind: Option<SocketAddr>,
        /// Optional root S3 access key ID for SigV4 authentication.
        #[arg(long, env = "FERROPOD_S3_ACCESS_KEY")]
        s3_access_key: Option<String>,
        /// Optional root S3 secret access key for SigV4 authentication.
        #[arg(long, env = "FERROPOD_S3_SECRET_KEY")]
        s3_secret_key: Option<String>,
        /// Blob storage backend (`fs` = local streaming filesystem, `s3` = external S3/R2/MinIO).
        #[arg(long, env = "FERROPOD_BLOB_BACKEND", default_value = "fs")]
        blob_backend: BlobBackend,
        /// External S3 backend endpoint URL (required when `--blob-backend s3`).
        #[arg(long, env = "FERROPOD_S3_BACKEND_ENDPOINT")]
        s3_backend_endpoint: Option<String>,
        /// External S3 backend bucket name.
        #[arg(long, env = "FERROPOD_S3_BACKEND_BUCKET")]
        s3_backend_bucket: Option<String>,
        /// External S3 backend region.
        #[arg(long, env = "FERROPOD_S3_BACKEND_REGION", default_value = "us-east-1")]
        s3_backend_region: String,
        /// External S3 backend access key ID.
        #[arg(long, env = "FERROPOD_S3_BACKEND_ACCESS_KEY")]
        s3_backend_access_key: Option<String>,
        /// External S3 backend secret access key.
        #[arg(long, env = "FERROPOD_S3_BACKEND_SECRET_KEY")]
        s3_backend_secret_key: Option<String>,
        /// Optional S3 key prefix for `--blob-backend s3` (`<prefix>/blobs/<h0>/<h1>/<sha256>`).
        #[arg(long, env = "FERROPOD_S3_BACKEND_PREFIX", default_value = "")]
        s3_backend_prefix: String,
        /// Use path-style S3 addressing for `--blob-backend s3` (e.g. MinIO).
        #[arg(long, env = "FERROPOD_S3_BACKEND_PATH_STYLE", default_value_t = false)]
        s3_backend_path_style: bool,
        /// Optional external S3 endpoint for encrypted incremental offsite backups.
        #[arg(long, env = "FERROPOD_OFFSITE_S3_ENDPOINT")]
        offsite_s3_endpoint: Option<String>,
        /// External S3 bucket for encrypted incremental offsite backups.
        #[arg(long, env = "FERROPOD_OFFSITE_S3_BUCKET")]
        offsite_s3_bucket: Option<String>,
        /// External S3 region for offsite backups.
        #[arg(long, env = "FERROPOD_OFFSITE_S3_REGION", default_value = "us-east-1")]
        offsite_s3_region: String,
        /// External S3 access key ID for offsite backups.
        #[arg(long, env = "FERROPOD_OFFSITE_S3_ACCESS_KEY")]
        offsite_s3_access_key: Option<String>,
        /// External S3 secret access key for offsite backups.
        #[arg(long, env = "FERROPOD_OFFSITE_S3_SECRET_KEY")]
        offsite_s3_secret_key: Option<String>,
        /// Optional S3 key prefix for offsite backups.
        #[arg(long, env = "FERROPOD_OFFSITE_S3_PREFIX", default_value = "")]
        offsite_s3_prefix: String,
        /// Use path-style S3 addressing for offsite backups (e.g. MinIO).
        #[arg(long, env = "FERROPOD_OFFSITE_S3_PATH_STYLE", default_value_t = false)]
        offsite_s3_path_style: bool,
        /// Enable continuous Point-in-Time Recovery (PITR) WAL/generation archiving.
        #[arg(long, env = "FERROPOD_PITR_ENABLED", default_value_t = false)]
        pitr_enabled: bool,
        /// Directory for PITR base snapshots and WAL segments (defaults to `<data_dir>/pitr`).
        #[arg(long, env = "FERROPOD_PITR_DIR")]
        pitr_dir: Option<PathBuf>,
        /// PITR WAL archive polling interval in seconds.
        #[arg(long, env = "FERROPOD_PITR_INTERVAL_SECS", default_value_t = 10)]
        pitr_interval_secs: u64,
        /// PITR archive retention window in hours.
        #[arg(long, env = "FERROPOD_PITR_RETENTION_HOURS", default_value_t = 168)]
        pitr_retention_hours: u64,
    },
    /// Start a local development instance using ./.ferropod-dev and auto-create a dev admin token.
    Dev {
        #[arg(long, default_value = "127.0.0.1:8080")]
        bind: SocketAddr,
        #[arg(long, default_value = "./.ferropod-dev")]
        data_dir: PathBuf,
    },
    /// Manage API / MCP tokens.
    Token {
        #[command(subcommand)]
        action: TokenCommands,
    },
    /// Export consistent database snapshots for off-site backup.
    Snapshot {
        #[arg(long)]
        out: PathBuf,
        #[arg(long, env = "FERROPOD_DATA_DIR", default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, env = "FERROPOD_MASTER_KEY")]
        master_key: Option<String>,
    },
    /// Print a ready-to-use systemd unit configuration.
    InstallSystemd {
        #[arg(long, default_value = "/var/lib/ferropod")]
        data_dir: PathBuf,
        #[arg(long, default_value = "0.0.0.0:80")]
        bind: SocketAddr,
        #[arg(long)]
        https_bind: Option<SocketAddr>,
        #[arg(long, value_delimiter = ',')]
        acme_domain: Vec<String>,
        #[arg(long)]
        acme_email: Option<String>,
        #[arg(long, default_value_t = false)]
        http_redirect_https: bool,
        #[arg(long, default_value = "auto")]
        profile: Profile,
        #[arg(long, default_value = "/usr/local/bin/ferropod")]
        bin_path: PathBuf,
    },
    /// Print a ready-to-use OpenRC init script (for Alpine Linux).
    InstallOpenrc {
        #[arg(long, default_value = "/var/lib/ferropod")]
        data_dir: PathBuf,
        #[arg(long, default_value = "0.0.0.0:80")]
        bind: SocketAddr,
        #[arg(long)]
        https_bind: Option<SocketAddr>,
        #[arg(long, value_delimiter = ',')]
        acme_domain: Vec<String>,
        #[arg(long)]
        acme_email: Option<String>,
        #[arg(long, default_value_t = false)]
        http_redirect_https: bool,
        #[arg(long, default_value = "auto")]
        profile: Profile,
        #[arg(long, default_value = "/usr/local/bin/ferropod")]
        bin_path: PathBuf,
    },
    /// Check for updates or self-update ferropod from GitHub Releases.
    #[command(visible_alias = "self-update")]
    Update {
        /// Only check if a newer release is available without installing.
        #[arg(long, default_value_t = false)]
        check: bool,
        /// Install a specific release tag (e.g. v0.2.0) instead of latest.
        #[arg(long)]
        version: Option<String>,
        /// Reinstall even if already running the target version.
        #[arg(long, default_value_t = false)]
        force: bool,
        /// Do not automatically restart the systemd or OpenRC ferropod service after updating.
        #[arg(long, default_value_t = false)]
        no_restart: bool,
    },
    /// Start an MCP JSON-RPC 2.0 server over stdio.
    Mcp {
        #[arg(long, env = "FERROPOD_DATA_DIR", default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, env = "FERROPOD_MASTER_KEY")]
        master_key: Option<String>,
        #[arg(long, default_value = "admin")]
        scope: String,
    },
    /// Scaffold a starter FerroPod project with ferropod.toml and migrations.
    Init {
        #[arg(long, default_value = ".")]
        dir: PathBuf,
        #[arg(long)]
        name: String,
        #[arg(long, default_value = "static")]
        template: String,
        /// Overwrite existing files in the target directory.
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    /// Deploy declaratively from ferropod.toml (provisioning, migrations, assets, worker, routes).
    Deploy {
        #[arg(long, default_value = "ferropod.toml")]
        config: PathBuf,
        #[arg(long, env = "FERROPOD_URL", default_value = "http://127.0.0.1:8080")]
        url: String,
        #[arg(long, env = "FERROPOD_TOKEN")]
        token: String,
        #[arg(long, default_value = "prod")]
        env: String,
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
    /// Inspect or reset persisted platform settings in core.db.
    Settings {
        #[command(subcommand)]
        action: SettingsCommands,
    },
    /// Manage Point-in-Time Recovery (PITR) WAL archives and timestamped restores.
    Pitr {
        #[command(subcommand)]
        action: PitrCommands,
    },
}

#[derive(Debug, Subcommand)]
enum PitrCommands {
    /// Show PITR archive status for tracked databases.
    Status {
        #[arg(long, env = "FERROPOD_DATA_DIR", default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, env = "FERROPOD_PITR_DIR")]
        pitr_dir: Option<PathBuf>,
    },
    /// List recoverable PITR timestamps (bases and segments).
    Points {
        #[arg(long, env = "FERROPOD_DATA_DIR", default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, env = "FERROPOD_PITR_DIR")]
        pitr_dir: Option<PathBuf>,
        #[arg(long)]
        db: Option<String>,
    },
    /// Run a single incremental PITR archive pass.
    Archive {
        #[arg(long, env = "FERROPOD_DATA_DIR", default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, env = "FERROPOD_PITR_DIR")]
        pitr_dir: Option<PathBuf>,
        #[arg(long, env = "FERROPOD_PITR_RETENTION_HOURS", default_value_t = 168)]
        retention_hours: u64,
    },
    /// Restore a database to a historical timestamp (writes to `--out` or stages into `.pending_restore`).
    Restore {
        #[arg(long, env = "FERROPOD_DATA_DIR", default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, env = "FERROPOD_PITR_DIR")]
        pitr_dir: Option<PathBuf>,
        /// Target database key (`core.db`, `kv.db`, `queue.db`, `search.db`, `actors.db`, or `dbs/<id>.db`).
        #[arg(long)]
        db: String,
        /// Target recovery timestamp in Unix epoch milliseconds.
        #[arg(long, required_unless_present = "to")]
        target_ts_ms: Option<i64>,
        /// Target recovery timestamp (Unix ms integer or RFC3339 timestamp).
        #[arg(long)]
        to: Option<String>,
        /// Output file path for standalone restored database.
        #[arg(long)]
        out: Option<PathBuf>,
        /// Stage restored database safely into `<data_dir>/.pending_restore`.
        #[arg(long, default_value_t = false)]
        stage_pending: bool,
    },
    /// Prune expired PITR segments while retaining needed base snapshots.
    Prune {
        #[arg(long, env = "FERROPOD_DATA_DIR", default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, env = "FERROPOD_PITR_DIR")]
        pitr_dir: Option<PathBuf>,
        #[arg(long, env = "FERROPOD_PITR_RETENTION_HOURS", default_value_t = 168)]
        retention_hours: u64,
    },
}

#[derive(Debug, Subcommand)]
enum SettingsCommands {
    /// Print effective platform settings, overrides, defaults, and runtime environment as JSON.
    Show {
        #[arg(long, env = "FERROPOD_DATA_DIR", default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, env = "FERROPOD_MASTER_KEY")]
        master_key: Option<String>,
    },
    /// Reset persisted platform settings (all or a specific section) back to defaults.
    Reset {
        /// Optional section to reset: all | domains | maintenance | runtime | rollback | alerts.
        #[arg(long)]
        section: Option<String>,
        #[arg(long, env = "FERROPOD_DATA_DIR", default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, env = "FERROPOD_MASTER_KEY")]
        master_key: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
enum TokenCommands {
    /// Create and print a new API / MCP token once.
    Create {
        #[arg(long)]
        name: String,
        #[arg(long, default_value = "admin")]
        scope: String,
        #[arg(long)]
        expires_in_days: Option<i64>,
        #[arg(long, env = "FERROPOD_DATA_DIR", default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, env = "FERROPOD_MASTER_KEY")]
        master_key: Option<String>,
    },
}

fn is_weak_master_key(key: &str) -> bool {
    let trimmed = key.trim();
    matches!(
        trimmed,
        "dev-insecure-master-key-change-me"
            | "change-this-strong-master-key"
            | "CHANGE_ME_TO_A_STRONG_RANDOM_SECRET"
            | "changeme"
            | "secret"
            | "password"
    ) || trimmed.eq_ignore_ascii_case("dev-insecure-master-key-change-me")
        || trimmed.eq_ignore_ascii_case("change-this-strong-master-key")
        || trimmed.eq_ignore_ascii_case("change_me_to_a_strong_random_secret")
}

fn validate_master_key_material(raw: &str, source_desc: &str) -> Result<String> {
    let trimmed = raw.trim();
    if is_weak_master_key(trimmed) {
        anyhow::bail!(
            "refusing to start with known weak placeholder master key from {source_desc}; provide a strong random key (>= {MIN_MASTER_KEY_BYTES} bytes) or unset FERROPOD_MASTER_KEY to use <data_dir>/master.key"
        );
    }
    if trimmed.len() < MIN_MASTER_KEY_BYTES {
        anyhow::bail!(
            "master key from {source_desc} must be at least {MIN_MASTER_KEY_BYTES} bytes long (got {} bytes)",
            trimmed.len()
        );
    }
    Ok(trimmed.to_string())
}

/// Resolve master key from explicit CLI/env value or `<data_dir>/master.key`.
/// On a brand-new `data_dir` (no `core.db` and no `.pending_restore`), when `allow_auto_init`
/// is `true`, generates 32 random bytes (64 hex chars) and writes `<data_dir>/master.key` (`0600`).
fn resolve_master_key(
    data_dir: &Path,
    explicit: Option<String>,
    allow_auto_init: bool,
) -> Result<String> {
    if let Some(raw) = explicit.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        return validate_master_key_material(raw, "FERROPOD_MASTER_KEY / --master-key");
    }

    let key_file = data_dir.join("master.key");
    match std::fs::symlink_metadata(&key_file) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                anyhow::bail!(
                    "refusing to read symlinked master key file {}",
                    key_file.display()
                );
            }
            let content = std::fs::read_to_string(&key_file)?;
            validate_master_key_material(&content, &key_file.display().to_string())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let core_exists = std::fs::symlink_metadata(data_dir.join("core.db")).is_ok()
                || std::fs::symlink_metadata(data_dir.join(".pending_restore")).is_ok();
            if core_exists {
                anyhow::bail!(
                    "existing database found in {} without {} and FERROPOD_MASTER_KEY is not set; refusing to guess master key",
                    data_dir.display(),
                    key_file.display()
                );
            }
            if !allow_auto_init {
                anyhow::bail!(
                    "master key not found at {} and FERROPOD_MASTER_KEY is not set",
                    key_file.display()
                );
            }

            std::fs::create_dir_all(data_dir)?;
            let mut key_bytes = [0u8; 32];
            let mut suffix_bytes = [0u8; 8];
            rand::rngs::OsRng.fill_bytes(&mut key_bytes);
            rand::rngs::OsRng.fill_bytes(&mut suffix_bytes);
            let generated = hex::encode(key_bytes);
            let tmp_path = data_dir.join(format!(".master.key.{}.tmp", hex::encode(suffix_bytes)));

            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut file = opts.open(&tmp_path)?;
            if let Err(err) = file
                .write_all(format!("{generated}\n").as_bytes())
                .and_then(|_| file.sync_all())
            {
                drop(file);
                let _ = std::fs::remove_file(&tmp_path);
                return Err(err.into());
            }
            drop(file);

            if let Err(err) = std::fs::rename(&tmp_path, &key_file) {
                let _ = std::fs::remove_file(&tmp_path);
                return Err(err.into());
            }

            warn!(
                path = %key_file.display(),
                "FERROPOD_MASTER_KEY is not set; generated a new 256-bit master key at {}. Back up this file or set FERROPOD_MASTER_KEY!",
                key_file.display()
            );
            Ok(generated)
        }
        Err(e) => Err(e.into()),
    }
}

fn sanitize_systemd_field(raw: &str) -> String {
    raw.chars()
        .filter(|c| !matches!(c, '\r' | '\n' | '\0') && !c.is_control())
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn render_systemd_unit(
    data_dir: &Path,
    bind: SocketAddr,
    https_bind: Option<SocketAddr>,
    acme_domain: &[String],
    acme_email: Option<&str>,
    http_redirect_https: bool,
    profile: Profile,
    bin_path: &Path,
) -> String {
    let prof_str = match profile {
        Profile::Auto => "auto",
        Profile::LowMem => "low-mem",
        Profile::Standard => "standard",
        Profile::HighPerf => "high-perf",
    };
    let clean_bin = sanitize_systemd_field(&bin_path.to_string_lossy());
    let clean_data = sanitize_systemd_field(&data_dir.to_string_lossy());
    let mut exec =
        format!("{clean_bin} serve --profile {prof_str} --bind {bind} --data-dir {clean_data}");
    if let Some(hb) = https_bind {
        exec.push_str(&format!(" --https-bind {hb}"));
    }
    for d in acme_domain {
        let clean_d = sanitize_systemd_field(d);
        if !clean_d.trim().is_empty() {
            exec.push_str(&format!(" --acme-domain {}", clean_d.trim()));
        }
    }
    if let Some(email) = acme_email {
        let clean_email = sanitize_systemd_field(email);
        if !clean_email.trim().is_empty() {
            exec.push_str(&format!(" --acme-email {}", clean_email.trim()));
        }
    }
    if http_redirect_https {
        exec.push_str(" --http-redirect-https");
    }
    let needs_cap_bind = bind.port() < 1024
        || https_bind.map(|b| b.port() < 1024).unwrap_or(false)
        || !acme_domain.is_empty();
    let cap_line = if needs_cap_bind {
        "\nAmbientCapabilities=CAP_NET_BIND_SERVICE\nCapabilityBoundingSet=CAP_NET_BIND_SERVICE"
    } else {
        ""
    };
    format!(
        "[Unit]
Description=ferropod AI-Native Self-Hosted PaaS
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
EnvironmentFile=-/etc/ferropod/ferropod.env
ExecStart={exec}
NoNewPrivileges=true
ProtectHome=true
Restart=always
RestartSec=3
LimitNOFILE=65535{cap_line}

[Install]
WantedBy=multi-user.target"
    )
}

fn sanitize_openrc_field(raw: &str) -> String {
    raw.chars()
        .filter(|c| {
            !c.is_control()
                && !c.is_whitespace()
                && !matches!(
                    c,
                    '"' | '\'' | '`' | '$' | ';' | '|' | '&' | '\\' | '(' | ')' | '<' | '>'
                )
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn render_openrc_service(
    data_dir: &Path,
    bind: SocketAddr,
    https_bind: Option<SocketAddr>,
    acme_domain: &[String],
    acme_email: Option<&str>,
    http_redirect_https: bool,
    profile: Profile,
    bin_path: &Path,
) -> String {
    let prof_str = match profile {
        Profile::Auto => "auto",
        Profile::LowMem => "low-mem",
        Profile::Standard => "standard",
        Profile::HighPerf => "high-perf",
    };
    let clean_bin = sanitize_openrc_field(&bin_path.to_string_lossy());
    let clean_data = sanitize_openrc_field(&data_dir.to_string_lossy());
    let mut args = format!("serve --profile {prof_str} --bind {bind} --data-dir {clean_data}");
    if let Some(hb) = https_bind {
        args.push_str(&format!(" --https-bind {hb}"));
    }
    for d in acme_domain {
        let clean_d = sanitize_openrc_field(d);
        if !clean_d.is_empty() {
            args.push_str(&format!(" --acme-domain {clean_d}"));
        }
    }
    if let Some(email) = acme_email {
        let clean_email = sanitize_openrc_field(email);
        if !clean_email.is_empty() {
            args.push_str(&format!(" --acme-email {clean_email}"));
        }
    }
    if http_redirect_https {
        args.push_str(" --http-redirect-https");
    }
    format!(
        "#!/sbin/openrc-run

name=\"ferropod\"
description=\"ferropod AI-Native Self-Hosted PaaS\"
supervisor=\"supervise-daemon\"
command=\"{clean_bin}\"
command_args=\"{args}\"
output_log=\"/var/log/ferropod.log\"
error_log=\"/var/log/ferropod.log\"
rc_ulimit=\"-n 65535\"
respawn_delay=3
respawn_max=0

depend() {{
    need net
    after firewall
}}

start_pre() {{
    if [ -r /etc/ferropod/ferropod.env ]; then
        while IFS= read -r _fp_line || [ -n \"$_fp_line\" ]; do
            case \"$_fp_line\" in
                \"\"|\\#*) continue ;;
                *=*) export \"${{_fp_line%%=*}}=${{_fp_line#*=}}\" ;;
            esac
        done < /etc/ferropod/ferropod.env
    fi
    checkpath --directory --mode 0750 \"{clean_data}\"
}}"
    )
}

async fn copy_staged_db_no_symlink(src: &Path, dest: &Path) -> Result<()> {
    let src_meta = tokio::fs::symlink_metadata(src).await?;
    if src_meta.file_type().is_symlink() || !src_meta.is_file() {
        anyhow::bail!(
            "refusing to restore non-regular or symlinked file {}",
            src.display()
        );
    }
    if let Some(parent) = dest.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    for suffix in ["-wal", "-log", "-shm"] {
        let dest_sidecar = PathBuf::from(format!("{}{}", dest.display(), suffix));
        if tokio::fs::symlink_metadata(&dest_sidecar).await.is_ok() {
            let _ = tokio::fs::remove_file(&dest_sidecar).await;
        }
    }
    tokio::fs::copy(src, dest).await?;
    for suffix in ["-wal", "-log", "-shm"] {
        let src_sidecar = PathBuf::from(format!("{}{}", src.display(), suffix));
        if let Ok(sc_meta) = tokio::fs::symlink_metadata(&src_sidecar).await {
            if !sc_meta.file_type().is_symlink() && sc_meta.is_file() {
                let dest_sidecar = PathBuf::from(format!("{}{}", dest.display(), suffix));
                tokio::fs::copy(&src_sidecar, &dest_sidecar).await?;
            }
        }
    }
    Ok(())
}

async fn apply_pending_restore(cfg: &Config) -> Result<()> {
    let pending = cfg.data_dir.join(".pending_restore");
    let meta = match tokio::fs::symlink_metadata(&pending).await {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    if meta.file_type().is_symlink() {
        anyhow::bail!(
            "refusing to apply symlinked pending restore at {}",
            pending.display()
        );
    }

    let stage_dir = if meta.is_file() {
        let raw = tokio::fs::read_to_string(&pending).await?;
        let target = PathBuf::from(raw.trim());
        let target_meta = tokio::fs::symlink_metadata(&target).await?;
        if target_meta.file_type().is_symlink() || !target_meta.is_dir() {
            anyhow::bail!(
                "invalid pending restore target directory {}",
                target.display()
            );
        }
        target
    } else if meta.is_dir() {
        pending.clone()
    } else {
        return Ok(());
    };

    for (name, dest) in [
        ("core.db", cfg.core_db_path()),
        ("kv.db", cfg.kv_db_path()),
        ("queue.db", cfg.queue_db_path()),
        ("search.db", cfg.search_db_path()),
        ("actors.db", cfg.actor_db_path()),
    ] {
        let src = stage_dir.join(name);
        if tokio::fs::symlink_metadata(&src).await.is_ok() {
            copy_staged_db_no_symlink(&src, &dest).await?;
        }
    }

    let src_dbs = stage_dir.join("dbs");
    if let Ok(dbs_meta) = tokio::fs::symlink_metadata(&src_dbs).await {
        if dbs_meta.file_type().is_symlink() {
            anyhow::bail!(
                "refusing to restore symlinked dbs dir {}",
                src_dbs.display()
            );
        }
        if dbs_meta.is_dir() {
            let dest_dbs = cfg.user_dbs_dir();
            tokio::fs::create_dir_all(&dest_dbs).await?;
            let mut rd = tokio::fs::read_dir(&src_dbs).await?;
            while let Some(entry) = rd.next_entry().await? {
                let ft = entry.file_type().await?;
                if ft.is_symlink() || !ft.is_file() {
                    continue;
                }
                let fname = entry.file_name().to_string_lossy().to_string();
                if !fname.ends_with(".db") {
                    continue;
                }
                let mapped = fname
                    .rsplit_once("__")
                    .map(|(_, rest)| rest)
                    .unwrap_or(&fname);
                if mapped.is_empty()
                    || mapped.contains('/')
                    || mapped.contains('\\')
                    || mapped.contains("..")
                {
                    continue;
                }
                copy_staged_db_no_symlink(&entry.path(), &dest_dbs.join(mapped)).await?;
            }
        }
    }

    let src_search = stage_dir.join("search");
    if let Ok(search_meta) = tokio::fs::symlink_metadata(&src_search).await {
        if search_meta.file_type().is_symlink() {
            anyhow::bail!(
                "refusing to restore symlinked search dir {}",
                src_search.display()
            );
        }
        if search_meta.is_dir() {
            let dest_search = cfg.search_indexes_dir();
            tokio::fs::create_dir_all(&dest_search).await?;
            let mut rd = tokio::fs::read_dir(&src_search).await?;
            while let Some(entry) = rd.next_entry().await? {
                let ft = entry.file_type().await?;
                if ft.is_symlink() || !ft.is_dir() {
                    continue;
                }
                let idx_id = entry.file_name().to_string_lossy().to_string();
                if idx_id.is_empty()
                    || !idx_id
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
                {
                    continue;
                }
                let target_dir = dest_search.join(&idx_id);
                if tokio::fs::symlink_metadata(&target_dir).await.is_ok() {
                    tokio::fs::remove_dir_all(&target_dir).await?;
                }
                tokio::fs::create_dir_all(&target_dir).await?;
                let mut inner_rd = tokio::fs::read_dir(entry.path()).await?;
                while let Some(file_entry) = inner_rd.next_entry().await? {
                    let ftype = file_entry.file_type().await?;
                    if ftype.is_symlink() || !ftype.is_file() {
                        continue;
                    }
                    let fname = file_entry.file_name();
                    let fname_s = fname.to_string_lossy();
                    if fname_s.ends_with(".lock") || fname_s.ends_with(".tmp") {
                        continue;
                    }
                    tokio::fs::copy(file_entry.path(), target_dir.join(&fname)).await?;
                }
            }
        }
    }

    if meta.is_dir() {
        tokio::fs::remove_dir_all(&pending).await?;
    } else {
        tokio::fs::remove_file(&pending).await?;
    }
    info!(
        "applied pending snapshot restore from {}",
        stage_dir.display()
    );
    Ok(())
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    let otlp_cfg = match &cli.command {
        Commands::Serve {
            otlp_endpoint,
            otlp_headers,
            otlp_service_name,
            ..
        } => telemetry::build_otlp_config(
            otlp_endpoint.as_deref(),
            otlp_headers.as_deref(),
            otlp_service_name.as_deref(),
        )?,
        _ => OtlpConfig::default(),
    };
    let startup_features = match &cli.command {
        Commands::Serve { data_dir, .. } | Commands::Dev { data_dir, .. } => {
            StartupFeatures::load(data_dir)?
        }
        _ => StartupFeatures::default(),
    };
    let exporter_config = if startup_features.otlp_enabled == Some(false) {
        OtlpConfig::default()
    } else {
        otlp_cfg.clone()
    };
    let (otlp_layer, otlp_exporter) = telemetry::init_otlp(&exporter_config)?;

    let is_mcp_stdio = matches!(cli.command, Commands::Mcp { .. });
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "ferropod=info,tower_http=info".into());
    if is_mcp_stdio {
        tracing_subscriber::registry()
            .with(env_filter)
            .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
            .init();
    } else {
        tracing_subscriber::registry()
            .with(env_filter)
            .with(otlp_layer)
            .with(tracing_subscriber::fmt::layer())
            .init();
    }

    let worker_threads = match &cli.command {
        Commands::Serve { profile, .. } => match profile.resolve() {
            Profile::LowMem => ferropod::config::detect_cpu_cores().clamp(1, 2),
            Profile::Standard | Profile::Auto => ferropod::config::detect_cpu_cores().clamp(2, 16),
            Profile::HighPerf => ferropod::config::detect_cpu_cores().clamp(4, 64),
        },
        Commands::Dev { .. } => match Profile::Auto.resolve() {
            Profile::LowMem => ferropod::config::detect_cpu_cores().clamp(1, 2),
            Profile::Standard | Profile::Auto => ferropod::config::detect_cpu_cores().clamp(2, 16),
            Profile::HighPerf => ferropod::config::detect_cpu_cores().clamp(4, 64),
        },
        _ => 2,
    };

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .enable_all()
        .build()?;

    rt.block_on(async_main(cli, otlp_cfg, otlp_exporter, startup_features))
}

async fn init_service(cfg: &Config) -> Result<PlatformService> {
    tokio::fs::create_dir_all(&cfg.data_dir).await?;
    apply_pending_restore(cfg).await?;
    tokio::fs::create_dir_all(cfg.artifacts_dir()).await?;

    let core_store = Arc::new(TursoCoreStore::open(&cfg.core_db_path()).await?);
    let kv_store =
        Arc::new(TursoKvStore::open(&cfg.kv_db_path(), cfg.max_ephemeral_kv_entries).await?);
    kv_store
        .migrate_from_legacy_core(core_store.database())
        .await?;
    let queue_store = Arc::new(TursoQueueStore::open(&cfg.queue_db_path()).await?);
    let user_dbs = Arc::new(TursoUserDbManager::with_limits(
        cfg.user_dbs_dir(),
        cfg.max_open_user_dbs,
        cfg.db_cache_size_kb,
        cfg.db_max_query_result_bytes,
    )?);
    let blob_store: Arc<dyn ObjectStore> = match cfg.blob_backend {
        BlobBackend::Fs => Arc::new(FsBlobStore::new(
            cfg.blobs_dir(),
            core_store.clone(),
            cfg.blob_gc_grace_secs,
        )?),
        BlobBackend::S3 => Arc::new(S3BlobStore::from_config(
            &cfg.s3_backend,
            cfg.data_dir.join(".tmp").join("s3_blobs"),
            core_store.clone(),
            cfg.blob_gc_grace_secs,
        )?),
    };
    let log_store = Arc::new(DailyLogStore::open(cfg.logs_dir(), cfg.log_channel_capacity).await?);

    let svc = PlatformService::new(
        cfg.clone(),
        PlatformDeps {
            projects: core_store.clone(),
            secrets: core_store.clone(),
            tokens: core_store.clone(),
            registry: core_store.clone(),
            kv: kv_store,
            queue: queue_store,
            objects: blob_store,
            db: user_dbs,
            logs: log_store,
        },
    )
    .await?;

    Ok(svc)
}

async fn async_main(
    cli: Cli,
    otlp_cfg: OtlpConfig,
    otlp_exporter: Option<OtlpExporter>,
    startup_features: StartupFeatures,
) -> Result<()> {
    match cli.command {
        Commands::Serve {
            profile,
            search_vector_quantization,
            bind,
            https_bind,
            tls_cert,
            tls_key,
            acme_domain,
            acme_email,
            acme_staging,
            http_redirect_https,
            local_api_host,
            local_api_upstream,
            local_api_prefix,
            wasm_allow_private_outbound,
            data_dir,
            master_key,
            otlp_endpoint: _,
            otlp_headers: _,
            otlp_service_name: _,
            redis_bind,
            redis_default_ns,
            s3_bind,
            s3_access_key,
            s3_secret_key,
            blob_backend,
            s3_backend_endpoint,
            s3_backend_bucket,
            s3_backend_region,
            s3_backend_access_key,
            s3_backend_secret_key,
            s3_backend_prefix,
            s3_backend_path_style,
            offsite_s3_endpoint,
            offsite_s3_bucket,
            offsite_s3_region,
            offsite_s3_access_key,
            offsite_s3_secret_key,
            offsite_s3_prefix,
            offsite_s3_path_style,
            pitr_enabled,
            pitr_dir,
            pitr_interval_secs,
            pitr_retention_hours,
        } => {
            let resolved_key = resolve_master_key(&data_dir, master_key, true)?;
            let mut cfg = Config::for_profile(profile, bind, data_dir, resolved_key);
            cfg.wasm_allow_private_outbound = wasm_allow_private_outbound;
            cfg.search_vector_quantization = search_vector_quantization;
            cfg.otlp = otlp_cfg;
            cfg.redis_bind = redis_bind;
            let trimmed_ns = redis_default_ns.trim();
            if !trimmed_ns.is_empty() {
                cfg.redis_default_ns = trimmed_ns.to_string();
            }
            let s3_ak = s3_access_key
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let s3_sk = s3_secret_key
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            anyhow::ensure!(
                s3_ak.is_some() == s3_sk.is_some(),
                "--s3-access-key and --s3-secret-key must both be provided"
            );
            cfg.s3_bind = s3_bind;
            cfg.s3_access_key = s3_ak;
            cfg.s3_secret_key = s3_sk;
            cfg.blob_backend = blob_backend;
            cfg.s3_backend = S3StorageConfig {
                endpoint: s3_backend_endpoint,
                bucket: s3_backend_bucket,
                region: s3_backend_region,
                access_key: s3_backend_access_key,
                secret_key: s3_backend_secret_key,
                prefix: s3_backend_prefix,
                path_style: s3_backend_path_style,
            };
            cfg.offsite_backup = S3StorageConfig {
                endpoint: offsite_s3_endpoint,
                bucket: offsite_s3_bucket,
                region: offsite_s3_region,
                access_key: offsite_s3_access_key,
                secret_key: offsite_s3_secret_key,
                prefix: offsite_s3_prefix,
                path_style: offsite_s3_path_style,
            };
            cfg.pitr = PitrConfig {
                enabled: pitr_enabled,
                dir: pitr_dir,
                interval_secs: pitr_interval_secs.max(1),
                retention_hours: pitr_retention_hours.max(1),
            };
            let tls_active = tls_cert.is_some()
                || tls_key.is_some()
                || !acme_domain.is_empty()
                || acme_email.is_some()
                || acme_staging
                || https_bind.is_some();
            let effective_https_bind = if tls_active {
                Some(https_bind.unwrap_or_else(|| "0.0.0.0:443".parse().expect("valid HTTPS bind")))
            } else {
                None
            };
            cfg.tls = TlsConfig {
                https_bind,
                cert_path: tls_cert,
                key_path: tls_key,
                acme_domains: acme_domain,
                acme_email,
                acme_staging,
                http_redirect_https,
            };
            startup_features.apply(&mut cfg)?;
            StartupFeatures::validate_listeners(&cfg, effective_https_bind)?;
            if let Some((host, upstream)) = local_api_host.zip(local_api_upstream) {
                let mut listeners = vec![bind];
                if let Some(https_listener) = effective_https_bind {
                    listeners.push(https_listener);
                }
                if let Some(s3_listener) = cfg.s3_bind {
                    listeners.push(s3_listener);
                }
                cfg.local_api = Some(LocalApiConfig::validated(
                    host.as_str(),
                    local_api_prefix.as_deref(),
                    upstream,
                    &listeners,
                )?);
            }
            run_server(cfg, false, otlp_exporter).await?;
        }
        Commands::Dev { bind, data_dir } => {
            let resolved_key = match resolve_master_key(&data_dir, None, true) {
                Ok(k) => k,
                Err(_) => "dev-insecure-master-key-change-me".to_string(),
            };
            let mut cfg = Config::for_profile(Profile::Auto, bind, data_dir, resolved_key);
            cfg.development_mode = true;
            cfg.wasm_allow_private_outbound = true;
            startup_features.apply(&mut cfg)?;
            StartupFeatures::validate_listeners(&cfg, None)?;
            run_server(cfg, true, None).await?;
        }
        Commands::Token { action } => match action {
            TokenCommands::Create {
                name,
                scope,
                expires_in_days,
                data_dir,
                master_key,
            } => {
                let resolved_key = resolve_master_key(&data_dir, master_key, true)?;
                let cfg = Config::for_profile(
                    Profile::Standard,
                    "127.0.0.1:8080".parse().unwrap(),
                    data_dir,
                    resolved_key,
                );
                let svc = init_service(&cfg).await?;
                let parsed_scope = TokenScope::parse(&scope)?;
                let expires_at = match expires_in_days {
                    Some(days) => {
                        if !(1..=36_500).contains(&days) {
                            anyhow::bail!("expires_in_days must be between 1 and 36500");
                        }
                        Some(chrono::Utc::now().timestamp().saturating_add(days * 86_400))
                    }
                    None => None,
                };
                let caller = Caller::system("cli");
                let (meta, raw) = svc
                    .create_token(&caller, &name, parsed_scope, expires_at)
                    .await?;
                println!("Created token {} (scope={}):", meta.id, meta.scope.as_str());
                println!("{raw}");
                let _ = svc.flush_and_checkpoint().await;
            }
        },
        Commands::Snapshot {
            out,
            data_dir,
            master_key,
        } => {
            let resolved_key = resolve_master_key(&data_dir, master_key, false)?;
            let cfg = Config::for_profile(
                Profile::Standard,
                "127.0.0.1:8080".parse().unwrap(),
                data_dir,
                resolved_key,
            );
            let svc = init_service(&cfg).await?;
            let caller = Caller::system("cli");
            let count = svc.create_snapshot(&caller, &out).await?;
            println!(
                "Snapshot complete at {} ({count} user databases)",
                out.display()
            );
        }
        Commands::InstallSystemd {
            data_dir,
            bind,
            https_bind,
            acme_domain,
            acme_email,
            http_redirect_https,
            profile,
            bin_path,
        } => {
            let unit = render_systemd_unit(
                &data_dir,
                bind,
                https_bind,
                &acme_domain,
                acme_email.as_deref(),
                http_redirect_https,
                profile,
                &bin_path,
            );
            println!("{unit}");
        }
        Commands::InstallOpenrc {
            data_dir,
            bind,
            https_bind,
            acme_domain,
            acme_email,
            http_redirect_https,
            profile,
            bin_path,
        } => {
            let script = render_openrc_service(
                &data_dir,
                bind,
                https_bind,
                &acme_domain,
                acme_email.as_deref(),
                http_redirect_https,
                profile,
                &bin_path,
            );
            println!("{script}");
        }
        Commands::Update {
            check,
            version,
            force,
            no_restart,
        } => {
            if check {
                let res = update::check_for_update().await?;
                println!("Current version : v{}", res.current_version);
                println!("Target platform : {}", res.target);
                println!("Install mode    : {}", res.install_mode);
                match res.latest {
                    Some(rel) => {
                        println!("Latest release  : {} ({})", rel.tag, rel.html_url);
                        if res.update_available {
                            println!("Status          : Update available! Run `ferropod update` to upgrade.");
                        } else {
                            println!("Status          : Up to date.");
                        }
                    }
                    None => {
                        println!("Latest release  : none published yet in {}", res.repo);
                    }
                }
            } else {
                let _lock = update::UpdateLock::try_acquire()
                    .ok_or_else(|| anyhow::anyhow!("another update is already in progress"))?;
                println!(
                    "Checking GitHub Releases ({}) for {}...",
                    update::update_repo(),
                    version.as_deref().unwrap_or("latest")
                );
                let res = update::apply_update(version.as_deref(), force, false).await?;
                println!("{}", res.message);
                println!("Binary path     : {}", res.binary_path);
                if let Some(bak) = &res.backup_path {
                    println!("Backup saved to : {bak}");
                }
                if res.checksum_verified {
                    println!("SHA-256         : verified");
                }
                if !no_restart && res.new_version != res.previous_version {
                    #[cfg(target_os = "linux")]
                    {
                        let systemd_active = tokio::process::Command::new("systemctl")
                            .args(["is-active", "--quiet", "ferropod"])
                            .status()
                            .await
                            .map(|s| s.success())
                            .unwrap_or(false);
                        if systemd_active {
                            println!("Restarting systemd service `ferropod`...");
                            let st = tokio::process::Command::new("systemctl")
                                .args(["restart", "ferropod"])
                                .status()
                                .await;
                            match st {
                                Ok(s) if s.success() => println!("Service `ferropod` restarted."),
                                Ok(s) => eprintln!(
                                    "Warning: `systemctl restart ferropod` exited with {s}"
                                ),
                                Err(e) => {
                                    eprintln!("Warning: failed to restart systemd service: {e}")
                                }
                            }
                        } else {
                            let openrc_active = tokio::process::Command::new("rc-service")
                                .args(["ferropod", "status"])
                                .stdout(std::process::Stdio::null())
                                .stderr(std::process::Stdio::null())
                                .status()
                                .await
                                .map(|s| s.success())
                                .unwrap_or(false);
                            if openrc_active {
                                println!("Restarting OpenRC service `ferropod`...");
                                let st = tokio::process::Command::new("rc-service")
                                    .args(["ferropod", "restart"])
                                    .status()
                                    .await;
                                match st {
                                    Ok(s) if s.success() => {
                                        println!("OpenRC service `ferropod` restarted.")
                                    }
                                    Ok(s) => eprintln!(
                                        "Warning: `rc-service ferropod restart` exited with {s}"
                                    ),
                                    Err(e) => {
                                        eprintln!("Warning: failed to restart OpenRC service: {e}")
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        Commands::Mcp {
            data_dir,
            master_key,
            scope,
        } => {
            use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
            let parsed_scope = TokenScope::parse(&scope)?;
            let caller = Caller {
                actor: "cli-mcp".into(),
                scope: parsed_scope,
            };
            let resolved_key = resolve_master_key(&data_dir, master_key, true)?;
            let cfg = Config::for_profile(
                Profile::Auto,
                "127.0.0.1:8080".parse().unwrap(),
                data_dir,
                resolved_key,
            );
            let svc = init_service(&cfg).await?;
            let mut reader = tokio::io::BufReader::new(tokio::io::stdin()).lines();
            let mut stdout = tokio::io::stdout();
            while let Some(line) = reader.next_line().await? {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let val: serde_json::Value = match serde_json::from_str(trimmed) {
                    Ok(v) => v,
                    Err(e) => {
                        let err_json = serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": null,
                            "error": { "code": -32700, "message": format!("parse error: {e}") }
                        });
                        let mut out_line = serde_json::to_vec(&err_json)?;
                        out_line.push(b'\n');
                        stdout.write_all(&out_line).await?;
                        stdout.flush().await?;
                        continue;
                    }
                };
                if let Some(resp) = ferropod::web::mcp::handle_rpc(&svc, &caller, val).await {
                    let mut out_line = serde_json::to_vec(&resp)?;
                    out_line.push(b'\n');
                    stdout.write_all(&out_line).await?;
                    stdout.flush().await?;
                }
            }
            let _ = svc.flush_and_checkpoint().await;
        }
        Commands::Init {
            dir,
            name,
            template,
            force,
        } => {
            let files =
                ferropod::deploy_cli::init_project_with_force(&dir, &name, &template, force)?;
            println!(
                "Initialized FerroPod project '{}' (template={}):",
                name, template
            );
            for f in files {
                println!("  + {}", f.display());
            }
        }
        Commands::Deploy {
            config,
            url,
            token,
            env,
            dry_run,
        } => {
            let target_env = ferropod::core::model::TargetEnv::parse(&env)?;
            let summary =
                ferropod::deploy_cli::deploy_manifest(ferropod::deploy_cli::DeployOptions {
                    config_path: config,
                    server_url: url,
                    token,
                    target_env,
                    dry_run,
                })
                .await?;
            println!("{}", serde_json::to_string_pretty(&summary)?);
        }
        Commands::Settings { action } => match action {
            SettingsCommands::Show {
                data_dir,
                master_key,
            } => {
                let resolved_key = resolve_master_key(&data_dir, master_key, false)?;
                let cfg = Config::for_profile(
                    Profile::Auto,
                    "127.0.0.1:8080".parse().unwrap(),
                    data_dir,
                    resolved_key,
                );
                let svc = init_service(&cfg).await?;
                let caller = Caller::system("cli");
                let bundle = svc.get_platform_settings(&caller).await?;
                println!("{}", serde_json::to_string_pretty(&bundle)?);
            }
            SettingsCommands::Reset {
                section,
                data_dir,
                master_key,
            } => {
                let resolved_key = resolve_master_key(&data_dir, master_key, false)?;
                let cfg = Config::for_profile(
                    Profile::Auto,
                    "127.0.0.1:8080".parse().unwrap(),
                    data_dir,
                    resolved_key,
                );
                let svc = init_service(&cfg).await?;
                let caller = Caller::system("cli");
                let bundle = svc
                    .reset_platform_settings(&caller, section.as_deref())
                    .await?;
                println!("{}", serde_json::to_string_pretty(&bundle)?);
                let _ = svc.flush_and_checkpoint().await;
            }
        },
        Commands::Pitr { action } => match action {
            PitrCommands::Status { data_dir, pitr_dir } => {
                let mgr = PitrManager::from_data_dir(
                    &data_dir,
                    PitrConfig {
                        enabled: true,
                        dir: pitr_dir,
                        ..PitrConfig::default()
                    },
                );
                println!("{}", serde_json::to_string_pretty(&mgr.status()?)?);
            }
            PitrCommands::Points {
                data_dir,
                pitr_dir,
                db,
            } => {
                let mgr = PitrManager::from_data_dir(
                    &data_dir,
                    PitrConfig {
                        enabled: true,
                        dir: pitr_dir,
                        ..PitrConfig::default()
                    },
                );
                println!(
                    "{}",
                    serde_json::to_string_pretty(&mgr.list_points(db.as_deref())?)?
                );
            }
            PitrCommands::Archive {
                data_dir,
                pitr_dir,
                retention_hours,
            } => {
                let mgr = PitrManager::from_data_dir(
                    &data_dir,
                    PitrConfig {
                        enabled: true,
                        dir: pitr_dir,
                        retention_hours: retention_hours.max(1),
                        ..PitrConfig::default()
                    },
                );
                let summary = mgr.archive_once().await?;
                println!("{}", serde_json::to_string_pretty(&summary)?);
            }
            PitrCommands::Restore {
                data_dir,
                pitr_dir,
                db,
                target_ts_ms,
                to,
                out,
                stage_pending,
            } => {
                if out.is_none() && !stage_pending {
                    anyhow::bail!("specify `--out <path>` or `--stage-pending`");
                }
                let ts_ms = match (target_ts_ms, to.as_deref()) {
                    (Some(ms), _) => ms,
                    (None, Some(raw)) => parse_pitr_timestamp_ms(raw)?,
                    (None, None) => anyhow::bail!("specify `--target-ts-ms` or `--to`"),
                };
                let mgr = PitrManager::from_data_dir(
                    &data_dir,
                    PitrConfig {
                        enabled: true,
                        dir: pitr_dir,
                        ..PitrConfig::default()
                    },
                );
                let outcome = if stage_pending {
                    mgr.stage_restore_to_pending(&db, ts_ms).await?
                } else {
                    mgr.restore_db_to_timestamp(&db, ts_ms, out.as_deref().unwrap())
                        .await?
                };
                println!("{}", serde_json::to_string_pretty(&outcome)?);
            }
            PitrCommands::Prune {
                data_dir,
                pitr_dir,
                retention_hours,
            } => {
                let mgr = PitrManager::from_data_dir(
                    &data_dir,
                    PitrConfig {
                        enabled: true,
                        dir: pitr_dir,
                        retention_hours: retention_hours.max(1),
                        ..PitrConfig::default()
                    },
                );
                let summary = mgr.prune_expired().await?;
                println!("{}", serde_json::to_string_pretty(&summary)?);
            }
        },
    }
    Ok(())
}

fn parse_pitr_timestamp_ms(raw: &str) -> Result<i64> {
    let trimmed = raw.trim();
    if let Ok(ms) = trimmed.parse::<i64>() {
        return Ok(ms);
    }
    let dt = chrono::DateTime::parse_from_rfc3339(trimmed)
        .map_err(|e| anyhow::anyhow!("invalid PITR timestamp '{trimmed}': {e}"))?;
    Ok(dt.timestamp_millis())
}

async fn run_server(
    cfg: Config,
    dev_mode: bool,
    otlp_exporter: Option<OtlpExporter>,
) -> Result<()> {
    fd_handoff::adopt_from_env();
    let svc = init_service(&cfg).await?;
    let dev_caller = Caller::system("dev");

    if dev_mode && svc.list_tokens(&dev_caller).await?.is_empty() {
        let (_, raw) = svc
            .create_token(&dev_caller, "dev-admin", TokenScope::Admin, None)
            .await?;
        info!("dev mode initialized admin token");
        eprintln!("DEV ADMIN TOKEN: {raw}");
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let maint_handle = tokio::spawn(run_maintenance_loop(svc.clone(), shutdown_rx.clone()));
    let otlp_handle =
        otlp_exporter.map(|exp| exp.spawn(svc.metrics().clone(), shutdown_rx.clone()));
    let resp_handle = if let Some(redis_addr) = cfg.redis_bind {
        Some(
            resp::bind_and_spawn_resp_server(
                redis_addr,
                svc.clone(),
                cfg.redis_default_ns.clone(),
                shutdown_rx,
            )
            .await?,
        )
    } else {
        None
    };
    let mut restart_rx = update::init_restart_channel();

    let app = build_router(svc.clone());
    let s3_listener = match cfg.s3_bind {
        Some(addr) => Some(tokio::net::TcpListener::bind(addr).await?),
        None => None,
    };
    let (s3_stop_tx, s3_stop_rx) = watch::channel(false);
    let s3_handle = s3_listener.map(|listener| {
        let s3_svc = svc.clone();
        tokio::spawn(async move {
            if let Err(err) =
                ferropod::gateway::s3_api::serve_s3_listener(listener, s3_svc, s3_stop_rx).await
            {
                tracing::error!(error = %err, "S3 TCP listener exited with error");
            }
        })
    });
    let stop_fut = async move {
        tokio::select! {
            reason = shutdown_or_reload_signal() => {
                if reason == ShutdownReason::Reload {
                    update::request_restart();
                }
            }
            _ = async {
                while !*restart_rx.borrow() {
                    if restart_rx.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                }
            } => {
                info!("received self-update restart signal, initiating graceful shutdown");
            }
        }
        let _ = s3_stop_tx.send(true);
    };
    let serve_res = serve_http_and_https(&cfg, &svc, app, stop_fut).await;

    let _ = shutdown_tx.send(true);
    if let Some(handle) = s3_handle {
        let _ = tokio::time::timeout(std::time::Duration::from_secs(15), handle).await;
    }
    let _ = tokio::time::timeout(std::time::Duration::from_secs(15), maint_handle).await;
    if let Some(handle) = otlp_handle {
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), handle).await;
    }
    if let Some(handle) = resp_handle {
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), handle).await;
    }
    let _ = svc.flush_and_checkpoint().await;
    drop(svc);
    serve_res?;
    info!("ferropod shutdown complete");

    if update::is_restart_requested() {
        info!("re-executing ferropod binary with listener FD handoff");
        update::exec_self_restart()?;
    } else {
        fd_handoff::clear_active_listeners();
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn master_key_bootstrap_rejects_weak_and_persists_random_key() {
        let dir = tempfile::tempdir().unwrap();

        // Reject weak placeholders and short keys
        for bad in [
            "dev-insecure-master-key-change-me",
            "change-this-strong-master-key",
            "CHANGE_ME_TO_A_STRONG_RANDOM_SECRET",
            "too-short-key",
        ] {
            assert!(resolve_master_key(dir.path(), Some(bad.to_string()), true).is_err());
        }

        // Fresh directory without core.db auto-generates 64-char hex master.key with 0600 mode
        let generated = resolve_master_key(dir.path(), None, true).unwrap();
        assert_eq!(generated.len(), 64);
        let key_path = dir.path().join("master.key");
        assert!(key_path.exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&key_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        // Subsequent fallback reads persisted master.key even when allow_auto_init is false
        let loaded = resolve_master_key(dir.path(), Some(String::new()), false).unwrap();
        assert_eq!(loaded, generated);

        // Existing core.db without master.key refuses to guess
        let existing_dir = tempfile::tempdir().unwrap();
        std::fs::write(existing_dir.path().join("core.db"), b"sqlite").unwrap();
        assert!(resolve_master_key(existing_dir.path(), None, true).is_err());
    }

    #[test]
    fn systemd_unit_strips_newlines_and_hardens_service() {
        let unit = render_systemd_unit(
            Path::new("/var/lib/ferropod\nEvil=1"),
            "0.0.0.0:80".parse().unwrap(),
            None,
            &["app.example.com\r\nExecStartPost=/bin/sh".to_string()],
            Some("ops@example.com\nUser=nobody"),
            true,
            Profile::LowMem,
            Path::new("/usr/local/bin/ferropod"),
        );
        assert!(unit.contains("EnvironmentFile=-/etc/ferropod/ferropod.env"));
        assert!(unit.contains("NoNewPrivileges=true"));
        assert!(unit.contains("ProtectHome=true"));
        assert!(!unit.contains("CHANGE_ME_TO_A_STRONG_RANDOM_SECRET"));
        assert!(!unit.contains("\nEvil=1"));
        assert!(!unit.contains("\nExecStartPost="));
        assert!(!unit.contains("\nUser=nobody"));
    }

    #[test]
    fn openrc_service_strips_shell_metachars_and_loads_env() {
        let script = render_openrc_service(
            Path::new("/var/lib/ferropod\";rm -rf /"),
            "0.0.0.0:80".parse().unwrap(),
            Some("0.0.0.0:443".parse().unwrap()),
            &["app.example.com$(id)\n".to_string()],
            Some("ops@example.com`whoami`"),
            true,
            Profile::LowMem,
            Path::new("/usr/local/bin/ferropod"),
        );
        assert!(script.starts_with("#!/sbin/openrc-run\n"));
        assert!(script.contains("supervisor=\"supervise-daemon\""));
        assert!(script.contains("/etc/ferropod/ferropod.env"));
        assert!(script.contains("--https-bind 0.0.0.0:443"));
        assert!(script.contains("--http-redirect-https"));
        assert!(!script.contains("rm -rf"));
        assert!(!script.contains("$(id)"));
        assert!(!script.contains("`whoami`"));
    }

    #[tokio::test]
    async fn pending_restore_swaps_staged_dbs_and_strips_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config::for_profile(
            Profile::LowMem,
            "127.0.0.1:8080".parse().unwrap(),
            dir.path().to_path_buf(),
            "0123456789abcdef0123456789abcdef".to_string(),
        );
        std::fs::write(cfg.core_db_path(), b"old-core").unwrap();
        std::fs::write(
            PathBuf::from(format!("{}-wal", cfg.core_db_path().display())),
            b"stale-wal",
        )
        .unwrap();

        let pending = dir.path().join(".pending_restore");
        std::fs::create_dir_all(pending.join("dbs")).unwrap();
        std::fs::write(pending.join("core.db"), b"restored-core").unwrap();
        std::fs::write(pending.join("dbs/notes__db_123456.db"), b"restored-user-db").unwrap();

        apply_pending_restore(&cfg).await.unwrap();
        assert!(!pending.exists());
        assert_eq!(std::fs::read(cfg.core_db_path()).unwrap(), b"restored-core");
        assert!(
            !PathBuf::from(format!("{}-wal", cfg.core_db_path().display())).exists(),
            "stale -wal sidecar must be removed"
        );
        assert_eq!(
            std::fs::read(cfg.user_dbs_dir().join("db_123456.db")).unwrap(),
            b"restored-user-db"
        );
    }
}
