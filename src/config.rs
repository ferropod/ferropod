mod startup_features;
pub use startup_features::StartupFeatures;

use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use clap::ValueEnum;
use http::uri::Authority;
use serde::{Deserialize, Serialize};

/// Resource sizing preset for `ferropod serve`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ValueEnum, Default)]
#[serde(rename_all = "kebab-case")]
pub enum Profile {
    /// Automatically detect host / container (cgroup) memory and CPU cores to allocate quotas.
    #[default]
    Auto,
    /// Tuned for 512 MiB - 1 GiB RAM VPS deployments.
    LowMem,
    /// Standard preset for 2 GiB - 7 GiB hosts.
    Standard,
    /// High-performance preset for 8 GiB+ hosts.
    HighPerf,
}

/// Encoding of the disk-backed vector candidates. Search hits are scored on the original vectors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ValueEnum, Default)]
#[serde(rename_all = "kebab-case")]
pub enum SearchVectorQuantization {
    Float32,
    #[default]
    Int8,
    Binary,
}

/// Detect the effective memory budget in bytes from `/proc/meminfo` and Linux cgroup v1/v2 limits.
pub fn detect_system_memory_bytes() -> u64 {
    let mut host_total = 0u64;
    if let Ok(content) = std::fs::read_to_string("/proc/meminfo") {
        for line in content.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                if let Some(kb) = rest
                    .split_whitespace()
                    .next()
                    .and_then(|s| s.parse::<u64>().ok())
                {
                    host_total = kb.saturating_mul(1024);
                    break;
                }
            }
        }
    }
    if host_total == 0 {
        host_total = 2 * 1024 * 1024 * 1024;
    }

    let mut effective = host_total;
    for cg_path in [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ] {
        if let Ok(raw) = std::fs::read_to_string(cg_path) {
            let trimmed = raw.trim();
            if trimmed != "max" {
                if let Ok(limit) = trimmed.parse::<u64>() {
                    // Ignore sentinel "unlimited" values near u64::MAX / page-aligned max
                    if limit > 0 && limit < (1u64 << 50) {
                        effective = effective.min(limit);
                    }
                }
            }
        }
    }
    effective
}

/// Detect available logical CPU cores.
pub fn detect_cpu_cores() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2)
        .max(1)
}

impl Profile {
    /// Resolve [`Profile::Auto`] into [`Profile::LowMem`] (`<= 1 GiB`), [`Profile::Standard`] (`< 8 GiB`),
    /// or [`Profile::HighPerf`] (`>= 8 GiB`).
    pub fn resolve_with_memory(self, mem_bytes: u64) -> Self {
        match self {
            Profile::Auto => {
                if mem_bytes <= 1024 * 1024 * 1024 {
                    Profile::LowMem
                } else if mem_bytes < 8 * 1024 * 1024 * 1024 {
                    Profile::Standard
                } else {
                    Profile::HighPerf
                }
            }
            explicit => explicit,
        }
    }

    /// Resolve [`Profile::Auto`] using the current system/container memory budget.
    pub fn resolve(self) -> Self {
        self.resolve_with_memory(detect_system_memory_bytes())
    }
}

/// Native TLS / HTTPS configuration for `ferropod serve`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TlsConfig {
    /// Optional HTTPS bind address (e.g. `0.0.0.0:443`). Defaults to `0.0.0.0:443`
    /// automatically when `--tls-cert` or `--acme-domain` is configured.
    pub https_bind: Option<SocketAddr>,
    /// PEM certificate chain path for manual TLS mode.
    pub cert_path: Option<PathBuf>,
    /// PEM private key path for manual TLS mode.
    pub key_path: Option<PathBuf>,
    /// Domains for automatic Let's Encrypt ACME (TLS-ALPN-01) certificates.
    pub acme_domains: Vec<String>,
    /// Optional contact email for Let's Encrypt ACME registration.
    pub acme_email: Option<String>,
    /// Use Let's Encrypt staging directory instead of production.
    pub acme_staging: bool,
    /// Redirect plain HTTP requests on `bind_addr` to HTTPS (`308 Permanent Redirect`),
    /// keeping `/_healthz` accessible over HTTP.
    pub http_redirect_https: bool,
}

/// Reserved Ferropod gateway path prefixes that `--local-api-prefix` must not shadow.
pub const RESERVED_LOCAL_API_PREFIXES: &[&str] = &[
    "/_api",
    "/_blob",
    "/_panel",
    "/_internal",
    "/_healthz",
    "/mcp",
    "/_mcp",
    "/_realtime",
    "/_ai",
    "/_s3",
];

fn canonical_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(v6)),
        v4 @ IpAddr::V4(_) => v4,
    }
}

/// A path on a routed site that is served by a configured HTTP backend.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalApiConfig {
    pub host: String,
    pub prefix: String,
    pub upstream: SocketAddr,
}

impl LocalApiConfig {
    /// Validate and normalize `--local-api-*` configuration against active Ferropod listeners.
    pub fn validated(
        host: &str,
        prefix: Option<&str>,
        upstream: SocketAddr,
        listeners: &[SocketAddr],
    ) -> anyhow::Result<Self> {
        let trimmed_host = host.trim();
        let authority: Authority = trimmed_host
            .parse()
            .map_err(|_| anyhow::anyhow!("--local-api-host must be a valid hostname"))?;
        anyhow::ensure!(
            authority.as_str() == authority.host()
                && !authority.host().trim_end_matches('.').is_empty(),
            "--local-api-host must be a hostname without a port"
        );

        let upstream_ip = canonical_ip(upstream.ip());
        anyhow::ensure!(
            upstream.port() != 0 && !upstream_ip.is_unspecified(),
            "--local-api-upstream requires a backend IP address and nonzero port"
        );
        anyhow::ensure!(
            !listeners.iter().any(|listener| {
                listener.port() == upstream.port()
                    && (canonical_ip(listener.ip()) == upstream_ip
                        || listener.ip().is_unspecified())
            }),
            "--local-api-upstream must differ from the Ferropod listen addresses"
        );

        let raw_prefix = prefix.unwrap_or("/api").trim().trim_end_matches('/');
        anyhow::ensure!(
            raw_prefix.starts_with('/')
                && !raw_prefix[1..].is_empty()
                && raw_prefix[1..].split('/').all(|segment| {
                    !segment.is_empty()
                        && segment.bytes().all(|byte| {
                            byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'
                        })
                }),
            "--local-api-prefix must be a non-root path such as /api or /backend/v1"
        );
        let prefix_lower = raw_prefix.to_ascii_lowercase();
        anyhow::ensure!(
            !RESERVED_LOCAL_API_PREFIXES.iter().any(|reserved| {
                prefix_lower == *reserved
                    || prefix_lower
                        .strip_prefix(reserved)
                        .is_some_and(|rest| rest.starts_with('/'))
            }),
            "--local-api-prefix cannot shadow reserved Ferropod routes"
        );

        Ok(Self {
            host: authority.host().trim_end_matches('.').to_ascii_lowercase(),
            prefix: raw_prefix.to_owned(),
            upstream,
        })
    }
}

fn default_db_max_concurrency() -> usize {
    16
}
fn default_db_max_batch_statements() -> usize {
    200
}
fn default_db_default_max_size_mb() -> usize {
    512
}
fn default_db_cache_size_kb() -> usize {
    4_096
}
fn default_db_max_query_result_bytes() -> usize {
    16 * 1024 * 1024
}
fn default_search_max_concurrency() -> usize {
    8
}
fn default_search_default_writer_budget_mb() -> usize {
    15
}
fn default_wasm_max_hostcalls() -> u32 {
    500
}
fn default_actor_idle_timeout_secs() -> u64 {
    300
}
fn default_max_active_actors() -> usize {
    64
}
fn default_actor_mailbox_capacity() -> usize {
    128
}
fn default_otlp_trace_queue_capacity() -> usize {
    1_024
}
fn default_otlp_trace_batch_size() -> usize {
    64
}
fn default_otlp_trace_flush_interval_ms() -> u64 {
    2_000
}
fn default_otlp_metrics_interval_ms() -> u64 {
    15_000
}
fn default_otlp_request_timeout_ms() -> u64 {
    5_000
}
fn default_redis_default_ns() -> String {
    "default".to_string()
}
fn default_pitr_interval_secs() -> u64 {
    10
}
fn default_pitr_retention_hours() -> u64 {
    168
}

/// Optional Point-in-Time Recovery (PITR) WAL/generation archiving configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PitrConfig {
    /// Enable continuous PITR WAL/generation archiving (default `false` = zero idle overhead).
    #[serde(default)]
    pub enabled: bool,
    /// Optional override directory for PITR archives (defaults to `<data_dir>/pitr`).
    #[serde(default)]
    pub dir: Option<PathBuf>,
    /// Archive polling interval in seconds when PITR is enabled.
    #[serde(default = "default_pitr_interval_secs")]
    pub interval_secs: u64,
    /// Retention window in hours for archived WAL segments and superseded bases.
    #[serde(default = "default_pitr_retention_hours")]
    pub retention_hours: u64,
}

impl Default for PitrConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            dir: None,
            interval_secs: default_pitr_interval_secs(),
            retention_hours: default_pitr_retention_hours(),
        }
    }
}

/// Optional OpenTelemetry / OTLP HTTP JSON exporter configuration.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OtlpConfig {
    /// Base OTLP/HTTP endpoint URL (e.g. `http://127.0.0.1:4318`).
    /// Disabled (`None`) by default for zero runtime overhead.
    pub endpoint: Option<String>,
    /// Optional HTTP headers (`(name, value)`) sent on `/v1/traces` and `/v1/metrics` requests.
    #[serde(default)]
    pub headers: Vec<(String, String)>,
    /// Logical `service.name` resource attribute (defaults to `"ferropod"`).
    pub service_name: Option<String>,
    /// Maximum bounded queue capacity for completed spans before non-blocking drop-on-full.
    #[serde(default = "default_otlp_trace_queue_capacity")]
    pub trace_queue_capacity: usize,
    /// Maximum spans per `/v1/traces` HTTP batch request.
    #[serde(default = "default_otlp_trace_batch_size")]
    pub trace_batch_size: usize,
    /// Periodic trace flush interval in milliseconds.
    #[serde(default = "default_otlp_trace_flush_interval_ms")]
    pub trace_flush_interval_ms: u64,
    /// Periodic runtime metrics export interval in milliseconds.
    #[serde(default = "default_otlp_metrics_interval_ms")]
    pub metrics_interval_ms: u64,
    /// Per-request HTTP export timeout in milliseconds.
    #[serde(default = "default_otlp_request_timeout_ms")]
    pub request_timeout_ms: u64,
}

/// Blob storage backend selector for `ferropod serve`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ValueEnum, Default)]
#[serde(rename_all = "kebab-case")]
pub enum BlobBackend {
    /// Local content-addressed streaming filesystem store (`<data_dir>/blobs`). Default, zero overhead.
    #[default]
    Fs,
    /// External S3 / R2 / MinIO `ObjectStore` backend adapter.
    S3,
}

fn default_s3_region() -> String {
    "us-east-1".to_string()
}

/// Connection configuration for an external S3-compatible object storage endpoint.
/// Used for both `--blob-backend s3` (`S3BlobStore`) and encrypted offsite backups.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct S3StorageConfig {
    pub endpoint: Option<String>,
    pub bucket: Option<String>,
    #[serde(default = "default_s3_region")]
    pub region: String,
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
    #[serde(default)]
    pub prefix: String,
    #[serde(default)]
    pub path_style: bool,
}

impl Default for S3StorageConfig {
    fn default() -> Self {
        Self {
            endpoint: None,
            bucket: None,
            region: default_s3_region(),
            access_key: None,
            secret_key: None,
            prefix: String::new(),
            path_style: false,
        }
    }
}

impl std::fmt::Debug for S3StorageConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3StorageConfig")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("prefix", &self.prefix)
            .field("path_style", &self.path_style)
            .field("has_access_key", &self.access_key.is_some())
            .field("has_secret_key", &self.secret_key.is_some())
            .finish()
    }
}

impl S3StorageConfig {
    /// Returns `true` when an S3 endpoint is configured and non-empty.
    pub fn is_enabled(&self) -> bool {
        self.endpoint
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty())
    }
}

impl Default for OtlpConfig {
    fn default() -> Self {
        Self {
            endpoint: None,
            headers: Vec::new(),
            service_name: None,
            trace_queue_capacity: default_otlp_trace_queue_capacity(),
            trace_batch_size: default_otlp_trace_batch_size(),
            trace_flush_interval_ms: default_otlp_trace_flush_interval_ms(),
            metrics_interval_ms: default_otlp_metrics_interval_ms(),
            request_timeout_ms: default_otlp_request_timeout_ms(),
        }
    }
}

impl std::fmt::Debug for OtlpConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let header_keys: Vec<&str> = self.headers.iter().map(|(k, _)| k.as_str()).collect();
        f.debug_struct("OtlpConfig")
            .field("endpoint", &self.endpoint)
            .field("header_keys", &header_keys)
            .field("service_name", &self.service_name)
            .field("trace_queue_capacity", &self.trace_queue_capacity)
            .field("trace_batch_size", &self.trace_batch_size)
            .field("trace_flush_interval_ms", &self.trace_flush_interval_ms)
            .field("metrics_interval_ms", &self.metrics_interval_ms)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .finish()
    }
}

impl OtlpConfig {
    /// Returns `true` when an OTLP endpoint is configured and non-empty.
    pub fn is_enabled(&self) -> bool {
        self.endpoint
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty())
    }
}

/// Runtime configuration for the single-binary `ferropod` server.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    #[serde(skip)]
    pub development_mode: bool,
    #[serde(skip)]
    pub startup_features: StartupFeatures,
    #[serde(skip)]
    pub startup_listener_defaults: Option<(Option<SocketAddr>, Option<SocketAddr>)>,
    pub profile: Profile,
    pub bind_addr: SocketAddr,
    pub data_dir: PathBuf,
    /// Master key material used to derive AES-256-GCM and HMAC-SHA256 keys.
    pub master_key: String,
    pub tls: TlsConfig,
    #[serde(default)]
    pub local_api: Option<LocalApiConfig>,
    pub tokio_worker_threads: usize,
    pub max_concurrency: usize,
    pub queue_concurrency: usize,
    pub max_open_user_dbs: usize,
    pub max_ephemeral_kv_entries: usize,
    pub log_channel_capacity: usize,
    pub log_retention_days: u32,
    pub queue_pending_retention_secs: i64,
    pub queue_dlq_retention_secs: i64,
    pub queue_lease_secs: i64,
    pub blob_gc_grace_secs: i64,
    pub maintenance_interval_secs: u64,
    pub max_blob_upload_bytes: usize,
    pub wasm_max_memory_bytes: usize,
    pub wasm_max_table_elements: usize,
    pub wasm_compile_concurrency: usize,
    pub wasm_epoch_timeout_ms: u64,
    pub wasm_cache_max_compiled: usize,
    #[serde(default)]
    pub wasm_allow_private_outbound: bool,
    #[serde(default = "default_db_max_concurrency")]
    pub db_max_concurrency: usize,
    #[serde(default = "default_db_max_batch_statements")]
    pub db_max_batch_statements: usize,
    #[serde(default = "default_db_default_max_size_mb")]
    pub db_default_max_size_mb: usize,
    #[serde(default = "default_db_cache_size_kb")]
    pub db_cache_size_kb: usize,
    #[serde(default = "default_db_max_query_result_bytes")]
    pub db_max_query_result_bytes: usize,
    #[serde(default = "default_search_max_concurrency")]
    pub search_max_concurrency: usize,
    #[serde(default = "default_search_default_writer_budget_mb")]
    pub search_default_writer_budget_mb: usize,
    #[serde(default)]
    pub search_vector_quantization: SearchVectorQuantization,
    #[serde(default = "default_wasm_max_hostcalls")]
    pub wasm_max_hostcalls: u32,
    #[serde(default = "default_actor_idle_timeout_secs")]
    pub actor_idle_timeout_secs: u64,
    #[serde(default = "default_max_active_actors")]
    pub max_active_actors: usize,
    #[serde(default = "default_actor_mailbox_capacity")]
    pub actor_mailbox_capacity: usize,
    #[serde(default)]
    pub otlp: OtlpConfig,
    /// Optional Redis RESP2/RESP3 TCP listen address (`None` = disabled, zero idle overhead).
    #[serde(default)]
    pub redis_bind: Option<SocketAddr>,
    /// Default KV namespace selected upon Redis RESP connection (`"default"` by default).
    #[serde(default = "default_redis_default_ns")]
    pub redis_default_ns: String,
    #[serde(default)]
    pub s3_bind: Option<SocketAddr>,
    #[serde(default)]
    pub s3_access_key: Option<String>,
    #[serde(default)]
    pub s3_secret_key: Option<String>,
    #[serde(default)]
    pub blob_backend: BlobBackend,
    #[serde(default)]
    pub s3_backend: S3StorageConfig,
    #[serde(default)]
    pub offsite_backup: S3StorageConfig,
    #[serde(default)]
    pub pitr: PitrConfig,
}

impl Config {
    /// Create configuration defaults for the selected [`Profile`], auto-detecting system resources when [`Profile::Auto`] is selected.
    pub fn for_profile(
        profile: Profile,
        bind_addr: SocketAddr,
        data_dir: PathBuf,
        master_key: String,
    ) -> Self {
        Self::for_profile_with_resources(
            profile,
            detect_system_memory_bytes(),
            detect_cpu_cores(),
            bind_addr,
            data_dir,
            master_key,
        )
    }

    /// Create configuration for a [`Profile`] given explicit detected memory (`mem_bytes`) and logical CPU cores (`cpu_cores`).
    pub fn for_profile_with_resources(
        profile: Profile,
        mem_bytes: u64,
        cpu_cores: usize,
        bind_addr: SocketAddr,
        data_dir: PathBuf,
        master_key: String,
    ) -> Self {
        let cores = cpu_cores.max(1);
        match profile {
            Profile::Auto => {
                let resolved = profile.resolve_with_memory(mem_bytes);
                let mem_mib = (mem_bytes / (1024 * 1024)).max(256) as usize;
                if resolved == Profile::LowMem {
                    let is_tiny = mem_mib <= 512;
                    Self {
                        profile: Profile::LowMem,
                        bind_addr,
                        data_dir,
                        master_key,
                        tls: TlsConfig::default(),
                        local_api: None,
                        tokio_worker_threads: cores.clamp(1, 2),
                        max_concurrency: if is_tiny { 32 } else { 64 },
                        queue_concurrency: if is_tiny { 4 } else { 8 },
                        max_open_user_dbs: if is_tiny { 10 } else { 16 },
                        max_ephemeral_kv_entries: if is_tiny { 4_096 } else { 8_192 },
                        log_channel_capacity: if is_tiny { 1_024 } else { 2_048 },
                        log_retention_days: 7,
                        queue_pending_retention_secs: 7 * 24 * 3600,
                        queue_dlq_retention_secs: 7 * 24 * 3600,
                        queue_lease_secs: 60,
                        blob_gc_grace_secs: 30,
                        maintenance_interval_secs: 30,
                        max_blob_upload_bytes: 64 * 1024 * 1024,
                        wasm_max_memory_bytes: 32 * 1024 * 1024,
                        wasm_max_table_elements: 4_096,
                        wasm_compile_concurrency: 1,
                        wasm_epoch_timeout_ms: 10_000,
                        wasm_cache_max_compiled: if is_tiny { 8 } else { 12 },
                        development_mode: false,
                        startup_features: StartupFeatures::default(),
                        startup_listener_defaults: None,
                        wasm_allow_private_outbound: false,
                        db_max_concurrency: 8,
                        db_max_batch_statements: 200,
                        db_default_max_size_mb: 512,
                        db_cache_size_kb: 4_096,
                        db_max_query_result_bytes: 16 * 1024 * 1024,
                        search_max_concurrency: 8,
                        search_default_writer_budget_mb: 15,
                        search_vector_quantization: SearchVectorQuantization::default(),
                        wasm_max_hostcalls: 500,
                        actor_idle_timeout_secs: 120,
                        max_active_actors: if is_tiny { 16 } else { 32 },
                        actor_mailbox_capacity: 64,
                        otlp: OtlpConfig::default(),
                        redis_bind: None,
                        redis_default_ns: default_redis_default_ns(),
                        s3_bind: None,
                        s3_access_key: None,
                        s3_secret_key: None,
                        blob_backend: BlobBackend::Fs,
                        s3_backend: S3StorageConfig::default(),
                        offsite_backup: S3StorageConfig::default(),
                        pitr: PitrConfig::default(),
                    }
                } else if resolved == Profile::Standard {
                    Self {
                        profile: Profile::Standard,
                        bind_addr,
                        data_dir,
                        master_key,
                        tls: TlsConfig::default(),
                        local_api: None,
                        tokio_worker_threads: cores.clamp(2, 16),
                        max_concurrency: (mem_mib / 16).clamp(128, 1024),
                        queue_concurrency: (cores * 4).clamp(8, 32),
                        max_open_user_dbs: (mem_mib / 64).clamp(24, 128),
                        max_ephemeral_kv_entries: (mem_mib * 8).clamp(16_384, 65_536),
                        log_channel_capacity: mem_mib.clamp(2_048, 8_192),
                        log_retention_days: 7,
                        queue_pending_retention_secs: 7 * 24 * 3600,
                        queue_dlq_retention_secs: 14 * 24 * 3600,
                        queue_lease_secs: 60,
                        blob_gc_grace_secs: 30,
                        maintenance_interval_secs: 30,
                        max_blob_upload_bytes: if mem_mib < 3072 {
                            128 * 1024 * 1024
                        } else {
                            256 * 1024 * 1024
                        },
                        wasm_max_memory_bytes: if mem_mib < 3072 {
                            64 * 1024 * 1024
                        } else {
                            128 * 1024 * 1024
                        },
                        wasm_max_table_elements: 16_384,
                        wasm_compile_concurrency: (cores / 2).clamp(1, 4),
                        wasm_epoch_timeout_ms: 10_000,
                        wasm_cache_max_compiled: (mem_mib / 128).clamp(16, 64),
                        development_mode: false,
                        startup_features: StartupFeatures::default(),
                        startup_listener_defaults: None,
                        wasm_allow_private_outbound: false,
                        db_max_concurrency: 16,
                        db_max_batch_statements: 500,
                        db_default_max_size_mb: 2_048,
                        db_cache_size_kb: 16_384,
                        db_max_query_result_bytes: 32 * 1024 * 1024,
                        search_max_concurrency: 16,
                        search_default_writer_budget_mb: 32,
                        search_vector_quantization: SearchVectorQuantization::default(),
                        wasm_max_hostcalls: 1_000,
                        actor_idle_timeout_secs: 300,
                        max_active_actors: (mem_mib / 32).clamp(64, 256),
                        actor_mailbox_capacity: 128,
                        otlp: OtlpConfig::default(),
                        redis_bind: None,
                        redis_default_ns: default_redis_default_ns(),
                        s3_bind: None,
                        s3_access_key: None,
                        s3_secret_key: None,
                        blob_backend: BlobBackend::Fs,
                        s3_backend: S3StorageConfig::default(),
                        offsite_backup: S3StorageConfig::default(),
                        pitr: PitrConfig::default(),
                    }
                } else {
                    Self {
                        profile: Profile::HighPerf,
                        bind_addr,
                        data_dir,
                        master_key,
                        tls: TlsConfig::default(),
                        local_api: None,
                        tokio_worker_threads: cores.clamp(4, 64),
                        max_concurrency: (mem_mib / 8).clamp(1024, 4096),
                        queue_concurrency: (cores * 8).clamp(32, 128),
                        max_open_user_dbs: (mem_mib / 32).clamp(128, 512),
                        max_ephemeral_kv_entries: (mem_mib * 16).clamp(131_072, 524_288),
                        log_channel_capacity: 16_384,
                        log_retention_days: 7,
                        queue_pending_retention_secs: 7 * 24 * 3600,
                        queue_dlq_retention_secs: 14 * 24 * 3600,
                        queue_lease_secs: 60,
                        blob_gc_grace_secs: 30,
                        maintenance_interval_secs: 30,
                        max_blob_upload_bytes: 1024 * 1024 * 1024,
                        wasm_max_memory_bytes: 256 * 1024 * 1024,
                        wasm_max_table_elements: 32_768,
                        wasm_compile_concurrency: (cores / 2).clamp(2, 8),
                        wasm_epoch_timeout_ms: 10_000,
                        wasm_cache_max_compiled: (mem_mib / 64).clamp(64, 256),
                        development_mode: false,
                        startup_features: StartupFeatures::default(),
                        startup_listener_defaults: None,
                        wasm_allow_private_outbound: false,
                        db_max_concurrency: (cores * 8).clamp(32, 128),
                        db_max_batch_statements: 2_000,
                        db_default_max_size_mb: 0,
                        db_cache_size_kb: 65_536,
                        db_max_query_result_bytes: 64 * 1024 * 1024,
                        search_max_concurrency: (cores * 4).clamp(32, 128),
                        search_default_writer_budget_mb: 128,
                        search_vector_quantization: SearchVectorQuantization::default(),
                        wasm_max_hostcalls: 2_000,
                        actor_idle_timeout_secs: 600,
                        max_active_actors: (mem_mib / 16).clamp(256, 2048),
                        actor_mailbox_capacity: 256,
                        otlp: OtlpConfig::default(),
                        redis_bind: None,
                        redis_default_ns: default_redis_default_ns(),
                        s3_bind: None,
                        s3_access_key: None,
                        s3_secret_key: None,
                        blob_backend: BlobBackend::Fs,
                        s3_backend: S3StorageConfig::default(),
                        offsite_backup: S3StorageConfig::default(),
                        pitr: PitrConfig::default(),
                    }
                }
            }
            Profile::LowMem => Self {
                profile,
                bind_addr,
                data_dir,
                master_key,
                tls: TlsConfig::default(),
                local_api: None,
                tokio_worker_threads: 2,
                max_concurrency: 32,
                queue_concurrency: 4,
                max_open_user_dbs: 10,
                max_ephemeral_kv_entries: 4_096,
                log_channel_capacity: 1_024,
                log_retention_days: 7,
                queue_pending_retention_secs: 7 * 24 * 3600,
                queue_dlq_retention_secs: 7 * 24 * 3600,
                queue_lease_secs: 60,
                blob_gc_grace_secs: 30,
                maintenance_interval_secs: 30,
                max_blob_upload_bytes: 64 * 1024 * 1024,
                wasm_max_memory_bytes: 32 * 1024 * 1024,
                wasm_max_table_elements: 4_096,
                wasm_compile_concurrency: 1,
                wasm_epoch_timeout_ms: 10_000,
                wasm_cache_max_compiled: 8,
                development_mode: false,
                startup_features: StartupFeatures::default(),
                startup_listener_defaults: None,
                wasm_allow_private_outbound: false,
                db_max_concurrency: 8,
                db_max_batch_statements: 200,
                db_default_max_size_mb: 512,
                db_cache_size_kb: 4_096,
                db_max_query_result_bytes: 16 * 1024 * 1024,
                search_max_concurrency: 8,
                search_default_writer_budget_mb: 15,
                search_vector_quantization: SearchVectorQuantization::default(),
                wasm_max_hostcalls: 500,
                actor_idle_timeout_secs: 120,
                max_active_actors: 32,
                actor_mailbox_capacity: 64,
                otlp: OtlpConfig::default(),
                redis_bind: None,
                redis_default_ns: default_redis_default_ns(),
                s3_bind: None,
                s3_access_key: None,
                s3_secret_key: None,
                blob_backend: BlobBackend::Fs,
                s3_backend: S3StorageConfig::default(),
                offsite_backup: S3StorageConfig::default(),
                pitr: PitrConfig::default(),
            },
            Profile::Standard => Self {
                profile,
                bind_addr,
                data_dir,
                master_key,
                tls: TlsConfig::default(),
                local_api: None,
                tokio_worker_threads: cores,
                max_concurrency: 256,
                queue_concurrency: 16,
                max_open_user_dbs: 64,
                max_ephemeral_kv_entries: 32_768,
                log_channel_capacity: 4_096,
                log_retention_days: 7,
                queue_pending_retention_secs: 7 * 24 * 3600,
                queue_dlq_retention_secs: 14 * 24 * 3600,
                queue_lease_secs: 60,
                blob_gc_grace_secs: 30,
                maintenance_interval_secs: 30,
                max_blob_upload_bytes: 256 * 1024 * 1024,
                wasm_max_memory_bytes: 128 * 1024 * 1024,
                wasm_max_table_elements: 16_384,
                wasm_compile_concurrency: 2,
                wasm_epoch_timeout_ms: 10_000,
                wasm_cache_max_compiled: 32,
                development_mode: false,
                startup_features: StartupFeatures::default(),
                startup_listener_defaults: None,
                wasm_allow_private_outbound: false,
                db_max_concurrency: 16,
                db_max_batch_statements: 500,
                db_default_max_size_mb: 2_048,
                db_cache_size_kb: 16_384,
                db_max_query_result_bytes: 32 * 1024 * 1024,
                search_max_concurrency: 16,
                search_default_writer_budget_mb: 32,
                search_vector_quantization: SearchVectorQuantization::default(),
                wasm_max_hostcalls: 1_000,
                actor_idle_timeout_secs: 300,
                max_active_actors: 128,
                actor_mailbox_capacity: 128,
                otlp: OtlpConfig::default(),
                redis_bind: None,
                redis_default_ns: default_redis_default_ns(),
                s3_bind: None,
                s3_access_key: None,
                s3_secret_key: None,
                blob_backend: BlobBackend::Fs,
                s3_backend: S3StorageConfig::default(),
                offsite_backup: S3StorageConfig::default(),
                pitr: PitrConfig::default(),
            },
            Profile::HighPerf => Self {
                profile,
                bind_addr,
                data_dir,
                master_key,
                tls: TlsConfig::default(),
                local_api: None,
                tokio_worker_threads: cores.max(4),
                max_concurrency: 2_048,
                queue_concurrency: 64,
                max_open_user_dbs: 256,
                max_ephemeral_kv_entries: 262_144,
                log_channel_capacity: 16_384,
                log_retention_days: 7,
                queue_pending_retention_secs: 7 * 24 * 3600,
                queue_dlq_retention_secs: 14 * 24 * 3600,
                queue_lease_secs: 60,
                blob_gc_grace_secs: 30,
                maintenance_interval_secs: 30,
                max_blob_upload_bytes: 1024 * 1024 * 1024,
                wasm_max_memory_bytes: 256 * 1024 * 1024,
                wasm_max_table_elements: 32_768,
                wasm_compile_concurrency: 4,
                wasm_epoch_timeout_ms: 10_000,
                wasm_cache_max_compiled: 128,
                development_mode: false,
                startup_features: StartupFeatures::default(),
                startup_listener_defaults: None,
                wasm_allow_private_outbound: false,
                db_max_concurrency: 64,
                db_max_batch_statements: 2_000,
                db_default_max_size_mb: 0,
                db_cache_size_kb: 65_536,
                db_max_query_result_bytes: 64 * 1024 * 1024,
                search_max_concurrency: 32,
                search_default_writer_budget_mb: 128,
                search_vector_quantization: SearchVectorQuantization::default(),
                wasm_max_hostcalls: 2_000,
                actor_idle_timeout_secs: 600,
                max_active_actors: 512,
                actor_mailbox_capacity: 256,
                otlp: OtlpConfig::default(),
                redis_bind: None,
                redis_default_ns: default_redis_default_ns(),
                s3_bind: None,
                s3_access_key: None,
                s3_secret_key: None,
                blob_backend: BlobBackend::Fs,
                s3_backend: S3StorageConfig::default(),
                offsite_backup: S3StorageConfig::default(),
                pitr: PitrConfig::default(),
            },
        }
    }

    pub fn core_db_path(&self) -> PathBuf {
        self.data_dir.join("core.db")
    }

    pub fn kv_db_path(&self) -> PathBuf {
        self.data_dir.join("kv.db")
    }

    pub fn queue_db_path(&self) -> PathBuf {
        self.data_dir.join("queue.db")
    }

    pub fn search_db_path(&self) -> PathBuf {
        self.data_dir.join("search.db")
    }

    pub fn actor_db_path(&self) -> PathBuf {
        self.data_dir.join("actors.db")
    }

    pub fn search_indexes_dir(&self) -> PathBuf {
        self.data_dir.join("search")
    }

    pub fn user_dbs_dir(&self) -> PathBuf {
        self.data_dir.join("dbs")
    }

    pub fn logs_dir(&self) -> PathBuf {
        self.data_dir.join("logs")
    }

    pub fn blobs_dir(&self) -> PathBuf {
        self.data_dir.join("blobs")
    }

    pub fn artifacts_dir(&self) -> PathBuf {
        self.data_dir.join("artifacts")
    }

    pub fn certs_dir(&self) -> PathBuf {
        self.data_dir.join("certs")
    }

    pub fn pitr_dir(&self) -> PathBuf {
        self.pitr
            .dir
            .clone()
            .unwrap_or_else(|| self.data_dir.join("pitr"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_profile_scales_with_detected_memory_and_cores() {
        let bind: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let data = PathBuf::from("./data");

        let cfg_512m = Config::for_profile_with_resources(
            Profile::Auto,
            512 * 1024 * 1024,
            1,
            bind,
            data.clone(),
            "k".into(),
        );
        assert_eq!(cfg_512m.profile, Profile::LowMem);
        assert_eq!(cfg_512m.tokio_worker_threads, 1);
        assert_eq!(cfg_512m.max_concurrency, 32);
        assert_eq!(cfg_512m.wasm_cache_max_compiled, 8);
        assert_eq!(cfg_512m.max_open_user_dbs, 10);

        let cfg_1g = Config::for_profile_with_resources(
            Profile::Auto,
            1024 * 1024 * 1024,
            2,
            bind,
            data.clone(),
            "k".into(),
        );
        assert_eq!(cfg_1g.profile, Profile::LowMem);
        assert_eq!(cfg_1g.tokio_worker_threads, 2);
        assert_eq!(cfg_1g.max_concurrency, 64);
        assert_eq!(cfg_1g.wasm_cache_max_compiled, 12);
        assert_eq!(cfg_1g.max_open_user_dbs, 16);

        let cfg_2g = Config::for_profile_with_resources(
            Profile::Auto,
            2 * 1024 * 1024 * 1024,
            2,
            bind,
            data.clone(),
            "k".into(),
        );
        assert_eq!(cfg_2g.profile, Profile::Standard);
        assert_eq!(cfg_2g.max_concurrency, 128);
        assert_eq!(cfg_2g.wasm_max_memory_bytes, 64 * 1024 * 1024);
        assert_eq!(cfg_2g.wasm_cache_max_compiled, 16);

        let cfg_4g = Config::for_profile_with_resources(
            Profile::Auto,
            4 * 1024 * 1024 * 1024,
            4,
            bind,
            data.clone(),
            "k".into(),
        );
        assert_eq!(cfg_4g.profile, Profile::Standard);
        assert_eq!(cfg_4g.tokio_worker_threads, 4);
        assert_eq!(cfg_4g.max_concurrency, 256);
        assert_eq!(cfg_4g.wasm_max_memory_bytes, 128 * 1024 * 1024);
        assert_eq!(cfg_4g.wasm_cache_max_compiled, 32);
        assert_eq!(cfg_4g.max_open_user_dbs, 64);

        let cfg_8g = Config::for_profile_with_resources(
            Profile::Auto,
            8 * 1024 * 1024 * 1024,
            8,
            bind,
            data.clone(),
            "k".into(),
        );
        assert_eq!(cfg_8g.profile, Profile::HighPerf);
        assert_eq!(cfg_8g.tokio_worker_threads, 8);
        assert_eq!(cfg_8g.max_concurrency, 1024);
        assert_eq!(cfg_8g.wasm_max_memory_bytes, 256 * 1024 * 1024);
        assert_eq!(cfg_8g.wasm_cache_max_compiled, 128);
        assert_eq!(cfg_8g.max_open_user_dbs, 256);
        assert_eq!(cfg_8g.db_default_max_size_mb, 0);
        assert_eq!(cfg_8g.search_default_writer_budget_mb, 128);

        let cfg_16g = Config::for_profile_with_resources(
            Profile::Auto,
            16 * 1024 * 1024 * 1024,
            16,
            bind,
            data.clone(),
            "k".into(),
        );
        assert_eq!(cfg_16g.profile, Profile::HighPerf);
        assert_eq!(cfg_16g.tokio_worker_threads, 16);
        assert_eq!(cfg_16g.max_concurrency, 2048);
        assert_eq!(cfg_16g.max_open_user_dbs, 512);
        assert_eq!(cfg_16g.search_max_concurrency, 64);

        let cfg_explicit_hp = Config::for_profile_with_resources(
            Profile::HighPerf,
            2 * 1024 * 1024 * 1024,
            8,
            bind,
            data,
            "k".into(),
        );
        assert_eq!(cfg_explicit_hp.profile, Profile::HighPerf);
        assert_eq!(cfg_explicit_hp.max_concurrency, 2048);
        assert_eq!(cfg_explicit_hp.db_max_batch_statements, 2000);
        assert_eq!(cfg_explicit_hp.wasm_max_hostcalls, 2000);
    }

    #[test]
    fn local_api_prefix_rejects_reserved_routes() {
        let listeners = ["127.0.0.1:8080".parse().unwrap()];
        let upstream: SocketAddr = "127.0.0.1:3000".parse().unwrap();
        for reserved in [
            "/_api",
            "/_api/v1",
            "/_blob",
            "/_panel",
            "/_internal",
            "/_healthz",
            "/mcp",
            "/mcp/rpc",
            "/_mcp",
            "/_realtime",
            "/_realtime/ch",
            "/_ai",
            "/_ai/v1",
        ] {
            assert!(
                LocalApiConfig::validated("app.example.com", Some(reserved), upstream, &listeners)
                    .is_err(),
                "expected reserved prefix {reserved} to be rejected"
            );
        }
        let ok =
            LocalApiConfig::validated("app.example.com", Some("/api/v1"), upstream, &listeners)
                .unwrap();
        assert_eq!(ok.prefix, "/api/v1");
    }
}
