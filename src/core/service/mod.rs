mod actor;
mod ai;
mod alerts;
mod blob;
mod cron;
mod db;
mod kv;
mod logs;
mod primitives;
mod projects;
mod queue;
mod realtime;
mod search;
mod search_retrieval;
mod secrets;
mod settings;
mod tokens;

pub use ai::{AiProxyResponse, AiProxyResult, AiProxyStreamResponse};
pub use cron::{cron_matches_timestamp, cron_matches_timestamp_tz};
pub use logs::LogSubscription;
pub(crate) use projects::normalize_host;
pub use projects::CreateDeploymentInput;
pub use realtime::RealtimeHub;
pub use settings::is_loopback_host;

use std::collections::HashMap;
use std::ops::Deref;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::sync::{watch, Mutex, OwnedSemaphorePermit, RwLock, Semaphore};
use tracing::warn;

use crate::config::{Config, Profile};
use crate::core::crypto::Crypto;
use crate::core::model::{
    AutoBackupConfig, Caller, FerroError, LogEntry, PlatformSettingsOverrides, Project,
    ResourceKind, Result, ScopeAction, TlsRuntimeState, TokenScope,
};
use crate::core::traits::{
    DbManager, KvStore, LogStore, ObjectStore, ProjectStore, QueueStore, RegistryStore,
    SearchStore, SecretStore, TokenStore, WorkerRuntime,
};
use crate::runtime::WasmtimeRuntime;
use crate::storage::actor_store::TursoActorStore;
use crate::storage::offsite_backup::{
    OffsiteBackupManager, OffsiteBackupReport, OffsiteBackupSummary, OffsiteRestoreReport,
};
use crate::storage::pitr::{
    PitrArchiveSummary, PitrManager, PitrRecoveryPoint, PitrRestoreOutcome, PitrStatus,
};
use crate::storage::search_store::TursoSearchStore;
use primitives::{KeyedSemaphores, PlatformCaches, PlatformLimits, TtlCache};

pub const DEFAULT_SERVICE_RATE_LIMIT_RPM: u32 = 1_200;
pub const DEFAULT_KV_RATE_LIMIT_RPM: u32 = 2_400;
pub const DEFAULT_BLOB_RATE_LIMIT_RPM: u32 = 1_200;
pub const DEFAULT_QUEUE_ENQUEUE_RPM: u32 = 1_200;
pub const DEFAULT_DB_MAX_CONCURRENCY: usize = 16;
pub const MAX_DB_BATCH_STATEMENTS: usize = 200;
pub const MAX_QUEUE_PAYLOAD_BYTES: usize = 512 * 1024;
pub const DEFAULT_INGRESS_IP_RPM: u32 = 2_400;
pub const DEFAULT_API_IP_RPM: u32 = 1_200;
pub const DEFAULT_ROUTE_IP_RPM: u32 = 1_200;
pub const DEFAULT_DB_MAX_SIZE_MB: usize = 512;
pub const DEFAULT_SEARCH_MAX_CONCURRENCY: usize = 8;
pub const DEFAULT_AI_RATE_LIMIT_RPM: u32 = 120;
pub const DEFAULT_AI_MAX_CONCURRENCY: usize = 16;
pub const ALERT_COOLDOWN_SECS: u64 = 60;

/// Domain store dependencies required to build a [`PlatformService`].
pub struct PlatformDeps {
    pub projects: Arc<dyn ProjectStore>,
    pub secrets: Arc<dyn SecretStore>,
    pub tokens: Arc<dyn TokenStore>,
    pub registry: Arc<dyn RegistryStore>,
    pub kv: Arc<dyn KvStore>,
    pub queue: Arc<dyn QueueStore>,
    pub objects: Arc<dyn ObjectStore>,
    pub db: Arc<dyn DbManager>,
    pub logs: Arc<dyn LogStore>,
}

/// Lightweight atomic runtime metrics exported via `/_api/v1/metrics/prometheus`.
#[derive(Debug, Default)]
pub struct GatewayMetrics {
    pub http_requests_2xx: AtomicU64,
    pub http_requests_3xx: AtomicU64,
    pub http_requests_4xx: AtomicU64,
    pub http_requests_5xx: AtomicU64,
    pub http_duration_ms_sum: AtomicU64,
    pub http_duration_ms_count: AtomicU64,
    pub rate_limited_total: AtomicU64,
    pub worker_errors_total: AtomicU64,
    pub worker_oom_total: AtomicU64,
    pub active_http_requests: AtomicU64,
}

impl GatewayMetrics {
    pub fn record_http(&self, status: u16, elapsed_ms: u64) {
        match status {
            200..=299 => self.http_requests_2xx.fetch_add(1, Ordering::Relaxed),
            300..=399 => self.http_requests_3xx.fetch_add(1, Ordering::Relaxed),
            400..=499 => self.http_requests_4xx.fetch_add(1, Ordering::Relaxed),
            _ if status >= 500 => self.http_requests_5xx.fetch_add(1, Ordering::Relaxed),
            _ => 0,
        };
        self.http_duration_ms_sum
            .fetch_add(elapsed_ms, Ordering::Relaxed);
        self.http_duration_ms_count.fetch_add(1, Ordering::Relaxed);
    }
}

/// Rolling 5-minute error-rate window used to automatically roll back unhealthy production deployments.
#[derive(Debug, Default)]
struct DepHealthWindow {
    promoted_at_secs: i64,
    total: u64,
    errors_5xx: u64,
    rolled_back: bool,
}

#[derive(Debug, Default)]
pub struct DeploymentHealthTracker {
    windows: std::sync::Mutex<HashMap<String, DepHealthWindow>>,
}

impl DeploymentHealthTracker {
    pub fn mark_promoted(&self, dep_id: &str) {
        let mut map = self.windows.lock().unwrap_or_else(|e| e.into_inner());
        if map.len() > 256 {
            let cutoff = Utc::now().timestamp() - 600;
            map.retain(|_, w| w.promoted_at_secs >= cutoff);
        }
        map.insert(
            dep_id.to_string(),
            DepHealthWindow {
                promoted_at_secs: Utc::now().timestamp(),
                total: 0,
                errors_5xx: 0,
                rolled_back: false,
            },
        );
    }

    pub fn record_outcome(&self, dep_id: &str, is_5xx: bool) -> bool {
        self.record_outcome_with_policy(dep_id, is_5xx, true, 300, 10, 50)
    }

    pub fn record_outcome_with_policy(
        &self,
        dep_id: &str,
        is_5xx: bool,
        enabled: bool,
        window_secs: i64,
        min_requests: u64,
        error_rate_pct: u8,
    ) -> bool {
        if !enabled {
            return false;
        }
        let now = Utc::now().timestamp();
        let mut map = self.windows.lock().unwrap_or_else(|e| e.into_inner());
        let Some(win) = map.get_mut(dep_id) else {
            return false;
        };
        if win.rolled_back || (now - win.promoted_at_secs) > window_secs.max(1) {
            return false;
        }
        win.total += 1;
        if is_5xx {
            win.errors_5xx += 1;
        }
        let threshold_pct = u64::from(error_rate_pct.clamp(1, 100));
        if win.total >= min_requests.max(1)
            && win.errors_5xx.saturating_mul(100) >= win.total.saturating_mul(threshold_pct)
        {
            win.rolled_back = true;
            true
        } else {
            false
        }
    }
}

/// Unified business orchestration layer shared by REST/Admin, MCP (M3), and Runtime (M2).
#[derive(Clone)]
pub struct PlatformService(Arc<PlatformServiceInner>);

impl Deref for PlatformService {
    type Target = PlatformServiceInner;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

pub(crate) struct OutboundSsrfResolver {
    allow_private: bool,
}

impl reqwest::dns::Resolve for OutboundSsrfResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().trim_end_matches('.').to_string();
        let allow_private = self.allow_private;
        Box::pin(async move {
            let host_lower = host.to_ascii_lowercase();
            if !allow_private
                && (host_lower == "localhost"
                    || host_lower.ends_with(".localhost")
                    || host_lower.ends_with(".internal")
                    || host_lower.ends_with(".local"))
            {
                let err: Box<dyn std::error::Error + Send + Sync> = Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "outbound host prohibited",
                ));
                return Err(err);
            }
            let iter = tokio::net::lookup_host((host.as_str(), 0)).await?;
            let mut addrs: Vec<std::net::SocketAddr> = iter
                .filter(|sa| {
                    !is_cloud_metadata_ip(sa.ip())
                        && (allow_private || !is_prohibited_outbound_ip(sa.ip()))
                })
                .collect();
            if addrs.is_empty() {
                let err: Box<dyn std::error::Error + Send + Sync> = Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "no permitted outbound addresses",
                ));
                return Err(err);
            }
            addrs.sort_by_key(|a| if a.is_ipv4() { 0u8 } else { 1u8 });
            let out: reqwest::dns::Addrs = Box::new(addrs.into_iter());
            Ok(out)
        })
    }
}

/// Shared inner state backing [`PlatformService`].
pub struct PlatformServiceInner {
    pub(crate) config: Config,
    pub(crate) crypto: Crypto,
    pub(crate) projects: Arc<dyn ProjectStore>,
    pub(crate) secrets: Arc<dyn SecretStore>,
    pub(crate) tokens: Arc<dyn TokenStore>,
    pub(crate) registry: Arc<dyn RegistryStore>,
    pub(crate) kv: Arc<dyn KvStore>,
    pub(crate) queue: Arc<dyn QueueStore>,
    pub(crate) objects: Arc<dyn ObjectStore>,
    pub(crate) db: Arc<dyn DbManager>,
    pub(crate) logs: Arc<dyn LogStore>,
    pub(crate) search: Arc<dyn SearchStore>,
    pub(crate) actors: Arc<TursoActorStore>,
    pub(crate) runtime: Arc<dyn WorkerRuntime>,
    pub(crate) metrics: Arc<GatewayMetrics>,
    pub(crate) health_tracker: Arc<DeploymentHealthTracker>,
    pub(crate) canary_counter: Arc<AtomicU64>,
    pub(crate) route_refresh_lock: Arc<Mutex<()>>,
    pub(crate) settings: Arc<std::sync::RwLock<PlatformSettingsOverrides>>,
    pub(crate) has_alert_webhook_secret: Arc<AtomicBool>,
    pub(crate) tls_runtime: Arc<std::sync::RwLock<TlsRuntimeState>>,
    pub(crate) tls_reload_tx: watch::Sender<u64>,
    pub(crate) realtime: Arc<RealtimeHub>,
    pub(crate) ws_hub: Arc<crate::gateway::ws_hub::WsHub>,
    pub(crate) ai_http_client_public: reqwest::Client,
    pub(crate) ai_http_client_private: reqwest::Client,
    pub(crate) proxy_http_client_public: reqwest::Client,
    pub(crate) proxy_http_client_private: reqwest::Client,
    pub(crate) limits: PlatformLimits,
    pub(crate) caches: PlatformCaches,
    pub(crate) offsite_backup: Option<OffsiteBackupManager>,
    pub(crate) pitr: Option<Arc<PitrManager>>,
    pub(crate) outbox_notify: Arc<tokio::sync::Notify>,
}

impl PlatformService {
    pub async fn new(config: Config, deps: PlatformDeps) -> Result<Self> {
        let crypto = Crypto::from_master_key(&config.master_key);
        let http_concurrency = Arc::new(Semaphore::new(config.max_concurrency));
        let admin_concurrency =
            Arc::new(Semaphore::new((config.max_concurrency / 2).clamp(16, 256)));
        let build_ai_client = |allow_private: bool| -> Result<reqwest::Client> {
            reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(10))
                .pool_max_idle_per_host(16)
                .redirect(reqwest::redirect::Policy::none())
                .dns_resolver(Arc::new(OutboundSsrfResolver { allow_private }))
                .build()
                .map_err(|e| {
                    FerroError::Internal(anyhow::anyhow!("failed to build AI client: {e}"))
                })
        };
        let build_proxy_client = |allow_private: bool| -> Result<reqwest::Client> {
            reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(5))
                .read_timeout(Duration::from_secs(60))
                .pool_max_idle_per_host(16)
                .redirect(reqwest::redirect::Policy::none())
                .dns_resolver(Arc::new(OutboundSsrfResolver { allow_private }))
                .build()
                .map_err(|e| {
                    FerroError::Internal(anyhow::anyhow!("failed to build proxy client: {e}"))
                })
        };
        let ai_http_client_public = build_ai_client(false)?;
        let ai_http_client_private = build_ai_client(true)?;
        let proxy_http_client_public = build_proxy_client(false)?;
        let proxy_http_client_private = build_proxy_client(true)?;
        let (max_open_readers, search_writer_threads) = match config.profile.resolve() {
            Profile::LowMem => (4usize, 1usize),
            Profile::Standard | Profile::Auto => (16usize, 2usize),
            Profile::HighPerf => (64usize, 4usize),
        };
        let search: Arc<dyn SearchStore> = Arc::new(
            TursoSearchStore::open_with_vector_quantization(
                &config.search_db_path(),
                config.search_indexes_dir(),
                max_open_readers,
                config.search_default_writer_budget_mb,
                search_writer_threads,
                config.search_vector_quantization,
            )
            .await?,
        );
        let actors = Arc::new(TursoActorStore::open(&config.actor_db_path()).await?);
        let wasmtime_rt = Arc::new(WasmtimeRuntime::new(config.clone())?);
        wasmtime_rt.bind_self(&wasmtime_rt);
        let runtime: Arc<dyn WorkerRuntime> = wasmtime_rt.clone();

        let initial_overrides = match deps.registry.get_platform_setting("runtime").await? {
            Some(raw) => match serde_json::from_str::<PlatformSettingsOverrides>(&raw) {
                Ok(parsed) => parsed,
                Err(e) => {
                    warn!(error = %e, "ignoring malformed persisted platform settings in core.db");
                    PlatformSettingsOverrides::default()
                }
            },
            None => PlatformSettingsOverrides::default(),
        };
        let has_webhook_secret = deps
            .registry
            .get_platform_setting("alert_webhook_secret")
            .await?
            .is_some();
        let initial_tls_mode = if config.tls.cert_path.is_some() && config.tls.key_path.is_some() {
            "manual"
        } else if !config.tls.acme_domains.is_empty()
            || config.tls.acme_email.is_some()
            || config.tls.acme_staging
            || config.tls.https_bind.is_some()
        {
            "acme"
        } else {
            "disabled"
        };
        let initial_tls_state = TlsRuntimeState {
            tls_mode: initial_tls_mode.to_string(),
            tls_active: false,
            https_bind: config.tls.https_bind.map(|a| a.to_string()),
            active_domains: Vec::new(),
            reload_generation: 0,
            last_acme_event: None,
            last_acme_error: None,
        };
        let (tls_reload_tx, _) = watch::channel(0u64);
        let max_rt_channels = match config.profile.resolve() {
            Profile::LowMem => 256,
            Profile::Standard | Profile::Auto => 1024,
            Profile::HighPerf => 4096,
        };
        let realtime = Arc::new(RealtimeHub::new(max_rt_channels));
        let max_ws_connections = match config.profile.resolve() {
            Profile::LowMem => 1024,
            Profile::Standard | Profile::Auto => 4096,
            Profile::HighPerf => 16_384,
        };
        let ws_hub = Arc::new(crate::gateway::ws_hub::WsHub::new(max_ws_connections));
        let offsite_backup = if config.offsite_backup.is_enabled()
            && config.startup_features.offsite_enabled != Some(false)
        {
            Some(OffsiteBackupManager::from_config(
                &config.offsite_backup,
                &config.master_key,
            )?)
        } else {
            None
        };

        let pitr = if config.pitr.enabled {
            Some(Arc::new(PitrManager::from_data_dir(
                &config.data_dir,
                config.pitr.clone(),
            )))
        } else {
            None
        };

        let inner = PlatformServiceInner {
            config,
            crypto,
            projects: deps.projects,
            secrets: deps.secrets,
            tokens: deps.tokens,
            registry: deps.registry,
            kv: deps.kv,
            queue: deps.queue,
            objects: deps.objects,
            db: deps.db,
            logs: deps.logs,
            search,
            actors,
            runtime,
            metrics: Arc::new(GatewayMetrics::default()),
            health_tracker: Arc::new(DeploymentHealthTracker::default()),
            canary_counter: Arc::new(AtomicU64::new(0)),
            route_refresh_lock: Arc::new(Mutex::new(())),
            settings: Arc::new(std::sync::RwLock::new(initial_overrides)),
            has_alert_webhook_secret: Arc::new(AtomicBool::new(has_webhook_secret)),
            tls_runtime: Arc::new(std::sync::RwLock::new(initial_tls_state)),
            tls_reload_tx,
            realtime,
            ws_hub,
            offsite_backup,
            ai_http_client_public,
            ai_http_client_private,
            proxy_http_client_public,
            proxy_http_client_private,
            limits: PlatformLimits {
                http_concurrency,
                admin_concurrency,
                app_concurrency: KeyedSemaphores::new(),
                db_concurrency: KeyedSemaphores::new(),
                search_concurrency: KeyedSemaphores::new(),
                queue_concurrency: KeyedSemaphores::new(),
                ai_concurrency: Arc::new(Semaphore::new(DEFAULT_AI_MAX_CONCURRENCY)),
                ai_inflight_tokens: std::sync::Mutex::new(std::collections::HashMap::new()),
                queue_rate_buckets: std::sync::Mutex::new(std::collections::HashMap::new()),
                alert_concurrency: Arc::new(Semaphore::new(8)),
                alert_cooldowns: std::sync::Mutex::new(std::collections::HashMap::new()),
                in_flight_crons: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
                rate_limiter: Arc::new(crate::gateway::guard::SlidingWindowRateLimiter::default()),
                auth_fail_limiter: Arc::new(
                    crate::gateway::guard::SlidingWindowRateLimiter::default(),
                ),
                log_sse_slots: Arc::new(Semaphore::new(128)),
            },
            caches: PlatformCaches {
                routes: RwLock::new(std::collections::HashMap::new()),
                ai_cache: RwLock::new(std::collections::HashMap::new()),
                bucket_cache_control: std::sync::RwLock::new(std::collections::HashMap::new()),
                project_max_concurrency: std::sync::RwLock::new(std::collections::HashMap::new()),
                db_meta: TtlCache::new(Duration::from_secs(5), 1024),
                db_row_counts: std::sync::Mutex::new(std::collections::HashMap::new()),
            },
            pitr,
            outbox_notify: Arc::new(tokio::sync::Notify::new()),
        };
        let svc = Self(Arc::new(inner));
        wasmtime_rt.bind_service(svc.clone());
        svc.refresh_project_limits().await?;
        svc.refresh_routes().await?;
        Ok(svc)
    }

    pub fn metrics(&self) -> &Arc<GatewayMetrics> {
        &self.metrics
    }

    pub fn rate_limiter(&self) -> &Arc<crate::gateway::guard::SlidingWindowRateLimiter> {
        &self.limits.rate_limiter
    }

    pub fn auth_fail_limiter(&self) -> &Arc<crate::gateway::guard::SlidingWindowRateLimiter> {
        &self.limits.auth_fail_limiter
    }

    pub fn proxy_http_client(&self, allow_private: bool) -> &reqwest::Client {
        if allow_private {
            &self.proxy_http_client_private
        } else {
            &self.proxy_http_client_public
        }
    }

    pub fn ai_http_client(&self, allow_private: bool) -> &reqwest::Client {
        if allow_private {
            &self.ai_http_client_private
        } else {
            &self.ai_http_client_public
        }
    }

    pub(crate) fn enforce_service_rate_limit(
        &self,
        rl_key: &str,
        rpm: Option<u32>,
        default_rpm: u32,
        resource_label: &str,
    ) -> Result<()> {
        let effective_rpm = rpm.filter(|r| *r > 0).unwrap_or(default_rpm);
        if effective_rpm == 0 {
            return Ok(());
        }
        let (allowed, _, reset_secs) = self
            .limits
            .rate_limiter
            .check_and_record(rl_key, effective_rpm);
        if !allowed {
            self.metrics
                .rate_limited_total
                .fetch_add(1, Ordering::Relaxed);
            return Err(FerroError::RateLimited(format!(
                "{resource_label} rate limit exceeded ({effective_rpm}/min, retry after {reset_secs}s)"
            )));
        }
        Ok(())
    }

    pub(crate) async fn acquire_timed_permit(
        &self,
        sem: Arc<Semaphore>,
        busy_msg: String,
    ) -> Result<OwnedSemaphorePermit> {
        match tokio::time::timeout(Duration::from_millis(250), sem.acquire_owned()).await {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) | Err(_) => {
                self.metrics
                    .rate_limited_total
                    .fetch_add(1, Ordering::Relaxed);
                Err(FerroError::RateLimited(busy_msg))
            }
        }
    }

    pub(crate) async fn acquire_db_permit(
        &self,
        db_id: &str,
        db_name: &str,
    ) -> Result<OwnedSemaphorePermit> {
        let max_conc = self.config.db_max_concurrency.max(1);
        let sem = self.limits.db_concurrency.get_or_init(db_id, max_conc);
        self.acquire_timed_permit(
            sem.semaphore(),
            format!("database '{db_name}' is busy (max concurrency {max_conc} reached)"),
        )
        .await
    }

    pub(crate) fn invalidate_db_caches(&self, db_id: &str) {
        let mut cache = self
            .caches
            .db_row_counts
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        cache.remove(db_id);
    }

    pub(crate) fn remove_db_concurrency(&self, db_id: &str) {
        self.limits.db_concurrency.remove(db_id);
    }

    pub(crate) fn invalidate_db_meta_cache(&self) {
        self.caches.db_meta.clear();
    }

    pub fn try_acquire_admin_permit(&self) -> Option<OwnedSemaphorePermit> {
        self.limits
            .admin_concurrency
            .clone()
            .try_acquire_owned()
            .ok()
    }

    pub(crate) async fn refresh_project_limits(&self) -> Result<()> {
        let projects = self.projects.list_projects().await?;
        let mut map = HashMap::with_capacity(projects.len());
        for p in projects {
            map.insert(p.id, p.max_concurrency.clamp(1, 4096) as usize);
        }
        let mut guard = self
            .caches
            .project_max_concurrency
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *guard = map;
        Ok(())
    }

    pub(crate) fn set_project_max_concurrency_cache(&self, project_id: &str, max_concurrency: i64) {
        let cap = max_concurrency.clamp(1, 4096) as usize;
        let mut guard = self
            .caches
            .project_max_concurrency
            .write()
            .unwrap_or_else(|e| e.into_inner());
        guard.insert(project_id.to_string(), cap);
    }

    pub(crate) fn remove_project_max_concurrency_cache(&self, project_id: &str) {
        let mut guard = self
            .caches
            .project_max_concurrency
            .write()
            .unwrap_or_else(|e| e.into_inner());
        guard.remove(project_id);
        self.limits.app_concurrency.remove(project_id);
    }

    pub(crate) fn try_acquire_app_permit(&self, project_id: &str) -> Option<OwnedSemaphorePermit> {
        let cap = {
            let guard = self
                .caches
                .project_max_concurrency
                .read()
                .unwrap_or_else(|e| e.into_inner());
            guard
                .get(project_id)
                .copied()
                .unwrap_or_else(|| (self.config.max_concurrency / 2).max(4))
                .max(1)
        };
        let sem = self.limits.app_concurrency.get_or_init(project_id, cap);
        sem.try_acquire_owned().ok()
    }

    pub(crate) async fn acquire_search_permit(
        &self,
        index_id: &str,
        index_name: &str,
    ) -> Result<OwnedSemaphorePermit> {
        let max_conc = self.config.search_max_concurrency.max(1);
        let sem = self
            .limits
            .search_concurrency
            .get_or_init(index_id, max_conc);
        self.acquire_timed_permit(
            sem.semaphore(),
            format!("search index '{index_name}' is busy (max concurrency {max_conc} reached)"),
        )
        .await
    }

    pub(crate) fn remove_search_concurrency(&self, index_id: &str) {
        self.limits.search_concurrency.remove(index_id);
    }

    pub fn health_tracker(&self) -> &Arc<DeploymentHealthTracker> {
        &self.health_tracker
    }

    pub fn next_canary_ticket(&self) -> u64 {
        self.canary_counter.fetch_add(1, Ordering::Relaxed)
    }

    pub fn runtime(&self) -> &Arc<dyn WorkerRuntime> {
        &self.runtime
    }

    pub fn ws_hub(&self) -> &Arc<crate::gateway::ws_hub::WsHub> {
        &self.ws_hub
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn try_acquire_http_permit(&self) -> Option<OwnedSemaphorePermit> {
        self.limits
            .http_concurrency
            .clone()
            .try_acquire_owned()
            .ok()
    }

    pub fn emit_log(&self, entry: LogEntry) {
        self.logs.emit(entry);
    }

    pub fn audit(
        &self,
        project_id: Option<&str>,
        actor: &str,
        action: &str,
        detail: serde_json::Value,
    ) {
        self.logs.emit(LogEntry {
            id: None,
            ts: Utc::now().timestamp_millis(),
            project_id: project_id.map(str::to_string),
            request_id: None,
            source: "audit".to_string(),
            level: "info".to_string(),
            message: format!("{actor}: {action}"),
            meta_json: Some(detail.to_string()),
        });
    }

    /// Flush buffered logs and checkpoint all backing stores cleanly.
    pub async fn flush_and_checkpoint(&self) -> Result<()> {
        self.logs.flush().await?;
        self.db.checkpoint_all().await?;
        self.projects.checkpoint().await?;
        self.kv.checkpoint().await?;
        self.queue.checkpoint().await?;
        self.search.checkpoint().await?;
        self.actors.checkpoint().await?;
        Ok(())
    }

    /// Execute one background maintenance cycle (KV TTL, queue lease reaper/retention, blob GC, log rotation).
    pub async fn run_maintenance_once(&self) {
        let eff = self.effective_settings();

        loop {
            match self.kv.cleanup_expired_batch(500).await {
                Ok(500) => tokio::time::sleep(Duration::from_millis(50)).await,
                Ok(_) => break,
                Err(e) => {
                    warn!(error = %e, "kv ttl cleanup error");
                    break;
                }
            }
        }

        loop {
            match self.queue.reap_expired().await {
                Ok(n) if n >= 500 => tokio::time::sleep(Duration::from_millis(50)).await,
                Ok(_) => break,
                Err(e) => {
                    warn!(error = %e, "queue lease reaper error");
                    break;
                }
            }
        }

        loop {
            match self
                .queue
                .cleanup_expired_batch(
                    eff.queue_pending_retention_secs,
                    eff.queue_dlq_retention_secs,
                    500,
                )
                .await
            {
                Ok(500) => tokio::time::sleep(Duration::from_millis(50)).await,
                Ok(_) => break,
                Err(e) => {
                    warn!(error = %e, "queue retention cleanup error");
                    break;
                }
            }
        }

        if let Err(e) = self.objects.run_gc_batch(200).await {
            warn!(error = %e, "blob gc error");
        }

        if let Err(e) = self
            .run_artifact_gc_with_grace(u64::try_from(eff.blob_gc_grace_secs).unwrap_or(0).max(300))
            .await
        {
            warn!(error = %e, "artifact gc error");
        }

        if let Err(e) = self.logs.cleanup_old_files(eff.log_retention_days).await {
            warn!(error = %e, "daily log cleanup error");
        }

        let ai_cutoff_ms = Utc::now().timestamp_millis() - (30i64 * 86_400 * 1000);
        if let Err(e) = self.registry.cleanup_ai_usage_before(ai_cutoff_ms).await {
            warn!(error = %e, "ai usage cleanup error");
        }

        if let Err(e) = self.relay_all_outboxes_once().await {
            warn!(error = %e, "transactional outbox relay error");
        }

        self.maybe_run_auto_backup().await;
    }

    /// Run one PITR archive and retention pruning pass when PITR is enabled (no-op otherwise).
    pub async fn run_pitr_tick(&self) {
        let Some(pitr) = self.pitr.as_ref() else {
            return;
        };
        if let Err(e) = pitr.archive_once().await {
            warn!(error = %e, "pitr archive tick failed");
        }
        if let Err(e) = pitr.prune_expired().await {
            warn!(error = %e, "pitr retention prune failed");
        }
    }

    fn pitr_reader(&self) -> PitrManager {
        self.pitr.as_deref().cloned().unwrap_or_else(|| {
            PitrManager::from_data_dir(&self.config.data_dir, self.config.pitr.clone())
        })
    }

    pub async fn pitr_status(&self, caller: &Caller) -> Result<PitrStatus> {
        Self::require_admin(caller)?;
        self.pitr_reader().status()
    }

    pub async fn pitr_points(
        &self,
        caller: &Caller,
        db_key: Option<&str>,
    ) -> Result<Vec<PitrRecoveryPoint>> {
        Self::require_admin(caller)?;
        self.pitr_reader().list_points(db_key)
    }

    pub async fn pitr_archive_once(&self, caller: &Caller) -> Result<PitrArchiveSummary> {
        Self::require_admin(caller)?;
        let pitr = self.pitr.as_ref().ok_or_else(|| {
            FerroError::InvalidArgument(
                "PITR is disabled (enable via --pitr-enabled or FERROPOD_PITR_ENABLED=true)".into(),
            )
        })?;
        let summary = pitr.archive_once().await?;
        let _ = pitr.prune_expired().await;
        Ok(summary)
    }

    pub async fn pitr_restore(
        &self,
        caller: &Caller,
        db_key: Option<&str>,
        target_ts_ms: i64,
        stage_pending: bool,
    ) -> Result<Vec<PitrRestoreOutcome>> {
        Self::require_admin(caller)?;
        let mgr = self.pitr_reader();
        let keys = match db_key
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "all")
        {
            Some(k) => vec![crate::storage::pitr::normalize_db_key(k)?],
            None => mgr.discover_archived_dbs()?,
        };
        if keys.is_empty() {
            return Err(FerroError::NotFound(
                "no PITR archives available to restore".into(),
            ));
        }
        let mut outcomes = Vec::with_capacity(keys.len());
        let export_dir = self
            .config
            .data_dir
            .join("backups")
            .join(format!("pitr_restore_{target_ts_ms}"));
        for key in keys {
            let outcome = if stage_pending {
                mgr.stage_restore_to_pending(&key, target_ts_ms).await?
            } else {
                let out_path = if let Some(id) = key.strip_prefix("dbs/") {
                    export_dir.join("dbs").join(id)
                } else {
                    export_dir.join(&key)
                };
                mgr.restore_db_to_timestamp(&key, target_ts_ms, &out_path)
                    .await?
            };
            outcomes.push(outcome);
        }
        self.audit(
            None,
            &caller.actor,
            "backup.pitr.restore",
            serde_json::json!({
                "target_ts_ms": target_ts_ms,
                "stage_pending": stage_pending,
                "restored_count": outcomes.len(),
            }),
        );
        Ok(outcomes)
    }

    /// Remove compiled/uploaded artifact files on disk no longer referenced by any deployment.
    pub async fn run_artifact_gc(&self) -> Result<usize> {
        self.run_artifact_gc_with_grace(0).await
    }

    /// Remove unreferenced artifact files older than `grace_secs` seconds.
    pub async fn run_artifact_gc_with_grace(&self, grace_secs: u64) -> Result<usize> {
        let entries = self.projects.list_referenced_artifact_paths().await?;
        let mut referenced = std::collections::HashSet::with_capacity(entries.len() * 2);
        for (project_id, raw) in entries {
            let trimmed = raw.trim().trim_start_matches('/');
            if !trimmed.is_empty() && !trimmed.contains('/') {
                referenced.insert(format!("{project_id}/{trimmed}"));
            }
            referenced.insert(raw);
        }
        self.runtime
            .gc_unreferenced_artifacts(&referenced, grace_secs)
            .await
    }

    /// Export consistent database and Tantivy search snapshots (`core.db`, `kv.db`, `queue.db`, `search.db`, `actors.db`, `search/`, and user DBs) for off-site backup.
    pub async fn create_snapshot(&self, caller: &Caller, out_dir: &Path) -> Result<usize> {
        Self::require_admin(caller)?;
        tokio::fs::create_dir_all(out_dir)
            .await
            .map_err(|e| FerroError::Internal(anyhow::anyhow!("create snapshot dir: {e}")))?;
        self.flush_and_checkpoint().await?;
        self.projects.snapshot_to(&out_dir.join("core.db")).await?;
        self.kv.snapshot_to(&out_dir.join("kv.db")).await?;
        self.queue.snapshot_to(&out_dir.join("queue.db")).await?;
        self.search.snapshot_to(&out_dir.join("search.db")).await?;
        self.actors.snapshot_to(&out_dir.join("actors.db")).await?;
        self.search
            .snapshot_indexes_to(&out_dir.join("search"))
            .await?;
        self.snapshot_user_dbs(caller, &out_dir.join("dbs")).await
    }

    pub async fn get_auto_backup_config(&self, caller: &Caller) -> Result<AutoBackupConfig> {
        Self::require_admin(caller)?;
        let raw = self.registry.get_platform_setting("auto_backup").await?;
        match raw {
            Some(s) => Ok(serde_json::from_str(&s).unwrap_or_default()),
            None => Ok(AutoBackupConfig::default()),
        }
    }

    pub async fn update_auto_backup_config(
        &self,
        caller: &Caller,
        mut cfg: AutoBackupConfig,
    ) -> Result<AutoBackupConfig> {
        Self::require_admin(caller)?;
        cfg.interval_hours = cfg.interval_hours.clamp(1, 720);
        cfg.max_backups = cfg.max_backups.clamp(1, 100);
        let prev = self.get_auto_backup_config(caller).await?;
        if cfg.last_backup_at_ms.is_none() {
            cfg.last_backup_at_ms = prev.last_backup_at_ms;
        }
        let json = serde_json::to_string(&cfg)
            .map_err(|e| FerroError::Internal(anyhow::anyhow!("serialize auto_backup: {e}")))?;
        self.registry
            .set_platform_setting("auto_backup", &json)
            .await?;
        self.audit(
            None,
            &caller.actor,
            "backup.schedule.update",
            serde_json::json!({
                "enabled": cfg.enabled,
                "interval_hours": cfg.interval_hours,
                "max_backups": cfg.max_backups,
            }),
        );
        Ok(cfg)
    }

    async fn maybe_run_auto_backup(&self) {
        let mut cfg = match self.registry.get_platform_setting("auto_backup").await {
            Ok(Some(s)) => serde_json::from_str::<AutoBackupConfig>(&s).unwrap_or_default(),
            _ => return,
        };
        if !cfg.enabled {
            return;
        }
        let now_ms = Utc::now().timestamp_millis();
        let interval_ms = i64::from(cfg.interval_hours.max(1)) * 3_600_000;
        if let Some(last) = cfg.last_backup_at_ms {
            if now_ms.saturating_sub(last) < interval_ms {
                return;
            }
        }
        let backups_root = self.config.data_dir.join("backups");
        let name = format!("auto_{}", Utc::now().format("%Y%m%d_%H%M%S"));
        let out_dir = backups_root.join(&name);
        if let Err(e) = self
            .create_snapshot(&Caller::system("auto-backup"), &out_dir)
            .await
        {
            warn!(error = %e, "scheduled auto-backup snapshot failed");
            return;
        }
        if let Some(ref offsite) = self.offsite_backup {
            if let Err(e) = offsite.sync_snapshot(&out_dir, Some("auto")).await {
                warn!(error = %e, "scheduled offsite backup sync failed");
            }
        }
        cfg.last_backup_at_ms = Some(now_ms);
        if let Ok(json) = serde_json::to_string(&cfg) {
            let _ = self
                .registry
                .set_platform_setting("auto_backup", &json)
                .await;
        }

        // Prune oldest `auto_*` directories exceeding `max_backups`
        let keep = cfg.max_backups.max(1);
        if let Ok(mut rd) = tokio::fs::read_dir(&backups_root).await {
            let mut auto_dirs = Vec::new();
            while let Ok(Some(entry)) = rd.next_entry().await {
                let fname = entry.file_name().to_string_lossy().to_string();
                if fname.starts_with("auto_") {
                    if let Ok(meta) = entry.metadata().await {
                        if meta.is_dir() {
                            auto_dirs.push(fname);
                        }
                    }
                }
            }
            auto_dirs.sort();
            if auto_dirs.len() > keep {
                let to_remove = auto_dirs.len() - keep;
                for old in auto_dirs.into_iter().take(to_remove) {
                    let _ = tokio::fs::remove_dir_all(backups_root.join(old)).await;
                }
            }
        }
    }

    pub async fn restore_snapshot(
        &self,
        caller: &Caller,
        backup_dir: &Path,
    ) -> Result<Vec<String>> {
        self.restore_snapshot_with_opts(caller, backup_dir, false)
            .await
    }

    pub async fn restore_snapshot_with_opts(
        &self,
        caller: &Caller,
        backup_dir: &Path,
        restart: bool,
    ) -> Result<Vec<String>> {
        Self::require_admin(caller)?;
        ensure_no_symlinks_in_backup(backup_dir).await?;

        let src_core = backup_dir.join("core.db");
        let core_meta = tokio::fs::symlink_metadata(&src_core).await.map_err(|_| {
            FerroError::InvalidArgument("backup directory does not contain core.db".into())
        })?;
        if core_meta.file_type().is_symlink() || !core_meta.is_file() {
            return Err(FerroError::InvalidArgument(
                "backup core.db must be a regular file".into(),
            ));
        }

        let src_dbs = backup_dir.join("dbs");
        let mut staged_user_dbs: Vec<(std::path::PathBuf, String)> = Vec::new();
        if let Ok(dbs_meta) = tokio::fs::symlink_metadata(&src_dbs).await {
            if dbs_meta.file_type().is_symlink() {
                return Err(FerroError::InvalidArgument(
                    "refusing to restore symlinked dbs directory".into(),
                ));
            }
            if dbs_meta.is_dir() {
                let mut rd = tokio::fs::read_dir(&src_dbs)
                    .await
                    .map_err(|e| FerroError::Internal(anyhow::anyhow!("read backup dbs: {e}")))?;
                while let Some(entry) = rd
                    .next_entry()
                    .await
                    .map_err(|e| FerroError::Internal(anyhow::anyhow!("iter backup dbs: {e}")))?
                {
                    let src = entry.path();
                    let entry_meta = tokio::fs::symlink_metadata(&src).await.map_err(|e| {
                        FerroError::Internal(anyhow::anyhow!("stat backup db entry: {e}"))
                    })?;
                    if entry_meta.file_type().is_symlink() {
                        return Err(FerroError::InvalidArgument(
                            "refusing to restore symlinked user db file".into(),
                        ));
                    }
                    if !entry_meta.is_file() {
                        continue;
                    }
                    let fname = entry.file_name().to_string_lossy().to_string();
                    if fname.ends_with(".db") {
                        let stripped = fname
                            .rsplit_once("__")
                            .map(|(_, rest)| rest)
                            .unwrap_or(&fname)
                            .to_string();
                        let stem = stripped.strip_suffix(".db").unwrap_or("");
                        if stem.is_empty()
                            || !stem
                                .chars()
                                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
                        {
                            return Err(FerroError::InvalidArgument(format!(
                                "invalid user db backup filename '{fname}'"
                            )));
                        }
                        staged_user_dbs.push((src, stripped));
                    }
                }
            }
        }

        let src_search = backup_dir.join("search");
        let mut staged_search_dirs: Vec<(std::path::PathBuf, String)> = Vec::new();
        if let Ok(search_meta) = tokio::fs::symlink_metadata(&src_search).await {
            if search_meta.file_type().is_symlink() {
                return Err(FerroError::InvalidArgument(
                    "refusing to restore symlinked search directory".into(),
                ));
            }
            if search_meta.is_dir() {
                let mut rd = tokio::fs::read_dir(&src_search).await.map_err(|e| {
                    FerroError::Internal(anyhow::anyhow!("read backup search dir: {e}"))
                })?;
                while let Some(entry) = rd.next_entry().await.map_err(|e| {
                    FerroError::Internal(anyhow::anyhow!("iter backup search dir: {e}"))
                })? {
                    let src = entry.path();
                    let entry_meta = tokio::fs::symlink_metadata(&src).await.map_err(|e| {
                        FerroError::Internal(anyhow::anyhow!("stat backup search entry: {e}"))
                    })?;
                    if entry_meta.file_type().is_symlink() {
                        return Err(FerroError::InvalidArgument(
                            "refusing to restore symlinked search index directory".into(),
                        ));
                    }
                    if !entry_meta.is_dir() {
                        continue;
                    }
                    let idx_id = entry.file_name().to_string_lossy().to_string();
                    if idx_id.is_empty()
                        || !idx_id
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
                    {
                        return Err(FerroError::InvalidArgument(format!(
                            "invalid search index backup directory '{idx_id}'"
                        )));
                    }
                    staged_search_dirs.push((src, idx_id));
                }
            }
        }

        let _ = self.flush_and_checkpoint().await;

        let safety_dir = self.config.data_dir.join("backups").join(format!(
            "pre_restore_{}",
            Utc::now().format("%Y%m%d_%H%M%S")
        ));
        if let Err(e) = self.create_snapshot(caller, &safety_dir).await {
            warn!(error = %e, "pre-restore safety snapshot failed");
        }
        // Ensure all cached user DB handles opened during safety snapshot are flushed and closed
        // before replacing files on disk.
        let _ = self.db.checkpoint_all().await;

        // Purge any in-memory ephemeral KV entries before overwriting kv.db on disk.
        if !restart
            && tokio::fs::symlink_metadata(backup_dir.join("kv.db"))
                .await
                .is_ok_and(|m| m.is_file())
        {
            if let Ok(existing_ns) = self.registry.list_kv_namespaces().await {
                for ns in existing_ns {
                    let _ = self.kv.delete_namespace(&ns.name).await;
                }
                let _ = self.kv.checkpoint().await;
            }
        }

        let pending_dir = self.config.data_dir.join(".pending_restore");
        if restart {
            if pending_dir.exists() {
                let _ = tokio::fs::remove_dir_all(&pending_dir).await;
            }
            tokio::fs::create_dir_all(&pending_dir).await.map_err(|e| {
                FerroError::Internal(anyhow::anyhow!("create .pending_restore dir: {e}"))
            })?;
        }

        let mut restored = Vec::new();
        for (name, dest) in [
            ("core.db", self.config.core_db_path()),
            ("kv.db", self.config.kv_db_path()),
            ("queue.db", self.config.queue_db_path()),
            ("search.db", self.config.search_db_path()),
            ("actors.db", self.config.actor_db_path()),
        ] {
            let src = backup_dir.join(name);
            if let Ok(meta) = tokio::fs::symlink_metadata(&src).await {
                if meta.file_type().is_symlink() {
                    return Err(FerroError::InvalidArgument(format!(
                        "refusing to restore symlink '{name}'"
                    )));
                }
                if meta.is_file() {
                    if restart {
                        copy_restore_db_file(&src, &pending_dir.join(name)).await?;
                    } else {
                        copy_restore_db_file(&src, &dest).await?;
                    }
                    restored.push(name.to_string());
                }
            }
        }

        if !staged_user_dbs.is_empty() {
            if restart {
                let pending_dbs = pending_dir.join("dbs");
                tokio::fs::create_dir_all(&pending_dbs).await.map_err(|e| {
                    FerroError::Internal(anyhow::anyhow!("create pending dbs dir: {e}"))
                })?;
                for (src, stripped) in staged_user_dbs {
                    copy_restore_db_file(&src, &pending_dbs.join(&stripped)).await?;
                    restored.push(format!("dbs/{stripped}"));
                }
            } else {
                let dest_dbs = self.config.user_dbs_dir();
                tokio::fs::create_dir_all(&dest_dbs)
                    .await
                    .map_err(|e| FerroError::Internal(anyhow::anyhow!("create dbs dir: {e}")))?;
                for (src, stripped) in staged_user_dbs {
                    let dest = dest_dbs.join(&stripped);
                    copy_restore_db_file(&src, &dest).await?;
                    restored.push(format!("dbs/{stripped}"));
                }
            }
        }

        if !staged_search_dirs.is_empty() {
            if restart {
                let pending_search = pending_dir.join("search");
                tokio::fs::create_dir_all(&pending_search)
                    .await
                    .map_err(|e| {
                        FerroError::Internal(anyhow::anyhow!("create pending search dir: {e}"))
                    })?;
                for (src, idx_id) in staged_search_dirs {
                    copy_restore_dir(&src, &pending_search.join(&idx_id)).await?;
                    restored.push(format!("search/{idx_id}"));
                }
            } else {
                let _ = self.search.invalidate_cached_indexes().await;
                let dest_search = self.config.search_indexes_dir();
                tokio::fs::create_dir_all(&dest_search)
                    .await
                    .map_err(|e| FerroError::Internal(anyhow::anyhow!("create search dir: {e}")))?;
                for (src, idx_id) in staged_search_dirs {
                    copy_restore_dir(&src, &dest_search.join(&idx_id)).await?;
                    restored.push(format!("search/{idx_id}"));
                }
            }
        }

        if !restart {
            // Refresh and invalidate in-memory caches so in-process reads reflect restored state.
            let reloaded_overrides = match self.registry.get_platform_setting("runtime").await {
                Ok(Some(raw)) => serde_json::from_str::<PlatformSettingsOverrides>(&raw)
                    .unwrap_or_else(|_| PlatformSettingsOverrides::default()),
                _ => PlatformSettingsOverrides::default(),
            };
            {
                let mut guard = self.settings.write().unwrap_or_else(|e| e.into_inner());
                *guard = reloaded_overrides;
            }
            let has_secret = self
                .registry
                .get_platform_setting("alert_webhook_secret")
                .await
                .ok()
                .flatten()
                .is_some();
            self.has_alert_webhook_secret
                .store(has_secret, Ordering::Relaxed);

            let _ = self.refresh_project_limits().await;
            let _ = self.refresh_routes().await;
            self.limits.app_concurrency.clear();
            self.limits.db_concurrency.clear();
            self.limits.search_concurrency.clear();
            let _ = self.search.invalidate_cached_indexes().await;
            self.limits.queue_concurrency.clear();
            self.invalidate_db_meta_cache();
            {
                let mut row_counts = self
                    .caches
                    .db_row_counts
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                row_counts.clear();
            }
            {
                let mut bkt_cc = self
                    .caches
                    .bucket_cache_control
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                bkt_cc.clear();
            }
            {
                let mut ai_cache = self.caches.ai_cache.write().await;
                ai_cache.clear();
            }
            let _ = self.kv.cleanup_expired_batch(10_000).await;
            self.notify_tls_reload();
        }

        self.audit(
            None,
            &caller.actor,
            "backup.restore",
            serde_json::json!({
                "backup_dir": backup_dir.display().to_string(),
                "restored_files": restored,
                "restart": restart,
            }),
        );
        Ok(restored)
    }

    pub fn offsite_backup_enabled(&self) -> bool {
        self.offsite_backup.is_some()
    }

    pub fn offsite_backup_manager(&self) -> Option<&OffsiteBackupManager> {
        self.offsite_backup.as_ref()
    }

    pub async fn list_offsite_backups(&self, caller: &Caller) -> Result<Vec<OffsiteBackupSummary>> {
        Self::require_admin(caller)?;
        let mgr = self.offsite_backup.as_ref().ok_or_else(|| {
            FerroError::InvalidArgument("offsite backup is not configured".into())
        })?;
        mgr.list_backups().await
    }

    pub async fn sync_offsite_backup(
        &self,
        caller: &Caller,
        label: Option<&str>,
        local_backup_dir: Option<&Path>,
    ) -> Result<OffsiteBackupReport> {
        Self::require_admin(caller)?;
        let mgr = self.offsite_backup.as_ref().ok_or_else(|| {
            FerroError::InvalidArgument("offsite backup is not configured".into())
        })?;

        let (snapshot_dir, temp_dir) = if let Some(dir) = local_backup_dir {
            (dir.to_path_buf(), None)
        } else {
            let tmp_dir = self
                .config
                .data_dir
                .join(".tmp")
                .join(format!("offsite_snap_{}", uuid::Uuid::new_v4().simple()));
            self.create_snapshot(caller, &tmp_dir).await?;
            (tmp_dir.clone(), Some(tmp_dir))
        };

        let res = mgr.sync_snapshot(&snapshot_dir, label).await;
        if let Some(dir) = temp_dir {
            let _ = tokio::fs::remove_dir_all(&dir).await;
        }
        let report = res?;
        self.audit(
            None,
            &caller.actor,
            "backup.offsite.sync",
            serde_json::json!({
                "backup_id": report.backup_id,
                "file_count": report.file_count,
                "uploaded_files": report.uploaded_files,
                "skipped_files": report.skipped_files,
            }),
        );
        Ok(report)
    }

    pub async fn restore_from_offsite(
        &self,
        caller: &Caller,
        backup_id: Option<&str>,
    ) -> Result<OffsiteRestoreReport> {
        Self::require_admin(caller)?;
        let mgr = self.offsite_backup.as_ref().ok_or_else(|| {
            FerroError::InvalidArgument("offsite backup is not configured".into())
        })?;
        let report = mgr
            .restore_from_offsite(backup_id, &self.config.data_dir)
            .await?;
        self.audit(
            None,
            &caller.actor,
            "backup.offsite.restore",
            serde_json::json!({
                "backup_id": report.backup_id,
                "restored_files": report.restored_files,
                "staged_dir": report.staged_dir,
            }),
        );
        Ok(report)
    }

    pub(super) fn require_admin(caller: &Caller) -> Result<()> {
        if caller.scope.allows_admin() {
            Ok(())
        } else {
            Err(FerroError::Forbidden("admin scope required".into()))
        }
    }

    pub(super) fn require_project_read(caller: &Caller, project_id: &str) -> Result<()> {
        if caller.scope.allows_project_read(project_id) {
            Ok(())
        } else {
            Err(FerroError::Forbidden(format!(
                "read access denied for project '{project_id}'"
            )))
        }
    }

    pub(super) fn require_project_write(caller: &Caller, project_id: &str) -> Result<()> {
        if caller.scope.allows_project_write(project_id) {
            Ok(())
        } else {
            Err(FerroError::Forbidden(format!(
                "write access denied for project '{project_id}'"
            )))
        }
    }

    pub(super) fn require_project_deploy(caller: &Caller, project_id: &str) -> Result<()> {
        if caller.scope.allows_project_deploy(project_id) {
            Ok(())
        } else {
            Err(FerroError::Forbidden(format!(
                "deploy access denied for project '{project_id}'"
            )))
        }
    }

    pub(super) fn require_route_write(caller: &Caller, project_id: &str) -> Result<()> {
        if caller.scope.allows_route_write(project_id) {
            Ok(())
        } else {
            Err(FerroError::Forbidden(format!(
                "route write access denied for project '{project_id}'"
            )))
        }
    }

    pub(super) fn require_secrets_read(caller: &Caller, project_id: &str) -> Result<()> {
        if caller.scope.allows_secrets_read(project_id) {
            Ok(())
        } else {
            Err(FerroError::Forbidden(format!(
                "secret read access denied for project '{project_id}'"
            )))
        }
    }

    pub(super) fn require_secrets_write(caller: &Caller, project_id: &str) -> Result<()> {
        if caller.scope.allows_secrets_write(project_id) {
            Ok(())
        } else {
            Err(FerroError::Forbidden(format!(
                "secret write access denied for project '{project_id}'"
            )))
        }
    }

    #[allow(dead_code)]
    pub(super) fn require_resource_read(
        caller: &Caller,
        owner_project_id: Option<&str>,
        resource_desc: &str,
    ) -> Result<()> {
        if caller.scope.allows_resource_read(owner_project_id) {
            Ok(())
        } else {
            Err(FerroError::Forbidden(format!(
                "read access denied for {resource_desc}"
            )))
        }
    }

    #[allow(dead_code)]
    pub(super) fn require_resource_write(
        caller: &Caller,
        owner_project_id: Option<&str>,
        resource_desc: &str,
    ) -> Result<()> {
        if caller.scope.allows_resource_write(owner_project_id) {
            Ok(())
        } else {
            Err(FerroError::Forbidden(format!(
                "write access denied for {resource_desc}"
            )))
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn require_resource_action(
        caller: &Caller,
        kind: ResourceKind,
        action: ScopeAction,
        owner_project_id: Option<&str>,
        resource_id: Option<&str>,
        resource_name: Option<&str>,
        resource_desc: &str,
    ) -> Result<()> {
        if caller
            .scope
            .allows_resource(kind, action, owner_project_id, resource_id, resource_name)
        {
            Ok(())
        } else {
            Err(FerroError::Forbidden(format!(
                "{} access denied for {resource_desc}",
                action.as_str()
            )))
        }
    }

    pub(super) async fn get_project_internal(&self, id_or_name: &str) -> Result<Project> {
        self.projects
            .get_project(id_or_name)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("project '{id_or_name}'")))
    }

    pub(super) async fn resolve_optional_project_id(
        &self,
        project_id: Option<&str>,
    ) -> Result<Option<String>> {
        match project_id.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw) => {
                let proj = self.get_project_internal(raw).await?;
                Ok(Some(proj.id))
            }
            None => Ok(None),
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn resolve_resource_owner(
        &self,
        caller: &Caller,
        requested_project_id: Option<&str>,
        resource_plural: &str,
    ) -> Result<Option<String>> {
        match (&caller.scope, requested_project_id) {
            (TokenScope::Admin, pid) => self.resolve_optional_project_id(pid).await,
            (TokenScope::Project(_), Some(req_pid)) => {
                let proj = self.get_project_internal(req_pid).await?;
                Self::require_project_write(caller, &proj.id)?;
                Ok(Some(proj.id))
            }
            (TokenScope::Project(scope_pid), None) => Ok(Some(scope_pid.clone())),
            (TokenScope::Readonly, _) => Err(FerroError::Forbidden(format!(
                "readonly token cannot create {resource_plural}"
            ))),
            (TokenScope::Scoped(_), _) => Err(FerroError::Forbidden(format!(
                "scoped token cannot create {resource_plural} without resource kind"
            ))),
        }
    }

    pub(crate) async fn resolve_resource_owner_for(
        &self,
        caller: &Caller,
        requested_project_id: Option<&str>,
        kind: ResourceKind,
        resource_plural: &str,
    ) -> Result<Option<String>> {
        if caller.is_admin() {
            return self.resolve_optional_project_id(requested_project_id).await;
        }
        if matches!(caller.scope, TokenScope::Readonly) {
            return Err(FerroError::Forbidden(format!(
                "readonly token cannot create {resource_plural}"
            )));
        }
        if let Some(req_pid) = requested_project_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let proj = self.get_project_internal(req_pid).await?;
            Self::require_resource_action(
                caller,
                kind,
                ScopeAction::Write,
                Some(&proj.id),
                None,
                None,
                resource_plural,
            )?;
            return Ok(Some(proj.id));
        }
        if let Some(scope_pid) = caller.project_id() {
            Self::require_resource_action(
                caller,
                kind,
                ScopeAction::Write,
                Some(scope_pid),
                None,
                None,
                resource_plural,
            )?;
            return Ok(Some(scope_pid.to_string()));
        }
        Err(FerroError::Forbidden(format!(
            "token scope cannot create {resource_plural} without an authorized project_id"
        )))
    }
    pub(super) async fn validate_outbound_request_url(
        &self,
        raw_url: &str,
    ) -> Result<(reqwest::Url, Option<(String, std::net::SocketAddr)>)> {
        let parsed: reqwest::Url = raw_url
            .parse()
            .map_err(|e| FerroError::InvalidArgument(format!("invalid outbound URL: {e}")))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(FerroError::InvalidArgument(
                "outbound URL must use http:// or https://".into(),
            ));
        }
        let bare_host = {
            let host_str = parsed
                .host_str()
                .ok_or_else(|| FerroError::InvalidArgument("outbound URL missing host".into()))?;
            host_str
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(host_str)
                .to_string()
        };
        let port = parsed.port_or_known_default().unwrap_or(80);
        let allow_private = self.effective_wasm_allow_private_outbound();
        let blocked_local_upstream = self.config.local_api.as_ref().map(|c| c.upstream);
        let own_listeners = self.collect_own_listeners();

        if let Ok(ip) = bare_host.parse::<std::net::IpAddr>() {
            if is_cloud_metadata_ip(ip) {
                return Err(FerroError::Forbidden(
                    "outbound requests to cloud metadata endpoints are prohibited".into(),
                ));
            }
            if is_blocked_listener_addr(
                std::net::SocketAddr::new(ip, port),
                &own_listeners,
                blocked_local_upstream,
            ) {
                return Err(FerroError::Forbidden(
                    "outbound requests to local platform or local_api listeners are prohibited"
                        .into(),
                ));
            }
            if !allow_private && is_prohibited_outbound_ip(ip) {
                return Err(FerroError::Forbidden(format!(
                    "outbound destination IP '{ip}' is prohibited"
                )));
            }
            return Ok((parsed, None));
        }

        let host_lower = bare_host.trim_end_matches('.').to_ascii_lowercase();
        if !allow_private
            && (host_lower == "localhost"
                || host_lower.ends_with(".localhost")
                || host_lower.ends_with(".internal")
                || host_lower.ends_with(".local"))
        {
            return Err(FerroError::Forbidden(format!(
                "outbound host '{bare_host}' is prohibited"
            )));
        }

        let addrs: Vec<std::net::SocketAddr> = match tokio::time::timeout(
            Duration::from_secs(3),
            tokio::net::lookup_host((bare_host.as_str(), port)),
        )
        .await
        {
            Ok(Ok(iter)) => iter.collect(),
            Ok(Err(e)) => {
                return Err(FerroError::Internal(anyhow::anyhow!(
                    "DNS lookup failed for '{bare_host}': {e}"
                )));
            }
            Err(_) => {
                return Err(FerroError::Internal(anyhow::anyhow!(
                    "DNS lookup timed out for '{bare_host}'"
                )));
            }
        };
        if addrs.is_empty() {
            return Err(FerroError::Internal(anyhow::anyhow!(
                "DNS lookup returned no addresses for '{bare_host}'"
            )));
        }
        for addr in &addrs {
            if is_cloud_metadata_ip(addr.ip()) {
                return Err(FerroError::Forbidden(
                    "outbound requests to cloud metadata endpoints are prohibited".into(),
                ));
            }
            if is_blocked_listener_addr(*addr, &own_listeners, blocked_local_upstream) {
                return Err(FerroError::Forbidden(
                    "outbound requests to local platform or local_api listeners are prohibited"
                        .into(),
                ));
            }
            if !allow_private && is_prohibited_outbound_ip(addr.ip()) {
                return Err(FerroError::Forbidden(format!(
                    "outbound destination IP '{}' for host '{bare_host}' is prohibited",
                    addr.ip()
                )));
            }
        }
        let pinned = addrs
            .iter()
            .find(|a| a.is_ipv4())
            .copied()
            .unwrap_or(addrs[0]);
        Ok((parsed, Some((bare_host, pinned))))
    }
    pub(crate) fn collect_own_listeners(&self) -> Vec<std::net::SocketAddr> {
        let mut listeners = vec![self.config.bind_addr];
        if let Some(https_bind) = self.config.tls.https_bind {
            listeners.push(https_bind);
        }
        if let Some(rt_https) = self
            .tls_runtime_snapshot()
            .https_bind
            .as_deref()
            .and_then(|s| s.parse::<std::net::SocketAddr>().ok())
        {
            if !listeners.contains(&rt_https) {
                listeners.push(rt_https);
            }
        }
        listeners
    }
}

pub(crate) fn is_blocked_listener_addr(
    addr: std::net::SocketAddr,
    own_listeners: &[std::net::SocketAddr],
    blocked_local_api: Option<std::net::SocketAddr>,
) -> bool {
    let ip = canonical_outbound_ip(addr.ip());
    let is_loopback_ip = match ip {
        std::net::IpAddr::V4(v4) => v4.is_loopback(),
        std::net::IpAddr::V6(v6) => v6.is_loopback(),
    };
    if let Some(blocked) = blocked_local_api {
        if addr.port() == blocked.port()
            && (ip == canonical_outbound_ip(blocked.ip())
                || ((blocked.ip().is_unspecified() || blocked.ip().is_loopback())
                    && is_loopback_ip))
        {
            return true;
        }
    }
    own_listeners.iter().any(|listener| {
        listener.port() != 0
            && listener.port() == addr.port()
            && (canonical_outbound_ip(listener.ip()) == ip
                || (listener.ip().is_unspecified() && is_prohibited_outbound_ip(ip))
                || (listener.ip().is_loopback() && is_loopback_ip))
    })
}

pub(super) fn canonical_outbound_ip(ip: std::net::IpAddr) -> std::net::IpAddr {
    match ip {
        std::net::IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return std::net::IpAddr::V4(v4);
            }
            let segs = v6.segments();
            // NAT64 well-known prefix 64:ff9b::/96 and local-use 64:ff9b:1::/48
            if (segs[0] == 0x0064 && segs[1] == 0xff9b && segs[2..6] == [0, 0, 0, 0])
                || (segs[0] == 0x0064 && segs[1] == 0xff9b && segs[2] == 0x0001)
            {
                let b6 = segs[6].to_be_bytes();
                let b7 = segs[7].to_be_bytes();
                return std::net::IpAddr::V4(std::net::Ipv4Addr::new(b6[0], b6[1], b7[0], b7[1]));
            }
            // 6to4 2002::/16
            if segs[0] == 0x2002 {
                return std::net::IpAddr::V4(std::net::Ipv4Addr::new(
                    (segs[1] >> 8) as u8,
                    segs[1] as u8,
                    (segs[2] >> 8) as u8,
                    segs[2] as u8,
                ));
            }
            // Teredo 2001:0000::/32
            if segs[0] == 0x2001 && segs[1] == 0x0000 {
                return std::net::IpAddr::V4(std::net::Ipv4Addr::new(
                    !(segs[6] >> 8) as u8,
                    !(segs[6] as u8),
                    !(segs[7] >> 8) as u8,
                    !(segs[7] as u8),
                ));
            }
            // SIIT ::ffff:0:0:0/96 or IPv4-compatible ::/96
            if segs[..6] == [0, 0, 0, 0, 0xffff, 0]
                || (segs[..6] == [0, 0, 0, 0, 0, 0] && !v6.is_loopback() && !v6.is_unspecified())
            {
                return std::net::IpAddr::V4(std::net::Ipv4Addr::new(
                    (segs[6] >> 8) as u8,
                    segs[6] as u8,
                    (segs[7] >> 8) as u8,
                    segs[7] as u8,
                ));
            }
            std::net::IpAddr::V6(v6)
        }
        v4 @ std::net::IpAddr::V4(_) => v4,
    }
}

pub(super) fn is_cloud_metadata_ip(ip: std::net::IpAddr) -> bool {
    match canonical_outbound_ip(ip) {
        std::net::IpAddr::V4(v4) => {
            v4.octets() == [169, 254, 169, 254]
                || v4.octets() == [169, 254, 170, 2]
                || v4.octets() == [100, 100, 100, 200]
        }
        std::net::IpAddr::V6(v6) => {
            // AWS IMDSv2 IPv6 endpoint fd00:ec2::254
            v6.segments() == [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254]
        }
    }
}

pub(super) fn is_prohibited_outbound_ip(ip: std::net::IpAddr) -> bool {
    if is_cloud_metadata_ip(ip) {
        return true;
    }
    match canonical_outbound_ip(ip) {
        std::net::IpAddr::V4(v4) => {
            let octets = v4.octets();
            let is_cgnat = octets[0] == 100 && (octets[1] & 0b1100_0000) == 64;
            let is_this_net = octets[0] == 0;
            let is_benchmark = octets[0] == 198 && matches!(octets[1], 18 | 19);
            let is_reserved = octets[0] >= 240;
            v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_documentation()
                || v4.is_unspecified()
                || v4.is_multicast()
                || is_cgnat
                || is_this_net
                || is_benchmark
                || is_reserved
        }
        std::net::IpAddr::V6(v6) => {
            let segs = v6.segments();
            let is_link_local = (segs[0] & 0xffc0) == 0xfe80;
            let is_unique_local = (segs[0] & 0xfe00) == 0xfc00;
            let is_site_local = (segs[0] & 0xffc0) == 0xfec0;
            let is_documentation = segs[0] == 0x2001 && segs[1] == 0x0db8;
            let is_6to4 = segs[0] == 0x2002;
            let is_teredo = segs[0] == 0x2001 && segs[1] == 0x0000;
            let is_ietf_bm = segs[0] == 0x2001 && (segs[1] & 0xfffe) == 0x0002;
            let is_discard = segs[0] == 0x0100 && segs[1..4] == [0, 0, 0];
            let is_ipv4_compat =
                segs[..6] == [0, 0, 0, 0, 0, 0] && !v6.is_loopback() && !v6.is_unspecified();
            let is_siit = segs[..5] == [0, 0, 0, 0, 0xffff] && segs[5] == 0;
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || is_link_local
                || is_unique_local
                || is_site_local
                || is_documentation
                || is_6to4
                || is_teredo
                || is_ietf_bm
                || is_discard
                || is_ipv4_compat
                || is_siit
        }
    }
}

async fn ensure_no_symlinks_in_backup(backup_dir: &Path) -> Result<()> {
    let root_meta = tokio::fs::symlink_metadata(backup_dir)
        .await
        .map_err(|_| FerroError::InvalidArgument("backup directory does not exist".into()))?;
    if root_meta.file_type().is_symlink() || !root_meta.is_dir() {
        return Err(FerroError::InvalidArgument(
            "backup path must be a regular directory (symlinks are prohibited)".into(),
        ));
    }
    let mut stack = vec![backup_dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let mut rd = tokio::fs::read_dir(&dir)
            .await
            .map_err(|e| FerroError::Internal(anyhow::anyhow!("read backup dir: {e}")))?;
        while let Some(entry) = rd
            .next_entry()
            .await
            .map_err(|e| FerroError::Internal(anyhow::anyhow!("iter backup dir: {e}")))?
        {
            let path = entry.path();
            let meta = tokio::fs::symlink_metadata(&path)
                .await
                .map_err(|e| FerroError::Internal(anyhow::anyhow!("stat backup entry: {e}")))?;
            if meta.file_type().is_symlink() {
                return Err(FerroError::InvalidArgument(format!(
                    "backup directory contains prohibited symlink '{}'",
                    entry.file_name().to_string_lossy()
                )));
            }
            if meta.is_dir() {
                stack.push(path);
            }
        }
    }
    Ok(())
}

fn normalize_resource_group(group: Option<&str>) -> Result<Option<&str>> {
    let group = group.map(str::trim).filter(|name| !name.is_empty());
    if let Some(name) = group {
        if name.chars().count() > 80 || name.chars().any(char::is_control) {
            return Err(FerroError::InvalidArgument(
                "resource group must be at most 80 characters and contain no control characters"
                    .into(),
            ));
        }
    }
    Ok(group)
}

async fn copy_restore_db_file(src: &Path, dest: &Path) -> Result<()> {
    for suffix in ["-wal", "-log", "-shm"] {
        let src_sidecar = std::path::PathBuf::from(format!("{}{}", src.display(), suffix));
        if let Ok(meta) = tokio::fs::symlink_metadata(&src_sidecar).await {
            if meta.file_type().is_symlink() {
                return Err(FerroError::InvalidArgument(
                    "refusing to restore symlinked database sidecar".into(),
                ));
            }
        }
        let dest_sidecar = std::path::PathBuf::from(format!("{}{}", dest.display(), suffix));
        if dest_sidecar.exists() {
            let _ = tokio::fs::remove_file(&dest_sidecar).await;
        }
    }
    crate::storage::tx::copy_db_with_sidecars(src, dest).await
}

async fn copy_restore_dir(src: &Path, dest: &Path) -> Result<()> {
    if tokio::fs::symlink_metadata(dest).await.is_ok() {
        tokio::fs::remove_dir_all(dest)
            .await
            .map_err(|e| FerroError::Internal(anyhow::anyhow!("clear restore target dir: {e}")))?;
    }
    tokio::fs::create_dir_all(dest)
        .await
        .map_err(|e| FerroError::Internal(anyhow::anyhow!("create restore target dir: {e}")))?;
    let mut rd = tokio::fs::read_dir(src)
        .await
        .map_err(|e| FerroError::Internal(anyhow::anyhow!("read restore source dir: {e}")))?;
    while let Some(entry) = rd
        .next_entry()
        .await
        .map_err(|e| FerroError::Internal(anyhow::anyhow!("iter restore source dir: {e}")))?
    {
        let src_path = entry.path();
        let meta = tokio::fs::symlink_metadata(&src_path)
            .await
            .map_err(|e| FerroError::Internal(anyhow::anyhow!("stat restore file: {e}")))?;
        if meta.file_type().is_symlink() {
            return Err(FerroError::InvalidArgument(
                "refusing to restore symlinked search index file".into(),
            ));
        }
        if !meta.is_file() {
            continue;
        }
        let fname = entry.file_name();
        let fname_s = fname.to_string_lossy();
        if fname_s.ends_with(".lock") || fname_s.ends_with(".tmp") {
            continue;
        }
        tokio::fs::copy(&src_path, dest.join(&fname))
            .await
            .map_err(|e| FerroError::Internal(anyhow::anyhow!("copy restore file: {e}")))?;
    }
    Ok(())
}
