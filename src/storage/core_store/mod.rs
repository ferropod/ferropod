pub mod blob_meta;
pub mod projects;
pub mod registry;
pub mod security;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{OnceLock, RwLock as StdRwLock};

use turso::{Database, Value as TursoValue};

use crate::core::model::{Bindings, Deployment, FerroError, ObjectMeta, Project, Result};
use crate::storage::tx::{
    checkpoint_db, connect_db, ensure_column, ensure_resource_group_column, map_turso_err,
    open_turso_db,
};

#[derive(Debug, Clone)]
pub(crate) struct UserDbRuntimeOpts {
    pub foreign_keys: bool,
    pub journal_mode: String,
    pub cache_size_kb: Option<usize>,
}

impl Default for UserDbRuntimeOpts {
    fn default() -> Self {
        Self {
            foreign_keys: false,
            journal_mode: "mvcc".to_string(),
            cache_size_kb: None,
        }
    }
}

static USER_DB_RUNTIME_OPTS: OnceLock<StdRwLock<HashMap<(PathBuf, String), UserDbRuntimeOpts>>> =
    OnceLock::new();
static CANONICAL_DATA_DIRS: OnceLock<StdRwLock<HashMap<PathBuf, PathBuf>>> = OnceLock::new();

fn canonical_data_dir(path: &Path) -> PathBuf {
    let cache = CANONICAL_DATA_DIRS.get_or_init(|| StdRwLock::new(HashMap::new()));
    if let Ok(guard) = cache.read() {
        if let Some(canon) = guard.get(path) {
            return canon.clone();
        }
    }
    let canon = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    if let Ok(mut guard) = cache.write() {
        guard.insert(path.to_path_buf(), canon.clone());
    }
    canon
}

pub(crate) fn set_cached_user_db_opts(data_dir: &Path, db_id: &str, opts: UserDbRuntimeOpts) {
    let lock = USER_DB_RUNTIME_OPTS.get_or_init(|| StdRwLock::new(HashMap::new()));
    if let Ok(mut guard) = lock.write() {
        guard.insert((canonical_data_dir(data_dir), db_id.to_string()), opts);
    }
}

pub(crate) fn remove_cached_user_db_opts(data_dir: &Path, db_id: &str) {
    if let Some(lock) = USER_DB_RUNTIME_OPTS.get() {
        if let Ok(mut guard) = lock.write() {
            guard.remove(&(canonical_data_dir(data_dir), db_id.to_string()));
        }
    }
}

pub(crate) fn get_cached_user_db_opts(data_dir: &Path, db_id: &str) -> UserDbRuntimeOpts {
    let Some(lock) = USER_DB_RUNTIME_OPTS.get() else {
        return UserDbRuntimeOpts::default();
    };
    if let Ok(guard) = lock.read() {
        guard
            .get(&(canonical_data_dir(data_dir), db_id.to_string()))
            .cloned()
            .unwrap_or_default()
    } else {
        UserDbRuntimeOpts::default()
    }
}

const CORE_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS projects (
    id TEXT PRIMARY KEY,
    name TEXT UNIQUE NOT NULL,
    active_deployment_id TEXT,
    preview_deployment_id TEXT,
    max_concurrency INTEGER NOT NULL DEFAULT 64,
    access_policy_json TEXT,
    health_check_path TEXT NOT NULL DEFAULT '/health',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    resource_group TEXT,
    description TEXT,
    timeout_ms INTEGER,
    wasm_max_memory_mb INTEGER,
    allow_private_outbound INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS production_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project_id TEXT NOT NULL,
    deployment_id TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_production_history ON production_history (project_id, id DESC);

CREATE TABLE IF NOT EXISTS deployments (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL,
    artifact_path TEXT,
    assets_bucket TEXT,
    assets_prefix TEXT,
    spa_fallback INTEGER NOT NULL DEFAULT 0,
    bindings_json TEXT NOT NULL,
    crons_json TEXT,
    status TEXT NOT NULL DEFAULT 'ready',
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_deployments_project ON deployments (project_id, created_at DESC);

CREATE TABLE IF NOT EXISTS routes (
    host TEXT PRIMARY KEY,
    project_id TEXT NOT NULL,
    target_env TEXT NOT NULL DEFAULT 'prod',
    proxy_prefix TEXT,
    proxy_upstream TEXT,
    rate_limit_rpm INTEGER,
    basic_auth_user TEXT,
    basic_auth_pass_hash TEXT,
    canary_deployment_id TEXT,
    canary_weight INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS secrets (
    project_id TEXT NOT NULL,
    key TEXT NOT NULL,
    nonce BLOB NOT NULL,
    ciphertext BLOB NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (project_id, key)
);

CREATE TABLE IF NOT EXISTS api_tokens (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    token_hash TEXT UNIQUE NOT NULL,
    scope TEXT NOT NULL,
    expires_at INTEGER,
    last_used_at INTEGER,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS kv_namespaces (
    name TEXT PRIMARY KEY,
    project_id TEXT,
    created_at INTEGER NOT NULL,
    resource_group TEXT,
    description TEXT,
    default_ttl_secs INTEGER NOT NULL DEFAULT 604800,
    default_ephemeral INTEGER NOT NULL DEFAULT 0,
    max_value_bytes INTEGER,
    max_keys INTEGER,
    rate_limit_rpm INTEGER
);

CREATE TABLE IF NOT EXISTS blob_buckets (
    name TEXT PRIMARY KEY,
    project_id TEXT,
    public_read INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    resource_group TEXT,
    description TEXT,
    max_object_size_mb INTEGER,
    quota_mb INTEGER,
    allowed_content_types TEXT,
    cache_control TEXT,
    cors_origins TEXT,
    rate_limit_rpm INTEGER
);

CREATE TABLE IF NOT EXISTS blob_objects (
    bucket TEXT NOT NULL,
    key TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    blob_path TEXT NOT NULL,
    size INTEGER NOT NULL,
    content_type TEXT NOT NULL DEFAULT 'application/octet-stream',
    custom_meta TEXT,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (bucket, key)
);
CREATE INDEX IF NOT EXISTS idx_blob_sha ON blob_objects (sha256);
CREATE INDEX IF NOT EXISTS idx_blob_path ON blob_objects (blob_path);

CREATE TABLE IF NOT EXISTS blob_gc (
    blob_path TEXT PRIMARY KEY,
    delete_after INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS user_databases (
    id TEXT PRIMARY KEY,
    name TEXT UNIQUE NOT NULL,
    project_id TEXT,
    created_at INTEGER NOT NULL,
    resource_group TEXT,
    description TEXT,
    max_rows INTEGER,
    max_size_mb INTEGER,
    foreign_keys INTEGER NOT NULL DEFAULT 0,
    read_only INTEGER NOT NULL DEFAULT 0,
    query_timeout_ms INTEGER,
    rate_limit_rpm INTEGER,
    journal_mode TEXT NOT NULL DEFAULT 'mvcc',
    cache_size_kb INTEGER,
    exclude_from_snapshot INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS cron_jobs (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    project_id TEXT,
    schedule TEXT NOT NULL,
    target TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    last_run_at INTEGER,
    last_status TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    description TEXT,
    timezone TEXT NOT NULL DEFAULT 'UTC',
    timeout_ms INTEGER,
    max_retries INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS user_db_fts_indexes (
    db_id TEXT NOT NULL,
    name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    columns_json TEXT NOT NULL,
    tokenizer TEXT NOT NULL DEFAULT 'ngram',
    created_at INTEGER NOT NULL,
    PRIMARY KEY (db_id, name)
);

CREATE TABLE IF NOT EXISTS ai_providers (
    id TEXT PRIMARY KEY,
    name TEXT UNIQUE NOT NULL,
    base_url TEXT NOT NULL,
    api_key_nonce BLOB,
    api_key_ciphertext BLOB,
    default_model TEXT,
    fallback_provider TEXT,
    rate_limit_rpm INTEGER,
    cache_ttl_secs INTEGER NOT NULL DEFAULT 0,
    monthly_token_budget INTEGER,
    timeout_secs INTEGER NOT NULL DEFAULT 120,
    enabled INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS ai_usage (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    provider_name TEXT NOT NULL,
    project_id TEXT,
    model TEXT,
    prompt_tokens INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    cached INTEGER NOT NULL DEFAULT 0,
    status INTEGER NOT NULL,
    latency_ms INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ai_usage_provider_ts ON ai_usage (provider_name, created_at DESC);

CREATE TABLE IF NOT EXISTS alert_webhooks (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    url TEXT NOT NULL,
    secret_nonce BLOB,
    secret_ciphertext BLOB,
    events_json TEXT NOT NULL DEFAULT '["*"]',
    enabled INTEGER NOT NULL DEFAULT 1,
    last_status INTEGER,
    last_error TEXT,
    last_triggered_at INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS platform_settings (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
"#;

/// Turso MVCC store for `core.db` (control-plane metadata: projects, routes, secrets, tokens, KV namespace
/// ownership, blob index, user DB registry, cron jobs). User KV entries live in the separate `kv.db`.
#[derive(Clone)]
pub struct TursoCoreStore {
    pub(super) db: Database,
    pub(super) db_path: PathBuf,
}

impl TursoCoreStore {
    pub async fn open(path: &Path) -> Result<Self> {
        let db = open_turso_db(path).await?;
        let conn = connect_db(&db)?;
        conn.execute_batch(CORE_SCHEMA)
            .await
            .map_err(map_turso_err)?;
        for table in [
            "projects",
            "kv_namespaces",
            "user_databases",
            "blob_buckets",
        ] {
            ensure_resource_group_column(&conn, table).await?;
        }
        for (table, col, def) in [
            ("projects", "description", "TEXT"),
            ("projects", "timeout_ms", "INTEGER"),
            ("projects", "wasm_max_memory_mb", "INTEGER"),
            (
                "projects",
                "allow_private_outbound",
                "INTEGER NOT NULL DEFAULT 0",
            ),
            ("kv_namespaces", "description", "TEXT"),
            (
                "kv_namespaces",
                "default_ttl_secs",
                "INTEGER NOT NULL DEFAULT 604800",
            ),
            (
                "kv_namespaces",
                "default_ephemeral",
                "INTEGER NOT NULL DEFAULT 0",
            ),
            ("kv_namespaces", "max_value_bytes", "INTEGER"),
            ("kv_namespaces", "max_keys", "INTEGER"),
            ("kv_namespaces", "rate_limit_rpm", "INTEGER"),
            ("blob_buckets", "description", "TEXT"),
            ("blob_buckets", "max_object_size_mb", "INTEGER"),
            ("blob_buckets", "quota_mb", "INTEGER"),
            ("blob_buckets", "allowed_content_types", "TEXT"),
            ("blob_buckets", "cache_control", "TEXT"),
            ("blob_buckets", "cors_origins", "TEXT"),
            ("blob_buckets", "rate_limit_rpm", "INTEGER"),
            ("user_databases", "description", "TEXT"),
            ("user_databases", "max_rows", "INTEGER"),
            ("user_databases", "max_size_mb", "INTEGER"),
            (
                "user_databases",
                "foreign_keys",
                "INTEGER NOT NULL DEFAULT 0",
            ),
            ("user_databases", "read_only", "INTEGER NOT NULL DEFAULT 0"),
            ("user_databases", "query_timeout_ms", "INTEGER"),
            ("user_databases", "rate_limit_rpm", "INTEGER"),
            (
                "user_databases",
                "journal_mode",
                "TEXT NOT NULL DEFAULT 'mvcc'",
            ),
            ("user_databases", "cache_size_kb", "INTEGER"),
            (
                "user_databases",
                "exclude_from_snapshot",
                "INTEGER NOT NULL DEFAULT 0",
            ),
            ("cron_jobs", "description", "TEXT"),
            ("cron_jobs", "timezone", "TEXT NOT NULL DEFAULT 'UTC'"),
            ("cron_jobs", "timeout_ms", "INTEGER"),
            ("cron_jobs", "max_retries", "INTEGER NOT NULL DEFAULT 0"),
            ("routes", "proxy_prefix", "TEXT"),
            ("routes", "proxy_upstream", "TEXT"),
            ("routes", "rate_limit_rpm", "INTEGER"),
            ("routes", "basic_auth_user", "TEXT"),
            ("routes", "basic_auth_pass_hash", "TEXT"),
            ("routes", "canary_deployment_id", "TEXT"),
            ("routes", "canary_weight", "INTEGER NOT NULL DEFAULT 0"),
            (
                "ai_providers",
                "timeout_secs",
                "INTEGER NOT NULL DEFAULT 120",
            ),
        ] {
            ensure_column(&conn, table, col, def).await?;
        }
        if let Some(data_dir) = path.parent() {
            if let Ok(mut rows) = conn
                .query(
                    "SELECT id, foreign_keys, journal_mode, cache_size_kb FROM user_databases",
                    (),
                )
                .await
            {
                while let Ok(Some(row)) = rows.next().await {
                    if let (Ok(id), Ok(fk), Ok(jm), Ok(cs)) = (
                        row.get::<String>(0),
                        opt_i64(&row, 1),
                        opt_text(&row, 2),
                        opt_i64(&row, 3),
                    ) {
                        set_cached_user_db_opts(
                            data_dir,
                            &id,
                            UserDbRuntimeOpts {
                                foreign_keys: fk.unwrap_or(0) != 0,
                                journal_mode: jm
                                    .filter(|s| s.eq_ignore_ascii_case("wal"))
                                    .map(|_| "wal".to_string())
                                    .unwrap_or_else(|| "mvcc".to_string()),
                                cache_size_kb: cs
                                    .and_then(|v| usize::try_from(v).ok())
                                    .filter(|v| *v > 0),
                            },
                        );
                    }
                }
            }
        }
        Ok(Self {
            db,
            db_path: path.to_path_buf(),
        })
    }

    pub async fn checkpoint(&self) {
        checkpoint_db(&self.db).await;
    }

    /// Underlying `core.db` handle (used for one-time legacy migrations).
    pub fn database(&self) -> &Database {
        &self.db
    }
}

pub(crate) fn opt_text(row: &turso::Row, idx: usize) -> Result<Option<String>> {
    match row.get_value(idx).map_err(map_turso_err)? {
        TursoValue::Null => Ok(None),
        TursoValue::Text(s) => Ok(Some(s)),
        other => Err(FerroError::Internal(anyhow::anyhow!(
            "unexpected column {idx} type for text: {other:?}"
        ))),
    }
}

pub(crate) fn opt_i64(row: &turso::Row, idx: usize) -> Result<Option<i64>> {
    match row.get_value(idx).map_err(map_turso_err)? {
        TursoValue::Null => Ok(None),
        TursoValue::Integer(i) => Ok(Some(i)),
        other => Err(FerroError::Internal(anyhow::anyhow!(
            "unexpected column {idx} type for i64: {other:?}"
        ))),
    }
}

pub(crate) fn opt_text_param(s: Option<String>) -> TursoValue {
    match s {
        Some(v) => TursoValue::Text(v),
        None => TursoValue::Null,
    }
}

pub(crate) fn opt_blob(row: &turso::Row, idx: usize) -> Result<Option<Vec<u8>>> {
    match row.get_value(idx).map_err(map_turso_err)? {
        TursoValue::Null => Ok(None),
        TursoValue::Blob(b) => Ok(Some(b)),
        other => Err(FerroError::Internal(anyhow::anyhow!(
            "unexpected column {idx} type for blob: {other:?}"
        ))),
    }
}

pub(crate) fn opt_blob_param(b: Option<Vec<u8>>) -> TursoValue {
    match b {
        Some(v) => TursoValue::Blob(v),
        None => TursoValue::Null,
    }
}

pub(crate) fn escape_like(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

pub(super) fn row_to_project(row: &turso::Row) -> Result<Project> {
    Ok(Project {
        id: row.get(0).map_err(map_turso_err)?,
        name: row.get(1).map_err(map_turso_err)?,
        active_deployment_id: opt_text(row, 2)?,
        preview_deployment_id: opt_text(row, 3)?,
        max_concurrency: row.get(4).map_err(map_turso_err)?,
        access_policy_json: opt_text(row, 5)?,
        health_check_path: row.get(6).map_err(map_turso_err)?,
        created_at: row.get(7).map_err(map_turso_err)?,
        updated_at: row.get(8).map_err(map_turso_err)?,
        group: opt_text(row, 9)?,
        description: opt_text(row, 10)?,
        timeout_ms: opt_i64(row, 11)?.and_then(|v| u64::try_from(v).ok()),
        wasm_max_memory_mb: opt_i64(row, 12)?.and_then(|v| usize::try_from(v).ok()),
        allow_private_outbound: opt_i64(row, 13)?.unwrap_or(0) != 0,
    })
}

pub(super) fn row_to_deployment(row: &turso::Row) -> Result<Deployment> {
    let bindings_raw: String = row.get(6).map_err(map_turso_err)?;
    let bindings: Bindings = serde_json::from_str(&bindings_raw)
        .map_err(|e| FerroError::Internal(anyhow::anyhow!("decode bindings_json: {e}")))?;
    let crons_raw = opt_text(row, 7)?;
    let crons: Vec<String> = match crons_raw {
        Some(raw) => serde_json::from_str(&raw)
            .map_err(|e| FerroError::Internal(anyhow::anyhow!("decode crons_json: {e}")))?,
        None => Vec::new(),
    };
    Ok(Deployment {
        id: row.get(0).map_err(map_turso_err)?,
        project_id: row.get(1).map_err(map_turso_err)?,
        artifact_path: opt_text(row, 2)?,
        assets_bucket: opt_text(row, 3)?,
        assets_prefix: opt_text(row, 4)?,
        spa_fallback: row.get::<i64>(5).map_err(map_turso_err)? != 0,
        bindings,
        crons,
        status: row.get(8).map_err(map_turso_err)?,
        created_at: row.get(9).map_err(map_turso_err)?,
    })
}

pub(super) fn row_to_object_meta(row: &turso::Row) -> Result<ObjectMeta> {
    Ok(ObjectMeta {
        bucket: row.get(0).map_err(map_turso_err)?,
        key: row.get(1).map_err(map_turso_err)?,
        sha256: row.get(2).map_err(map_turso_err)?,
        blob_path: row.get(3).map_err(map_turso_err)?,
        size: row.get::<i64>(4).map_err(map_turso_err)? as u64,
        content_type: row.get(5).map_err(map_turso_err)?,
        custom_meta: opt_text(row, 6)?,
        updated_at: row.get(7).map_err(map_turso_err)?,
    })
}
