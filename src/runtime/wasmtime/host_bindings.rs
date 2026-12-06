use bytes::Bytes;
use chrono::Utc;
use futures_util::TryStreamExt;
use wasmtime::StoreLimits;
use wasmtime_wasi::{ResourceTable, WasiCtx, WasiCtxView, WasiView};
use wasmtime_wasi_http::{WasiHttpCtx, WasiHttpCtxView, WasiHttpView};

use crate::core::model::{
    BlobAuth, ByteStream, Caller, EnqueueOpts, LogEntry, RequestCtx, SearchQueryInput, SqlValue,
};
use crate::core::service::PlatformService;
use crate::storage::actor_store::ActorTxOp;

use super::actor::ActorContext;
use super::outbound::FerroHttpHooks;
use super::{
    actor_wit, wit_ai, wit_bucket, wit_db, wit_env, wit_kv, wit_log, wit_queue, wit_search,
};

const MAX_LOG_FIELD_BYTES: usize = 16 * 1024;

fn truncate_utf8(mut s: String, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s.truncate(end);
    s
}

pub(super) struct HostState {
    pub(super) wasi: WasiCtx,
    pub(super) http: WasiHttpCtx,
    pub(super) hooks: FerroHttpHooks,
    pub(super) table: ResourceTable,
    pub(super) limits: StoreLimits,
    pub(super) svc: PlatformService,
    pub(super) ctx: RequestCtx,
    pub(super) caller: Caller,
    pub(super) actor_ctx: Option<ActorContext>,
    pub(super) hostcalls_used: u32,
    pub(super) max_hostcalls: u32,
}

impl WasiView for HostState {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

impl WasiHttpView for HostState {
    fn http(&mut self) -> WasiHttpCtxView<'_> {
        WasiHttpCtxView {
            ctx: &mut self.http,
            table: &mut self.table,
            hooks: &mut self.hooks,
        }
    }
}

impl HostState {
    fn resolve_kv<'a>(&'a self, binding: &str) -> std::result::Result<&'a str, String> {
        self.ctx
            .deployment
            .bindings
            .kv
            .get(binding)
            .map(String::as_str)
            .ok_or_else(|| format!("kv binding '{binding}' is not configured"))
    }

    fn resolve_db<'a>(&'a self, binding: &str) -> std::result::Result<&'a str, String> {
        self.ctx
            .deployment
            .bindings
            .db
            .get(binding)
            .map(String::as_str)
            .ok_or_else(|| format!("db binding '{binding}' is not configured"))
    }

    fn resolve_queue<'a>(&'a self, binding: &str) -> std::result::Result<&'a str, String> {
        self.ctx
            .deployment
            .bindings
            .queue
            .get(binding)
            .map(String::as_str)
            .ok_or_else(|| format!("queue binding '{binding}' is not configured"))
    }

    fn resolve_bucket<'a>(&'a self, binding: &str) -> std::result::Result<&'a str, String> {
        self.ctx
            .deployment
            .bindings
            .bucket
            .get(binding)
            .map(String::as_str)
            .ok_or_else(|| format!("bucket binding '{binding}' is not configured"))
    }

    fn resolve_search<'a>(&'a self, binding: &str) -> std::result::Result<&'a str, String> {
        self.ctx
            .deployment
            .bindings
            .search
            .get(binding)
            .map(String::as_str)
            .ok_or_else(|| format!("search binding '{binding}' is not configured"))
    }

    fn resolve_ai<'a>(
        &'a self,
        requested: Option<&'a str>,
    ) -> std::result::Result<Option<&'a str>, String> {
        let bindings = &self.ctx.deployment.bindings.ai;
        if bindings.is_empty() {
            return Err("AI provider is not bound to this deployment".into());
        }
        match requested.map(str::trim).filter(|s| !s.is_empty()) {
            Some(req) => {
                if let Some(target) = bindings.get(req) {
                    return Ok(if target == "*" {
                        None
                    } else {
                        Some(target.as_str())
                    });
                }
                if bindings.values().any(|v| v == req || v == "*") {
                    Ok(Some(req))
                } else {
                    Err(format!(
                        "AI provider '{req}' is not bound to this deployment"
                    ))
                }
            }
            None => {
                if let Some(target) = bindings.get("AI").or_else(|| bindings.get("default")) {
                    return Ok(if target == "*" {
                        None
                    } else {
                        Some(target.as_str())
                    });
                }
                if bindings.len() == 1 {
                    let target = bindings.values().next().unwrap();
                    return Ok(if target == "*" {
                        None
                    } else {
                        Some(target.as_str())
                    });
                }
                Err("multiple AI bindings configured; specify provider name".into())
            }
        }
    }

    pub(super) fn consume_hostcall(&mut self, op: &str) -> std::result::Result<(), String> {
        self.consume_hostcall_n(op, 1)
    }

    fn consume_hostcall_n(&mut self, op: &str, cost: u32) -> std::result::Result<(), String> {
        let next = self.hostcalls_used.saturating_add(cost);
        if self.hostcalls_used >= self.max_hostcalls || next > self.max_hostcalls {
            return Err(format!(
                "worker exceeded max hostcall budget ({}) during '{op}'",
                self.max_hostcalls
            ));
        }
        self.hostcalls_used = next;
        Ok(())
    }

    fn resolve_actor_ctx(&self) -> std::result::Result<&ActorContext, String> {
        self.actor_ctx
            .as_ref()
            .ok_or_else(|| "actor storage is only available inside an actor context".to_string())
    }

    fn effective_max_memory_bytes(&self) -> usize {
        self.ctx
            .wasm_max_memory_mb
            .filter(|mb| *mb > 0)
            .map(|mb| mb.saturating_mul(1024 * 1024))
            .unwrap_or_else(|| self.svc.effective_wasm_max_memory_bytes())
    }
}

impl wit_log::Host for HostState {
    async fn emit(&mut self, level: wit_log::Level, message: String, meta_json: Option<String>) {
        if self.consume_hostcall("log.emit").is_err() {
            return;
        }
        let lvl = match level {
            wit_log::Level::Trace => "trace",
            wit_log::Level::Debug => "debug",
            wit_log::Level::Info => "info",
            wit_log::Level::Warn => "warn",
            wit_log::Level::Error => "error",
        };
        let message = truncate_utf8(message, MAX_LOG_FIELD_BYTES);
        let meta_json = meta_json.map(|m| truncate_utf8(m, MAX_LOG_FIELD_BYTES));
        self.svc.emit_log(LogEntry {
            id: None,
            ts: Utc::now().timestamp_millis(),
            project_id: Some(self.ctx.project_id.clone()),
            request_id: Some(self.ctx.request_id.clone()),
            source: "runtime".into(),
            level: lvl.into(),
            message,
            meta_json,
        });
    }
}

impl wit_kv::Host for HostState {
    async fn get(
        &mut self,
        binding: String,
        key: String,
    ) -> std::result::Result<Option<Vec<u8>>, String> {
        self.consume_hostcall("kv.get")?;
        if key.len() > 1024 {
            return Err("kv key exceeds 1 KiB limit".into());
        }
        let ns = self.resolve_kv(&binding)?;
        self.svc
            .kv_get(&self.caller, ns, &key)
            .await
            .map(|opt| opt.map(|v| v.value))
            .map_err(|e| e.to_string())
    }

    async fn get_entry(
        &mut self,
        binding: String,
        key: String,
    ) -> std::result::Result<Option<wit_kv::Entry>, String> {
        self.consume_hostcall("kv.get_entry")?;
        if key.len() > 1024 {
            return Err("kv key exceeds 1 KiB limit".into());
        }
        let ns = self.resolve_kv(&binding)?;
        self.svc
            .kv_get(&self.caller, ns, &key)
            .await
            .map(|opt| {
                opt.map(|v| wit_kv::Entry {
                    value: v.value,
                    metadata: v.metadata,
                    expires_at: v.expires_at,
                    updated_at: v.updated_at,
                })
            })
            .map_err(|e| e.to_string())
    }

    async fn put(
        &mut self,
        binding: String,
        key: String,
        value: Vec<u8>,
        metadata: Option<String>,
        ttl_secs: Option<u64>,
        ephemeral: bool,
    ) -> std::result::Result<(), String> {
        self.consume_hostcall("kv.put")?;
        if key.len() > 1024 {
            return Err("kv key exceeds 1 KiB limit".into());
        }
        if value.len() > 2 * 1024 * 1024 {
            return Err("kv value exceeds 2 MiB limit".into());
        }
        if metadata.as_ref().is_some_and(|m| m.len() > 16 * 1024) {
            return Err("kv metadata exceeds 16 KiB limit".into());
        }
        let ns = self.resolve_kv(&binding)?;
        self.svc
            .kv_put(
                &self.caller,
                ns,
                &key,
                Bytes::from(value),
                metadata,
                ttl_secs,
                ephemeral,
            )
            .await
            .map_err(|e| e.to_string())
    }

    async fn put_if_absent(
        &mut self,
        binding: String,
        key: String,
        value: Vec<u8>,
        metadata: Option<String>,
        ttl_secs: Option<u64>,
    ) -> std::result::Result<bool, String> {
        self.consume_hostcall("kv.put_if_absent")?;
        if key.len() > 1024 {
            return Err("kv key exceeds 1 KiB limit".into());
        }
        if value.len() > 2 * 1024 * 1024 {
            return Err("kv value exceeds 2 MiB limit".into());
        }
        if metadata.as_ref().is_some_and(|m| m.len() > 16 * 1024) {
            return Err("kv metadata exceeds 16 KiB limit".into());
        }
        let ns = self.resolve_kv(&binding)?;
        self.svc
            .kv_put_if_absent(
                &self.caller,
                ns,
                &key,
                Bytes::from(value),
                metadata,
                ttl_secs,
            )
            .await
            .map_err(|e| e.to_string())
    }

    async fn incr(
        &mut self,
        binding: String,
        key: String,
        delta: i64,
        ttl_secs: Option<u64>,
    ) -> std::result::Result<i64, String> {
        self.consume_hostcall("kv.incr")?;
        if key.len() > 1024 {
            return Err("kv key exceeds 1 KiB limit".into());
        }
        let ns = self.resolve_kv(&binding)?;
        self.svc
            .kv_incr(&self.caller, ns, &key, delta, ttl_secs)
            .await
            .map_err(|e| e.to_string())
    }

    async fn delete(&mut self, binding: String, key: String) -> std::result::Result<(), String> {
        self.consume_hostcall("kv.delete")?;
        if key.len() > 1024 {
            return Err("kv key exceeds 1 KiB limit".into());
        }
        let ns = self.resolve_kv(&binding)?;
        self.svc
            .kv_delete(&self.caller, ns, &key)
            .await
            .map_err(|e| e.to_string())
    }

    async fn list(
        &mut self,
        binding: String,
        prefix: Option<String>,
        cursor: Option<String>,
        limit: u32,
    ) -> std::result::Result<wit_kv::ListPage, String> {
        self.consume_hostcall("kv.list")?;
        let ns = self.resolve_kv(&binding)?;
        let (keys, next_cursor) = self
            .svc
            .kv_list_page(
                &self.caller,
                ns,
                prefix.as_deref(),
                cursor.as_deref(),
                limit as usize,
            )
            .await
            .map_err(|e| e.to_string())?;
        Ok(wit_kv::ListPage {
            keys: keys
                .into_iter()
                .map(|k| wit_kv::KeyMeta {
                    key: k.key,
                    size: k.size as u64,
                    metadata: k.metadata,
                    expires_at: k.expires_at,
                    updated_at: k.updated_at,
                })
                .collect(),
            cursor: next_cursor,
        })
    }
}

fn map_wit_sql_param(v: wit_db::SqlValue) -> SqlValue {
    match v {
        wit_db::SqlValue::Null => SqlValue::Null,
        wit_db::SqlValue::Boolean(b) => SqlValue::Bool(b),
        wit_db::SqlValue::Integer(i) => SqlValue::Integer(i),
        wit_db::SqlValue::Real(f) => SqlValue::Real(f),
        wit_db::SqlValue::Text(s) => SqlValue::Text(s),
        wit_db::SqlValue::Blob(b) => SqlValue::Blob(b),
    }
}

fn map_json_to_wit_sql(v: serde_json::Value) -> wit_db::SqlValue {
    match v {
        serde_json::Value::Null => wit_db::SqlValue::Null,
        serde_json::Value::Bool(b) => wit_db::SqlValue::Boolean(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                wit_db::SqlValue::Integer(i)
            } else if let Some(u) = n.as_u64() {
                wit_db::SqlValue::Integer(i64::try_from(u).unwrap_or(i64::MAX))
            } else {
                wit_db::SqlValue::Real(n.as_f64().unwrap_or(0.0))
            }
        }
        serde_json::Value::String(s) => wit_db::SqlValue::Text(s),
        other => wit_db::SqlValue::Text(other.to_string()),
    }
}

impl wit_db::Host for HostState {
    async fn query(
        &mut self,
        binding: String,
        sql: String,
        params: Vec<wit_db::SqlValue>,
    ) -> std::result::Result<wit_db::QueryResult, String> {
        self.consume_hostcall("db.query")?;
        if sql.len() > 256 * 1024 {
            return Err("SQL statement exceeds 256 KiB limit".into());
        }
        let db_id = self.resolve_db(&binding)?;
        let mapped: Vec<SqlValue> = params.into_iter().map(map_wit_sql_param).collect();
        let qr = self
            .svc
            .query_user_db(&self.caller, db_id, &sql, mapped)
            .await
            .map_err(|e| e.to_string())?;
        Ok(wit_db::QueryResult {
            columns: qr.columns,
            rows: qr
                .rows
                .into_iter()
                .map(|r| wit_db::Row {
                    values: r.into_iter().map(map_json_to_wit_sql).collect(),
                })
                .collect(),
        })
    }

    async fn execute(
        &mut self,
        binding: String,
        sql: String,
        params: Vec<wit_db::SqlValue>,
    ) -> std::result::Result<u64, String> {
        self.consume_hostcall("db.execute")?;
        if sql.len() > 256 * 1024 {
            return Err("SQL statement exceeds 256 KiB limit".into());
        }
        let db_id = self.resolve_db(&binding)?;
        let mapped: Vec<SqlValue> = params.into_iter().map(map_wit_sql_param).collect();
        self.svc
            .execute_user_db_batch(&self.caller, db_id, vec![(sql, mapped)])
            .await
            .map_err(|e| e.to_string())
    }

    async fn execute_batch(
        &mut self,
        binding: String,
        statements: Vec<wit_db::SqlStatement>,
    ) -> std::result::Result<u64, String> {
        if statements.len() > 100 {
            return Err("batch exceeds 100 SQL statements limit".into());
        }
        self.consume_hostcall_n("db.execute_batch", statements.len().max(1) as u32)?;
        for st in &statements {
            if st.sql.len() > 256 * 1024 {
                return Err("SQL statement exceeds 256 KiB limit".into());
            }
        }
        let db_id = self.resolve_db(&binding)?;
        let mapped: Vec<(String, Vec<SqlValue>)> = statements
            .into_iter()
            .map(|st| {
                (
                    st.sql,
                    st.params.into_iter().map(map_wit_sql_param).collect(),
                )
            })
            .collect();
        self.svc
            .execute_user_db_batch(&self.caller, db_id, mapped)
            .await
            .map_err(|e| e.to_string())
    }
}

impl wit_queue::Host for HostState {
    async fn enqueue(
        &mut self,
        binding: String,
        payload: Vec<u8>,
        options: Option<wit_queue::EnqueueOptions>,
    ) -> std::result::Result<i64, String> {
        self.consume_hostcall("queue.enqueue")?;
        if payload.len() > crate::core::service::MAX_QUEUE_PAYLOAD_BYTES {
            return Err("queue payload exceeds limit".into());
        }
        let q_name = self.resolve_queue(&binding)?;
        let opts = match options {
            Some(o) => EnqueueOpts {
                delay_secs: o.delay_secs,
                priority: o.priority,
                dedup_key: o.dedup_key,
                ordering_key: None,
                max_attempts: o.max_attempts,
            },
            None => EnqueueOpts::default(),
        };
        self.svc
            .queue_enqueue(&self.caller, q_name, Bytes::from(payload), opts)
            .await
            .map_err(|e| e.to_string())
    }
}

fn to_wit_object_meta(m: crate::core::model::ObjectMeta) -> wit_bucket::ObjectMeta {
    wit_bucket::ObjectMeta {
        bucket: m.bucket,
        key: m.key,
        sha256: m.sha256,
        size: m.size,
        content_type: m.content_type,
        custom_meta: m.custom_meta,
        updated_at: m.updated_at,
    }
}

impl wit_bucket::Host for HostState {
    async fn get(
        &mut self,
        binding: String,
        key: String,
    ) -> std::result::Result<Option<Vec<u8>>, String> {
        self.consume_hostcall("bucket.get")?;
        let bucket_name = self.resolve_bucket(&binding)?;
        let auth = BlobAuth::Caller(&self.caller);
        let Some((meta, mut stream, _len, _)) = self
            .svc
            .get_object_stream(&auth, bucket_name, &key, None)
            .await
            .map_err(|e| e.to_string())?
        else {
            return Ok(None);
        };
        let max_bytes = self.effective_max_memory_bytes();
        let declared_size = usize::try_from(meta.size).unwrap_or(usize::MAX);
        if declared_size > max_bytes {
            return Err("bucket object exceeds worker memory limit".into());
        }
        let mut buf = Vec::with_capacity(declared_size.min(max_bytes).min(16 * 1024 * 1024));
        while let Some(chunk) = stream.try_next().await.map_err(|e| e.to_string())? {
            if buf.len().saturating_add(chunk.len()) > max_bytes {
                return Err("bucket object exceeds worker memory limit".into());
            }
            buf.extend_from_slice(&chunk);
        }
        Ok(Some(buf))
    }

    async fn get_object(
        &mut self,
        binding: String,
        key: String,
    ) -> std::result::Result<Option<wit_bucket::ObjectData>, String> {
        self.consume_hostcall("bucket.get_object")?;
        let bucket_name = self.resolve_bucket(&binding)?;
        let auth = BlobAuth::Caller(&self.caller);
        let Some((meta, mut stream, _len, _)) = self
            .svc
            .get_object_stream(&auth, bucket_name, &key, None)
            .await
            .map_err(|e| e.to_string())?
        else {
            return Ok(None);
        };
        let max_bytes = self.effective_max_memory_bytes();
        let declared_size = usize::try_from(meta.size).unwrap_or(usize::MAX);
        if declared_size > max_bytes {
            return Err("bucket object exceeds worker memory limit".into());
        }
        let mut buf = Vec::with_capacity(declared_size.min(max_bytes).min(16 * 1024 * 1024));
        while let Some(chunk) = stream.try_next().await.map_err(|e| e.to_string())? {
            if buf.len().saturating_add(chunk.len()) > max_bytes {
                return Err("bucket object exceeds worker memory limit".into());
            }
            buf.extend_from_slice(&chunk);
        }
        Ok(Some(wit_bucket::ObjectData {
            meta: to_wit_object_meta(meta),
            body: buf,
        }))
    }

    async fn head(
        &mut self,
        binding: String,
        key: String,
    ) -> std::result::Result<Option<wit_bucket::ObjectMeta>, String> {
        self.consume_hostcall("bucket.head")?;
        let bucket_name = self.resolve_bucket(&binding)?;
        let auth = BlobAuth::Caller(&self.caller);
        self.svc
            .head_object(&auth, bucket_name, &key)
            .await
            .map(|opt| opt.map(to_wit_object_meta))
            .map_err(|e| e.to_string())
    }

    async fn put(
        &mut self,
        binding: String,
        key: String,
        body: Vec<u8>,
        content_type: Option<String>,
        custom_meta: Option<String>,
    ) -> std::result::Result<wit_bucket::ObjectMeta, String> {
        self.consume_hostcall("bucket.put")?;
        if key.len() > 1024 {
            return Err("bucket key exceeds 1 KiB limit".into());
        }
        if body.len() > 32 * 1024 * 1024 {
            return Err("bucket put body exceeds 32 MiB limit".into());
        }
        let bucket_name = self.resolve_bucket(&binding)?;
        let auth = BlobAuth::Caller(&self.caller);
        let ct = content_type
            .as_deref()
            .unwrap_or("application/octet-stream");
        let stream: ByteStream = Box::pin(futures_util::stream::once(async move {
            Ok::<_, std::io::Error>(Bytes::from(body))
        }));
        self.svc
            .put_object_stream(&auth, bucket_name, &key, stream, ct, custom_meta)
            .await
            .map(to_wit_object_meta)
            .map_err(|e| e.to_string())
    }

    async fn delete(&mut self, binding: String, key: String) -> std::result::Result<bool, String> {
        self.consume_hostcall("bucket.delete")?;
        let bucket_name = self.resolve_bucket(&binding)?;
        let auth = BlobAuth::Caller(&self.caller);
        self.svc
            .delete_object(&auth, bucket_name, &key)
            .await
            .map_err(|e| e.to_string())
    }

    async fn list(
        &mut self,
        binding: String,
        prefix: Option<String>,
        cursor: Option<String>,
        limit: u32,
    ) -> std::result::Result<wit_bucket::ListPage, String> {
        self.consume_hostcall("bucket.list")?;
        let bucket_name = self.resolve_bucket(&binding)?;
        let auth = BlobAuth::Caller(&self.caller);
        let (items, next_cursor) = self
            .svc
            .list_objects_page(
                &auth,
                bucket_name,
                prefix.as_deref(),
                cursor.as_deref(),
                limit as usize,
            )
            .await
            .map_err(|e| e.to_string())?;
        Ok(wit_bucket::ListPage {
            objects: items.into_iter().map(to_wit_object_meta).collect(),
            cursor: next_cursor,
        })
    }

    async fn presign_url(
        &mut self,
        binding: String,
        key: String,
        method: String,
        expires_secs: u64,
    ) -> std::result::Result<String, String> {
        self.consume_hostcall("bucket.presign_url")?;
        let bucket_name = self.resolve_bucket(&binding)?;
        let (url, _exp) = self
            .svc
            .presign_blob_url(&self.caller, &method, bucket_name, &key, expires_secs)
            .await
            .map_err(|e| e.to_string())?;
        Ok(url)
    }
}

impl wit_env::Host for HostState {
    async fn get(&mut self, key: String) -> Option<String> {
        if self.consume_hostcall("env.get").is_err() {
            return None;
        }
        self.ctx.deployment.bindings.env.get(&key).cloned()
    }

    async fn secret(&mut self, key: String) -> Option<String> {
        if self.consume_hostcall("env.secret").is_err() {
            return None;
        }
        self.svc
            .get_secret(&self.caller, &self.ctx.project_id, &key)
            .await
            .ok()
            .flatten()
    }
}

impl wit_search::Host for HostState {
    async fn query(
        &mut self,
        binding: String,
        query: String,
        fuzzy: bool,
        limit: u32,
    ) -> std::result::Result<wit_search::SearchResult, String> {
        self.consume_hostcall("search.query")?;
        if query.len() > 8 * 1024 {
            return Err("search query exceeds 8 KiB limit".into());
        }
        let index_ref = self.resolve_search(&binding)?;
        let res = self
            .svc
            .query_search_index(
                &self.caller,
                index_ref,
                SearchQueryInput {
                    query,
                    fuzzy,
                    limit: Some((limit as usize).clamp(1, 200)),
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| e.to_string())?;
        Ok(wit_search::SearchResult {
            hits: res
                .hits
                .into_iter()
                .map(|h| {
                    let id = h
                        .doc
                        .get("id")
                        .and_then(|v| v.as_str())
                        .map(str::to_string)
                        .unwrap_or_default();
                    wit_search::Hit {
                        id,
                        score: h.score,
                        doc_json: h.doc.to_string(),
                    }
                })
                .collect(),
            total: res.total as u32,
            took_ms: res.took_ms,
        })
    }

    async fn vector_query(
        &mut self,
        binding: String,
        query: String,
        vector: Vec<f32>,
        alpha: f64,
        limit: u32,
    ) -> std::result::Result<wit_search::SearchResult, String> {
        self.consume_hostcall("search.vector_query")?;
        if query.len() > 8 * 1024 {
            return Err("search query exceeds 8 KiB limit".into());
        }
        if vector.len() > 4096 {
            return Err("search vector exceeds 4096 dimensions".into());
        }
        if vector.iter().any(|v| !v.is_finite()) {
            return Err("search vector contains non-finite values".into());
        }
        if !alpha.is_finite() {
            return Err("alpha must be finite".into());
        }
        let index_ref = self.resolve_search(&binding)?;
        let res = self
            .svc
            .query_search_index(
                &self.caller,
                index_ref,
                SearchQueryInput {
                    query,
                    fuzzy: true,
                    limit: Some((limit as usize).clamp(1, 200)),
                    vector: Some(vector),
                    alpha: Some(alpha),
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| e.to_string())?;
        Ok(wit_search::SearchResult {
            hits: res
                .hits
                .into_iter()
                .map(|h| {
                    let id = h
                        .doc
                        .get("id")
                        .and_then(|v| v.as_str())
                        .map(str::to_string)
                        .unwrap_or_default();
                    wit_search::Hit {
                        id,
                        score: h.score,
                        doc_json: h.doc.to_string(),
                    }
                })
                .collect(),
            total: res.total as u32,
            took_ms: res.took_ms,
        })
    }

    async fn upsert(
        &mut self,
        binding: String,
        doc_json: String,
    ) -> std::result::Result<String, String> {
        self.consume_hostcall("search.upsert")?;
        if doc_json.len() > 1024 * 1024 {
            return Err("search document exceeds 1 MiB limit".into());
        }
        let index_ref = self.resolve_search(&binding)?;
        let parsed: serde_json::Value =
            serde_json::from_str(&doc_json).map_err(|e| format!("invalid doc json: {e}"))?;
        let saved = self
            .svc
            .upsert_search_doc(&self.caller, index_ref, parsed)
            .await
            .map_err(|e| e.to_string())?;
        Ok(saved
            .get("id")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .unwrap_or_default())
    }

    async fn delete(
        &mut self,
        binding: String,
        doc_id: String,
    ) -> std::result::Result<bool, String> {
        self.consume_hostcall("search.delete")?;
        let index_ref = self.resolve_search(&binding)?;
        self.svc
            .delete_search_doc(&self.caller, index_ref, &doc_id)
            .await
            .map_err(|e| e.to_string())
    }
}

impl wit_ai::Host for HostState {
    async fn chat_completions(
        &mut self,
        provider: Option<String>,
        body_json: String,
    ) -> std::result::Result<wit_ai::ChatResponse, String> {
        self.consume_hostcall("ai.chat_completions")?;
        if body_json.len() > 1024 * 1024 {
            return Err("AI request body exceeds 1 MiB limit".into());
        }
        let resolved_provider = self.resolve_ai(provider.as_deref())?;
        let parsed: serde_json::Value =
            serde_json::from_str(&body_json).map_err(|e| format!("invalid json body: {e}"))?;
        let res = self
            .svc
            .ai_proxy(&self.caller, resolved_provider, "chat/completions", parsed)
            .await
            .map_err(|e| e.to_string())?;
        Ok(wit_ai::ChatResponse {
            status: res.status,
            provider: res.provider_name,
            cached: res.cached,
            body_json: res.body.to_string(),
        })
    }

    async fn embeddings(
        &mut self,
        provider: Option<String>,
        body_json: String,
    ) -> std::result::Result<wit_ai::ChatResponse, String> {
        self.consume_hostcall("ai.embeddings")?;
        if body_json.len() > 1024 * 1024 {
            return Err("AI request body exceeds 1 MiB limit".into());
        }
        let resolved_provider = self.resolve_ai(provider.as_deref())?;
        let parsed: serde_json::Value =
            serde_json::from_str(&body_json).map_err(|e| format!("invalid json body: {e}"))?;
        let res = self
            .svc
            .ai_proxy(&self.caller, resolved_provider, "embeddings", parsed)
            .await
            .map_err(|e| e.to_string())?;
        Ok(wit_ai::ChatResponse {
            status: res.status,
            provider: res.provider_name,
            cached: res.cached,
            body_json: res.body.to_string(),
        })
    }
}

impl actor_wit::ferropod::actor::storage::Host for HostState {
    async fn get(&mut self, key: String) -> std::result::Result<Option<Vec<u8>>, String> {
        self.consume_hostcall("actor.storage.get")?;
        let actor = self.resolve_actor_ctx()?.clone();
        self.svc
            .actors
            .get(&actor.project_id, &actor.actor_class, &actor.actor_id, &key)
            .await
            .map_err(|e| e.to_string())
    }

    async fn put(&mut self, key: String, value: Vec<u8>) -> std::result::Result<(), String> {
        self.consume_hostcall("actor.storage.put")?;
        let actor = self.resolve_actor_ctx()?.clone();
        self.svc
            .actors
            .put(
                &actor.project_id,
                &actor.actor_class,
                &actor.actor_id,
                &key,
                &value,
            )
            .await
            .map_err(|e| e.to_string())
    }

    async fn delete(&mut self, key: String) -> std::result::Result<(), String> {
        self.consume_hostcall("actor.storage.delete")?;
        let actor = self.resolve_actor_ctx()?.clone();
        self.svc
            .actors
            .delete(&actor.project_id, &actor.actor_class, &actor.actor_id, &key)
            .await
            .map_err(|e| e.to_string())
    }

    async fn list(
        &mut self,
        prefix: Option<String>,
        limit: Option<u32>,
    ) -> std::result::Result<Vec<actor_wit::ferropod::actor::storage::KvEntry>, String> {
        self.consume_hostcall("actor.storage.list")?;
        let actor = self.resolve_actor_ctx()?.clone();
        let entries = self
            .svc
            .actors
            .list(
                &actor.project_id,
                &actor.actor_class,
                &actor.actor_id,
                prefix.as_deref(),
                limit,
            )
            .await
            .map_err(|e| e.to_string())?;
        Ok(entries
            .into_iter()
            .map(|e| actor_wit::ferropod::actor::storage::KvEntry {
                key: e.key,
                value: e.value,
                updated_at: e.updated_at,
            })
            .collect())
    }

    async fn commit_tx(
        &mut self,
        ops: Vec<actor_wit::ferropod::actor::storage::TxOp>,
    ) -> std::result::Result<(), String> {
        self.consume_hostcall("actor.storage.commit_tx")?;
        let actor = self.resolve_actor_ctx()?.clone();
        let mapped: Vec<ActorTxOp> = ops
            .into_iter()
            .map(|op| match op {
                actor_wit::ferropod::actor::storage::TxOp::Put(p) => ActorTxOp::Put {
                    key: p.key,
                    value: p.value,
                },
                actor_wit::ferropod::actor::storage::TxOp::Delete(k) => {
                    ActorTxOp::Delete { key: k }
                }
            })
            .collect();
        self.svc
            .actors
            .commit_tx(
                &actor.project_id,
                &actor.actor_class,
                &actor.actor_id,
                mapped,
            )
            .await
            .map_err(|e| e.to_string())
    }

    async fn set_alarm(&mut self, scheduled_at_ms: i64) -> std::result::Result<(), String> {
        self.consume_hostcall("actor.storage.set_alarm")?;
        let actor = self.resolve_actor_ctx()?.clone();
        self.svc
            .actors
            .set_alarm(
                &actor.project_id,
                &actor.actor_class,
                &actor.actor_id,
                scheduled_at_ms,
            )
            .await
            .map_err(|e| e.to_string())
    }

    async fn get_alarm(&mut self) -> std::result::Result<Option<i64>, String> {
        self.consume_hostcall("actor.storage.get_alarm")?;
        let actor = self.resolve_actor_ctx()?.clone();
        self.svc
            .actors
            .get_alarm(&actor.project_id, &actor.actor_class, &actor.actor_id)
            .await
            .map_err(|e| e.to_string())
    }

    async fn delete_alarm(&mut self) -> std::result::Result<(), String> {
        self.consume_hostcall("actor.storage.delete_alarm")?;
        let actor = self.resolve_actor_ctx()?.clone();
        self.svc
            .actors
            .delete_alarm(&actor.project_id, &actor.actor_class, &actor.actor_id)
            .await
            .map_err(|e| e.to_string())
    }
}
