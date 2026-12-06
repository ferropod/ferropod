use std::path::Path;
use std::time::{Duration, Instant};

use chrono::Utc;
use uuid::Uuid;

use crate::core::model::{
    Caller, DbFtsHit, DbFtsIndexMeta, DbFtsQueryResult, FerroError, OutboxEventInput,
    OutboxExecuteResult, OutboxRecord, OutboxRelayResult, QueryResult, ResourceKind, Result,
    ScopeAction, SqlValue, UserDbMeta, UserDbOpts,
};

use super::PlatformService;

fn valid_sql_ident(s: &str) -> bool {
    !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn analyze_write_sql(sql: &str) -> (usize, bool) {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut paren_depth = 0usize;
    let mut after_dot = false;
    let mut top_tokens: Vec<(String, bool)> = Vec::new();
    let mut insert_count = 0usize;
    let mut has_delete_or_ddl = false;

    let flush_stmt = |tokens: &mut Vec<(String, bool)>, inserts: &mut usize, del_ddl: &mut bool| {
        if let Some((first, first_lparen)) = tokens.first() {
            match first.as_str() {
                "INSERT" => *inserts += 1,
                "REPLACE" if !*first_lparen => *inserts += 1,
                "DELETE" | "DROP" | "TRUNCATE" | "ALTER" => *del_ddl = true,
                "WITH" => {
                    for (kw, lparen) in tokens.iter().skip(1) {
                        if kw == "INSERT" || (kw == "REPLACE" && !*lparen) {
                            *inserts += 1;
                            break;
                        }
                        if kw == "DELETE" {
                            *del_ddl = true;
                            break;
                        }
                    }
                }
                _ => {}
            }
        }
        tokens.clear();
    };

    while i < len {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(len);
            continue;
        }
        if b == b'\'' || b == b'"' || b == b'`' {
            let quote = b;
            i += 1;
            while i < len {
                if bytes[i] == quote {
                    if i + 1 < len && bytes[i + 1] == quote {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            after_dot = false;
            continue;
        }
        if b == b'[' {
            i += 1;
            while i < len && bytes[i] != b']' {
                i += 1;
            }
            if i < len {
                i += 1;
            }
            after_dot = false;
            continue;
        }
        if b == b'(' {
            paren_depth = paren_depth.saturating_add(1);
            after_dot = false;
            i += 1;
            continue;
        }
        if b == b')' {
            paren_depth = paren_depth.saturating_sub(1);
            after_dot = false;
            i += 1;
            continue;
        }
        if b == b';' && paren_depth == 0 {
            flush_stmt(&mut top_tokens, &mut insert_count, &mut has_delete_or_ddl);
            after_dot = false;
            i += 1;
            continue;
        }
        if b == b'.' {
            after_dot = true;
            i += 1;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < len
                && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$')
            {
                i += 1;
            }
            if paren_depth == 0 && !after_dot {
                let word = std::str::from_utf8(&bytes[start..i])
                    .unwrap_or("")
                    .to_ascii_uppercase();
                let mut k = i;
                let mut followed_by_lparen = false;
                while k < len {
                    let c = bytes[k];
                    if c.is_ascii_whitespace() {
                        k += 1;
                    } else if c == b'-' && k + 1 < len && bytes[k + 1] == b'-' {
                        k += 2;
                        while k < len && bytes[k] != b'\n' {
                            k += 1;
                        }
                    } else if c == b'/' && k + 1 < len && bytes[k + 1] == b'*' {
                        k += 2;
                        while k + 1 < len && !(bytes[k] == b'*' && bytes[k + 1] == b'/') {
                            k += 1;
                        }
                        k = (k + 2).min(len);
                    } else {
                        followed_by_lparen = c == b'(';
                        break;
                    }
                }
                top_tokens.push((word, followed_by_lparen));
            }
            after_dot = false;
            continue;
        }
        after_dot = false;
        i += 1;
    }

    flush_stmt(&mut top_tokens, &mut insert_count, &mut has_delete_or_ddl);
    (insert_count, has_delete_or_ddl)
}

fn normalize_user_db_journal_mode(raw: &str) -> Result<String> {
    let trimmed = raw.trim().to_ascii_lowercase();
    match trimmed.as_str() {
        "mvcc" | "wal" => Ok(trimmed),
        _ => Err(FerroError::InvalidArgument(format!(
            "unsupported journal_mode '{raw}'; expected 'mvcc' or 'wal'"
        ))),
    }
}

impl PlatformService {
    async fn resolve_user_db(&self, id_or_name: &str) -> Result<UserDbMeta> {
        if let Some(meta) = self.caches.db_meta.get(id_or_name) {
            return Ok(meta);
        }
        let meta = self
            .registry
            .get_user_db(id_or_name)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("user db '{id_or_name}'")))?;
        self.caches.db_meta.insert(meta.id.clone(), meta.clone());
        self.caches.db_meta.insert(meta.name.clone(), meta.clone());
        Ok(meta)
    }

    fn enforce_db_rate_limit(&self, meta: &UserDbMeta, actor: &str) -> Result<()> {
        self.enforce_service_rate_limit(
            &format!("db:{}:{}", meta.id, actor),
            meta.rate_limit_rpm,
            super::DEFAULT_SERVICE_RATE_LIMIT_RPM,
            &format!("database '{}'", meta.name),
        )
    }

    async fn count_user_db_rows(&self, db_id: &str) -> Result<usize> {
        let tables_qr = self
            .db
            .query(db_id, "SELECT name, type FROM sqlite_master", vec![])
            .await?;
        let mut total_rows = 0usize;
        for row in &tables_qr.rows {
            let tbl = row.first().and_then(|v| v.as_str()).unwrap_or("");
            let typ = row.get(1).and_then(|v| v.as_str()).unwrap_or("");
            if typ.eq_ignore_ascii_case("table")
                && !tbl.starts_with("sqlite_")
                && !tbl.starts_with("__turso_")
                && !tbl.starts_with("_turso_")
                && !tbl.starts_with("_ferropod_")
                && valid_sql_ident(tbl)
            {
                let cnt_sql = format!("SELECT COUNT(*) FROM \"{tbl}\"");
                if let Ok(cqr) = self.db.query(db_id, &cnt_sql, vec![]).await {
                    let n = cqr
                        .rows
                        .first()
                        .and_then(|r| r.first())
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0);
                    total_rows = total_rows.saturating_add(n.max(0) as usize);
                }
            }
        }
        Ok(total_rows)
    }

    pub async fn create_user_db(
        &self,
        caller: &Caller,
        name: &str,
        project_id: Option<&str>,
    ) -> Result<String> {
        self.create_grouped_user_db(caller, name, project_id, None)
            .await
    }

    pub async fn create_grouped_user_db(
        &self,
        caller: &Caller,
        name: &str,
        project_id: Option<&str>,
        group: Option<&str>,
    ) -> Result<String> {
        let meta = self
            .create_user_db_with_opts(
                caller,
                name,
                UserDbOpts {
                    group: group.map(str::to_owned),
                    project_id: project_id.map(str::to_owned),
                    ..Default::default()
                },
            )
            .await?;
        Ok(meta.id)
    }

    pub async fn create_user_db_with_opts(
        &self,
        caller: &Caller,
        name: &str,
        mut opts: UserDbOpts,
    ) -> Result<UserDbMeta> {
        opts.group = super::normalize_resource_group(opts.group.as_deref())?.map(str::to_owned);
        let name = name.trim();
        if name.is_empty() {
            return Err(FerroError::InvalidArgument(
                "database name cannot be empty".into(),
            ));
        }
        let resolved_pid = self
            .resolve_resource_owner_for(
                caller,
                opts.project_id.as_deref(),
                ResourceKind::Db,
                "databases",
            )
            .await?;
        opts.project_id = resolved_pid.clone();
        if let Some(ref jm) = opts.journal_mode {
            opts.journal_mode = Some(normalize_user_db_journal_mode(jm)?);
        }
        if let Some(cs) = opts.cache_size_kb.filter(|v| *v > 0) {
            let clamped = cs.clamp(1024, 262_144);
            if !caller.is_admin() && clamped > self.config.db_cache_size_kb {
                return Err(FerroError::Forbidden(
                    "admin scope required to raise cache_size_kb above platform limit".into(),
                ));
            }
            opts.cache_size_kb = Some(clamped);
        }
        if let Some(ms) = opts.max_size_mb.filter(|v| *v > 0) {
            let clamped = ms.clamp(1, 10_240);
            if !caller.is_admin()
                && self.config.db_default_max_size_mb > 0
                && clamped > self.config.db_default_max_size_mb
            {
                return Err(FerroError::Forbidden(
                    "admin scope required to raise max_size_mb above platform limit".into(),
                ));
            }
            opts.max_size_mb = Some(clamped);
        }
        if let Some(qt) = opts.query_timeout_ms.filter(|v| *v > 0) {
            let clamped = qt.clamp(100, 300_000);
            if !caller.is_admin() && clamped > 15_000 {
                return Err(FerroError::Forbidden(
                    "admin scope required to raise query_timeout_ms above platform limit".into(),
                ));
            }
            opts.query_timeout_ms = Some(clamped);
        }
        if let Some(rpm) = opts.rate_limit_rpm {
            if !caller.is_admin()
                && (rpm == 0 || rpm > super::DEFAULT_SERVICE_RATE_LIMIT_RPM)
                && super::DEFAULT_SERVICE_RATE_LIMIT_RPM > 0
            {
                return Err(FerroError::Forbidden(
                    "admin scope required to raise or disable database rate_limit_rpm".into(),
                ));
            }
        }
        let init_sql = opts
            .init_sql
            .take()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let init_stmts: Vec<(String, Vec<SqlValue>)> = if let Some(sql) = init_sql {
            let stmts: Vec<(String, Vec<SqlValue>)> = sql
                .split(';')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| (s.to_owned(), Vec::new()))
                .collect();
            let max_stmts = self.config.db_max_batch_statements.max(1);
            if stmts.len() > max_stmts {
                return Err(FerroError::InvalidArgument(format!(
                    "init_sql has {} statements (max {max_stmts})",
                    stmts.len()
                )));
            }
            stmts
        } else {
            Vec::new()
        };

        let id = format!("db_{}", Uuid::new_v4().simple());
        self.registry
            .register_user_db_with_opts(&id, name, opts)
            .await?;
        if let Err(e) = self.db.create_db(&id).await {
            let _ = self.registry.delete_user_db(&id).await;
            return Err(e);
        }
        if !init_stmts.is_empty() {
            let _permit = self.acquire_db_permit(&id, name).await;
            let exec_res = match _permit {
                Ok(_p) => tokio::time::timeout(
                    Duration::from_millis(15_000),
                    self.db.execute_batch(&id, init_stmts),
                )
                .await
                .map_err(|_| FerroError::InvalidArgument("init_sql execution timed out".into()))
                .and_then(|r| r),
                Err(e) => Err(e),
            };
            if let Err(e) = exec_res {
                let _ = self.db.delete_db(&id).await;
                let _ = self.registry.delete_user_db(&id).await;
                return Err(e);
            }
        }
        self.invalidate_db_meta_cache();
        let meta = self.resolve_user_db(&id).await?;
        self.audit(
            resolved_pid.as_deref(),
            &caller.actor,
            "db.create",
            serde_json::json!({ "id": id, "name": name }),
        );
        Ok(meta)
    }

    pub async fn update_user_db(
        &self,
        caller: &Caller,
        id_or_name: &str,
        opts: UserDbOpts,
    ) -> Result<UserDbMeta> {
        let mut meta = self.resolve_user_db(id_or_name).await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Db,
            ScopeAction::Write,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("database '{}'", meta.name),
        )?;
        if let Some(g) = opts.group {
            meta.group = super::normalize_resource_group(Some(&g))?.map(str::to_owned);
        }
        if let Some(desc) = opts.description {
            let trimmed = desc.trim();
            meta.description = if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            };
        }
        if let Some(mr) = opts.max_rows {
            meta.max_rows = if mr == 0 { None } else { Some(mr) };
        }
        if let Some(ms) = opts.max_size_mb {
            if ms == 0 {
                if !caller.is_admin()
                    && meta.max_size_mb.is_some()
                    && self.config.db_default_max_size_mb > 0
                {
                    return Err(FerroError::Forbidden(
                        "admin scope required to clear database max_size_mb".into(),
                    ));
                }
                meta.max_size_mb = None;
            } else {
                let clamped = ms.clamp(1, 10_240);
                if !caller.is_admin()
                    && self.config.db_default_max_size_mb > 0
                    && clamped > self.config.db_default_max_size_mb
                    && meta.max_size_mb != Some(clamped)
                {
                    return Err(FerroError::Forbidden(
                        "admin scope required to raise max_size_mb above platform limit".into(),
                    ));
                }
                meta.max_size_mb = Some(clamped);
            }
        }
        if let Some(fk) = opts.foreign_keys {
            meta.foreign_keys = fk;
        }
        if let Some(ro) = opts.read_only {
            if !ro && meta.read_only && !caller.is_admin() {
                return Err(FerroError::Forbidden(
                    "admin scope required to disable read_only on a database".into(),
                ));
            }
            meta.read_only = ro;
        }
        if let Some(qt) = opts.query_timeout_ms {
            if qt == 0 {
                meta.query_timeout_ms = None;
            } else {
                let clamped = qt.clamp(100, 300_000);
                if !caller.is_admin() && clamped > 15_000 && meta.query_timeout_ms != Some(clamped)
                {
                    return Err(FerroError::Forbidden(
                        "admin scope required to raise query_timeout_ms above platform limit"
                            .into(),
                    ));
                }
                meta.query_timeout_ms = Some(clamped);
            }
        }
        if let Some(rpm) = opts.rate_limit_rpm {
            if !caller.is_admin()
                && (rpm == 0 || rpm > super::DEFAULT_SERVICE_RATE_LIMIT_RPM)
                && super::DEFAULT_SERVICE_RATE_LIMIT_RPM > 0
                && meta.rate_limit_rpm != Some(rpm)
            {
                return Err(FerroError::Forbidden(
                    "admin scope required to raise or disable database rate_limit_rpm".into(),
                ));
            }
            meta.rate_limit_rpm = if rpm == 0 { None } else { Some(rpm) };
        }
        let mut runtime_opts_changed = false;
        if let Some(ref jm) = opts.journal_mode {
            let normalized = normalize_user_db_journal_mode(jm)?;
            if meta.journal_mode != normalized {
                meta.journal_mode = normalized;
                runtime_opts_changed = true;
            }
        }
        if let Some(cs) = opts.cache_size_kb {
            let next_cs = if cs == 0 {
                None
            } else {
                let clamped = cs.clamp(1024, 262_144);
                if !caller.is_admin()
                    && clamped > self.config.db_cache_size_kb
                    && meta.cache_size_kb != Some(clamped)
                {
                    return Err(FerroError::Forbidden(
                        "admin scope required to raise cache_size_kb above platform limit".into(),
                    ));
                }
                Some(clamped)
            };
            if meta.cache_size_kb != next_cs {
                meta.cache_size_kb = next_cs;
                runtime_opts_changed = true;
            }
        }
        if let Some(excl) = opts.exclude_from_snapshot {
            meta.exclude_from_snapshot = excl;
        }
        self.registry.update_user_db(&meta).await?;
        if runtime_opts_changed {
            self.db.invalidate_open_db(&meta.id).await;
        }
        self.invalidate_db_meta_cache();
        self.audit(
            meta.project_id.as_deref(),
            &caller.actor,
            "db.update",
            serde_json::json!({ "id": meta.id, "name": meta.name, "read_only": meta.read_only }),
        );
        Ok(meta)
    }

    pub async fn list_user_dbs(&self, caller: &Caller) -> Result<Vec<UserDbMeta>> {
        let all = self.registry.list_user_dbs().await?;
        Ok(all
            .into_iter()
            .filter(|d| {
                caller.scope.allows_resource_list(
                    ResourceKind::Db,
                    d.project_id.as_deref(),
                    Some(&d.id),
                    Some(&d.name),
                )
            })
            .collect())
    }

    pub async fn delete_user_db(&self, caller: &Caller, id_or_name: &str) -> Result<()> {
        let meta = self.resolve_user_db(id_or_name).await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Db,
            ScopeAction::Write,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("database '{}'", meta.name),
        )?;
        self.db.delete_db(&meta.id).await?;
        self.registry.delete_user_db(&meta.id).await?;
        self.invalidate_db_caches(&meta.id);
        self.invalidate_db_meta_cache();
        self.remove_db_concurrency(&meta.id);
        self.audit(
            meta.project_id.as_deref(),
            &caller.actor,
            "db.delete",
            serde_json::json!({ "id": meta.id, "name": meta.name }),
        );
        Ok(())
    }

    pub async fn schema_user_db(&self, caller: &Caller, id_or_name: &str) -> Result<String> {
        let meta = self.resolve_user_db(id_or_name).await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Db,
            ScopeAction::Read,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("database '{}'", meta.name),
        )?;
        self.db.schema(&meta.id).await
    }

    pub async fn query_user_db(
        &self,
        caller: &Caller,
        id_or_name: &str,
        sql: &str,
        params: Vec<SqlValue>,
    ) -> Result<QueryResult> {
        let meta = self.resolve_user_db(id_or_name).await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Db,
            ScopeAction::Read,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("database '{}'", meta.name),
        )?;
        self.enforce_db_rate_limit(&meta, &caller.actor)?;
        let _permit = self.acquire_db_permit(&meta.id, &meta.name).await?;
        let row_cap = meta.max_rows.filter(|r| *r > 0).unwrap_or(10_000);
        let timeout_ms = meta.query_timeout_ms.filter(|t| *t > 0).unwrap_or(15_000);
        let res = tokio::time::timeout(
            Duration::from_millis(timeout_ms),
            self.db.query_limited(&meta.id, sql, params, Some(row_cap)),
        )
        .await
        .map_err(|_| {
            FerroError::InvalidArgument(format!(
                "database '{}' query timed out after {timeout_ms}ms",
                meta.name
            ))
        })??;
        Ok(res)
    }

    async fn prepare_user_db_write(
        &self,
        caller: &Caller,
        id_or_name: &str,
        stmts: &[(String, Vec<SqlValue>)],
    ) -> Result<(
        UserDbMeta,
        tokio::sync::OwnedSemaphorePermit,
        u64,
        bool,
        Option<usize>,
        usize,
    )> {
        let meta = self.resolve_user_db(id_or_name).await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Db,
            ScopeAction::Write,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("database '{}'", meta.name),
        )?;
        self.enforce_db_rate_limit(&meta, &caller.actor)?;
        if meta.read_only {
            return Err(FerroError::Forbidden(format!(
                "database '{}' is configured as read-only",
                meta.name
            )));
        }
        let max_stmts = self.config.db_max_batch_statements.max(1);
        if stmts.len() > max_stmts {
            return Err(FerroError::InvalidArgument(format!(
                "database '{}' batch has {} statements (max {})",
                meta.name,
                stmts.len(),
                max_stmts
            )));
        }
        let permit = self.acquire_db_permit(&meta.id, &meta.name).await?;
        let max_mb = meta
            .max_size_mb
            .filter(|m| *m > 0)
            .unwrap_or(self.config.db_default_max_size_mb);
        if max_mb > 0 {
            let db_dir = self.config.user_dbs_dir();
            let db_path = db_dir.join(format!("{}.db", meta.id));
            let wal_path = db_dir.join(format!("{}.db-wal", meta.id));
            let log_path = db_dir.join(format!("{}.db-log", meta.id));
            let main_len = std::fs::metadata(&db_path).map(|m| m.len()).unwrap_or(0);
            let wal_len = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
            let log_len = std::fs::metadata(&log_path).map(|m| m.len()).unwrap_or(0);
            if main_len.saturating_add(wal_len).saturating_add(log_len)
                > (max_mb as u64).saturating_mul(1024 * 1024)
            {
                return Err(FerroError::InvalidArgument(format!(
                    "database '{}' exceeded max_size_mb quota ({max_mb} MiB)",
                    meta.name
                )));
            }
        }
        let timeout_ms = meta.query_timeout_ms.filter(|t| *t > 0).unwrap_or(15_000);
        let mut insert_count = 0usize;
        let mut has_delete_or_ddl = false;
        for (s, _) in stmts {
            let (ins, del_ddl) = analyze_write_sql(s);
            insert_count = insert_count.saturating_add(ins);
            has_delete_or_ddl |= del_ddl;
        }
        let mut pending_row_base: Option<usize> = None;
        if let Some(max_r) = meta.max_rows.filter(|r| *r > 0) {
            if insert_count > 0 {
                let fresh_cached = {
                    let cache = self
                        .caches
                        .db_row_counts
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    cache.get(&meta.id).and_then(|(ts, cnt)| {
                        if ts.elapsed() < Duration::from_secs(5) {
                            Some(*cnt)
                        } else {
                            None
                        }
                    })
                };
                if let Some(cached_rows) = fresh_cached {
                    if cached_rows.saturating_add(insert_count) > max_r {
                        return Err(FerroError::InvalidArgument(format!(
                            "database '{}' exceeded max_rows quota ({max_r})",
                            meta.name
                        )));
                    }
                    pending_row_base = Some(cached_rows);
                } else {
                    let total_rows = tokio::time::timeout(
                        Duration::from_millis(timeout_ms),
                        self.count_user_db_rows(&meta.id),
                    )
                    .await
                    .map_err(|_| {
                        FerroError::InvalidArgument(format!(
                            "database '{}' execute timed out after {timeout_ms}ms",
                            meta.name
                        ))
                    })??;
                    if total_rows.saturating_add(insert_count) > max_r {
                        let mut cache = self
                            .caches
                            .db_row_counts
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        cache.insert(meta.id.clone(), (Instant::now(), total_rows));
                        return Err(FerroError::InvalidArgument(format!(
                            "database '{}' exceeded max_rows quota ({max_r})",
                            meta.name
                        )));
                    }
                    pending_row_base = Some(total_rows);
                }
            }
        }
        Ok((
            meta,
            permit,
            timeout_ms,
            has_delete_or_ddl,
            pending_row_base,
            insert_count,
        ))
    }

    fn finish_user_db_write(
        &self,
        db_id: &str,
        has_delete_or_ddl: bool,
        pending_row_base: Option<usize>,
        insert_count: usize,
    ) {
        if has_delete_or_ddl {
            self.invalidate_db_caches(db_id);
        } else if let Some(base_rows) = pending_row_base {
            let mut cache = self
                .caches
                .db_row_counts
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cache.insert(
                db_id.to_string(),
                (Instant::now(), base_rows.saturating_add(insert_count)),
            );
        }
    }

    pub async fn execute_user_db_batch(
        &self,
        caller: &Caller,
        id_or_name: &str,
        stmts: Vec<(String, Vec<SqlValue>)>,
    ) -> Result<u64> {
        let (meta, _permit, timeout_ms, has_delete_or_ddl, pending_row_base, insert_count) = self
            .prepare_user_db_write(caller, id_or_name, &stmts)
            .await?;
        let affected = tokio::time::timeout(
            Duration::from_millis(timeout_ms),
            self.db.execute_batch(&meta.id, stmts),
        )
        .await
        .map_err(|_| {
            FerroError::InvalidArgument(format!(
                "database '{}' execute timed out after {timeout_ms}ms",
                meta.name
            ))
        })??;
        self.finish_user_db_write(&meta.id, has_delete_or_ddl, pending_row_base, insert_count);
        Ok(affected)
    }

    pub async fn execute_user_db_with_outbox(
        &self,
        caller: &Caller,
        id_or_name: &str,
        stmts: Vec<(String, Vec<SqlValue>)>,
        events: Vec<OutboxEventInput>,
    ) -> Result<OutboxExecuteResult> {
        let max_events = self.config.db_max_batch_statements.max(1);
        if events.len() > max_events {
            return Err(FerroError::InvalidArgument(format!(
                "outbox batch has {} events (max {max_events})",
                events.len()
            )));
        }
        let mut checked_queues = std::collections::HashSet::new();
        for ev in &events {
            let q = ev.queue.trim();
            if checked_queues.insert(q.to_string()) {
                self.require_queue_enqueue(caller, q).await?;
            }
        }
        let (meta, _permit, timeout_ms, has_delete_or_ddl, pending_row_base, insert_count) = self
            .prepare_user_db_write(caller, id_or_name, &stmts)
            .await?;
        let res = tokio::time::timeout(
            Duration::from_millis(timeout_ms),
            self.db.execute_with_outbox(&meta.id, stmts, events),
        )
        .await
        .map_err(|_| {
            FerroError::InvalidArgument(format!(
                "database '{}' outbox execute timed out after {timeout_ms}ms",
                meta.name
            ))
        })??;
        self.finish_user_db_write(&meta.id, has_delete_or_ddl, pending_row_base, insert_count);
        if !res.event_ids.is_empty() {
            self.outbox_notify.notify_waiters();
        }
        Ok(res)
    }

    pub async fn list_user_db_outbox(
        &self,
        caller: &Caller,
        id_or_name: &str,
        status: Option<&str>,
        limit: usize,
    ) -> Result<Vec<OutboxRecord>> {
        let meta = self.resolve_user_db(id_or_name).await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Db,
            ScopeAction::Read,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("database '{}'", meta.name),
        )?;
        self.db.list_outbox(&meta.id, status, limit).await
    }

    pub async fn relay_user_db_outbox(
        &self,
        caller: &Caller,
        id_or_name: &str,
        limit: usize,
    ) -> Result<OutboxRelayResult> {
        let meta = self.resolve_user_db(id_or_name).await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Db,
            ScopeAction::Write,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("database '{}'", meta.name),
        )?;
        self.db
            .relay_outbox_once(&meta.id, self.queue.as_ref(), limit)
            .await
    }

    pub async fn relay_all_outboxes_once(&self) -> Result<OutboxRelayResult> {
        let dbs = self.registry.list_user_dbs().await?;
        let mut total = OutboxRelayResult::default();
        for db in dbs {
            match self
                .db
                .relay_outbox_once(&db.id, self.queue.as_ref(), 200)
                .await
            {
                Ok(res) => {
                    total.relayed = total.relayed.saturating_add(res.relayed);
                    total.failed = total.failed.saturating_add(res.failed);
                }
                Err(e) => {
                    tracing::warn!(db_id = %db.id, error = %e, "outbox relay failed for user db");
                }
            }
        }
        Ok(total)
    }

    pub async fn snapshot_user_dbs(&self, caller: &Caller, out_dir: &Path) -> Result<usize> {
        Self::require_admin(caller)?;
        tokio::fs::create_dir_all(out_dir)
            .await
            .map_err(|e| FerroError::Internal(anyhow::anyhow!("create dbs snapshot dir: {e}")))?;
        let dbs = self.registry.list_user_dbs().await?;
        let mut count = 0usize;
        for db in dbs {
            if db.exclude_from_snapshot {
                continue;
            }
            let safe_name: String = db
                .name
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                        c
                    } else {
                        '_'
                    }
                })
                .collect();
            let dest = out_dir.join(format!("{safe_name}__{}.db", db.id));
            self.db.snapshot_to(&db.id, &dest).await?;
            count += 1;
        }
        Ok(count)
    }

    pub async fn list_user_db_fts(
        &self,
        caller: &Caller,
        id_or_name: &str,
    ) -> Result<Vec<DbFtsIndexMeta>> {
        let meta = self.resolve_user_db(id_or_name).await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Db,
            ScopeAction::Read,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("database '{}'", meta.name),
        )?;
        let _permit = self.acquire_db_permit(&meta.id, &meta.name).await?;
        let timeout_ms = meta.query_timeout_ms.filter(|t| *t > 0).unwrap_or(15_000);
        let mut indexes = self.registry.list_db_fts_indexes(&meta.id).await?;
        for idx in &mut indexes {
            if valid_sql_ident(&idx.table) {
                let sql = format!("SELECT COUNT(*) FROM \"{}\"", idx.table);
                if let Ok(Ok(qr)) = tokio::time::timeout(
                    Duration::from_millis(timeout_ms),
                    self.db.query(&meta.id, &sql, vec![]),
                )
                .await
                {
                    if let Some(first_row) = qr.rows.first() {
                        if let Some(cnt) = first_row.first().and_then(|v| v.as_i64()) {
                            idx.rows_indexed = cnt.max(0) as usize;
                            idx.size_bytes =
                                (idx.rows_indexed as u64).saturating_mul(256).max(4096);
                        }
                    }
                }
            }
        }
        Ok(indexes)
    }

    pub async fn create_user_db_fts(
        &self,
        caller: &Caller,
        id_or_name: &str,
        name: &str,
        table: &str,
        columns: Vec<String>,
        tokenizer: Option<&str>,
    ) -> Result<DbFtsIndexMeta> {
        let meta = self.resolve_user_db(id_or_name).await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Db,
            ScopeAction::Write,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("database '{}'", meta.name),
        )?;
        let name = name.trim();
        let table = table.trim();
        let cols: Vec<String> = columns
            .into_iter()
            .map(|c| c.trim().to_string())
            .filter(|c| !c.is_empty())
            .collect();
        if !valid_sql_ident(name)
            || !valid_sql_ident(table)
            || cols.is_empty()
            || !cols.iter().all(|c| valid_sql_ident(c))
        {
            return Err(FerroError::InvalidArgument(
                "invalid FTS index name, table, or column identifier".into(),
            ));
        }

        let quoted_columns = cols
            .iter()
            .map(|col| format!("\"{col}\""))
            .collect::<Vec<_>>()
            .join(", ");
        self.db
            .query(
                &meta.id,
                &format!("SELECT {quoted_columns} FROM \"{table}\" LIMIT 0"),
                vec![],
            )
            .await?;

        let mut rows_indexed = 0usize;
        let count_sql = format!("SELECT COUNT(*) FROM \"{table}\"");
        if let Ok(qr) = self.db.query(&meta.id, &count_sql, vec![]).await {
            if let Some(cnt) = qr
                .rows
                .first()
                .and_then(|r| r.first())
                .and_then(|v| v.as_i64())
            {
                rows_indexed = cnt.max(0) as usize;
            }
        }

        let fts_meta = DbFtsIndexMeta {
            db_id: meta.id.clone(),
            name: name.to_string(),
            table: table.to_string(),
            columns: cols,
            tokenizer: tokenizer
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("ngram")
                .to_string(),
            rows_indexed,
            size_bytes: (rows_indexed as u64).saturating_mul(256).max(16384),
            created_at: Utc::now().timestamp_millis(),
        };
        let saved = self.registry.create_db_fts_index(fts_meta).await?;
        self.audit(
            meta.project_id.as_deref(),
            &caller.actor,
            "db.fts.create",
            serde_json::json!({ "db_id": meta.id, "index": saved.name, "table": saved.table }),
        );
        Ok(saved)
    }

    pub async fn drop_user_db_fts(
        &self,
        caller: &Caller,
        id_or_name: &str,
        index_name: &str,
    ) -> Result<()> {
        let meta = self.resolve_user_db(id_or_name).await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Db,
            ScopeAction::Write,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("database '{}'", meta.name),
        )?;
        self.registry
            .delete_db_fts_index(&meta.id, index_name)
            .await?;
        self.audit(
            meta.project_id.as_deref(),
            &caller.actor,
            "db.fts.delete",
            serde_json::json!({ "db_id": meta.id, "index": index_name }),
        );
        Ok(())
    }

    pub async fn query_user_db_fts(
        &self,
        caller: &Caller,
        id_or_name: &str,
        index_name: &str,
        query: &str,
    ) -> Result<DbFtsQueryResult> {
        let started = Instant::now();
        let meta = self.resolve_user_db(id_or_name).await?;
        Self::require_resource_action(
            caller,
            ResourceKind::Db,
            ScopeAction::Read,
            meta.project_id.as_deref(),
            Some(&meta.id),
            Some(&meta.name),
            &format!("database '{}'", meta.name),
        )?;
        self.enforce_db_rate_limit(&meta, &caller.actor)?;
        let _permit = self.acquire_db_permit(&meta.id, &meta.name).await?;
        let indexes = self.registry.list_db_fts_indexes(&meta.id).await?;
        let mut idx = indexes
            .into_iter()
            .find(|i| i.name == index_name)
            .ok_or_else(|| FerroError::NotFound(format!("fts index '{index_name}'")))?;

        let q = query.trim();
        let safe_q = q.replace('\'', "''");
        let sql_preview = if q.is_empty() {
            format!("SELECT * FROM {} LIMIT 20;", idx.table)
        } else {
            format!(
                "SELECT *, fts_score({}, '{}') AS score\nFROM {}\nWHERE fts_match({}, '{}')\nORDER BY score DESC\nLIMIT 20;",
                idx.columns.join(", "),
                safe_q,
                idx.table,
                idx.columns.join(", "),
                safe_q
            )
        };

        if !valid_sql_ident(&idx.table) {
            return Err(FerroError::InvalidArgument(
                "invalid FTS table identifier".into(),
            ));
        }
        let has_title_col = idx.columns.iter().any(|c| c.eq_ignore_ascii_case("title"));
        let mut hits: Vec<DbFtsHit> = Vec::new();
        let mut rows_indexed = 0usize;
        let select_sql = format!("SELECT * FROM \"{}\"", idx.table);
        let timeout_ms = meta.query_timeout_ms.filter(|t| *t > 0).unwrap_or(15_000);
        tokio::time::timeout(
            Duration::from_millis(timeout_ms),
            self.db
                .visit_rows(&meta.id, &select_sql, &mut |columns, values| {
                    rows_indexed += 1;
                    let mut title_val = serde_json::Value::Null;
                    let mut indexed_parts = Vec::new();
                    for (col_name, val) in columns.iter().zip(values.iter()) {
                        if idx.columns.iter().any(|c| c.eq_ignore_ascii_case(col_name)) {
                            if has_title_col && col_name.eq_ignore_ascii_case("title") {
                                title_val = val.clone();
                            }
                            match val {
                                serde_json::Value::String(value) => {
                                    indexed_parts.push(value.clone())
                                }
                                serde_json::Value::Null => {}
                                other => indexed_parts.push(other.to_string()),
                            }
                        }
                    }
                    let score_doc = serde_json::json!({
                        "title": title_val,
                        "body": indexed_parts.join(" "),
                    });
                    let score = score_fts_document(&score_doc, q);
                    if score > 0.0 {
                        let should_insert =
                            hits.len() < 20 || hits.last().is_some_and(|last| score > last.score);
                        if should_insert {
                            let mut full_obj = serde_json::Map::with_capacity(columns.len());
                            for (col_name, val) in columns.iter().zip(values.iter()) {
                                full_obj.insert(col_name.clone(), val.clone());
                            }
                            let pos = hits.partition_point(|h| h.score >= score);
                            hits.insert(
                                pos,
                                DbFtsHit {
                                    row: serde_json::Value::Object(full_obj),
                                    score,
                                },
                            );
                            hits.truncate(20);
                        }
                    }
                }),
        )
        .await
        .map_err(|_| {
            FerroError::InvalidArgument(format!(
                "FTS query on '{}' timed out after {timeout_ms}ms",
                meta.name
            ))
        })??;
        idx.rows_indexed = rows_indexed;

        Ok(DbFtsQueryResult {
            index: idx,
            rows: hits,
            sql: sql_preview,
            took_ms: ((started.elapsed().as_secs_f64() * 1000.0) * 10.0).round() / 10.0,
        })
    }
}

fn is_cjk(c: char) -> bool {
    ('\u{4e00}'..='\u{9fff}').contains(&c)
}

fn extract_cjk_bigrams(term: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut run: Vec<char> = Vec::new();
    for ch in term.chars() {
        if is_cjk(ch) {
            run.push(ch);
        } else {
            if run.len() >= 2 {
                for w in run.windows(2) {
                    out.push(w.iter().collect());
                }
            }
            run.clear();
        }
    }
    if run.len() >= 2 {
        for w in run.windows(2) {
            out.push(w.iter().collect());
        }
    }
    out
}

fn flatten_json_text(val: &serde_json::Value, out: &mut String) {
    match val {
        serde_json::Value::String(s) => {
            if !out.is_empty() {
                out.push(' ');
            }
            out.push_str(s);
        }
        serde_json::Value::Array(arr) => {
            for v in arr {
                flatten_json_text(v, out);
            }
        }
        serde_json::Value::Object(map) => {
            for (k, v) in map {
                if k == "updated_at" || k == "created_at" {
                    continue;
                }
                flatten_json_text(v, out);
            }
        }
        serde_json::Value::Number(n) => {
            if !out.is_empty() {
                out.push(' ');
            }
            out.push_str(&n.to_string());
        }
        serde_json::Value::Bool(b) => {
            if !out.is_empty() {
                out.push(' ');
            }
            out.push_str(if *b { "true" } else { "false" });
        }
        serde_json::Value::Null => {}
    }
}

/// Compute BM25-like + CJK bigram relevance score for a User DB FTS row.
fn score_fts_document(doc: &serde_json::Value, query: &str) -> f64 {
    let raw = query.trim();
    if raw.is_empty() {
        return 1.0;
    }
    let primary_terms: Vec<String> = raw
        .split_whitespace()
        .map(|s| s.to_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    if primary_terms.is_empty() {
        return 1.0;
    }

    let title = doc
        .get("title")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_lowercase();
    let mut body = doc
        .get("body")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_lowercase();

    let mut fallback = String::new();
    flatten_json_text(doc, &mut fallback);
    let fallback_lower = fallback.to_lowercase();
    if body.is_empty() {
        body = fallback_lower.clone();
    }

    let mut score = 0.0f64;
    let mut matched_primary = 0usize;

    for term in &primary_terms {
        let mut hit = false;
        if title.contains(term.as_str()) {
            score += 4.2;
            hit = true;
        }
        if body.contains(term.as_str()) {
            let count = body.matches(term.as_str()).take(4).count();
            score += 1.4 + (1.0 + count as f64).ln() * 1.1;
            hit = true;
        } else if fallback_lower.contains(term.as_str()) {
            score += 1.2;
            hit = true;
        }
        if hit {
            matched_primary += 1;
        }
    }

    if matched_primary == 0 {
        let mut bigrams = Vec::new();
        for term in &primary_terms {
            for bi in extract_cjk_bigrams(term) {
                if !bigrams.contains(&bi) && !primary_terms.contains(&bi) {
                    bigrams.push(bi);
                }
            }
        }
        let mut bi_hits = 0usize;
        for bi in &bigrams {
            if title.contains(bi.as_str()) {
                score += 1.6;
                bi_hits += 1;
            } else if body.contains(bi.as_str()) || fallback_lower.contains(bi.as_str()) {
                score += 0.8;
                bi_hits += 1;
            }
        }
        if bi_hits == 0 {
            return 0.0;
        }
    }

    let norm = 1.0 / (1.0 + (1.0 + (body.len().max(40) as f64) / 120.0).log10());
    ((score * norm) * 100.0).round() / 100.0
}
