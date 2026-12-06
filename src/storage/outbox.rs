use bytes::Bytes;
use chrono::Utc;
use tokio::sync::RwLock;
use turso::{transaction::TransactionBehavior, Connection, Database, Value as TursoValue};

use crate::core::model::{
    EnqueueOpts, FerroError, OutboxEventInput, OutboxExecuteResult, OutboxRecord,
    OutboxRelayResult, Result, SqlValue,
};
use crate::core::service::MAX_QUEUE_PAYLOAD_BYTES;
use crate::core::traits::QueueStore;
use crate::storage::tx::{connect_db, map_turso_err, sql_value_to_turso, with_retry};
use crate::storage::user_db::{
    contains_ddl_or_pragma, is_ddl_or_pragma_sql, validate_user_db_write_sql,
};

pub const OUTBOX_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS _ferropod_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    queue TEXT NOT NULL,
    payload BLOB NOT NULL,
    dedup_key TEXT,
    ordering_key TEXT,
    priority INTEGER,
    delay_secs INTEGER,
    max_attempts INTEGER,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    published_at INTEGER
);

CREATE INDEX IF NOT EXISTS idx_ferropod_outbox_status
    ON _ferropod_outbox (status, id);
"#;

async fn apply_foreign_keys(conn: &Connection, enabled: bool) {
    let sql = if enabled {
        "PRAGMA foreign_keys = ON"
    } else {
        "PRAGMA foreign_keys = OFF"
    };
    let _ = conn.execute(sql, ()).await;
}

/// Returns `true` if `_ferropod_outbox` already exists in the user database.
pub async fn has_outbox_table(conn: &Connection) -> Result<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '_ferropod_outbox' LIMIT 1",
            (),
        )
        .await
        .map_err(map_turso_err)?;
    Ok(rows.next().await.map_err(map_turso_err)?.is_some())
}

/// Ensure `_ferropod_outbox` exists inside a user database.
pub async fn ensure_outbox_schema(db: &Database, ddl_lock: &RwLock<()>) -> Result<()> {
    {
        let _read = ddl_lock.read().await;
        let conn = connect_db(db)?;
        if has_outbox_table(&conn).await? {
            return Ok(());
        }
    }
    let _write = ddl_lock.write().await;
    let conn = connect_db(db)?;
    if has_outbox_table(&conn).await? {
        return Ok(());
    }
    conn.execute_batch(OUTBOX_SCHEMA)
        .await
        .map_err(map_turso_err)?;
    Ok(())
}

struct PreparedOutboxEvent {
    queue: String,
    payload: Vec<u8>,
    dedup_key: Option<String>,
    ordering_key: Option<String>,
    priority: Option<i32>,
    delay_secs: Option<u64>,
    max_attempts: Option<i32>,
}

fn prepare_outbox_events(events: Vec<OutboxEventInput>) -> Result<Vec<PreparedOutboxEvent>> {
    let mut out = Vec::with_capacity(events.len());
    for ev in events {
        let queue = ev.queue.trim().to_string();
        if queue.is_empty() {
            return Err(FerroError::InvalidArgument(
                "outbox event queue name cannot be empty".into(),
            ));
        }
        if let Some(ref dk) = ev.dedup_key {
            if dk.len() > 256 {
                return Err(FerroError::InvalidArgument(
                    "outbox event dedup_key must not exceed 256 bytes".into(),
                ));
            }
        }
        if let Some(ref ok) = ev.ordering_key {
            if ok.len() > 256 {
                return Err(FerroError::InvalidArgument(
                    "outbox event ordering_key must not exceed 256 bytes".into(),
                ));
            }
        }
        let payload = serde_json::to_vec(&ev.payload)
            .map_err(|e| FerroError::InvalidArgument(format!("invalid outbox payload: {e}")))?;
        if payload.len() > MAX_QUEUE_PAYLOAD_BYTES {
            return Err(FerroError::InvalidArgument(format!(
                "outbox payload ({} bytes) exceeds maximum ({} bytes)",
                payload.len(),
                MAX_QUEUE_PAYLOAD_BYTES
            )));
        }
        out.push(PreparedOutboxEvent {
            queue,
            payload,
            dedup_key: ev.dedup_key.filter(|s| !s.trim().is_empty()),
            ordering_key: ev.ordering_key.filter(|s| !s.trim().is_empty()),
            priority: ev.priority,
            delay_secs: ev.delay_secs,
            max_attempts: ev.max_attempts,
        });
    }
    Ok(out)
}

async fn insert_outbox_events_tx(
    tx: &turso::transaction::Transaction<'_>,
    events: &[PreparedOutboxEvent],
    created_ms: i64,
) -> turso::Result<Vec<i64>> {
    let mut ids = Vec::with_capacity(events.len());
    for ev in events {
        tx.execute(
            "INSERT INTO _ferropod_outbox
             (queue, payload, dedup_key, ordering_key, priority, delay_secs, max_attempts, status, attempts, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'pending', 0, ?8)",
            vec![
                TursoValue::Text(ev.queue.clone()),
                TursoValue::Blob(ev.payload.clone()),
                ev.dedup_key.clone().map(TursoValue::Text).unwrap_or(TursoValue::Null),
                ev.ordering_key.clone().map(TursoValue::Text).unwrap_or(TursoValue::Null),
                ev.priority.map(|v| TursoValue::Integer(v as i64)).unwrap_or(TursoValue::Null),
                ev.delay_secs
                    .map(|v| TursoValue::Integer(i64::try_from(v).unwrap_or(i64::MAX)))
                    .unwrap_or(TursoValue::Null),
                ev.max_attempts.map(|v| TursoValue::Integer(v as i64)).unwrap_or(TursoValue::Null),
                TursoValue::Integer(created_ms),
            ],
        )
        .await?;
        ids.push(tx.last_insert_rowid());
    }
    Ok(ids)
}

/// Atomically execute user SQL statements and persist outbox events inside a single Turso transaction.
/// Any SQL error rolls back both user statements and all outbox inserts.
pub async fn execute_with_outbox(
    db: &Database,
    ddl_lock: &RwLock<()>,
    fk_enabled: bool,
    is_wal: bool,
    stmts: Vec<(String, Vec<SqlValue>)>,
    events: Vec<OutboxEventInput>,
) -> Result<OutboxExecuteResult> {
    for (sql, _) in &stmts {
        validate_user_db_write_sql(sql)?;
    }
    let prepared = prepare_outbox_events(events)?;
    if stmts.is_empty() && prepared.is_empty() {
        return Ok(OutboxExecuteResult::default());
    }

    ensure_outbox_schema(db, ddl_lock).await?;
    let created_ms = Utc::now().timestamp_millis();
    let is_ddl = contains_ddl_or_pragma(&stmts);

    if is_ddl {
        let _write_guard = ddl_lock.write().await;
        let mut conn = connect_db(db)?;
        apply_foreign_keys(&conn, fk_enabled).await;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .map_err(map_turso_err)?;
        let mut total = 0u64;
        for (sql, params) in &stmts {
            let turso_params: Vec<TursoValue> = params.iter().map(sql_value_to_turso).collect();
            let n = tx
                .execute(sql.as_str(), turso_params)
                .await
                .map_err(map_turso_err)?;
            if !is_ddl_or_pragma_sql(sql) {
                total += n;
            }
        }
        let event_ids = insert_outbox_events_tx(&tx, &prepared, created_ms)
            .await
            .map_err(map_turso_err)?;
        tx.commit().await.map_err(map_turso_err)?;
        Ok(OutboxExecuteResult {
            rows_affected: total,
            event_ids,
        })
    } else {
        let _read_guard = ddl_lock.read().await;
        let tx_behavior = if is_wal {
            TransactionBehavior::Immediate
        } else {
            TransactionBehavior::Concurrent
        };
        let prepared = std::sync::Arc::new(prepared);
        with_retry(|| {
            let db = db.clone();
            let stmts = stmts.clone();
            let prepared = prepared.clone();
            async move {
                let mut conn = db.connect()?;
                let _ = conn.busy_timeout(std::time::Duration::from_millis(5_000));
                apply_foreign_keys(&conn, fk_enabled).await;
                let tx = conn.transaction_with_behavior(tx_behavior).await?;
                let mut total = 0u64;
                for (sql, params) in &stmts {
                    let turso_params: Vec<TursoValue> =
                        params.iter().map(sql_value_to_turso).collect();
                    total += tx.execute(sql.as_str(), turso_params).await?;
                }
                let event_ids = insert_outbox_events_tx(&tx, &prepared, created_ms).await?;
                tx.commit().await?;
                Ok(OutboxExecuteResult {
                    rows_affected: total,
                    event_ids,
                })
            }
        })
        .await
    }
}

/// List `_ferropod_outbox` records from a user database (returns empty if no outbox table exists).
pub async fn list_outbox(
    db: &Database,
    ddl_lock: &RwLock<()>,
    status: Option<&str>,
    limit: usize,
) -> Result<Vec<OutboxRecord>> {
    if let Some(st) = status {
        if !matches!(st, "pending" | "published" | "failed") {
            return Err(FerroError::InvalidArgument(format!(
                "invalid outbox status '{st}'; expected pending, published, or failed"
            )));
        }
    }
    let cap = limit.clamp(1, 500) as i64;
    let _read = ddl_lock.read().await;
    let conn = connect_db(db)?;
    if !has_outbox_table(&conn).await? {
        return Ok(Vec::new());
    }

    let mut rows = match status {
        Some(st) => conn
            .query(
                "SELECT id, queue, payload, dedup_key, ordering_key, priority, delay_secs, max_attempts, status, attempts, last_error, created_at, published_at
                 FROM _ferropod_outbox WHERE status = ?1 ORDER BY id DESC LIMIT ?2",
                (st, cap),
            )
            .await
            .map_err(map_turso_err)?,
        None => conn
            .query(
                "SELECT id, queue, payload, dedup_key, ordering_key, priority, delay_secs, max_attempts, status, attempts, last_error, created_at, published_at
                 FROM _ferropod_outbox ORDER BY id DESC LIMIT ?1",
                [cap],
            )
            .await
            .map_err(map_turso_err)?,
    };

    let mut out = Vec::new();
    while let Some(row) = rows.next().await.map_err(map_turso_err)? {
        let payload_bytes: Vec<u8> = row.get(2).map_err(map_turso_err)?;
        let payload = serde_json::from_slice(&payload_bytes).unwrap_or_else(|_| {
            serde_json::Value::String(String::from_utf8_lossy(&payload_bytes).into_owned())
        });
        let opt_text = |idx: usize| -> Result<Option<String>> {
            match row.get_value(idx).map_err(map_turso_err)? {
                TursoValue::Text(s) => Ok(Some(s)),
                _ => Ok(None),
            }
        };
        let opt_int = |idx: usize| -> Result<Option<i64>> {
            match row.get_value(idx).map_err(map_turso_err)? {
                TursoValue::Integer(v) => Ok(Some(v)),
                _ => Ok(None),
            }
        };
        out.push(OutboxRecord {
            id: row.get(0).map_err(map_turso_err)?,
            queue: row.get(1).map_err(map_turso_err)?,
            payload,
            dedup_key: opt_text(3)?,
            ordering_key: opt_text(4)?,
            priority: opt_int(5)?.map(|v| v as i32),
            delay_secs: opt_int(6)?.and_then(|v| u64::try_from(v).ok()),
            max_attempts: opt_int(7)?.map(|v| v as i32),
            status: row.get(8).map_err(map_turso_err)?,
            attempts: row.get::<i64>(9).map_err(map_turso_err)? as i32,
            last_error: opt_text(10)?,
            created_at: row.get(11).map_err(map_turso_err)?,
            published_at: opt_int(12)?,
        });
    }
    Ok(out)
}

struct PendingOutboxRow {
    id: i64,
    queue: String,
    payload: Vec<u8>,
    dedup_key: Option<String>,
    ordering_key: Option<String>,
    priority: Option<i32>,
    delay_secs: Option<u64>,
    max_attempts: Option<i32>,
}

/// Relay pending outbox events from `_ferropod_outbox` into `QueueStore` idempotently.
/// Uses `event.dedup_key.unwrap_or_else(|| format!("outbox:{db_id}:{id}"))` so re-runs or crash
/// recovery never enqueue duplicate queue jobs.
pub async fn relay_outbox_once(
    db: &Database,
    ddl_lock: &RwLock<()>,
    db_id: &str,
    queue: &dyn QueueStore,
    batch_limit: usize,
) -> Result<OutboxRelayResult> {
    let cap = batch_limit.clamp(1, 500) as i64;
    let pending = {
        let _read = ddl_lock.read().await;
        let conn = connect_db(db)?;
        if !has_outbox_table(&conn).await? {
            return Ok(OutboxRelayResult::default());
        }
        let mut rows = conn
            .query(
                "SELECT id, queue, payload, dedup_key, ordering_key, priority, delay_secs, max_attempts
                 FROM _ferropod_outbox WHERE status = 'pending' ORDER BY id ASC LIMIT ?1",
                [cap],
            )
            .await
            .map_err(map_turso_err)?;
        let mut items = Vec::new();
        while let Some(row) = rows.next().await.map_err(map_turso_err)? {
            let opt_text = |idx: usize| -> Result<Option<String>> {
                match row.get_value(idx).map_err(map_turso_err)? {
                    TursoValue::Text(s) => Ok(Some(s)),
                    _ => Ok(None),
                }
            };
            let opt_int = |idx: usize| -> Result<Option<i64>> {
                match row.get_value(idx).map_err(map_turso_err)? {
                    TursoValue::Integer(v) => Ok(Some(v)),
                    _ => Ok(None),
                }
            };
            items.push(PendingOutboxRow {
                id: row.get(0).map_err(map_turso_err)?,
                queue: row.get(1).map_err(map_turso_err)?,
                payload: row.get(2).map_err(map_turso_err)?,
                dedup_key: opt_text(3)?,
                ordering_key: opt_text(4)?,
                priority: opt_int(5)?.map(|v| v as i32),
                delay_secs: opt_int(6)?.and_then(|v| u64::try_from(v).ok()),
                max_attempts: opt_int(7)?.map(|v| v as i32),
            });
        }
        items
    };

    if pending.is_empty() {
        return Ok(OutboxRelayResult::default());
    }

    let mut result = OutboxRelayResult::default();
    for item in pending {
        let dedup_key = item
            .dedup_key
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("outbox:{db_id}:{}", item.id));
        let opts = EnqueueOpts {
            delay_secs: item.delay_secs,
            priority: item.priority,
            dedup_key: Some(dedup_key),
            ordering_key: item.ordering_key,
            max_attempts: item.max_attempts,
        };
        match queue
            .enqueue(&item.queue, Bytes::from(item.payload), opts)
            .await
        {
            Ok(_) => {
                let published_at = Utc::now().timestamp_millis();
                let _read = ddl_lock.read().await;
                let id = item.id;
                with_retry(|| {
                    let db = db.clone();
                    async move {
                        let conn = db.connect()?;
                        conn.execute(
                            "UPDATE _ferropod_outbox
                             SET status = 'published', published_at = ?1, attempts = attempts + 1, last_error = NULL
                             WHERE id = ?2 AND status = 'pending'",
                            (published_at, id),
                        )
                        .await
                    }
                })
                .await?;
                result.relayed += 1;
            }
            Err(e) => {
                let err_msg: String = e.to_string().chars().take(1024).collect();
                let _read = ddl_lock.read().await;
                let id = item.id;
                with_retry(|| {
                    let db = db.clone();
                    let err_msg = err_msg.clone();
                    async move {
                        let conn = db.connect()?;
                        conn.execute(
                            "UPDATE _ferropod_outbox
                             SET attempts = attempts + 1, last_error = ?1
                             WHERE id = ?2 AND status = 'pending'",
                            (err_msg, id),
                        )
                        .await
                    }
                })
                .await?;
                result.failed += 1;
            }
        }
    }

    Ok(result)
}
