use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use chrono::Utc;
use tokio::sync::{Notify, RwLock};
use turso::{transaction::TransactionBehavior, Database, Value as TursoValue};

use crate::core::model::{FerroError, Result};
use crate::storage::core_store::escape_like;
use crate::storage::tx::{
    checkpoint_db, connect_db, copy_db_with_sidecars, is_retryable_turso_err, map_turso_err,
    open_turso_db, with_retry,
};

pub const MAX_ACTOR_KEY_BYTES: usize = 1024;
pub const MAX_ACTOR_VALUE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_ACTOR_TX_OPS: usize = 500;

const ACTOR_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS actor_kv (
    project_id TEXT NOT NULL,
    actor_class TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    key TEXT NOT NULL,
    value BLOB NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (project_id, actor_class, actor_id, key),
    CHECK (length(key) > 0 AND length(key) <= 1024)
);
CREATE INDEX IF NOT EXISTS idx_actor_kv_prefix
    ON actor_kv (project_id, actor_class, actor_id, key);

CREATE TABLE IF NOT EXISTS actor_alarms (
    project_id TEXT NOT NULL,
    actor_class TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    scheduled_at_ms INTEGER NOT NULL,
    claimed_until_ms INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (project_id, actor_class, actor_id)
);
CREATE INDEX IF NOT EXISTS idx_actor_alarms_due
    ON actor_alarms (scheduled_at_ms, claimed_until_ms);
"#;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorKvEntry {
    pub key: String,
    pub value: Vec<u8>,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActorTxOp {
    Put { key: String, value: Vec<u8> },
    Delete { key: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorAlarm {
    pub project_id: String,
    pub actor_class: String,
    pub actor_id: String,
    pub scheduled_at_ms: i64,
}

/// Turso MVCC persistent state and durable alarm store (`actors.db`) for Stateful Actors.
#[derive(Clone)]
pub struct TursoActorStore {
    db: Database,
    db_path: PathBuf,
    snapshot_lock: Arc<RwLock<()>>,
    alarm_notify: Arc<Notify>,
    next_alarm_hint_ms: Arc<AtomicI64>,
}

impl TursoActorStore {
    pub async fn open(path: &Path) -> Result<Self> {
        let db = open_turso_db(path).await?;
        let conn = connect_db(&db)?;
        conn.execute_batch(ACTOR_SCHEMA)
            .await
            .map_err(map_turso_err)?;

        let mut next_hint = i64::MAX;
        if let Ok(mut rows) = conn
            .query(
                "SELECT MIN(CASE WHEN claimed_until_ms > scheduled_at_ms THEN claimed_until_ms ELSE scheduled_at_ms END) FROM actor_alarms",
                (),
            )
            .await
        {
            if let Ok(Some(row)) = rows.next().await {
                if let Ok(TursoValue::Integer(ts)) = row.get_value(0) {
                    next_hint = ts;
                }
            }
        }

        Ok(Self {
            db,
            db_path: path.to_path_buf(),
            snapshot_lock: Arc::new(RwLock::new(())),
            alarm_notify: Arc::new(Notify::new()),
            next_alarm_hint_ms: Arc::new(AtomicI64::new(next_hint)),
        })
    }

    pub fn alarm_notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.alarm_notify.notified()
    }

    fn lower_alarm_hint(&self, candidate_ms: i64) {
        let _ = self
            .next_alarm_hint_ms
            .fetch_min(candidate_ms, Ordering::Relaxed);
    }

    fn validate_key_bounds(key: &str) -> Result<()> {
        if key.is_empty() || key.len() > MAX_ACTOR_KEY_BYTES {
            return Err(FerroError::InvalidArgument(format!(
                "actor kv key length must be between 1 and {MAX_ACTOR_KEY_BYTES} bytes"
            )));
        }
        Ok(())
    }

    pub async fn get(
        &self,
        project_id: &str,
        actor_class: &str,
        actor_id: &str,
        key: &str,
    ) -> Result<Option<Vec<u8>>> {
        Self::validate_key_bounds(key)?;
        let conn = connect_db(&self.db)?;
        let mut rows = conn
            .query(
                "SELECT value FROM actor_kv
                 WHERE project_id = ?1 AND actor_class = ?2 AND actor_id = ?3 AND key = ?4",
                (project_id, actor_class, actor_id, key),
            )
            .await
            .map_err(map_turso_err)?;
        if let Some(row) = rows.next().await.map_err(map_turso_err)? {
            let val: Vec<u8> = row.get(0).map_err(map_turso_err)?;
            Ok(Some(val))
        } else {
            Ok(None)
        }
    }

    pub async fn put(
        &self,
        project_id: &str,
        actor_class: &str,
        actor_id: &str,
        key: &str,
        value: &[u8],
    ) -> Result<()> {
        Self::validate_key_bounds(key)?;
        if value.len() > MAX_ACTOR_VALUE_BYTES {
            return Err(FerroError::InvalidArgument(format!(
                "actor kv value exceeds {MAX_ACTOR_VALUE_BYTES} bytes limit"
            )));
        }
        let _snap = self.snapshot_lock.read().await;
        let now_ms = Utc::now().timestamp_millis();
        let pid = project_id.to_string();
        let cls = actor_class.to_string();
        let aid = actor_id.to_string();
        let key_s = key.to_string();
        let val_v = value.to_vec();
        with_retry(|| {
            let db = self.db.clone();
            let pid = pid.clone();
            let cls = cls.clone();
            let aid = aid.clone();
            let key_s = key_s.clone();
            let val_v = val_v.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "INSERT INTO actor_kv (project_id, actor_class, actor_id, key, value, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                     ON CONFLICT(project_id, actor_class, actor_id, key) DO UPDATE SET
                        value = excluded.value,
                        updated_at = excluded.updated_at",
                    vec![
                        TursoValue::Text(pid),
                        TursoValue::Text(cls),
                        TursoValue::Text(aid),
                        TursoValue::Text(key_s),
                        TursoValue::Blob(val_v),
                        TursoValue::Integer(now_ms),
                    ],
                )
                .await
            }
        })
        .await?;
        Ok(())
    }

    pub async fn delete(
        &self,
        project_id: &str,
        actor_class: &str,
        actor_id: &str,
        key: &str,
    ) -> Result<()> {
        Self::validate_key_bounds(key)?;
        let _snap = self.snapshot_lock.read().await;
        let pid = project_id.to_string();
        let cls = actor_class.to_string();
        let aid = actor_id.to_string();
        let key_s = key.to_string();
        with_retry(|| {
            let db = self.db.clone();
            let pid = pid.clone();
            let cls = cls.clone();
            let aid = aid.clone();
            let key_s = key_s.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "DELETE FROM actor_kv
                     WHERE project_id = ?1 AND actor_class = ?2 AND actor_id = ?3 AND key = ?4",
                    (pid, cls, aid, key_s),
                )
                .await
            }
        })
        .await?;
        Ok(())
    }

    pub async fn list(
        &self,
        project_id: &str,
        actor_class: &str,
        actor_id: &str,
        prefix: Option<&str>,
        limit: Option<u32>,
    ) -> Result<Vec<ActorKvEntry>> {
        let cap = i64::from(limit.unwrap_or(1_000).clamp(1, 10_000));
        let conn = connect_db(&self.db)?;
        let mut rows = if let Some(pfx) = prefix.filter(|s| !s.is_empty()) {
            let pattern = format!("{}%", escape_like(pfx));
            conn.query(
                "SELECT key, value, updated_at FROM actor_kv
                 WHERE project_id = ?1 AND actor_class = ?2 AND actor_id = ?3
                   AND key LIKE ?4 ESCAPE '\\'
                 ORDER BY key ASC LIMIT ?5",
                (project_id, actor_class, actor_id, pattern, cap),
            )
            .await
            .map_err(map_turso_err)?
        } else {
            conn.query(
                "SELECT key, value, updated_at FROM actor_kv
                 WHERE project_id = ?1 AND actor_class = ?2 AND actor_id = ?3
                 ORDER BY key ASC LIMIT ?4",
                (project_id, actor_class, actor_id, cap),
            )
            .await
            .map_err(map_turso_err)?
        };

        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(map_turso_err)? {
            out.push(ActorKvEntry {
                key: row.get(0).map_err(map_turso_err)?,
                value: row.get(1).map_err(map_turso_err)?,
                updated_at: row.get(2).map_err(map_turso_err)?,
            });
        }
        Ok(out)
    }

    /// Execute a batch of KV mutations atomically in a single Turso MVCC transaction.
    /// Any error (including mid-transaction validation or constraint failures) rolls back all ops.
    pub async fn commit_tx(
        &self,
        project_id: &str,
        actor_class: &str,
        actor_id: &str,
        ops: Vec<ActorTxOp>,
    ) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        if ops.len() > MAX_ACTOR_TX_OPS {
            return Err(FerroError::InvalidArgument(format!(
                "actor tx op count {} exceeds limit ({MAX_ACTOR_TX_OPS})",
                ops.len()
            )));
        }

        let _snap = self.snapshot_lock.read().await;
        let now_ms = Utc::now().timestamp_millis();
        let pid = project_id.to_string();
        let cls = actor_class.to_string();
        let aid = actor_id.to_string();

        let inner_res = with_retry(|| {
            let db = self.db.clone();
            let pid = pid.clone();
            let cls = cls.clone();
            let aid = aid.clone();
            let ops = ops.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .await?;

                for op in ops {
                    match op {
                        ActorTxOp::Put { key, value } => {
                            if value.len() > MAX_ACTOR_VALUE_BYTES {
                                let _ = tx.rollback().await;
                                return Ok(Err(FerroError::InvalidArgument(format!(
                                    "actor kv value exceeds {MAX_ACTOR_VALUE_BYTES} bytes limit"
                                ))));
                            }
                            // Execute directly inside `tx`; the table CHECK constraint rejects
                            // empty or >1024-byte keys after earlier ops, proving atomic rollback.
                            if let Err(e) = tx
                                .execute(
                                    "INSERT INTO actor_kv (project_id, actor_class, actor_id, key, value, updated_at)
                                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                                     ON CONFLICT(project_id, actor_class, actor_id, key) DO UPDATE SET
                                        value = excluded.value,
                                        updated_at = excluded.updated_at",
                                    vec![
                                        TursoValue::Text(pid.clone()),
                                        TursoValue::Text(cls.clone()),
                                        TursoValue::Text(aid.clone()),
                                        TursoValue::Text(key),
                                        TursoValue::Blob(value),
                                        TursoValue::Integer(now_ms),
                                    ],
                                )
                                .await
                            {
                                let _ = tx.rollback().await;
                                if is_retryable_turso_err(&e) {
                                    return Err(e);
                                }
                                return Ok(Err(map_turso_err(e)));
                            }
                        }
                        ActorTxOp::Delete { key } => {
                            if let Err(e) = Self::validate_key_bounds(&key) {
                                let _ = tx.rollback().await;
                                return Ok(Err(e));
                            }
                            if let Err(e) = tx
                                .execute(
                                    "DELETE FROM actor_kv
                                     WHERE project_id = ?1 AND actor_class = ?2 AND actor_id = ?3 AND key = ?4",
                                    (pid.as_str(), cls.as_str(), aid.as_str(), key.as_str()),
                                )
                                .await
                            {
                                let _ = tx.rollback().await;
                                if is_retryable_turso_err(&e) {
                                    return Err(e);
                                }
                                return Ok(Err(map_turso_err(e)));
                            }
                        }
                    }
                }

                tx.commit().await?;
                Ok(Ok(()))
            }
        })
        .await?;

        inner_res
    }

    pub async fn set_alarm(
        &self,
        project_id: &str,
        actor_class: &str,
        actor_id: &str,
        scheduled_at_ms: i64,
    ) -> Result<()> {
        if scheduled_at_ms <= 0 {
            return Err(FerroError::InvalidArgument(
                "alarm scheduled_at_ms must be positive".into(),
            ));
        }
        let _snap = self.snapshot_lock.read().await;
        let now_ms = Utc::now().timestamp_millis();
        let pid = project_id.to_string();
        let cls = actor_class.to_string();
        let aid = actor_id.to_string();
        with_retry(|| {
            let db = self.db.clone();
            let pid = pid.clone();
            let cls = cls.clone();
            let aid = aid.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "INSERT INTO actor_alarms (project_id, actor_class, actor_id, scheduled_at_ms, claimed_until_ms, updated_at)
                     VALUES (?1, ?2, ?3, ?4, 0, ?5)
                     ON CONFLICT(project_id, actor_class, actor_id) DO UPDATE SET
                        scheduled_at_ms = excluded.scheduled_at_ms,
                        claimed_until_ms = 0,
                        updated_at = excluded.updated_at",
                    vec![
                        TursoValue::Text(pid),
                        TursoValue::Text(cls),
                        TursoValue::Text(aid),
                        TursoValue::Integer(scheduled_at_ms),
                        TursoValue::Integer(now_ms),
                    ],
                )
                .await
            }
        })
        .await?;
        self.lower_alarm_hint(scheduled_at_ms);
        self.alarm_notify.notify_one();
        Ok(())
    }

    pub async fn get_alarm(
        &self,
        project_id: &str,
        actor_class: &str,
        actor_id: &str,
    ) -> Result<Option<i64>> {
        let conn = connect_db(&self.db)?;
        let mut rows = conn
            .query(
                "SELECT scheduled_at_ms FROM actor_alarms
                 WHERE project_id = ?1 AND actor_class = ?2 AND actor_id = ?3",
                (project_id, actor_class, actor_id),
            )
            .await
            .map_err(map_turso_err)?;
        if let Some(row) = rows.next().await.map_err(map_turso_err)? {
            Ok(Some(row.get(0).map_err(map_turso_err)?))
        } else {
            Ok(None)
        }
    }

    pub async fn delete_alarm(
        &self,
        project_id: &str,
        actor_class: &str,
        actor_id: &str,
    ) -> Result<()> {
        let _snap = self.snapshot_lock.read().await;
        let pid = project_id.to_string();
        let cls = actor_class.to_string();
        let aid = actor_id.to_string();
        with_retry(|| {
            let db = self.db.clone();
            let pid = pid.clone();
            let cls = cls.clone();
            let aid = aid.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "DELETE FROM actor_alarms
                     WHERE project_id = ?1 AND actor_class = ?2 AND actor_id = ?3",
                    (pid, cls, aid),
                )
                .await
            }
        })
        .await?;
        Ok(())
    }

    /// Atomically claim due alarms (`scheduled_at_ms <= now_ms` and unleased/expired lease).
    pub async fn claim_due_alarms(
        &self,
        now_ms: i64,
        lease_ms: i64,
        limit: usize,
    ) -> Result<Vec<ActorAlarm>> {
        if self.next_alarm_hint_ms.load(Ordering::Relaxed) > now_ms {
            return Ok(Vec::new());
        }
        let _snap = self.snapshot_lock.read().await;
        let cap = i64::try_from(limit.clamp(1, 256)).unwrap_or(32);
        let claimed_until = now_ms.saturating_add(lease_ms.max(1_000));

        let (claimed, next_hint) = with_retry(|| {
            let db = self.db.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .await?;
                let mut rows = tx
                    .query(
                        "SELECT project_id, actor_class, actor_id, scheduled_at_ms
                         FROM actor_alarms
                         WHERE scheduled_at_ms <= ?1 AND claimed_until_ms <= ?1
                         ORDER BY scheduled_at_ms ASC
                         LIMIT ?2",
                        (now_ms, cap),
                    )
                    .await?;
                let mut alarms = Vec::new();
                while let Some(row) = rows.next().await? {
                    alarms.push(ActorAlarm {
                        project_id: row.get(0)?,
                        actor_class: row.get(1)?,
                        actor_id: row.get(2)?,
                        scheduled_at_ms: row.get(3)?,
                    });
                }
                drop(rows);

                for alarm in &alarms {
                    tx.execute(
                        "UPDATE actor_alarms
                         SET claimed_until_ms = ?1, updated_at = ?2
                         WHERE project_id = ?3 AND actor_class = ?4 AND actor_id = ?5 AND scheduled_at_ms = ?6",
                        vec![
                            TursoValue::Integer(claimed_until),
                            TursoValue::Integer(now_ms),
                            TursoValue::Text(alarm.project_id.clone()),
                            TursoValue::Text(alarm.actor_class.clone()),
                            TursoValue::Text(alarm.actor_id.clone()),
                            TursoValue::Integer(alarm.scheduled_at_ms),
                        ],
                    )
                    .await?;
                }

                let mut min_rows = tx
                    .query(
                        "SELECT MIN(CASE WHEN claimed_until_ms > scheduled_at_ms THEN claimed_until_ms ELSE scheduled_at_ms END) FROM actor_alarms",
                        (),
                    )
                    .await?;
                let mut next_ts = i64::MAX;
                if let Some(row) = min_rows.next().await? {
                    if let TursoValue::Integer(ts) = row.get_value(0)? {
                        next_ts = ts;
                    }
                }
                drop(min_rows);

                tx.commit().await?;
                Ok((alarms, next_ts))
            }
        })
        .await?;

        self.next_alarm_hint_ms.store(next_hint, Ordering::Relaxed);
        Ok(claimed)
    }

    /// Delete a fired alarm only if it has not been replaced by a newer `set_alarm`.
    pub async fn complete_alarm(
        &self,
        project_id: &str,
        actor_class: &str,
        actor_id: &str,
        scheduled_at_ms: i64,
    ) -> Result<()> {
        let _snap = self.snapshot_lock.read().await;
        let pid = project_id.to_string();
        let cls = actor_class.to_string();
        let aid = actor_id.to_string();
        with_retry(|| {
            let db = self.db.clone();
            let pid = pid.clone();
            let cls = cls.clone();
            let aid = aid.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "DELETE FROM actor_alarms
                     WHERE project_id = ?1 AND actor_class = ?2 AND actor_id = ?3
                       AND scheduled_at_ms = ?4 AND claimed_until_ms > 0",
                    (pid, cls, aid, scheduled_at_ms),
                )
                .await
            }
        })
        .await?;
        Ok(())
    }

    /// Release a claimed alarm after a failed handler execution so it can be retried after `backoff_ms`.
    pub async fn release_alarm_claim(
        &self,
        project_id: &str,
        actor_class: &str,
        actor_id: &str,
        scheduled_at_ms: i64,
        backoff_ms: i64,
    ) -> Result<()> {
        let _snap = self.snapshot_lock.read().await;
        let now_ms = Utc::now().timestamp_millis();
        let retry_at = now_ms.saturating_add(backoff_ms.max(100));
        let pid = project_id.to_string();
        let cls = actor_class.to_string();
        let aid = actor_id.to_string();
        with_retry(|| {
            let db = self.db.clone();
            let pid = pid.clone();
            let cls = cls.clone();
            let aid = aid.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "UPDATE actor_alarms
                     SET claimed_until_ms = ?1, updated_at = ?2
                     WHERE project_id = ?3 AND actor_class = ?4 AND actor_id = ?5
                       AND scheduled_at_ms = ?6 AND claimed_until_ms > 0",
                    vec![
                        TursoValue::Integer(retry_at),
                        TursoValue::Integer(now_ms),
                        TursoValue::Text(pid),
                        TursoValue::Text(cls),
                        TursoValue::Text(aid),
                        TursoValue::Integer(scheduled_at_ms),
                    ],
                )
                .await
            }
        })
        .await?;
        self.lower_alarm_hint(retry_at);
        Ok(())
    }

    pub async fn delete_project_actors(&self, project_id: &str) -> Result<()> {
        let _snap = self.snapshot_lock.read().await;
        let pid = project_id.to_string();
        with_retry(|| {
            let db = self.db.clone();
            let pid = pid.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .await?;
                tx.execute("DELETE FROM actor_kv WHERE project_id = ?1", [pid.as_str()])
                    .await?;
                tx.execute(
                    "DELETE FROM actor_alarms WHERE project_id = ?1",
                    [pid.as_str()],
                )
                .await?;
                tx.commit().await
            }
        })
        .await?;
        Ok(())
    }

    pub async fn checkpoint(&self) -> Result<()> {
        checkpoint_db(&self.db).await;
        Ok(())
    }

    pub async fn snapshot_to(&self, dest_path: &Path) -> Result<()> {
        let _snap = self.snapshot_lock.write().await;
        checkpoint_db(&self.db).await;
        copy_db_with_sidecars(&self.db_path, dest_path).await
    }
}
