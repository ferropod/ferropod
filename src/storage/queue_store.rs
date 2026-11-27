use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use tokio::sync::{mpsc, oneshot, Notify};
use turso::{transaction::TransactionBehavior, Database, Value as TursoValue};

use crate::core::model::{
    EnqueueOpts, FerroError, Job, JobStatus, QueueConfig, QueueStats, Result,
};
use crate::core::traits::QueueStore;
use crate::storage::core_store::{opt_i64, opt_text, opt_text_param};
use crate::storage::tx::{
    checkpoint_db, connect_db, copy_db_with_sidecars, ensure_column, ensure_resource_group_column,
    map_turso_err, open_turso_db, with_retry,
};

const QUEUE_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS queues (
    name TEXT PRIMARY KEY,
    project_id TEXT,
    consumer_project_id TEXT,
    max_concurrency INTEGER NOT NULL DEFAULT 4,
    rate_limit_per_sec INTEGER,
    batch_size INTEGER NOT NULL DEFAULT 20,
    lease_secs INTEGER NOT NULL DEFAULT 60,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    created_at INTEGER NOT NULL,
    resource_group TEXT,
    description TEXT,
    retry_backoff_secs INTEGER NOT NULL DEFAULT 5,
    dlq_retention_secs INTEGER,
    ephemeral INTEGER NOT NULL DEFAULT 0,
    max_pending_jobs INTEGER
);

CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    queue TEXT NOT NULL,
    payload BLOB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    priority INTEGER NOT NULL DEFAULT 0,
    run_at INTEGER NOT NULL,
    lease_until INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    dedup_key TEXT,
    last_error TEXT,
    created_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_jobs_poll
    ON jobs (queue, status, run_at, priority DESC, id);
CREATE INDEX IF NOT EXISTS idx_jobs_lease
    ON jobs (status, lease_until);
CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_dedup
    ON jobs (queue, dedup_key) WHERE dedup_key IS NOT NULL AND status != 'dead';
"#;

const SELECT_QUEUE: &str =
    "SELECT name, project_id, consumer_project_id, max_concurrency, rate_limit_per_sec, \
     batch_size, lease_secs, max_attempts, created_at, resource_group, description, \
     retry_backoff_secs, dlq_retention_secs, ephemeral, max_pending_jobs \
     FROM queues";

fn row_to_queue(row: &turso::Row) -> Result<QueueConfig> {
    Ok(QueueConfig {
        name: row.get(0).map_err(map_turso_err)?,
        project_id: opt_text(row, 1)?,
        consumer_project_id: opt_text(row, 2)?,
        max_concurrency: row.get(3).map_err(map_turso_err)?,
        rate_limit_per_sec: opt_i64(row, 4)?,
        batch_size: row.get(5).map_err(map_turso_err)?,
        lease_secs: row.get(6).map_err(map_turso_err)?,
        max_attempts: row.get(7).map_err(map_turso_err)?,
        created_at: row.get(8).map_err(map_turso_err)?,
        group: opt_text(row, 9)?,
        description: opt_text(row, 10)?,
        retry_backoff_secs: opt_i64(row, 11)?.unwrap_or(5).max(1),
        dlq_retention_secs: opt_i64(row, 12)?,
        ephemeral: opt_i64(row, 13)?.unwrap_or(0) != 0,
        max_pending_jobs: opt_i64(row, 14)?.filter(|v| *v > 0),
    })
}

const MAX_JOB_DELAY_SECS: u64 = 365 * 86_400;
const DEFAULT_EPHEMERAL_MAX_PENDING_JOBS: i64 = 10_000;
const DEFAULT_PERSISTENT_MAX_PENDING_JOBS: i64 = 100_000;
const MAX_EPHEMERAL_QUEUE_BYTES: usize = 32 * 1024 * 1024;
const MEM_JOB_ID_START: i64 = 1_000_000_000;

fn estimate_mem_job_bytes(job: &Job) -> usize {
    128usize
        .saturating_add(job.queue.len())
        .saturating_add(job.payload.len())
        .saturating_add(job.dedup_key.as_ref().map_or(0, String::len))
        .saturating_add(job.last_error.as_ref().map_or(0, String::len))
}

#[derive(Default)]
struct MemQueueState {
    /// queue_name -> (ephemeral, max_pending_jobs, default_max_attempts)
    configs: HashMap<String, (bool, Option<i64>, i32)>,
    next_id: i64,
    jobs: BTreeMap<i64, Job>,
    total_bytes: usize,
}

impl MemQueueState {
    fn recompute_total_bytes(&mut self) {
        self.total_bytes = self
            .jobs
            .values()
            .map(estimate_mem_job_bytes)
            .fold(0usize, usize::saturating_add);
    }
}

struct IngestItem {
    queue: String,
    payload: Vec<u8>,
    opts: EnqueueOpts,
    default_max_attempts: i32,
    created_ms: i64,
    reply: oneshot::Sender<Result<i64>>,
}

/// Turso MVCC queue reservoir (`queue.db`) with bounded micro-batch ingestion, in-memory ephemeral queues, and backpressure.
#[derive(Clone)]
pub struct TursoQueueStore {
    db: Database,
    db_path: PathBuf,
    ingest_tx: mpsc::Sender<IngestItem>,
    mem: Arc<StdMutex<MemQueueState>>,
    pub notify: Arc<Notify>,
}

impl TursoQueueStore {
    pub async fn open(path: &Path) -> Result<Self> {
        let db = open_turso_db(path).await?;
        let conn = connect_db(&db)?;
        conn.execute_batch(QUEUE_SCHEMA)
            .await
            .map_err(map_turso_err)?;

        ensure_resource_group_column(&conn, "queues").await?;
        for (col, def) in [
            ("description", "TEXT"),
            ("retry_backoff_secs", "INTEGER NOT NULL DEFAULT 5"),
            ("dlq_retention_secs", "INTEGER"),
            ("ephemeral", "INTEGER NOT NULL DEFAULT 0"),
            ("max_pending_jobs", "INTEGER"),
        ] {
            ensure_column(&conn, "queues", col, def).await?;
        }

        let mut mem_state = MemQueueState {
            configs: HashMap::new(),
            next_id: MEM_JOB_ID_START,
            jobs: BTreeMap::new(),
            total_bytes: 0,
        };
        if let Ok(mut rows) = conn.query(SELECT_QUEUE, ()).await {
            while let Ok(Some(row)) = rows.next().await {
                if let Ok(cfg) = row_to_queue(&row) {
                    mem_state.configs.insert(
                        cfg.name,
                        (
                            cfg.ephemeral,
                            cfg.max_pending_jobs,
                            cfg.max_attempts.max(1) as i32,
                        ),
                    );
                }
            }
        }

        let (ingest_tx, ingest_rx) = mpsc::channel::<IngestItem>(4_096);
        let notify = Arc::new(Notify::new());
        tokio::spawn(run_batch_ingestor(db.clone(), ingest_rx, notify.clone()));

        Ok(Self {
            db,
            db_path: path.to_path_buf(),
            ingest_tx,
            mem: Arc::new(StdMutex::new(mem_state)),
            notify,
        })
    }

    pub async fn checkpoint(&self) {
        checkpoint_db(&self.db).await;
    }

    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    fn is_ephemeral_queue(&self, queue: &str) -> bool {
        self.mem
            .lock()
            .ok()
            .and_then(|g| g.configs.get(queue).map(|(eph, _, _)| *eph))
            .unwrap_or(false)
    }
}

async fn run_batch_ingestor(db: Database, mut rx: mpsc::Receiver<IngestItem>, notify: Arc<Notify>) {
    const MAX_BATCH: usize = 200;
    const MAX_WAIT: Duration = Duration::from_millis(10);

    let mut batch: Vec<IngestItem> = Vec::with_capacity(MAX_BATCH);
    while let Some(first) = rx.recv().await {
        batch.push(first);
        let deadline = tokio::time::Instant::now() + MAX_WAIT;

        while batch.len() < MAX_BATCH {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Some(item)) => batch.push(item),
                Ok(None) | Err(_) => break,
            }
        }

        let results = insert_batch_with_retry(&db, &batch).await;
        let mut any_ok = false;
        match results {
            Ok(ids) => {
                for (item, id_res) in batch.drain(..).zip(ids) {
                    if id_res.is_ok() {
                        any_ok = true;
                    }
                    let _ = item.reply.send(id_res);
                }
            }
            Err(err) => {
                let msg = err.to_string();
                for item in batch.drain(..) {
                    let _ = item
                        .reply
                        .send(Err(FerroError::Internal(anyhow::anyhow!(msg.clone()))));
                }
            }
        }
        if any_ok {
            notify.notify_waiters();
        }
    }
}

async fn insert_batch_with_retry(db: &Database, batch: &[IngestItem]) -> Result<Vec<Result<i64>>> {
    with_retry(|| {
        let db = db.clone();
        async move {
            let mut conn = db.connect()?;
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            let mut out = Vec::with_capacity(batch.len());

            for item in batch {
                let delay_secs = item.opts.delay_secs.unwrap_or(0).min(MAX_JOB_DELAY_SECS) as i64;
                let run_at = item.created_ms.saturating_add(delay_secs * 1_000);
                let priority = item.opts.priority.unwrap_or(0) as i64;
                let max_attempts = item
                    .opts
                    .max_attempts
                    .unwrap_or(item.default_max_attempts)
                    .max(1) as i64;
                let dedup = item.opts.dedup_key.clone();

                let res = tx
                    .execute(
                        "INSERT INTO jobs (queue, payload, status, priority, run_at, lease_until, attempts, max_attempts, dedup_key, created_at)
                         VALUES (?1, ?2, 'pending', ?3, ?4, 0, 0, ?5, ?6, ?7)",
                        vec![
                            TursoValue::Text(item.queue.clone()),
                            TursoValue::Blob(item.payload.clone()),
                            TursoValue::Integer(priority),
                            TursoValue::Integer(run_at),
                            TursoValue::Integer(max_attempts),
                            dedup.clone().map(TursoValue::Text).unwrap_or(TursoValue::Null),
                            TursoValue::Integer(item.created_ms),
                        ],
                    )
                    .await;

                match res {
                    Ok(_) => {
                        out.push(Ok(tx.last_insert_rowid()));
                    }
                    Err(turso::Error::Constraint(_)) if dedup.is_some() => {
                        let dk = dedup.unwrap();
                        let mut existing = tx
                            .query(
                                "SELECT id FROM jobs WHERE queue = ?1 AND dedup_key = ?2 AND status != 'dead' LIMIT 1",
                                (item.queue.as_str(), dk.as_str()),
                            )
                            .await?;
                        if let Some(row) = existing.next().await? {
                            let existing_id: i64 = row.get(0)?;
                            out.push(Ok(existing_id));
                        } else {
                            out.push(Err(FerroError::Conflict("duplicate dedup_key".into())));
                        }
                    }
                    Err(e) => return Err(e),
                }
            }

            tx.commit().await?;
            Ok(out)
        }
    })
    .await
}

#[async_trait]
impl QueueStore for TursoQueueStore {
    async fn create_queue(&self, cfg: QueueConfig) -> Result<()> {
        let name_for_mem = cfg.name.clone();
        let eph = cfg.ephemeral;
        let max_pend = cfg.max_pending_jobs.filter(|v| *v > 0);
        let def_att = cfg.max_attempts.max(1) as i32;
        with_retry(|| {
            let db = self.db.clone();
            let cfg = cfg.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "INSERT INTO queues (name, project_id, consumer_project_id, max_concurrency, rate_limit_per_sec, batch_size, lease_secs, max_attempts, created_at, resource_group, description, retry_backoff_secs, dlq_retention_secs, ephemeral, max_pending_jobs)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
",
                    vec![
                        TursoValue::Text(cfg.name),
                        cfg.project_id.map(TursoValue::Text).unwrap_or(TursoValue::Null),
                        cfg.consumer_project_id.map(TursoValue::Text).unwrap_or(TursoValue::Null),
                        TursoValue::Integer(cfg.max_concurrency),
                        cfg.rate_limit_per_sec.map(TursoValue::Integer).unwrap_or(TursoValue::Null),
                        TursoValue::Integer(cfg.batch_size),
                        TursoValue::Integer(cfg.lease_secs),
                        TursoValue::Integer(cfg.max_attempts),
                        TursoValue::Integer(cfg.created_at),
                        opt_text_param(cfg.group),
                        opt_text_param(cfg.description),
                        TursoValue::Integer(cfg.retry_backoff_secs.max(1)),
                        cfg.dlq_retention_secs
                            .map(TursoValue::Integer)
                            .unwrap_or(TursoValue::Null),
                        TursoValue::Integer(if cfg.ephemeral { 1 } else { 0 }),
                        cfg.max_pending_jobs
                            .filter(|v| *v > 0)
                            .map(TursoValue::Integer)
                            .unwrap_or(TursoValue::Null),
                    ],
                )
                .await
            }
        })
        .await?;
        if let Ok(mut guard) = self.mem.lock() {
            guard.configs.insert(name_for_mem, (eph, max_pend, def_att));
        }
        Ok(())
    }

    async fn update_queue(&self, cfg: QueueConfig) -> Result<()> {
        let name_for_mem = cfg.name.clone();
        let eph = cfg.ephemeral;
        let max_pend = cfg.max_pending_jobs.filter(|v| *v > 0);
        let def_att = cfg.max_attempts.max(1) as i32;
        let affected = with_retry(|| {
            let db = self.db.clone();
            let cfg = cfg.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "UPDATE queues SET max_concurrency = ?1, rate_limit_per_sec = ?2,
                     batch_size = ?3, lease_secs = ?4, max_attempts = ?5,
                     resource_group = ?6, description = ?7, consumer_project_id = ?8,
                     retry_backoff_secs = ?9, dlq_retention_secs = ?10,
                     ephemeral = ?11, max_pending_jobs = ?12
                     WHERE name = ?13 AND project_id IS ?14",
                    vec![
                        TursoValue::Integer(cfg.max_concurrency),
                        cfg.rate_limit_per_sec
                            .map(TursoValue::Integer)
                            .unwrap_or(TursoValue::Null),
                        TursoValue::Integer(cfg.batch_size),
                        TursoValue::Integer(cfg.lease_secs),
                        TursoValue::Integer(cfg.max_attempts),
                        opt_text_param(cfg.group),
                        opt_text_param(cfg.description),
                        opt_text_param(cfg.consumer_project_id),
                        TursoValue::Integer(cfg.retry_backoff_secs.max(1)),
                        cfg.dlq_retention_secs
                            .map(TursoValue::Integer)
                            .unwrap_or(TursoValue::Null),
                        TursoValue::Integer(if cfg.ephemeral { 1 } else { 0 }),
                        cfg.max_pending_jobs
                            .filter(|v| *v > 0)
                            .map(TursoValue::Integer)
                            .unwrap_or(TursoValue::Null),
                        TursoValue::Text(cfg.name),
                        cfg.project_id
                            .map(TursoValue::Text)
                            .unwrap_or(TursoValue::Null),
                    ],
                )
                .await
            }
        })
        .await?;
        if affected == 0 {
            return Err(FerroError::NotFound(
                "queue no longer exists or ownership changed".into(),
            ));
        }
        if let Ok(mut guard) = self.mem.lock() {
            guard.configs.insert(name_for_mem, (eph, max_pend, def_att));
        }
        Ok(())
    }

    async fn get_queue(&self, name: &str) -> Result<Option<QueueConfig>> {
        let conn = connect_db(&self.db)?;
        let mut rows = conn
            .query(&format!("{SELECT_QUEUE} WHERE name = ?1 LIMIT 1"), [name])
            .await
            .map_err(map_turso_err)?;
        if let Some(row) = rows.next().await.map_err(map_turso_err)? {
            row_to_queue(&row).map(Some)
        } else {
            Ok(None)
        }
    }

    async fn list_queues(&self) -> Result<Vec<QueueConfig>> {
        let conn = connect_db(&self.db)?;
        let mut rows = conn
            .query(&format!("{SELECT_QUEUE} ORDER BY name ASC"), ())
            .await
            .map_err(map_turso_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(map_turso_err)? {
            out.push(row_to_queue(&row)?);
        }
        Ok(out)
    }

    async fn enqueue(&self, queue: &str, payload: Bytes, opts: EnqueueOpts) -> Result<i64> {
        let cfg_entry = self
            .mem
            .lock()
            .ok()
            .and_then(|g| g.configs.get(queue).copied());
        if let Some((true, max_pend, def_max_att)) = cfg_entry {
            let cap = max_pend
                .filter(|v| *v > 0)
                .unwrap_or(DEFAULT_EPHEMERAL_MAX_PENDING_JOBS) as usize;
            let now_ms = Utc::now().timestamp_millis();
            let delay_secs = opts.delay_secs.unwrap_or(0).min(MAX_JOB_DELAY_SECS) as i64;
            let run_at = now_ms.saturating_add(delay_secs * 1_000);
            let priority = opts.priority.unwrap_or(0);
            let max_attempts = opts.max_attempts.unwrap_or(def_max_att).max(1);
            let id = {
                let mut guard = self.mem.lock().map_err(|_| {
                    FerroError::Internal(anyhow::anyhow!("ephemeral queue lock poisoned"))
                })?;
                if let Some(ref dk) = opts.dedup_key {
                    if let Some(existing) = guard.jobs.values().find(|j| {
                        j.queue == queue
                            && j.status != JobStatus::Dead
                            && j.dedup_key.as_deref() == Some(dk.as_str())
                    }) {
                        return Ok(existing.id);
                    }
                }
                // Count all retained jobs for this ephemeral queue (including Dead/DLQ jobs)
                // and cap aggregate RAM usage across all ephemeral queues at 32 MiB.
                let total_in_queue = guard.jobs.values().filter(|j| j.queue == queue).count();
                if total_in_queue >= cap {
                    return Err(FerroError::RateLimited(format!(
                        "ephemeral queue '{queue}' reached max_pending_jobs limit ({cap})"
                    )));
                }
                let id = guard.next_id;
                let job = Job {
                    id,
                    queue: queue.to_string(),
                    payload: payload.to_vec(),
                    status: JobStatus::Pending,
                    priority,
                    run_at,
                    lease_until: 0,
                    attempts: 0,
                    max_attempts,
                    dedup_key: opts.dedup_key,
                    last_error: None,
                    created_at: now_ms,
                };
                let job_bytes = estimate_mem_job_bytes(&job);
                if guard.total_bytes.saturating_add(job_bytes) > MAX_EPHEMERAL_QUEUE_BYTES {
                    return Err(FerroError::RateLimited(
                        "ephemeral queue memory budget (32 MiB) exceeded".into(),
                    ));
                }
                guard.next_id += 1;
                guard.total_bytes = guard.total_bytes.saturating_add(job_bytes);
                guard.jobs.insert(id, job);
                id
            };
            self.notify.notify_waiters();
            return Ok(id);
        }

        let def_max_attempts = cfg_entry.map(|(_, _, d)| d).unwrap_or(5);
        if let Some((false, max_pend, _)) = cfg_entry {
            let cap = max_pend
                .filter(|v| *v > 0)
                .unwrap_or(DEFAULT_PERSISTENT_MAX_PENDING_JOBS);
            let st = self.stats(queue).await?;
            if st.pending.saturating_add(st.running) >= cap {
                return Err(FerroError::RateLimited(format!(
                    "queue '{queue}' reached max_pending_jobs limit ({cap})"
                )));
            }
        }

        let (tx, rx) = oneshot::channel();
        let item = IngestItem {
            queue: queue.to_string(),
            payload: payload.to_vec(),
            opts,
            default_max_attempts: def_max_attempts,
            created_ms: Utc::now().timestamp_millis(),
            reply: tx,
        };
        self.ingest_tx.try_send(item).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => {
                FerroError::RateLimited("queue ingestion buffer is full".into())
            }
            mpsc::error::TrySendError::Closed(_) => {
                FerroError::Internal(anyhow::anyhow!("queue batch ingestor closed"))
            }
        })?;
        rx.await
            .map_err(|_| FerroError::Internal(anyhow::anyhow!("queue ingest reply dropped")))?
    }

    async fn claim_batch(&self, queue: &str, limit: usize, lease_secs: i64) -> Result<Vec<Job>> {
        let now_ms = Utc::now().timestamp_millis();
        let lease_until = now_ms + lease_secs * 1_000;
        let mut mem_claimed = Vec::new();
        let is_eph = {
            let mut guard = self.mem.lock().map_err(|_| {
                FerroError::Internal(anyhow::anyhow!("ephemeral queue lock poisoned"))
            })?;
            let is_eph = guard
                .configs
                .get(queue)
                .map(|(eph, _, _)| *eph)
                .unwrap_or(false);
            let mut candidate_ids: Vec<(i32, i64, i64)> = guard
                .jobs
                .values()
                .filter(|j| {
                    j.queue == queue && j.status == JobStatus::Pending && j.run_at <= now_ms
                })
                .map(|j| (j.priority, j.run_at, j.id))
                .collect();
            candidate_ids.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));
            for (_, _, id) in candidate_ids.into_iter().take(limit) {
                if let Some(job) = guard.jobs.get_mut(&id) {
                    job.status = JobStatus::Running;
                    job.attempts += 1;
                    job.lease_until = lease_until;
                    mem_claimed.push(job.clone());
                }
            }
            is_eph
        };
        if is_eph || mem_claimed.len() >= limit {
            return Ok(mem_claimed);
        }

        let rem = limit - mem_claimed.len();
        let q = queue.to_string();
        let mut db_claimed = with_retry(|| {
            let db = self.db.clone();
            let q = q.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                let mut rows = tx
                    .query(
                        "SELECT id, queue, payload, status, priority, run_at, lease_until, attempts, max_attempts, dedup_key, last_error, created_at
                         FROM jobs
                         WHERE queue = ?1 AND status = 'pending' AND run_at <= ?2
                         ORDER BY priority DESC, run_at ASC, id ASC
                         LIMIT ?3",
                        (q.as_str(), now_ms, rem as i64),
                    )
                    .await?;

                let mut jobs = Vec::new();
                while let Some(row) = rows.next().await? {
                    let mut job = row_to_job_turso(&row)?;
                    job.status = JobStatus::Running;
                    job.attempts += 1;
                    job.lease_until = lease_until;
                    jobs.push(job);
                }
                drop(rows);

                let mut claimed = Vec::with_capacity(jobs.len());
                for job in jobs {
                    let affected = tx
                        .execute(
                            "UPDATE jobs SET status = 'running', attempts = attempts + 1, lease_until = ?1
                             WHERE id = ?2 AND status = 'pending'",
                            (lease_until, job.id),
                        )
                        .await?;
                    if affected == 1 {
                        claimed.push(job);
                    }
                }
                tx.commit().await?;
                Ok(claimed)
            }
        })
        .await?;
        mem_claimed.append(&mut db_claimed);
        Ok(mem_claimed)
    }

    async fn ack_batch(&self, job_ids: &[i64]) -> Result<()> {
        if job_ids.is_empty() {
            return Ok(());
        }
        let mut db_ids = Vec::new();
        if let Ok(mut guard) = self.mem.lock() {
            for &id in job_ids {
                if let Some(removed) = guard.jobs.remove(&id) {
                    guard.total_bytes = guard
                        .total_bytes
                        .saturating_sub(estimate_mem_job_bytes(&removed));
                } else if id < MEM_JOB_ID_START {
                    db_ids.push(id);
                }
            }
        } else {
            db_ids.extend_from_slice(job_ids);
        }
        if db_ids.is_empty() {
            return Ok(());
        }
        with_retry(|| {
            let db = self.db.clone();
            let ids = db_ids.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                for id in ids {
                    tx.execute("DELETE FROM jobs WHERE id = ?1", [id]).await?;
                }
                tx.commit().await
            }
        })
        .await
    }

    async fn nack(
        &self,
        job_id: i64,
        retry_after_secs: u64,
        err: &str,
    ) -> Result<Option<JobStatus>> {
        let now_ms = Utc::now().timestamp_millis();
        let bounded_secs = retry_after_secs.min(MAX_JOB_DELAY_SECS) as i64;
        let next_run_at = now_ms.saturating_add(bounded_secs * 1_000);
        if let Ok(mut guard) = self.mem.lock() {
            if let Some(job) = guard.jobs.get_mut(&job_id) {
                let prev_err_len = job.last_error.as_ref().map_or(0, String::len);
                let bounded_err: String = err.chars().take(4096).collect();
                let new_err_len = bounded_err.len();
                job.lease_until = 0;
                job.last_error = Some(bounded_err);
                let next_st = if job.attempts >= job.max_attempts {
                    job.status = JobStatus::Dead;
                    JobStatus::Dead
                } else {
                    job.status = JobStatus::Pending;
                    job.run_at = next_run_at;
                    JobStatus::Pending
                };
                guard.total_bytes = guard
                    .total_bytes
                    .saturating_sub(prev_err_len)
                    .saturating_add(new_err_len);
                return Ok(Some(next_st));
            }
            if job_id >= MEM_JOB_ID_START {
                return Ok(None);
            }
        }
        let err_s = err.to_string();
        with_retry(|| {
            let db = self.db.clone();
            let err_s = err_s.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                let mut rows = tx
                    .query(
                        "SELECT attempts, max_attempts FROM jobs WHERE id = ?1",
                        [job_id],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    tx.commit().await?;
                    return Ok(None);
                };
                let attempts: i64 = row.get(0)?;
                let max_attempts: i64 = row.get(1)?;
                drop(rows);

                let next_status = if attempts >= max_attempts {
                    tx.execute(
                        "UPDATE jobs SET status = 'dead', lease_until = 0, last_error = ?1 WHERE id = ?2",
                        (err_s, job_id),
                    )
                    .await?;
                    JobStatus::Dead
                } else {
                    tx.execute(
                        "UPDATE jobs SET status = 'pending', run_at = ?1, lease_until = 0, last_error = ?2 WHERE id = ?3",
                        (next_run_at, err_s, job_id),
                    )
                    .await?;
                    JobStatus::Pending
                };
                tx.commit().await?;
                Ok(Some(next_status))
            }
        })
        .await
    }

    async fn mark_dead(&self, job_id: i64, err: &str) -> Result<()> {
        if let Ok(mut guard) = self.mem.lock() {
            if let Some(job) = guard.jobs.get_mut(&job_id) {
                let prev_err_len = job.last_error.as_ref().map_or(0, String::len);
                let bounded_err: String = err.chars().take(4096).collect();
                let new_err_len = bounded_err.len();
                job.status = JobStatus::Dead;
                job.lease_until = 0;
                job.last_error = Some(bounded_err);
                guard.total_bytes = guard
                    .total_bytes
                    .saturating_sub(prev_err_len)
                    .saturating_add(new_err_len);
                return Ok(());
            }
            if job_id >= MEM_JOB_ID_START {
                return Ok(());
            }
        }
        let err_s = err.to_string();
        with_retry(|| {
            let db = self.db.clone();
            let err_s = err_s.clone();
            async move {
                let conn = db.connect()?;
                conn.execute(
                    "UPDATE jobs SET status = 'dead', lease_until = 0, last_error = ?1 WHERE id = ?2",
                    (err_s, job_id),
                )
                .await
            }
        })
        .await?;
        Ok(())
    }

    async fn reap_expired(&self) -> Result<u64> {
        let now_ms = Utc::now().timestamp_millis();
        let mut mem_reaped = 0u64;
        if let Ok(mut guard) = self.mem.lock() {
            for job in guard.jobs.values_mut() {
                if job.status == JobStatus::Running && job.lease_until < now_ms {
                    job.lease_until = 0;
                    job.last_error = Some("lease expired".to_string());
                    if job.attempts >= job.max_attempts {
                        job.status = JobStatus::Dead;
                    } else {
                        job.status = JobStatus::Pending;
                        job.run_at = now_ms;
                    }
                    mem_reaped += 1;
                }
            }
            if mem_reaped > 0 {
                guard.recompute_total_bytes();
            }
        }
        let db_reaped = with_retry(|| {
            let db = self.db.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                let mut rows = tx
                    .query(
                        "SELECT id, attempts, max_attempts FROM jobs WHERE status = 'running' AND lease_until < ?1 LIMIT 500",
                        [now_ms],
                    )
                    .await?;
                let mut expired = Vec::new();
                while let Some(row) = rows.next().await? {
                    let id: i64 = row.get(0)?;
                    let attempts: i64 = row.get(1)?;
                    let max_attempts: i64 = row.get(2)?;
                    expired.push((id, attempts >= max_attempts));
                }
                drop(rows);

                let mut count = 0u64;
                for (id, dead) in expired {
                    if dead {
                        count += tx
                            .execute(
                                "UPDATE jobs SET status = 'dead', lease_until = 0, last_error = 'lease expired' WHERE id = ?1",
                                [id],
                            )
                            .await?;
                    } else {
                        count += tx
                            .execute(
                                "UPDATE jobs SET status = 'pending', run_at = ?1, lease_until = 0, last_error = 'lease expired' WHERE id = ?2",
                                (now_ms, id),
                            )
                            .await?;
                    }
                }
                tx.commit().await?;
                Ok(count)
            }
        })
        .await?;
        Ok(mem_reaped + db_reaped)
    }

    async fn inspect(&self, queue: &str, status: JobStatus, limit: usize) -> Result<Vec<Job>> {
        let cap = limit.min(500);
        let mut out = Vec::new();
        let is_eph = {
            if let Ok(guard) = self.mem.lock() {
                for job in guard.jobs.values() {
                    if job.queue == queue && job.status == status {
                        out.push(job.clone());
                        if out.len() >= cap {
                            break;
                        }
                    }
                }
                guard
                    .configs
                    .get(queue)
                    .map(|(eph, _, _)| *eph)
                    .unwrap_or(false)
            } else {
                false
            }
        };
        if is_eph || out.len() >= cap {
            return Ok(out);
        }
        let rem = cap - out.len();
        let conn = connect_db(&self.db)?;
        let mut rows = conn
            .query(
                "SELECT id, queue, payload, status, priority, run_at, lease_until, attempts, max_attempts, dedup_key, last_error, created_at
                 FROM jobs WHERE queue = ?1 AND status = ?2 ORDER BY id ASC LIMIT ?3",
                (queue, status.as_str(), rem as i64),
            )
            .await
            .map_err(map_turso_err)?;
        while let Some(row) = rows.next().await.map_err(map_turso_err)? {
            out.push(row_to_job(&row)?);
        }
        Ok(out)
    }

    async fn dlq_replay(&self, queue: &str, job_ids: Option<&[i64]>) -> Result<u64> {
        let now_ms = Utc::now().timestamp_millis();
        let mut mem_replayed = 0u64;
        if let Ok(mut guard) = self.mem.lock() {
            for job in guard.jobs.values_mut() {
                if job.queue == queue
                    && job.status == JobStatus::Dead
                    && job_ids.map(|ids| ids.contains(&job.id)).unwrap_or(true)
                {
                    job.status = JobStatus::Pending;
                    job.attempts = 0;
                    job.run_at = now_ms;
                    job.lease_until = 0;
                    mem_replayed += 1;
                }
            }
        }
        if mem_replayed > 0 {
            self.notify.notify_waiters();
        }
        if self.is_ephemeral_queue(queue) {
            return Ok(mem_replayed);
        }
        let q = queue.to_string();
        let ids_owned = job_ids.map(|s| s.to_vec());
        let db_replayed = with_retry(|| {
            let db = self.db.clone();
            let q = q.clone();
            let ids_owned = ids_owned.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                let mut updated = 0u64;
                match ids_owned {
                    Some(ids) => {
                        for id in ids {
                            updated += tx
                                .execute(
                                    "UPDATE jobs SET status = 'pending', attempts = 0, run_at = ?1, lease_until = 0 WHERE queue = ?2 AND id = ?3 AND status = 'dead'",
                                    (now_ms, q.as_str(), id),
                                )
                                .await?;
                        }
                    }
                    None => {
                        updated += tx
                            .execute(
                                "UPDATE jobs SET status = 'pending', attempts = 0, run_at = ?1, lease_until = 0 WHERE queue = ?2 AND status = 'dead'",
                                (now_ms, q.as_str()),
                            )
                            .await?;
                    }
                }
                tx.commit().await?;
                Ok(updated)
            }
        })
        .await?;
        Ok(mem_replayed + db_replayed)
    }

    async fn purge(&self, queue: &str) -> Result<u64> {
        let mut mem_purged = 0u64;
        if let Ok(mut guard) = self.mem.lock() {
            let ids: Vec<i64> = guard
                .jobs
                .iter()
                .filter(|(_, j)| j.queue == queue)
                .map(|(&id, _)| id)
                .collect();
            mem_purged = ids.len() as u64;
            for id in ids {
                if let Some(removed) = guard.jobs.remove(&id) {
                    guard.total_bytes = guard
                        .total_bytes
                        .saturating_sub(estimate_mem_job_bytes(&removed));
                }
            }
        }
        if self.is_ephemeral_queue(queue) {
            return Ok(mem_purged);
        }
        let q = queue.to_string();
        let db_purged = with_retry(|| {
            let db = self.db.clone();
            let q = q.clone();
            async move {
                let conn = db.connect()?;
                conn.execute("DELETE FROM jobs WHERE queue = ?1", [q]).await
            }
        })
        .await?;
        Ok(mem_purged + db_purged)
    }

    async fn delete_queue(&self, name: &str) -> Result<()> {
        if let Ok(mut guard) = self.mem.lock() {
            guard.configs.remove(name);
            guard.jobs.retain(|_, j| j.queue != name);
            guard.recompute_total_bytes();
        }
        let q = name.to_string();
        with_retry(|| {
            let db = self.db.clone();
            let q = q.clone();
            async move {
                let conn = db.connect()?;
                conn.execute("DELETE FROM jobs WHERE queue = ?1", [q.clone()])
                    .await?;
                conn.execute("DELETE FROM queues WHERE name = ?1", [q])
                    .await
            }
        })
        .await?;
        Ok(())
    }

    async fn cleanup_expired_batch(
        &self,
        pending_max_age_secs: i64,
        dlq_max_age_secs: i64,
        batch_limit: usize,
    ) -> Result<u64> {
        let now_ms = Utc::now().timestamp_millis();
        let pending_cutoff = now_ms - pending_max_age_secs * 1_000;
        let dlq_cutoff = now_ms - dlq_max_age_secs * 1_000;
        let mut mem_deleted = 0u64;
        if let Ok(mut guard) = self.mem.lock() {
            let before = guard.jobs.len();
            guard.jobs.retain(|_, j| {
                !((j.status == JobStatus::Pending && j.created_at < pending_cutoff)
                    || (j.status == JobStatus::Dead && j.created_at < dlq_cutoff))
            });
            mem_deleted = (before - guard.jobs.len()) as u64;
            if mem_deleted > 0 {
                guard.recompute_total_bytes();
            }
        }
        let db_deleted = with_retry(|| {
            let db = self.db.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                let mut rows = tx
                    .query(
                        "SELECT id FROM jobs
                         WHERE (status = 'pending' AND created_at < ?1)
                            OR (status = 'dead' AND created_at < ?2)
                         LIMIT ?3",
                        (pending_cutoff, dlq_cutoff, batch_limit as i64),
                    )
                    .await?;
                let mut ids = Vec::new();
                while let Some(row) = rows.next().await? {
                    ids.push(row.get::<i64>(0)?);
                }
                drop(rows);

                let mut deleted = 0u64;
                for id in ids {
                    deleted += tx.execute("DELETE FROM jobs WHERE id = ?1", [id]).await?;
                }
                tx.commit().await?;
                Ok(deleted)
            }
        })
        .await?;
        Ok(mem_deleted + db_deleted)
    }

    async fn stats(&self, queue: &str) -> Result<QueueStats> {
        let mut stats = QueueStats {
            queue: queue.to_string(),
            ..Default::default()
        };
        let is_eph = {
            if let Ok(guard) = self.mem.lock() {
                for job in guard.jobs.values() {
                    if job.queue == queue {
                        match job.status {
                            JobStatus::Pending => stats.pending += 1,
                            JobStatus::Running => stats.running += 1,
                            JobStatus::Dead => stats.dead += 1,
                        }
                    }
                }
                guard
                    .configs
                    .get(queue)
                    .map(|(eph, _, _)| *eph)
                    .unwrap_or(false)
            } else {
                false
            }
        };
        if is_eph {
            return Ok(stats);
        }
        let conn = connect_db(&self.db)?;
        let mut rows = conn
            .query(
                "SELECT status, COUNT(*) FROM jobs WHERE queue = ?1 GROUP BY status",
                [queue],
            )
            .await
            .map_err(map_turso_err)?;
        while let Some(row) = rows.next().await.map_err(map_turso_err)? {
            let st: String = row.get(0).map_err(map_turso_err)?;
            let cnt: i64 = row.get(1).map_err(map_turso_err)?;
            match st.as_str() {
                "pending" => stats.pending += cnt,
                "running" => stats.running += cnt,
                "dead" => stats.dead += cnt,
                _ => {}
            }
        }
        Ok(stats)
    }

    async fn checkpoint(&self) -> Result<()> {
        checkpoint_db(&self.db).await;
        Ok(())
    }

    async fn snapshot_to(&self, dest_path: &Path) -> Result<()> {
        checkpoint_db(&self.db).await;
        copy_db_with_sidecars(&self.db_path, dest_path).await
    }
}

fn row_to_job_turso(row: &turso::Row) -> turso::Result<Job> {
    let status_s: String = row.get(3)?;
    let status = match status_s.as_str() {
        "pending" => JobStatus::Pending,
        "running" => JobStatus::Running,
        _ => JobStatus::Dead,
    };
    let dedup_key = match row.get_value(9)? {
        TursoValue::Null => None,
        TursoValue::Text(s) => Some(s),
        _ => None,
    };
    let last_error = match row.get_value(10)? {
        TursoValue::Null => None,
        TursoValue::Text(s) => Some(s),
        _ => None,
    };
    Ok(Job {
        id: row.get(0)?,
        queue: row.get(1)?,
        payload: row.get(2)?,
        status,
        priority: row.get::<i64>(4)? as i32,
        run_at: row.get(5)?,
        lease_until: row.get(6)?,
        attempts: row.get::<i64>(7)? as i32,
        max_attempts: row.get::<i64>(8)? as i32,
        dedup_key,
        last_error,
        created_at: row.get(11)?,
    })
}

fn row_to_job(row: &turso::Row) -> Result<Job> {
    row_to_job_turso(row).map_err(map_turso_err)
}
