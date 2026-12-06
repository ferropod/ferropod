use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use tokio::sync::{mpsc, oneshot, Notify, RwLock};
use turso::{transaction::TransactionBehavior, Database, Value as TursoValue};

use crate::core::model::{
    EnqueueOpts, FerroError, Job, JobStatus, QueueConfig, QueueConsumerGroup, QueueStats, Result,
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

CREATE TABLE IF NOT EXISTS queue_consumer_groups (
    queue TEXT NOT NULL,
    name TEXT NOT NULL,
    consumer_project_id TEXT,
    max_concurrency INTEGER,
    batch_size INTEGER,
    lease_secs INTEGER,
    max_attempts INTEGER,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (queue, name)
);

CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    queue TEXT NOT NULL,
    consumer_group TEXT NOT NULL DEFAULT '',
    ordering_key TEXT,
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
CREATE INDEX IF NOT EXISTS idx_jobs_poll_prio
    ON jobs (queue, status, priority DESC, run_at, id);
CREATE INDEX IF NOT EXISTS idx_jobs_lease
    ON jobs (status, lease_until);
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
const MEM_JOB_ID_START: i64 = 1_000_000_000_000;

fn estimate_mem_job_bytes(job: &Job) -> usize {
    128usize
        .saturating_add(job.queue.len())
        .saturating_add(job.consumer_group.len())
        .saturating_add(job.ordering_key.as_ref().map_or(0, String::len))
        .saturating_add(job.payload.len())
        .saturating_add(job.dedup_key.as_ref().map_or(0, String::len))
        .saturating_add(job.last_error.as_ref().map_or(0, String::len))
}

#[derive(Default)]
struct MemQueueState {
    /// queue_name -> (ephemeral, max_pending_jobs, default_max_attempts, dlq_retention_secs)
    configs: HashMap<String, (bool, Option<i64>, i32, Option<i64>)>,
    /// queue_name -> registered consumer groups (sorted by name)
    groups: HashMap<String, Vec<QueueConsumerGroup>>,
    /// Persistent queue_name -> pending + running count (updated on mutations & open)
    pending_running_count: HashMap<String, i64>,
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

    fn adjust_persistent_count(&mut self, queue: &str, delta: i64) {
        let entry = self
            .pending_running_count
            .entry(queue.to_string())
            .or_insert(0);
        if delta >= 0 {
            *entry = entry.saturating_add(delta);
        } else {
            *entry = entry.saturating_sub(delta.unsigned_abs() as i64).max(0);
        }
    }
}

struct IngestItem {
    queue: String,
    payload: Vec<u8>,
    opts: EnqueueOpts,
    targets: Vec<(String, i32)>,
    created_ms: i64,
    reserved_count: i64,
    reply: oneshot::Sender<Result<i64>>,
}

enum IngestCmd {
    Enqueue(IngestItem),
    Flush(oneshot::Sender<()>),
}

/// Turso MVCC queue reservoir (`queue.db`) with bounded micro-batch ingestion, in-memory ephemeral queues, and backpressure.
#[derive(Clone)]
pub struct TursoQueueStore {
    db: Database,
    db_path: PathBuf,
    ingest_tx: mpsc::Sender<IngestCmd>,
    mem: Arc<StdMutex<MemQueueState>>,
    snapshot_lock: Arc<RwLock<()>>,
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
        ensure_column(&conn, "jobs", "consumer_group", "TEXT NOT NULL DEFAULT ''").await?;
        ensure_column(&conn, "jobs", "ordering_key", "TEXT").await?;

        let mut idx_rows = conn
            .query(
                "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_jobs_dedup' LIMIT 1",
                (),
            )
            .await
            .map_err(map_turso_err)?;
        let needs_dedup_rebuild = match idx_rows.next().await.map_err(map_turso_err)? {
            Some(row) => {
                let sql = opt_text(&row, 0)?.unwrap_or_default();
                !sql.contains("consumer_group")
            }
            None => true,
        };
        drop(idx_rows);
        if needs_dedup_rebuild {
            conn.execute("DROP INDEX IF EXISTS idx_jobs_dedup", ())
                .await
                .map_err(map_turso_err)?;
        }
        conn.execute_batch(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_dedup
                 ON jobs (queue, consumer_group, dedup_key) WHERE dedup_key IS NOT NULL AND status != 'dead';
             CREATE INDEX IF NOT EXISTS idx_jobs_group_poll
                 ON jobs (queue, consumer_group, status, priority DESC, run_at, id);
             CREATE INDEX IF NOT EXISTS idx_jobs_ordering
                 ON jobs (queue, consumer_group, status, ordering_key, id);",
        )
        .await
        .map_err(map_turso_err)?;

        let mut mem_state = MemQueueState {
            configs: HashMap::new(),
            groups: HashMap::new(),
            pending_running_count: HashMap::new(),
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
                            cfg.dlq_retention_secs.filter(|v| *v > 0),
                        ),
                    );
                }
            }
        }
        if let Ok(mut rows) = conn
            .query(
                "SELECT queue, name, consumer_project_id, max_concurrency, batch_size, lease_secs, max_attempts, created_at
                 FROM queue_consumer_groups ORDER BY queue ASC, name ASC",
                (),
            )
            .await
        {
            while let Ok(Some(row)) = rows.next().await {
                if let Ok(grp) = row_to_consumer_group(&row) {
                    mem_state
                        .groups
                        .entry(grp.queue.clone())
                        .or_default()
                        .push(grp);
                }
            }
        }
        if let Ok(mut rows) = conn
            .query(
                "SELECT queue, COUNT(*) FROM jobs WHERE status IN ('pending', 'running') GROUP BY queue",
                (),
            )
            .await
        {
            while let Ok(Some(row)) = rows.next().await {
                if let (Ok(q), Ok(cnt)) = (row.get::<String>(0), row.get::<i64>(1)) {
                    mem_state.pending_running_count.insert(q, cnt);
                }
            }
        }

        let (ingest_tx, ingest_rx) = mpsc::channel::<IngestCmd>(4_096);
        let mem = Arc::new(StdMutex::new(mem_state));
        let snapshot_lock = Arc::new(RwLock::new(()));
        let notify = Arc::new(Notify::new());
        tokio::spawn(run_batch_ingestor(
            db.clone(),
            ingest_rx,
            mem.clone(),
            snapshot_lock.clone(),
            notify.clone(),
        ));

        Ok(Self {
            db,
            db_path: path.to_path_buf(),
            ingest_tx,
            mem,
            snapshot_lock,
            notify,
        })
    }

    async fn flush_ingest(&self) {
        let (tx, rx) = oneshot::channel();
        if self.ingest_tx.send(IngestCmd::Flush(tx)).await.is_ok() {
            let _ = rx.await;
        }
    }

    pub async fn checkpoint(&self) {
        self.flush_ingest().await;
        checkpoint_db(&self.db).await;
    }

    fn is_ephemeral_queue(&self, queue: &str) -> bool {
        self.mem
            .lock()
            .ok()
            .and_then(|g| g.configs.get(queue).map(|(eph, _, _, _)| *eph))
            .unwrap_or(false)
    }

    async fn ack_batch_inner(&self, job_ids: &[(i64, Option<i32>)]) -> Result<()> {
        if job_ids.is_empty() {
            return Ok(());
        }
        let mut db_ids = Vec::new();
        if let Ok(mut guard) = self.mem.lock() {
            for &(id, expected_attempts) in job_ids {
                if let Some(job) = guard.jobs.get(&id) {
                    if job.status == JobStatus::Running
                        && expected_attempts.is_none_or(|exp| job.attempts == exp)
                    {
                        let removed = guard.jobs.remove(&id).unwrap();
                        guard.total_bytes = guard
                            .total_bytes
                            .saturating_sub(estimate_mem_job_bytes(&removed));
                    }
                } else if id < MEM_JOB_ID_START {
                    db_ids.push((id, expected_attempts));
                }
            }
        } else {
            db_ids.extend_from_slice(job_ids);
        }
        if db_ids.is_empty() {
            return Ok(());
        }
        let _snap = self.snapshot_lock.read().await;
        let decremented = with_retry(|| {
            let db = self.db.clone();
            let ids = db_ids.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                let mut removed_queues: Vec<String> = Vec::new();
                for (id, expected_attempts) in ids {
                    let mut rows = tx
                        .query(
                            "SELECT queue, status, attempts FROM jobs WHERE id = ?1",
                            [id],
                        )
                        .await?;
                    let Some(row) = rows.next().await? else {
                        continue;
                    };
                    let queue: String = row.get(0)?;
                    let status: String = row.get(1)?;
                    let attempts: i64 = row.get(2)?;
                    drop(rows);
                    if status != "running"
                        || expected_attempts.is_some_and(|exp| attempts != exp as i64)
                    {
                        continue;
                    }
                    let affected = match expected_attempts {
                        Some(exp) => {
                            tx.execute(
                                "DELETE FROM jobs WHERE id = ?1 AND status = 'running' AND attempts = ?2",
                                (id, exp as i64),
                            )
                            .await?
                        }
                        None => {
                            tx.execute(
                                "DELETE FROM jobs WHERE id = ?1 AND status = 'running'",
                                [id],
                            )
                            .await?
                        }
                    };
                    if affected > 0 {
                        removed_queues.push(queue);
                    }
                }
                tx.commit().await?;
                Ok(removed_queues)
            }
        })
        .await?;
        if !decremented.is_empty() {
            if let Ok(mut guard) = self.mem.lock() {
                for q in decremented {
                    guard.adjust_persistent_count(&q, -1);
                }
            }
        }
        Ok(())
    }

    async fn nack_inner(
        &self,
        job_id: i64,
        expected_attempts: Option<i32>,
        retry_after_secs: u64,
        err: &str,
    ) -> Result<Option<JobStatus>> {
        let now_ms = Utc::now().timestamp_millis();
        let bounded_secs = retry_after_secs.min(MAX_JOB_DELAY_SECS) as i64;
        let next_run_at = now_ms.saturating_add(bounded_secs * 1_000);
        let bounded_err: String = err.chars().take(4096).collect();
        if let Ok(mut guard) = self.mem.lock() {
            if let Some(job) = guard.jobs.get_mut(&job_id) {
                if job.status != JobStatus::Running
                    || expected_attempts.is_some_and(|exp| job.attempts != exp)
                {
                    return Ok(None);
                }
                let prev_err_len = job.last_error.as_ref().map_or(0, String::len);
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
        let _snap = self.snapshot_lock.read().await;
        let (res, dead_queue) = with_retry(|| {
            let db = self.db.clone();
            let err_s = bounded_err.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                let mut rows = tx
                    .query(
                        "SELECT queue, status, attempts, max_attempts FROM jobs WHERE id = ?1",
                        [job_id],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    tx.commit().await?;
                    return Ok((None, None));
                };
                let queue: String = row.get(0)?;
                let status: String = row.get(1)?;
                let attempts: i64 = row.get(2)?;
                let max_attempts: i64 = row.get(3)?;
                drop(rows);
                if status != "running"
                    || expected_attempts.is_some_and(|exp| attempts != exp as i64)
                {
                    tx.commit().await?;
                    return Ok((None, None));
                }

                let (next_status, dead_q) = if attempts >= max_attempts {
                    let affected = match expected_attempts {
                        Some(exp) => {
                            tx.execute(
                                "UPDATE jobs SET status = 'dead', lease_until = 0, last_error = ?1 WHERE id = ?2 AND status = 'running' AND attempts = ?3",
                                (err_s, job_id, exp as i64),
                            )
                            .await?
                        }
                        None => {
                            tx.execute(
                                "UPDATE jobs SET status = 'dead', lease_until = 0, last_error = ?1 WHERE id = ?2 AND status = 'running'",
                                (err_s, job_id),
                            )
                            .await?
                        }
                    };
                    if affected == 0 {
                        tx.commit().await?;
                        return Ok((None, None));
                    }
                    (Some(JobStatus::Dead), Some(queue))
                } else {
                    let affected = match expected_attempts {
                        Some(exp) => {
                            tx.execute(
                                "UPDATE jobs SET status = 'pending', run_at = ?1, lease_until = 0, last_error = ?2 WHERE id = ?3 AND status = 'running' AND attempts = ?4",
                                (next_run_at, err_s, job_id, exp as i64),
                            )
                            .await?
                        }
                        None => {
                            tx.execute(
                                "UPDATE jobs SET status = 'pending', run_at = ?1, lease_until = 0, last_error = ?2 WHERE id = ?3 AND status = 'running'",
                                (next_run_at, err_s, job_id),
                            )
                            .await?
                        }
                    };
                    if affected == 0 {
                        tx.commit().await?;
                        return Ok((None, None));
                    }
                    (Some(JobStatus::Pending), None)
                };
                tx.commit().await?;
                Ok((next_status, dead_q))
            }
        })
        .await?;
        if let Some(q) = dead_queue {
            if let Ok(mut guard) = self.mem.lock() {
                guard.adjust_persistent_count(&q, -1);
            }
        }
        Ok(res)
    }

    async fn mark_dead_inner(
        &self,
        job_id: i64,
        expected_attempts: Option<i32>,
        err: &str,
    ) -> Result<()> {
        let bounded_err: String = err.chars().take(4096).collect();
        if let Ok(mut guard) = self.mem.lock() {
            if let Some(job) = guard.jobs.get_mut(&job_id) {
                if job.status != JobStatus::Running
                    || expected_attempts.is_some_and(|exp| job.attempts != exp)
                {
                    return Ok(());
                }
                let prev_err_len = job.last_error.as_ref().map_or(0, String::len);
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
        let _snap = self.snapshot_lock.read().await;
        let dead_queue = with_retry(|| {
            let db = self.db.clone();
            let err_s = bounded_err.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                let mut rows = tx
                    .query(
                        "SELECT queue, status, attempts FROM jobs WHERE id = ?1",
                        [job_id],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    tx.commit().await?;
                    return Ok(None);
                };
                let queue: String = row.get(0)?;
                let status: String = row.get(1)?;
                let attempts: i64 = row.get(2)?;
                drop(rows);
                if status != "running"
                    || expected_attempts.is_some_and(|exp| attempts != exp as i64)
                {
                    tx.commit().await?;
                    return Ok(None);
                }
                let affected = match expected_attempts {
                    Some(exp) => {
                        tx.execute(
                            "UPDATE jobs SET status = 'dead', lease_until = 0, last_error = ?1 WHERE id = ?2 AND status = 'running' AND attempts = ?3",
                            (err_s, job_id, exp as i64),
                        )
                        .await?
                    }
                    None => {
                        tx.execute(
                            "UPDATE jobs SET status = 'dead', lease_until = 0, last_error = ?1 WHERE id = ?2 AND status = 'running'",
                            (err_s, job_id),
                        )
                        .await?
                    }
                };
                tx.commit().await?;
                Ok(if affected > 0 { Some(queue) } else { None })
            }
        })
        .await?;
        if let Some(q) = dead_queue {
            if let Ok(mut guard) = self.mem.lock() {
                guard.adjust_persistent_count(&q, -1);
            }
        }
        Ok(())
    }
}

async fn run_batch_ingestor(
    db: Database,
    mut rx: mpsc::Receiver<IngestCmd>,
    mem: Arc<StdMutex<MemQueueState>>,
    snapshot_lock: Arc<RwLock<()>>,
    notify: Arc<Notify>,
) {
    const MAX_BATCH: usize = 200;
    const MAX_WAIT: Duration = Duration::from_millis(10);

    let mut batch: Vec<IngestItem> = Vec::with_capacity(MAX_BATCH);
    let mut flushes: Vec<oneshot::Sender<()>> = Vec::new();
    while let Some(first) = rx.recv().await {
        match first {
            IngestCmd::Enqueue(item) => batch.push(item),
            IngestCmd::Flush(tx) => {
                let _ = tx.send(());
                continue;
            }
        }
        let deadline = tokio::time::Instant::now() + MAX_WAIT;

        while batch.len() < MAX_BATCH {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Some(IngestCmd::Enqueue(item))) => batch.push(item),
                Ok(Some(IngestCmd::Flush(tx))) => {
                    flushes.push(tx);
                    break;
                }
                Ok(None) | Err(_) => break,
            }
        }

        let results = {
            let _snap = snapshot_lock.read().await;
            insert_batch_with_retry(&db, &batch).await
        };
        let mut any_ok = false;
        let mut release_queues: Vec<String> = Vec::new();
        match results {
            Ok(ids) => {
                for (item, id_res) in batch.drain(..).zip(ids) {
                    let inserted_new = match &id_res {
                        Ok((_, cnt)) => {
                            if *cnt > 0 {
                                any_ok = true;
                            }
                            *cnt
                        }
                        Err(_) => 0,
                    };
                    let release = item.reserved_count.saturating_sub(inserted_new);
                    for _ in 0..release {
                        release_queues.push(item.queue.clone());
                    }
                    let _ = item.reply.send(id_res.map(|(id, _)| id));
                }
            }
            Err(err) => {
                let msg = err.to_string();
                for item in batch.drain(..) {
                    for _ in 0..item.reserved_count {
                        release_queues.push(item.queue.clone());
                    }
                    let _ = item
                        .reply
                        .send(Err(FerroError::Internal(anyhow::anyhow!(msg.clone()))));
                }
            }
        }
        if !release_queues.is_empty() {
            if let Ok(mut guard) = mem.lock() {
                for q in release_queues {
                    guard.adjust_persistent_count(&q, -1);
                }
            }
        }
        if any_ok {
            notify.notify_waiters();
        }
        for tx in flushes.drain(..) {
            let _ = tx.send(());
        }
    }
}

async fn insert_batch_with_retry(
    db: &Database,
    batch: &[IngestItem],
) -> Result<Vec<Result<(i64, i64)>>> {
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
                let dedup = item.opts.dedup_key.clone();
                let ordering = item.opts.ordering_key.clone();

                let mut first_id: Option<i64> = None;
                let mut inserted_new_count: i64 = 0;
                let mut first_err: Option<FerroError> = None;

                for (group_name, default_max_attempts) in &item.targets {
                    let max_attempts = item
                        .opts
                        .max_attempts
                        .unwrap_or(*default_max_attempts)
                        .max(1) as i64;

                    let res = tx
                        .execute(
                            "INSERT INTO jobs (queue, consumer_group, ordering_key, payload, status, priority, run_at, lease_until, attempts, max_attempts, dedup_key, created_at)
                             VALUES (?1, ?2, ?3, ?4, 'pending', ?5, ?6, 0, 0, ?7, ?8, ?9)",
                            vec![
                                TursoValue::Text(item.queue.clone()),
                                TursoValue::Text(group_name.clone()),
                                ordering.clone().map(TursoValue::Text).unwrap_or(TursoValue::Null),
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
                            let row_id = tx.last_insert_rowid();
                            if first_id.is_none() {
                                first_id = Some(row_id);
                            }
                            inserted_new_count += 1;
                        }
                        Err(turso::Error::Constraint(_)) if dedup.is_some() => {
                            let dk = dedup.as_deref().unwrap_or("");
                            let mut existing = tx
                                .query(
                                    "SELECT id FROM jobs WHERE queue = ?1 AND consumer_group = ?2 AND dedup_key = ?3 AND status != 'dead' LIMIT 1",
                                    (item.queue.as_str(), group_name.as_str(), dk),
                                )
                                .await?;
                            if let Some(row) = existing.next().await? {
                                let existing_id: i64 = row.get(0)?;
                                if first_id.is_none() {
                                    first_id = Some(existing_id);
                                }
                            } else if first_err.is_none() {
                                first_err =
                                    Some(FerroError::Conflict("duplicate dedup_key".into()));
                            }
                        }
                        Err(e) => return Err(e),
                    }
                }

                match (first_id, first_err) {
                    (Some(id), _) => out.push(Ok((id, inserted_new_count))),
                    (None, Some(e)) => out.push(Err(e)),
                    (None, None) => out.push(Err(FerroError::Internal(anyhow::anyhow!(
                        "enqueue produced no job id"
                    )))),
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
        let dlq_ret = cfg.dlq_retention_secs.filter(|v| *v > 0);
        {
            let _snap = self.snapshot_lock.read().await;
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
        }
        if let Ok(mut guard) = self.mem.lock() {
            guard
                .configs
                .insert(name_for_mem, (eph, max_pend, def_att, dlq_ret));
        }
        Ok(())
    }

    async fn update_queue(&self, cfg: QueueConfig) -> Result<()> {
        if let Some(prev) = self.get_queue(&cfg.name).await? {
            if prev.ephemeral != cfg.ephemeral {
                let st = self.stats(&cfg.name).await?;
                if st.pending + st.running + st.dead > 0 {
                    return Err(FerroError::Conflict(
                        "cannot change ephemeral mode while queue has existing jobs".into(),
                    ));
                }
            }
        }
        let name_for_mem = cfg.name.clone();
        let eph = cfg.ephemeral;
        let max_pend = cfg.max_pending_jobs.filter(|v| *v > 0);
        let def_att = cfg.max_attempts.max(1) as i32;
        let dlq_ret = cfg.dlq_retention_secs.filter(|v| *v > 0);
        let affected = {
            let _snap = self.snapshot_lock.read().await;
            with_retry(|| {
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
            .await?
        };
        if affected == 0 {
            return Err(FerroError::NotFound(
                "queue no longer exists or ownership changed".into(),
            ));
        }
        if let Ok(mut guard) = self.mem.lock() {
            guard
                .configs
                .insert(name_for_mem, (eph, max_pend, def_att, dlq_ret));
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

    async fn enqueue(&self, queue: &str, payload: Bytes, mut opts: EnqueueOpts) -> Result<i64> {
        if let Some(ref dk) = opts.dedup_key {
            if dk.len() > 256 {
                return Err(FerroError::InvalidArgument(
                    "dedup_key must not exceed 256 bytes".into(),
                ));
            }
        }
        opts.dedup_key = opts.dedup_key.filter(|s| !s.trim().is_empty());
        if let Some(ref ok) = opts.ordering_key {
            if ok.len() > 256 {
                return Err(FerroError::InvalidArgument(
                    "ordering_key must not exceed 256 bytes".into(),
                ));
            }
        }
        opts.ordering_key = opts.ordering_key.filter(|s| !s.trim().is_empty());

        let (cfg_entry, targets) = {
            let guard = self
                .mem
                .lock()
                .map_err(|_| FerroError::Internal(anyhow::anyhow!("queue state lock poisoned")))?;
            let cfg_entry = guard.configs.get(queue).copied();
            let def_att = cfg_entry.map(|(_, _, d, _)| d).unwrap_or(5);
            let targets: Vec<(String, i32)> = match guard.groups.get(queue) {
                Some(gs) if !gs.is_empty() => gs
                    .iter()
                    .map(|g| {
                        let att = g.max_attempts.map(|m| m.max(1) as i32).unwrap_or(def_att);
                        (g.name.clone(), att)
                    })
                    .collect(),
                _ => vec![(String::new(), def_att)],
            };
            (cfg_entry, targets)
        };

        if let Some((true, max_pend, _, _)) = cfg_entry {
            let cap = max_pend
                .filter(|v| *v > 0)
                .unwrap_or(DEFAULT_EPHEMERAL_MAX_PENDING_JOBS) as usize;
            let now_ms = Utc::now().timestamp_millis();
            let delay_secs = opts.delay_secs.unwrap_or(0).min(MAX_JOB_DELAY_SECS) as i64;
            let run_at = now_ms.saturating_add(delay_secs * 1_000);
            let priority = opts.priority.unwrap_or(0);
            let (first_id, any_inserted) = {
                let mut guard = self.mem.lock().map_err(|_| {
                    FerroError::Internal(anyhow::anyhow!("ephemeral queue lock poisoned"))
                })?;
                let mut first_id: Option<i64> = None;
                let mut new_jobs: Vec<Job> = Vec::with_capacity(targets.len());
                let mut added_bytes = 0usize;
                let existing_in_queue = guard.jobs.values().filter(|j| j.queue == queue).count();

                for (group_name, def_att) in &targets {
                    if let Some(ref dk) = opts.dedup_key {
                        if let Some(existing) = guard.jobs.values().find(|j| {
                            j.queue == queue
                                && j.consumer_group == *group_name
                                && j.status != JobStatus::Dead
                                && j.dedup_key.as_deref() == Some(dk.as_str())
                        }) {
                            if first_id.is_none() {
                                first_id = Some(existing.id);
                            }
                            continue;
                        }
                    }
                    if existing_in_queue.saturating_add(new_jobs.len()) >= cap {
                        return Err(FerroError::RateLimited(format!(
                            "ephemeral queue '{queue}' reached max_pending_jobs limit ({cap})"
                        )));
                    }
                    let id = guard.next_id + new_jobs.len() as i64;
                    let max_attempts = opts.max_attempts.unwrap_or(*def_att).max(1);
                    let job = Job {
                        id,
                        queue: queue.to_string(),
                        consumer_group: group_name.clone(),
                        ordering_key: opts.ordering_key.clone(),
                        payload: payload.to_vec(),
                        status: JobStatus::Pending,
                        priority,
                        run_at,
                        lease_until: 0,
                        attempts: 0,
                        max_attempts,
                        dedup_key: opts.dedup_key.clone(),
                        last_error: None,
                        created_at: now_ms,
                    };
                    added_bytes = added_bytes.saturating_add(estimate_mem_job_bytes(&job));
                    if guard.total_bytes.saturating_add(added_bytes) > MAX_EPHEMERAL_QUEUE_BYTES {
                        return Err(FerroError::RateLimited(
                            "ephemeral queue memory budget (32 MiB) exceeded".into(),
                        ));
                    }
                    if first_id.is_none() {
                        first_id = Some(id);
                    }
                    new_jobs.push(job);
                }

                let inserted = !new_jobs.is_empty();
                guard.next_id += new_jobs.len() as i64;
                guard.total_bytes = guard.total_bytes.saturating_add(added_bytes);
                for job in new_jobs {
                    guard.jobs.insert(job.id, job);
                }
                (
                    first_id.ok_or_else(|| {
                        FerroError::Internal(anyhow::anyhow!("enqueue produced no job id"))
                    })?,
                    inserted,
                )
            };
            if any_inserted {
                self.notify.notify_waiters();
            }
            return Ok(first_id);
        }

        let target_count = targets.len() as i64;
        let mut reserved_count = 0i64;
        if let Some((false, max_pend, _, _)) = cfg_entry {
            let cap = max_pend
                .filter(|v| *v > 0)
                .unwrap_or(DEFAULT_PERSISTENT_MAX_PENDING_JOBS);
            let mut guard = self
                .mem
                .lock()
                .map_err(|_| FerroError::Internal(anyhow::anyhow!("queue state lock poisoned")))?;
            let curr = guard.pending_running_count.get(queue).copied().unwrap_or(0);
            if curr.saturating_add(target_count) > cap {
                return Err(FerroError::RateLimited(format!(
                    "queue '{queue}' reached max_pending_jobs limit ({cap})"
                )));
            }
            guard.adjust_persistent_count(queue, target_count);
            reserved_count = target_count;
        }

        let (tx, rx) = oneshot::channel();
        let item = IngestItem {
            queue: queue.to_string(),
            payload: payload.to_vec(),
            opts,
            targets,
            created_ms: Utc::now().timestamp_millis(),
            reserved_count,
            reply: tx,
        };
        if let Err(e) = self.ingest_tx.try_send(IngestCmd::Enqueue(item)) {
            if reserved_count > 0 {
                if let Ok(mut guard) = self.mem.lock() {
                    guard.adjust_persistent_count(queue, -reserved_count);
                }
            }
            return Err(match e {
                mpsc::error::TrySendError::Full(_) => {
                    FerroError::RateLimited("queue ingestion buffer is full".into())
                }
                mpsc::error::TrySendError::Closed(_) => {
                    FerroError::Internal(anyhow::anyhow!("queue batch ingestor closed"))
                }
            });
        }
        rx.await
            .map_err(|_| FerroError::Internal(anyhow::anyhow!("queue ingest reply dropped")))?
    }

    async fn create_consumer_group(&self, group: QueueConsumerGroup) -> Result<()> {
        let name = group.name.trim().to_string();
        if name.is_empty()
            || name.len() > 128
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':'))
        {
            return Err(FerroError::InvalidArgument(
                "consumer group name must be 1-128 chars of [a-zA-Z0-9_.-:]".into(),
            ));
        }
        if self.get_queue(&group.queue).await?.is_none() {
            return Err(FerroError::NotFound(format!("queue '{}'", group.queue)));
        }
        let saved = QueueConsumerGroup { name, ..group };
        {
            let _snap = self.snapshot_lock.read().await;
            with_retry(|| {
                let db = self.db.clone();
                let g = saved.clone();
                async move {
                    let conn = db.connect()?;
                    conn.execute(
                        "INSERT INTO queue_consumer_groups (queue, name, consumer_project_id, max_concurrency, batch_size, lease_secs, max_attempts, created_at)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                        vec![
                            TursoValue::Text(g.queue),
                            TursoValue::Text(g.name),
                            opt_text_param(g.consumer_project_id),
                            g.max_concurrency.map(TursoValue::Integer).unwrap_or(TursoValue::Null),
                            g.batch_size.map(TursoValue::Integer).unwrap_or(TursoValue::Null),
                            g.lease_secs.map(TursoValue::Integer).unwrap_or(TursoValue::Null),
                            g.max_attempts.map(TursoValue::Integer).unwrap_or(TursoValue::Null),
                            TursoValue::Integer(g.created_at),
                        ],
                    )
                    .await
                }
            })
            .await?;
        }
        if let Ok(mut guard) = self.mem.lock() {
            let list = guard.groups.entry(saved.queue.clone()).or_default();
            list.retain(|existing| existing.name != saved.name);
            list.push(saved);
            list.sort_by(|a, b| a.name.cmp(&b.name));
        }
        Ok(())
    }

    async fn list_consumer_groups(&self, queue: &str) -> Result<Vec<QueueConsumerGroup>> {
        let conn = connect_db(&self.db)?;
        let mut rows = conn
            .query(
                "SELECT queue, name, consumer_project_id, max_concurrency, batch_size, lease_secs, max_attempts, created_at
                 FROM queue_consumer_groups WHERE queue = ?1 ORDER BY name ASC",
                [queue],
            )
            .await
            .map_err(map_turso_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(map_turso_err)? {
            out.push(row_to_consumer_group(&row).map_err(map_turso_err)?);
        }
        Ok(out)
    }

    async fn delete_consumer_group(&self, queue: &str, group_name: &str) -> Result<()> {
        let _snap = self.snapshot_lock.read().await;
        let q = queue.to_string();
        let g = group_name.to_string();
        let (deleted_groups, deleted_active_jobs) = with_retry(|| {
            let db = self.db.clone();
            let q = q.clone();
            let g = g.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                let affected = tx
                    .execute(
                        "DELETE FROM queue_consumer_groups WHERE queue = ?1 AND name = ?2",
                        (q.as_str(), g.as_str()),
                    )
                    .await?;
                let mut active_removed = 0i64;
                if affected > 0 {
                    let mut cnt_rows = tx
                        .query(
                            "SELECT COUNT(*) FROM jobs WHERE queue = ?1 AND consumer_group = ?2 AND status IN ('pending', 'running')",
                            (q.as_str(), g.as_str()),
                        )
                        .await?;
                    if let Some(row) = cnt_rows.next().await? {
                        active_removed = row.get(0)?;
                    }
                    drop(cnt_rows);
                    tx.execute(
                        "DELETE FROM jobs WHERE queue = ?1 AND consumer_group = ?2",
                        (q.as_str(), g.as_str()),
                    )
                    .await?;
                }
                tx.commit().await?;
                Ok((affected, active_removed))
            }
        })
        .await?;
        if deleted_groups == 0 {
            return Err(FerroError::NotFound(format!(
                "consumer group '{group_name}' on queue '{queue}'"
            )));
        }
        if let Ok(mut guard) = self.mem.lock() {
            if let Some(list) = guard.groups.get_mut(queue) {
                list.retain(|grp| grp.name != group_name);
                if list.is_empty() {
                    guard.groups.remove(queue);
                }
            }
            let before = guard.jobs.len();
            guard
                .jobs
                .retain(|_, j| !(j.queue == queue && j.consumer_group == group_name));
            if guard.jobs.len() != before {
                guard.recompute_total_bytes();
            }
            if deleted_active_jobs > 0 {
                guard.adjust_persistent_count(queue, -deleted_active_jobs);
            }
        }
        Ok(())
    }

    async fn claim_batch(&self, queue: &str, limit: usize, lease_secs: i64) -> Result<Vec<Job>> {
        self.claim_batch_for_group(queue, "", limit, lease_secs)
            .await
    }

    async fn claim_batch_for_group(
        &self,
        queue: &str,
        consumer_group: &str,
        limit: usize,
        lease_secs: i64,
    ) -> Result<Vec<Job>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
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
                .map(|(eph, _, _, _)| *eph)
                .unwrap_or(false);
            if !guard.jobs.is_empty() {
                let mut blocked_keys: HashSet<String> = HashSet::new();
                let mut head_id_by_key: HashMap<String, i64> = HashMap::new();
                for job in guard.jobs.values() {
                    if job.queue != queue || job.consumer_group != consumer_group {
                        continue;
                    }
                    if let Some(ref ok) = job.ordering_key {
                        match job.status {
                            JobStatus::Running => {
                                blocked_keys.insert(ok.clone());
                            }
                            JobStatus::Pending => {
                                head_id_by_key.entry(ok.clone()).or_insert(job.id);
                            }
                            JobStatus::Dead => {}
                        }
                    }
                }
                let mut candidate_ids: Vec<(i32, i64, i64)> = guard
                    .jobs
                    .values()
                    .filter(|j| {
                        if j.queue != queue
                            || j.consumer_group != consumer_group
                            || j.status != JobStatus::Pending
                            || j.run_at > now_ms
                        {
                            return false;
                        }
                        if let Some(ref ok) = j.ordering_key {
                            if blocked_keys.contains(ok) {
                                return false;
                            }
                            if head_id_by_key.get(ok) != Some(&j.id) {
                                return false;
                            }
                        }
                        true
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
            }
            is_eph
        };
        if is_eph || mem_claimed.len() >= limit {
            return Ok(mem_claimed);
        }

        let rem = limit - mem_claimed.len();
        let q = queue.to_string();
        let cg = consumer_group.to_string();
        let _snap = self.snapshot_lock.read().await;
        let mut db_claimed = with_retry(|| {
            let db = self.db.clone();
            let q = q.clone();
            let cg = cg.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;

                let mut running_rows = tx
                    .query(
                        "SELECT DISTINCT ordering_key FROM jobs
                         WHERE queue = ?1 AND consumer_group = ?2 AND status = 'running' AND ordering_key IS NOT NULL",
                        (q.as_str(), cg.as_str()),
                    )
                    .await?;
                let mut blocked_keys: HashSet<String> = HashSet::new();
                while let Some(row) = running_rows.next().await? {
                    if let TursoValue::Text(k) = row.get_value(0)? {
                        blocked_keys.insert(k);
                    }
                }
                drop(running_rows);

                let mut head_rows = tx
                    .query(
                        "SELECT ordering_key, MIN(id) FROM jobs
                         WHERE queue = ?1 AND consumer_group = ?2 AND status = 'pending' AND ordering_key IS NOT NULL
                         GROUP BY ordering_key",
                        (q.as_str(), cg.as_str()),
                    )
                    .await?;
                let mut eligible_head_ids: Vec<i64> = Vec::new();
                while let Some(row) = head_rows.next().await? {
                    if let TursoValue::Text(k) = row.get_value(0)? {
                        if !blocked_keys.contains(&k) {
                            eligible_head_ids.push(row.get(1)?);
                        }
                    }
                }
                drop(head_rows);

                let mut unkeyed_rows = tx
                    .query(
                        "SELECT id, queue, payload, status, priority, run_at, lease_until, attempts, max_attempts, dedup_key, last_error, created_at, consumer_group, ordering_key
                         FROM jobs
                         WHERE queue = ?1 AND consumer_group = ?2 AND status = 'pending' AND ordering_key IS NULL AND run_at <= ?3
                         ORDER BY priority DESC, run_at ASC, id ASC
                         LIMIT ?4",
                        (q.as_str(), cg.as_str(), now_ms, rem as i64),
                    )
                    .await?;
                let mut jobs = Vec::new();
                while let Some(row) = unkeyed_rows.next().await? {
                    jobs.push(row_to_job_turso(&row)?);
                }
                drop(unkeyed_rows);

                for chunk in eligible_head_ids.chunks(200) {
                    let placeholders: Vec<String> =
                        (0..chunk.len()).map(|i| format!("?{}", i + 2)).collect();
                    let sql = format!(
                        "SELECT id, queue, payload, status, priority, run_at, lease_until, attempts, max_attempts, dedup_key, last_error, created_at, consumer_group, ordering_key
                         FROM jobs
                         WHERE id IN ({}) AND status = 'pending' AND run_at <= ?1",
                        placeholders.join(",")
                    );
                    let mut params = Vec::with_capacity(chunk.len() + 1);
                    params.push(TursoValue::Integer(now_ms));
                    for &hid in chunk {
                        params.push(TursoValue::Integer(hid));
                    }
                    let mut keyed_rows = tx.query(&sql, params).await?;
                    while let Some(row) = keyed_rows.next().await? {
                        jobs.push(row_to_job_turso(&row)?);
                    }
                }

                jobs.sort_by(|a, b| {
                    b.priority
                        .cmp(&a.priority)
                        .then(a.run_at.cmp(&b.run_at))
                        .then(a.id.cmp(&b.id))
                });
                jobs.truncate(rem);

                let mut claimed = Vec::with_capacity(jobs.len());
                for mut job in jobs {
                    job.status = JobStatus::Running;
                    job.attempts += 1;
                    job.lease_until = lease_until;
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
        let fenced: Vec<(i64, Option<i32>)> = job_ids.iter().map(|&id| (id, None)).collect();
        self.ack_batch_inner(&fenced).await
    }

    async fn ack_batch_fenced(&self, job_ids: &[(i64, i32)]) -> Result<()> {
        let fenced: Vec<(i64, Option<i32>)> =
            job_ids.iter().map(|&(id, att)| (id, Some(att))).collect();
        self.ack_batch_inner(&fenced).await
    }

    async fn nack(
        &self,
        job_id: i64,
        retry_after_secs: u64,
        err: &str,
    ) -> Result<Option<JobStatus>> {
        self.nack_inner(job_id, None, retry_after_secs, err).await
    }

    async fn nack_fenced(
        &self,
        job_id: i64,
        expected_attempts: i32,
        retry_after_secs: u64,
        err: &str,
    ) -> Result<Option<JobStatus>> {
        self.nack_inner(job_id, Some(expected_attempts), retry_after_secs, err)
            .await
    }

    async fn mark_dead(&self, job_id: i64, err: &str) -> Result<()> {
        self.mark_dead_inner(job_id, None, err).await
    }

    async fn mark_dead_fenced(&self, job_id: i64, expected_attempts: i32, err: &str) -> Result<()> {
        self.mark_dead_inner(job_id, Some(expected_attempts), err)
            .await
    }

    async fn notified(&self) {
        self.notify.notified().await;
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
        let _snap = self.snapshot_lock.read().await;
        let (db_reaped, dead_queues) = with_retry(|| {
            let db = self.db.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                let mut rows = tx
                    .query(
                        "SELECT id, queue, attempts, max_attempts FROM jobs WHERE status = 'running' AND lease_until < ?1 LIMIT 500",
                        [now_ms],
                    )
                    .await?;
                let mut expired = Vec::new();
                while let Some(row) = rows.next().await? {
                    let id: i64 = row.get(0)?;
                    let queue: String = row.get(1)?;
                    let attempts: i64 = row.get(2)?;
                    let max_attempts: i64 = row.get(3)?;
                    expired.push((id, queue, attempts >= max_attempts));
                }
                drop(rows);

                let mut count = 0u64;
                let mut dead_queues = Vec::new();
                for (id, queue, dead) in expired {
                    if dead {
                        let affected = tx
                            .execute(
                                "UPDATE jobs SET status = 'dead', lease_until = 0, last_error = 'lease expired' WHERE id = ?1 AND status = 'running' AND lease_until < ?2",
                                (id, now_ms),
                            )
                            .await?;
                        if affected > 0 {
                            count += affected;
                            dead_queues.push(queue);
                        }
                    } else {
                        count += tx
                            .execute(
                                "UPDATE jobs SET status = 'pending', run_at = ?1, lease_until = 0, last_error = 'lease expired' WHERE id = ?2 AND status = 'running' AND lease_until < ?3",
                                (now_ms, id, now_ms),
                            )
                            .await?;
                    }
                }
                tx.commit().await?;
                Ok((count, dead_queues))
            }
        })
        .await?;
        if !dead_queues.is_empty() {
            if let Ok(mut guard) = self.mem.lock() {
                for q in dead_queues {
                    guard.adjust_persistent_count(&q, -1);
                }
            }
        }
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
                    .map(|(eph, _, _, _)| *eph)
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
                "SELECT id, queue, payload, status, priority, run_at, lease_until, attempts, max_attempts, dedup_key, last_error, created_at, consumer_group, ordering_key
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
            let mut active_dedups: HashSet<(String, String)> = guard
                .jobs
                .values()
                .filter(|j| j.queue == queue && j.status != JobStatus::Dead)
                .filter_map(|j| {
                    j.dedup_key
                        .as_ref()
                        .map(|dk| (j.consumer_group.clone(), dk.clone()))
                })
                .collect();
            for job in guard.jobs.values_mut() {
                if job.queue == queue
                    && job.status == JobStatus::Dead
                    && job_ids.map(|ids| ids.contains(&job.id)).unwrap_or(true)
                {
                    if let Some(ref dk) = job.dedup_key {
                        if !active_dedups.insert((job.consumer_group.clone(), dk.clone())) {
                            continue;
                        }
                    }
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
        let _snap = self.snapshot_lock.read().await;
        let db_replayed = with_retry(|| {
            let db = self.db.clone();
            let q = q.clone();
            let ids_owned = ids_owned.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                let candidate_ids: Vec<i64> = match ids_owned {
                    Some(ids) => ids,
                    None => {
                        let mut rows = tx
                            .query(
                                "SELECT id FROM jobs WHERE queue = ?1 AND status = 'dead' ORDER BY id ASC",
                                [q.as_str()],
                            )
                            .await?;
                        let mut out = Vec::new();
                        while let Some(row) = rows.next().await? {
                            out.push(row.get(0)?);
                        }
                        out
                    }
                };
                let mut updated = 0u64;
                for id in candidate_ids {
                    match tx
                        .execute(
                            "UPDATE jobs SET status = 'pending', attempts = 0, run_at = ?1, lease_until = 0 WHERE queue = ?2 AND id = ?3 AND status = 'dead'",
                            (now_ms, q.as_str(), id),
                        )
                        .await
                    {
                        Ok(n) => updated += n,
                        Err(turso::Error::Constraint(_)) => {
                            // A live job with the same dedup_key already exists; skip conflicting row.
                        }
                        Err(e) => return Err(e),
                    }
                }
                tx.commit().await?;
                Ok(updated)
            }
        })
        .await?;
        if db_replayed > 0 {
            if let Ok(mut guard) = self.mem.lock() {
                guard.adjust_persistent_count(queue, db_replayed as i64);
            }
            self.notify.notify_waiters();
        }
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
        let _snap = self.snapshot_lock.read().await;
        let db_purged = with_retry(|| {
            let db = self.db.clone();
            let q = q.clone();
            async move {
                let conn = db.connect()?;
                conn.execute("DELETE FROM jobs WHERE queue = ?1", [q]).await
            }
        })
        .await?;
        if let Ok(mut guard) = self.mem.lock() {
            guard.pending_running_count.insert(queue.to_string(), 0);
        }
        Ok(mem_purged + db_purged)
    }

    async fn delete_queue(&self, name: &str) -> Result<()> {
        if let Ok(mut guard) = self.mem.lock() {
            guard.configs.remove(name);
            guard.groups.remove(name);
            guard.pending_running_count.remove(name);
            guard.jobs.retain(|_, j| j.queue != name);
            guard.recompute_total_bytes();
        }
        let q = name.to_string();
        let _snap = self.snapshot_lock.read().await;
        with_retry(|| {
            let db = self.db.clone();
            let q = q.clone();
            async move {
                let conn = db.connect()?;
                conn.execute("DELETE FROM jobs WHERE queue = ?1", [q.clone()])
                    .await?;
                conn.execute(
                    "DELETE FROM queue_consumer_groups WHERE queue = ?1",
                    [q.clone()],
                )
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
        let mut mem_deleted = 0u64;
        if let Ok(mut guard) = self.mem.lock() {
            let before = guard.jobs.len();
            let mut to_remove = Vec::new();
            for (&id, j) in &guard.jobs {
                let eff_dlq_secs = guard
                    .configs
                    .get(&j.queue)
                    .and_then(|(_, _, _, dlq)| *dlq)
                    .filter(|v| *v > 0)
                    .unwrap_or(dlq_max_age_secs);
                let dlq_cutoff = now_ms - eff_dlq_secs * 1_000;
                if (j.status == JobStatus::Pending && j.created_at < pending_cutoff)
                    || (j.status == JobStatus::Dead && j.created_at < dlq_cutoff)
                {
                    to_remove.push(id);
                }
            }
            for id in to_remove {
                guard.jobs.remove(&id);
            }
            mem_deleted = (before - guard.jobs.len()) as u64;
            if mem_deleted > 0 {
                guard.recompute_total_bytes();
            }
        }
        let _snap = self.snapshot_lock.read().await;
        let (db_deleted, removed_pending_queues) = with_retry(|| {
            let db = self.db.clone();
            async move {
                let mut conn = db.connect()?;
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Concurrent)
                    .await?;
                let mut rows = tx
                    .query(
                        "SELECT j.id, j.queue, j.status FROM jobs j
                         LEFT JOIN queues q ON q.name = j.queue
                         WHERE (j.status = 'pending' AND j.created_at < ?1)
                            OR (j.status = 'dead' AND j.created_at < (?2 - (CASE WHEN q.dlq_retention_secs IS NOT NULL AND q.dlq_retention_secs > 0 THEN q.dlq_retention_secs ELSE ?3 END) * 1000))
                         LIMIT ?4",
                        (pending_cutoff, now_ms, dlq_max_age_secs, batch_limit as i64),
                    )
                    .await?;
                let mut rows_to_del = Vec::new();
                while let Some(row) = rows.next().await? {
                    let id: i64 = row.get(0)?;
                    let queue: String = row.get(1)?;
                    let status: String = row.get(2)?;
                    rows_to_del.push((id, queue, status));
                }
                drop(rows);

                let mut deleted = 0u64;
                let mut pending_queues = Vec::new();
                for (id, queue, status) in rows_to_del {
                    let n = tx.execute("DELETE FROM jobs WHERE id = ?1", [id]).await?;
                    if n > 0 {
                        deleted += n;
                        if status == "pending" {
                            pending_queues.push(queue);
                        }
                    }
                }
                tx.commit().await?;
                Ok((deleted, pending_queues))
            }
        })
        .await?;
        if !removed_pending_queues.is_empty() {
            if let Ok(mut guard) = self.mem.lock() {
                for q in removed_pending_queues {
                    guard.adjust_persistent_count(&q, -1);
                }
            }
        }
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
                    .map(|(eph, _, _, _)| *eph)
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
        if let Ok(mut guard) = self.mem.lock() {
            guard.pending_running_count.insert(
                queue.to_string(),
                stats.pending.saturating_add(stats.running),
            );
        }
        Ok(stats)
    }

    async fn checkpoint(&self) -> Result<()> {
        self.flush_ingest().await;
        checkpoint_db(&self.db).await;
        Ok(())
    }

    async fn snapshot_to(&self, dest_path: &Path) -> Result<()> {
        self.flush_ingest().await;
        let _snap = self.snapshot_lock.write().await;
        checkpoint_db(&self.db).await;
        copy_db_with_sidecars(&self.db_path, dest_path).await
    }
}

fn row_to_consumer_group(row: &turso::Row) -> turso::Result<QueueConsumerGroup> {
    let consumer_project_id = match row.get_value(2)? {
        TursoValue::Text(s) => Some(s),
        _ => None,
    };
    let opt_int = |idx: usize| -> turso::Result<Option<i64>> {
        match row.get_value(idx)? {
            TursoValue::Integer(v) => Ok(Some(v)),
            _ => Ok(None),
        }
    };
    Ok(QueueConsumerGroup {
        queue: row.get(0)?,
        name: row.get(1)?,
        consumer_project_id,
        max_concurrency: opt_int(3)?,
        batch_size: opt_int(4)?,
        lease_secs: opt_int(5)?,
        max_attempts: opt_int(6)?,
        created_at: row.get(7)?,
    })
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
    let consumer_group = match row.get_value(12)? {
        TursoValue::Text(s) => s,
        _ => String::new(),
    };
    let ordering_key = match row.get_value(13)? {
        TursoValue::Null => None,
        TursoValue::Text(s) => Some(s),
        _ => None,
    };
    Ok(Job {
        id: row.get(0)?,
        queue: row.get(1)?,
        consumer_group,
        ordering_key,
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
