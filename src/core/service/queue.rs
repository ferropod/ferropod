use bytes::Bytes;
use chrono::Utc;
use futures_util::future::join_all;
use uuid::Uuid;

use crate::core::model::{
    Caller, EnqueueOpts, FerroError, Job, JobOutcome, JobStatus, LogEntry, QueueConfig,
    QueueConsumerGroup, QueueStats, RequestCtx, ResourceKind, Result, ScopeAction,
};

use super::PlatformService;

impl PlatformService {
    async fn require_queue_read(&self, caller: &Caller, queue: &str) -> Result<QueueConfig> {
        let cfg = self
            .queue
            .get_queue(queue)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("queue '{queue}'")))?;
        let is_consumer = cfg.consumer_project_id.as_deref().is_some_and(|cpid| {
            caller.scope.allows_resource(
                ResourceKind::Queue,
                ScopeAction::Read,
                Some(cpid),
                None,
                Some(queue),
            )
        });
        if !is_consumer {
            Self::require_resource_action(
                caller,
                ResourceKind::Queue,
                ScopeAction::Read,
                cfg.project_id.as_deref(),
                None,
                Some(queue),
                &format!("queue '{queue}'"),
            )?;
        }
        Ok(cfg)
    }

    pub(crate) async fn require_queue_enqueue(
        &self,
        caller: &Caller,
        queue: &str,
    ) -> Result<QueueConfig> {
        let cfg = self
            .queue
            .get_queue(queue)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("queue '{queue}'")))?;
        Self::require_resource_action(
            caller,
            ResourceKind::Queue,
            ScopeAction::Enqueue,
            cfg.project_id.as_deref(),
            None,
            Some(queue),
            &format!("queue '{queue}'"),
        )?;
        Ok(cfg)
    }

    async fn require_queue_write(&self, caller: &Caller, queue: &str) -> Result<QueueConfig> {
        let cfg = self
            .queue
            .get_queue(queue)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("queue '{queue}'")))?;
        Self::require_resource_action(
            caller,
            ResourceKind::Queue,
            ScopeAction::Write,
            cfg.project_id.as_deref(),
            None,
            Some(queue),
            &format!("queue '{queue}'"),
        )?;
        Ok(cfg)
    }

    pub async fn queue_create(&self, caller: &Caller, mut cfg: QueueConfig) -> Result<QueueConfig> {
        cfg.group = super::normalize_resource_group(cfg.group.as_deref())?.map(str::to_owned);
        cfg.name = cfg.name.trim().to_string();
        if cfg.name.is_empty() {
            return Err(FerroError::InvalidArgument(
                "queue name cannot be empty".into(),
            ));
        }
        let resolved_pid = self
            .resolve_resource_owner_for(
                caller,
                cfg.project_id.as_deref(),
                ResourceKind::Queue,
                "queues",
            )
            .await?;
        cfg.project_id = resolved_pid.clone();
        cfg.consumer_project_id = self
            .resolve_optional_project_id(cfg.consumer_project_id.as_deref())
            .await?;
        if let Some(ref consumer_pid) = cfg.consumer_project_id {
            Self::require_resource_action(
                caller,
                ResourceKind::Queue,
                ScopeAction::Write,
                Some(consumer_pid),
                None,
                None,
                &format!("consumer project '{consumer_pid}'"),
            )?;
        }

        self.queue.create_queue(cfg.clone()).await?;
        self.audit(
            resolved_pid.as_deref(),
            &caller.actor,
            "queue.create",
            serde_json::json!({ "name": cfg.name }),
        );
        Ok(cfg)
    }

    pub async fn queue_list(&self, caller: &Caller) -> Result<Vec<QueueConfig>> {
        let all = self.queue.list_queues().await?;
        Ok(all
            .into_iter()
            .filter(|q| {
                caller.scope.allows_resource_list(
                    ResourceKind::Queue,
                    q.project_id.as_deref(),
                    None,
                    Some(&q.name),
                )
            })
            .collect())
    }

    pub async fn queue_delete(&self, caller: &Caller, queue: &str) -> Result<()> {
        let cfg = self.require_queue_write(caller, queue).await?;
        self.queue.delete_queue(queue).await?;
        self.limits.queue_concurrency.remove(queue);
        if let Ok(mut buckets) = self.limits.queue_rate_buckets.lock() {
            buckets.remove(queue);
        }
        self.audit(
            cfg.project_id.as_deref(),
            &caller.actor,
            "queue.delete",
            serde_json::json!({ "name": queue }),
        );
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn queue_update(
        &self,
        caller: &Caller,
        queue: &str,
        max_concurrency: Option<i64>,
        rate_limit_per_sec: Option<Option<i64>>,
        batch_size: Option<i64>,
        lease_secs: Option<i64>,
        max_attempts: Option<i64>,
    ) -> Result<QueueConfig> {
        self.queue_update_full(
            caller,
            queue,
            None,
            None,
            None,
            max_concurrency,
            rate_limit_per_sec,
            batch_size,
            lease_secs,
            max_attempts,
            None,
            None,
            None,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn queue_update_full(
        &self,
        caller: &Caller,
        queue: &str,
        group: Option<String>,
        description: Option<String>,
        consumer_project_id: Option<Option<String>>,
        max_concurrency: Option<i64>,
        rate_limit_per_sec: Option<Option<i64>>,
        batch_size: Option<i64>,
        lease_secs: Option<i64>,
        max_attempts: Option<i64>,
        retry_backoff_secs: Option<i64>,
        dlq_retention_secs: Option<Option<i64>>,
        ephemeral: Option<bool>,
        max_pending_jobs: Option<Option<i64>>,
    ) -> Result<QueueConfig> {
        let mut cfg = self.require_queue_write(caller, queue).await?;
        if let Some(g) = group {
            cfg.group = super::normalize_resource_group(Some(&g))?.map(str::to_owned);
        }
        if let Some(desc) = description {
            let trimmed = desc.trim();
            cfg.description = if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            };
        }
        if let Some(c_opt) = consumer_project_id {
            let resolved_c = self.resolve_optional_project_id(c_opt.as_deref()).await?;
            if let Some(ref c_pid) = resolved_c {
                Self::require_resource_action(
                    caller,
                    ResourceKind::Queue,
                    ScopeAction::Write,
                    Some(c_pid),
                    None,
                    None,
                    &format!("consumer project '{c_pid}'"),
                )?;
            }
            cfg.consumer_project_id = resolved_c;
        }
        if let Some(v) = max_concurrency {
            cfg.max_concurrency = v.max(1);
        }
        if let Some(v) = rate_limit_per_sec {
            cfg.rate_limit_per_sec = v.filter(|n| *n > 0);
        }
        if let Some(v) = batch_size {
            cfg.batch_size = v.max(1);
        }
        if let Some(v) = lease_secs {
            cfg.lease_secs = v.max(5);
        }
        if let Some(v) = max_attempts {
            cfg.max_attempts = v.max(1);
        }
        if let Some(v) = retry_backoff_secs {
            cfg.retry_backoff_secs = v.max(1);
        }
        if let Some(v) = dlq_retention_secs {
            cfg.dlq_retention_secs = v.filter(|n| *n > 0);
        }
        if let Some(eph) = ephemeral {
            cfg.ephemeral = eph;
        }
        if let Some(mp) = max_pending_jobs {
            cfg.max_pending_jobs = mp.filter(|n| *n > 0);
        }
        self.queue.update_queue(cfg.clone()).await?;
        self.audit(
            cfg.project_id.as_deref(),
            &caller.actor,
            "queue.update",
            serde_json::json!({
                "name": cfg.name,
                "max_concurrency": cfg.max_concurrency,
                "rate_limit_per_sec": cfg.rate_limit_per_sec,
                "ephemeral": cfg.ephemeral,
                "max_pending_jobs": cfg.max_pending_jobs,
            }),
        );
        Ok(cfg)
    }

    pub async fn queue_enqueue(
        &self,
        caller: &Caller,
        queue: &str,
        payload: Bytes,
        opts: EnqueueOpts,
    ) -> Result<i64> {
        self.require_queue_enqueue(caller, queue).await?;
        if payload.len() > super::MAX_QUEUE_PAYLOAD_BYTES {
            return Err(FerroError::InvalidArgument(format!(
                "queue '{queue}' payload size ({} bytes) exceeds maximum ({} bytes)",
                payload.len(),
                super::MAX_QUEUE_PAYLOAD_BYTES
            )));
        }
        self.enforce_service_rate_limit(
            &format!("queue-enq:{queue}:{}", caller.actor),
            None,
            super::DEFAULT_QUEUE_ENQUEUE_RPM,
            &format!("queue '{queue}'"),
        )?;
        self.queue.enqueue(queue, payload, opts).await
    }

    pub async fn queue_stats(&self, caller: &Caller, queue: &str) -> Result<QueueStats> {
        self.require_queue_read(caller, queue).await?;
        self.queue.stats(queue).await
    }

    pub async fn queue_inspect(
        &self,
        caller: &Caller,
        queue: &str,
        status: JobStatus,
        limit: usize,
    ) -> Result<Vec<Job>> {
        self.require_queue_read(caller, queue).await?;
        self.queue.inspect(queue, status, limit).await
    }

    pub async fn queue_dlq_replay(
        &self,
        caller: &Caller,
        queue: &str,
        job_ids: Option<&[i64]>,
    ) -> Result<u64> {
        let cfg = self.require_queue_write(caller, queue).await?;
        let replayed = self.queue.dlq_replay(queue, job_ids).await?;
        self.audit(
            cfg.project_id.as_deref(),
            &caller.actor,
            "queue.dlq_replay",
            serde_json::json!({ "queue": queue, "replayed": replayed }),
        );
        Ok(replayed)
    }

    pub async fn queue_purge(&self, caller: &Caller, queue: &str) -> Result<u64> {
        let cfg = self.require_queue_write(caller, queue).await?;
        let purged = self.queue.purge(queue).await?;
        self.audit(
            cfg.project_id.as_deref(),
            &caller.actor,
            "queue.purge",
            serde_json::json!({ "queue": queue, "purged": purged }),
        );
        Ok(purged)
    }

    pub async fn queue_create_consumer_group(
        &self,
        caller: &Caller,
        queue: &str,
        mut group: QueueConsumerGroup,
    ) -> Result<QueueConsumerGroup> {
        let cfg = self.require_queue_write(caller, queue).await?;
        group.queue = queue.to_string();
        group.name = group.name.trim().to_string();
        group.consumer_project_id = self
            .resolve_optional_project_id(group.consumer_project_id.as_deref())
            .await?;
        if let Some(ref c_pid) = group.consumer_project_id {
            Self::require_resource_action(
                caller,
                ResourceKind::Queue,
                ScopeAction::Write,
                Some(c_pid),
                None,
                None,
                &format!("consumer project '{c_pid}'"),
            )?;
        }
        group.created_at = Utc::now().timestamp();
        self.queue.create_consumer_group(group.clone()).await?;
        self.audit(
            cfg.project_id.as_deref(),
            &caller.actor,
            "queue.group_create",
            serde_json::json!({ "queue": queue, "group": group.name }),
        );
        Ok(group)
    }

    pub async fn queue_list_consumer_groups(
        &self,
        caller: &Caller,
        queue: &str,
    ) -> Result<Vec<QueueConsumerGroup>> {
        self.require_queue_read(caller, queue).await?;
        self.queue.list_consumer_groups(queue).await
    }

    pub async fn queue_delete_consumer_group(
        &self,
        caller: &Caller,
        queue: &str,
        group_name: &str,
    ) -> Result<()> {
        let cfg = self.require_queue_write(caller, queue).await?;
        self.queue.delete_consumer_group(queue, group_name).await?;
        let limit_key = format!("{queue}:{group_name}");
        self.limits.queue_concurrency.remove(&limit_key);
        if let Ok(mut buckets) = self.limits.queue_rate_buckets.lock() {
            buckets.remove(&limit_key);
        }
        self.audit(
            cfg.project_id.as_deref(),
            &caller.actor,
            "queue.group_delete",
            serde_json::json!({ "queue": queue, "group": group_name }),
        );
        Ok(())
    }

    fn take_queue_rate_budget(
        &self,
        queue: &str,
        rate_limit_per_sec: Option<i64>,
        desired: usize,
    ) -> usize {
        let Some(rate) = rate_limit_per_sec.filter(|r| *r > 0) else {
            return desired;
        };
        let mut buckets = self
            .limits
            .queue_rate_buckets
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let now = std::time::Instant::now();
        let rate_f = (rate as f64).max(1.0);
        let (last, tokens) = buckets.entry(queue.to_string()).or_insert((now, rate_f));
        let elapsed = now.saturating_duration_since(*last).as_secs_f64();
        *last = now;
        *tokens = (*tokens + elapsed * rate_f).min(rate_f);
        let allowed = (*tokens).floor().min(desired as f64) as usize;
        if allowed > 0 {
            *tokens -= allowed as f64;
        }
        allowed
    }

    async fn execute_claimed_queue_batch(
        svc: PlatformService,
        q_permit: tokio::sync::OwnedSemaphorePermit,
        cfg: QueueConfig,
        proj: crate::core::model::Project,
        dep: crate::core::model::Deployment,
        batch: Vec<Job>,
    ) -> Result<usize> {
        let _q_permit = q_permit;
        if batch.is_empty() {
            return Ok(0);
        }
        let base_backoff = cfg.retry_backoff_secs.max(1) as u64;
        let request_id = format!("queue_{}", Uuid::new_v4().simple());
        let ctx =
            RequestCtx::new(proj.id.clone(), request_id.clone(), dep).with_project_limits(&proj);
        match svc.runtime.handle_queue(ctx, batch.clone()).await {
            Ok(outcomes) => {
                let mut ack_ids = Vec::new();
                let mut first_err: Option<FerroError> = None;
                for (idx, job) in batch.iter().enumerate() {
                    let outcome_res: Result<()> = match outcomes.get(idx) {
                        Some(JobOutcome::Ack) => {
                            ack_ids.push((job.id, job.attempts));
                            Ok(())
                        }
                        Some(JobOutcome::Retry { delay_secs, error }) => svc
                            .queue
                            .nack_fenced(job.id, job.attempts, (*delay_secs).max(1), error)
                            .await
                            .map(|_| ()),
                        Some(JobOutcome::Dead { error }) => {
                            svc.queue
                                .mark_dead_fenced(job.id, job.attempts, error)
                                .await
                        }
                        None => svc
                            .queue
                            .nack_fenced(
                                job.id,
                                job.attempts,
                                base_backoff,
                                "worker returned fewer outcomes than jobs",
                            )
                            .await
                            .map(|_| ()),
                    };
                    if let Err(e) = outcome_res {
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                }
                if !ack_ids.is_empty() {
                    svc.queue.ack_batch_fenced(&ack_ids).await?;
                }
                if let Some(err) = first_err {
                    return Err(err);
                }
                Ok(batch.len())
            }
            Err(err) => {
                let msg = err.to_string();
                svc.logs.emit(LogEntry {
                    id: None,
                    ts: Utc::now().timestamp_millis(),
                    project_id: Some(proj.id.clone()),
                    request_id: Some(request_id),
                    source: "queue".into(),
                    level: "error".into(),
                    message: format!("Queue '{}' consumer failed: {msg}", cfg.name),
                    meta_json: None,
                });
                for job in &batch {
                    let exp = job.attempts.clamp(1, 6) as u32;
                    let delay = (1u64 << exp).min(300);
                    let _ = svc
                        .queue
                        .nack_fenced(job.id, job.attempts, delay, &msg)
                        .await;
                }
                Ok(0)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn collect_batches_for_target(
        &self,
        cfg: &QueueConfig,
        consumer_group: &str,
        consumer_pid: Option<&str>,
        max_concurrency: i64,
        batch_size: i64,
        lease_secs: i64,
        claimed_batches: &mut Vec<(
            tokio::sync::OwnedSemaphorePermit,
            QueueConfig,
            crate::core::model::Project,
            crate::core::model::Deployment,
            Vec<Job>,
        )>,
    ) -> Result<()> {
        let Some(consumer_pid) = consumer_pid else {
            return Ok(());
        };
        let Some(proj) = self.projects.get_project(consumer_pid).await? else {
            return Ok(());
        };
        let Some(dep_id) = proj.active_deployment_id.as_deref() else {
            return Ok(());
        };
        let Some(dep) = self.projects.get_deployment(dep_id).await? else {
            return Ok(());
        };
        if dep.artifact_path.is_none() {
            return Ok(());
        }
        let max_conc = max_concurrency.clamp(1, 32) as usize;
        let limit_key = if consumer_group.is_empty() {
            cfg.name.clone()
        } else {
            format!("{}:{consumer_group}", cfg.name)
        };
        let q_sem = self
            .limits
            .queue_concurrency
            .get_or_init(&limit_key, max_conc);
        let batch_cap = batch_size.clamp(1, 100) as usize;
        let lease_secs = lease_secs.max(5);

        for _ in 0..max_conc {
            let Ok(q_permit) = q_sem.try_acquire_owned() else {
                break;
            };
            let limit = self.take_queue_rate_budget(&limit_key, cfg.rate_limit_per_sec, batch_cap);
            if limit == 0 {
                drop(q_permit);
                break;
            }
            let batch = if consumer_group.is_empty() {
                self.queue.claim_batch(&cfg.name, limit, lease_secs).await?
            } else {
                self.queue
                    .claim_batch_for_group(&cfg.name, consumer_group, limit, lease_secs)
                    .await?
            };
            if batch.is_empty() {
                drop(q_permit);
                break;
            }
            let full_batch = batch.len() >= limit;
            claimed_batches.push((q_permit, cfg.clone(), proj.clone(), dep.clone(), batch));
            if !full_batch {
                break;
            }
        }
        Ok(())
    }

    async fn collect_claimed_queue_batches(
        &self,
    ) -> Result<
        Vec<(
            tokio::sync::OwnedSemaphorePermit,
            QueueConfig,
            crate::core::model::Project,
            crate::core::model::Deployment,
            Vec<Job>,
        )>,
    > {
        let queues = self.queue.list_queues().await?;
        let mut claimed_batches = Vec::new();

        for cfg in queues {
            let groups = self.queue.list_consumer_groups(&cfg.name).await?;
            if groups.is_empty() {
                self.collect_batches_for_target(
                    &cfg,
                    "",
                    cfg.consumer_project_id.as_deref(),
                    cfg.max_concurrency,
                    cfg.batch_size,
                    cfg.lease_secs,
                    &mut claimed_batches,
                )
                .await?;
            } else {
                for grp in groups {
                    self.collect_batches_for_target(
                        &cfg,
                        &grp.name,
                        grp.consumer_project_id
                            .as_deref()
                            .or(cfg.consumer_project_id.as_deref()),
                        grp.max_concurrency.unwrap_or(cfg.max_concurrency),
                        grp.batch_size.unwrap_or(cfg.batch_size),
                        grp.lease_secs.unwrap_or(cfg.lease_secs),
                        &mut claimed_batches,
                    )
                    .await?;
                }
            }
        }
        Ok(claimed_batches)
    }

    /// Poll all queues with a configured `consumer_project_id`, dispatch claimed batches to
    /// the Wasmtime runtime concurrently (bounded per queue), and apply `Ack` / `Retry` / `Dead` outcomes.
    pub async fn run_queue_dispatch_once(&self) -> Result<usize> {
        let claimed = self.collect_claimed_queue_batches().await?;
        let tasks = claimed
            .into_iter()
            .map(|(q_permit, cfg, proj, dep, batch)| {
                let svc = self.clone();
                Self::execute_claimed_queue_batch(svc, q_permit, cfg, proj, dep, batch)
            });

        let results = join_all(tasks).await;
        let mut dispatched = 0usize;
        for res in results {
            dispatched += res?;
        }
        Ok(dispatched)
    }

    /// Non-blocking queue dispatch tick for background loops: claims ready batches and spawns
    /// each batch onto its own Tokio task without stalling the maintenance loop on slow workers.
    pub async fn spawn_queue_dispatch_tick(&self) -> Result<usize> {
        let claimed = self.collect_claimed_queue_batches().await?;
        let mut jobs_spawned = 0usize;
        for (q_permit, cfg, proj, dep, batch) in claimed {
            jobs_spawned += batch.len();
            let svc = self.clone();
            let q_name = cfg.name.clone();
            tokio::spawn(async move {
                if let Err(e) =
                    Self::execute_claimed_queue_batch(svc, q_permit, cfg, proj, dep, batch).await
                {
                    tracing::warn!(queue = %q_name, error = %e, "background queue batch dispatch error");
                }
            });
        }
        Ok(jobs_spawned)
    }
}
