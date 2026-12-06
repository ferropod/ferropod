use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::anyhow;
use chrono::Utc;
use tokio::sync::{mpsc, oneshot, Mutex};
use wasmtime::Store;
use wasmtime_wasi::p2::pipe::MemoryOutputPipe;

use crate::core::model::{
    ActiveActorInfo, ActorMessage, ActorResponse, ActorRuntimeStats, FerroError, RequestCtx, Result,
};

use super::host_bindings::HostState;
use super::{actor_wit, WasmtimeRuntime};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct ActorKey {
    pub project_id: String,
    pub actor_class: String,
    pub actor_id: String,
}

impl ActorKey {
    fn new(project_id: &str, actor_class: &str, actor_id: &str) -> Self {
        Self {
            project_id: project_id.to_string(),
            actor_class: actor_class.to_string(),
            actor_id: actor_id.to_string(),
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct ActorContext {
    pub project_id: String,
    pub actor_class: String,
    pub actor_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HibernateReason {
    Lru,
    Shutdown,
}

enum ActorCommand {
    Message {
        ctx: RequestCtx,
        message: ActorMessage,
        reply: oneshot::Sender<Result<ActorResponse>>,
    },
    Alarm {
        ctx: RequestCtx,
        scheduled_at_ms: i64,
        reply: oneshot::Sender<Result<()>>,
    },
    Hibernate {
        reason: HibernateReason,
        ack: oneshot::Sender<()>,
    },
}

struct ActiveEntry {
    tx: mpsc::Sender<ActorCommand>,
    deployment_id: String,
    last_used_seq: u64,
    last_used_ms: i64,
    messages_processed: u64,
}

#[derive(Default)]
struct ActiveRegistry {
    entries: HashMap<ActorKey, ActiveEntry>,
    reserved: HashSet<ActorKey>,
}

struct ResidentActor {
    store: Store<HostState>,
    instance: actor_wit::ActorWorker,
    deployment_id: String,
    stdout: MemoryOutputPipe,
    stderr: MemoryOutputPipe,
    stdout_flushed: usize,
    stderr_flushed: usize,
}

/// Manages Stateful Actor mailboxes, single-owner serial execution, warm Wasmtime instance
/// residency, idle hibernation, and LRU eviction.
pub(super) struct ActorManager {
    mailboxes: Mutex<HashMap<ActorKey, mpsc::Sender<ActorCommand>>>,
    active: Mutex<ActiveRegistry>,
    hibernated: std::sync::Mutex<HashSet<ActorKey>>,
    max_active_actors: usize,
    idle_timeout: Duration,
    mailbox_capacity: usize,
    seq: AtomicU64,
    total_messages: AtomicU64,
    total_alarms: AtomicU64,
    cold_starts: AtomicU64,
    warm_hits: AtomicU64,
    rehydrations: AtomicU64,
    hibernations_idle: AtomicU64,
    hibernations_lru: AtomicU64,
    mailbox_rejections: AtomicU64,
}

impl ActorManager {
    pub(super) fn new(
        max_active_actors: usize,
        idle_timeout_secs: u64,
        mailbox_capacity: usize,
    ) -> Self {
        Self {
            mailboxes: Mutex::new(HashMap::new()),
            active: Mutex::new(ActiveRegistry::default()),
            hibernated: std::sync::Mutex::new(HashSet::new()),
            max_active_actors: max_active_actors.max(1),
            idle_timeout: if idle_timeout_secs == 0 {
                Duration::ZERO
            } else {
                Duration::from_secs(idle_timeout_secs)
            },
            mailbox_capacity: mailbox_capacity.max(1),
            seq: AtomicU64::new(1),
            total_messages: AtomicU64::new(0),
            total_alarms: AtomicU64::new(0),
            cold_starts: AtomicU64::new(0),
            warm_hits: AtomicU64::new(0),
            rehydrations: AtomicU64::new(0),
            hibernations_idle: AtomicU64::new(0),
            hibernations_lru: AtomicU64::new(0),
            mailbox_rejections: AtomicU64::new(0),
        }
    }

    fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed)
    }

    fn mark_hibernated(&self, key: &ActorKey) {
        let mut guard = self.hibernated.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() >= 4096 {
            guard.clear();
        }
        guard.insert(key.clone());
    }

    fn take_hibernated(&self, key: &ActorKey) -> bool {
        let mut guard = self.hibernated.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(key)
    }

    async fn enqueue_command(
        &self,
        runtime: &Arc<WasmtimeRuntime>,
        key: &ActorKey,
        cmd: ActorCommand,
    ) -> Result<()> {
        let mut guard = self.mailboxes.lock().await;
        let tx = match guard.get(key) {
            Some(existing) if !existing.is_closed() => existing.clone(),
            _ => {
                let (tx, rx) = mpsc::channel(self.mailbox_capacity);
                guard.insert(key.clone(), tx.clone());
                tokio::spawn(run_actor_owner(
                    runtime.clone(),
                    key.clone(),
                    rx,
                    tx.clone(),
                ));
                tx
            }
        };

        match tx.try_send(cmd) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.mailbox_rejections.fetch_add(1, Ordering::Relaxed);
                Err(FerroError::RateLimited(format!(
                    "actor '{}/{}/{}' mailbox is full (capacity {})",
                    key.project_id, key.actor_class, key.actor_id, self.mailbox_capacity
                )))
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                // Respawn owner cleanly if previous task closed unexpectedly.
                let (new_tx, new_rx) = mpsc::channel(self.mailbox_capacity);
                guard.insert(key.clone(), new_tx.clone());
                tokio::spawn(run_actor_owner(
                    runtime.clone(),
                    key.clone(),
                    new_rx,
                    new_tx.clone(),
                ));
                Err(FerroError::Internal(anyhow!(
                    "actor '{}/{}/{}' mailbox closed unexpectedly",
                    key.project_id,
                    key.actor_class,
                    key.actor_id
                )))
            }
        }
    }

    pub(super) async fn send_message(
        &self,
        runtime: &Arc<WasmtimeRuntime>,
        ctx: RequestCtx,
        actor_class: &str,
        actor_id: &str,
        message: ActorMessage,
    ) -> Result<ActorResponse> {
        let key = ActorKey::new(&ctx.project_id, actor_class, actor_id);
        let (reply_tx, reply_rx) = oneshot::channel();
        self.enqueue_command(
            runtime,
            &key,
            ActorCommand::Message {
                ctx,
                message,
                reply: reply_tx,
            },
        )
        .await?;

        reply_rx.await.map_err(|_| {
            FerroError::Internal(anyhow!(
                "actor '{}/{}/{}' owner dropped reply channel",
                key.project_id,
                key.actor_class,
                key.actor_id
            ))
        })?
    }

    pub(super) async fn dispatch_alarm(
        &self,
        runtime: &Arc<WasmtimeRuntime>,
        ctx: RequestCtx,
        actor_class: &str,
        actor_id: &str,
        scheduled_at_ms: i64,
    ) -> Result<()> {
        let key = ActorKey::new(&ctx.project_id, actor_class, actor_id);
        let (reply_tx, reply_rx) = oneshot::channel();
        self.enqueue_command(
            runtime,
            &key,
            ActorCommand::Alarm {
                ctx,
                scheduled_at_ms,
                reply: reply_tx,
            },
        )
        .await?;

        reply_rx.await.map_err(|_| {
            FerroError::Internal(anyhow!(
                "actor '{}/{}/{}' owner dropped alarm reply channel",
                key.project_id,
                key.actor_class,
                key.actor_id
            ))
        })?
    }

    pub(super) async fn is_active(
        &self,
        project_id: &str,
        actor_class: &str,
        actor_id: &str,
    ) -> bool {
        let key = ActorKey::new(project_id, actor_class, actor_id);
        let guard = self.active.lock().await;
        guard.entries.contains_key(&key)
    }

    pub(super) async fn stats(&self, project_id: &str) -> ActorRuntimeStats {
        let guard = self.active.lock().await;
        let global_active_actors = guard.entries.len();
        let mut actors: Vec<ActiveActorInfo> = guard
            .entries
            .iter()
            .filter(|(k, _)| k.project_id == project_id)
            .map(|(k, entry)| ActiveActorInfo {
                actor_class: k.actor_class.clone(),
                actor_id: k.actor_id.clone(),
                deployment_id: entry.deployment_id.clone(),
                messages_processed: entry.messages_processed,
                last_used_ms: entry.last_used_ms,
            })
            .collect();
        drop(guard);

        actors.sort_by(|a, b| {
            a.actor_class
                .cmp(&b.actor_class)
                .then_with(|| a.actor_id.cmp(&b.actor_id))
        });

        ActorRuntimeStats {
            active_actors: actors.len(),
            global_active_actors,
            max_active_actors: self.max_active_actors,
            actor_idle_timeout_secs: self.idle_timeout.as_secs(),
            total_messages: self.total_messages.load(Ordering::Relaxed),
            total_alarms: self.total_alarms.load(Ordering::Relaxed),
            cold_starts: self.cold_starts.load(Ordering::Relaxed),
            warm_hits: self.warm_hits.load(Ordering::Relaxed),
            rehydrations: self.rehydrations.load(Ordering::Relaxed),
            hibernations_idle: self.hibernations_idle.load(Ordering::Relaxed),
            hibernations_lru: self.hibernations_lru.load(Ordering::Relaxed),
            mailbox_rejections: self.mailbox_rejections.load(Ordering::Relaxed),
            actors,
        }
    }

    pub(super) async fn hibernate_project(&self, project_id: &str) -> usize {
        let victims: Vec<mpsc::Sender<ActorCommand>> = {
            let mut guard = self.active.lock().await;
            let keys: Vec<ActorKey> = guard
                .entries
                .keys()
                .filter(|k| k.project_id == project_id)
                .cloned()
                .collect();
            let mut txs = Vec::with_capacity(keys.len());
            for k in keys {
                if let Some(entry) = guard.entries.remove(&k) {
                    txs.push(entry.tx);
                }
            }
            txs
        };

        let mut hibernated = 0usize;
        for tx in victims {
            let (ack_tx, ack_rx) = oneshot::channel();
            if tx
                .send(ActorCommand::Hibernate {
                    reason: HibernateReason::Shutdown,
                    ack: ack_tx,
                })
                .await
                .is_ok()
            {
                let _ = tokio::time::timeout(Duration::from_secs(5), ack_rx).await;
                hibernated += 1;
            }
        }
        hibernated
    }

    /// Reserve an active slot for `key`, evicting the least-recently-used warm actor if at capacity.
    async fn reserve_active_slot(&self, key: &ActorKey) -> SlotGuard<'_> {
        loop {
            let victim_tx = {
                let mut guard = self.active.lock().await;
                if guard.entries.contains_key(key) || guard.reserved.contains(key) {
                    guard.reserved.insert(key.clone());
                    return SlotGuard {
                        manager: self,
                        key: key.clone(),
                        committed: false,
                    };
                }
                if guard.entries.len() + guard.reserved.len() < self.max_active_actors {
                    guard.reserved.insert(key.clone());
                    return SlotGuard {
                        manager: self,
                        key: key.clone(),
                        committed: false,
                    };
                }
                let victim_key = guard
                    .entries
                    .iter()
                    .filter(|(k, _)| *k != key)
                    .min_by_key(|(_, entry)| entry.last_used_seq)
                    .map(|(k, _)| k.clone());
                victim_key.and_then(|vk| guard.entries.remove(&vk).map(|e| e.tx))
            };

            match victim_tx {
                Some(tx) => {
                    let (ack_tx, ack_rx) = oneshot::channel();
                    if tx
                        .send(ActorCommand::Hibernate {
                            reason: HibernateReason::Lru,
                            ack: ack_tx,
                        })
                        .await
                        .is_ok()
                    {
                        let _ = tokio::time::timeout(Duration::from_secs(5), ack_rx).await;
                    }
                }
                None => {
                    // Only in-flight reservations exist; yield briefly and retry.
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }
    }
}

struct SlotGuard<'a> {
    manager: &'a ActorManager,
    key: ActorKey,
    committed: bool,
}

impl<'a> SlotGuard<'a> {
    async fn commit(
        mut self,
        tx: mpsc::Sender<ActorCommand>,
        deployment_id: String,
        messages_processed: u64,
    ) {
        let seq = self.manager.next_seq();
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.manager.active.lock().await;
        guard.reserved.remove(&self.key);
        guard.entries.insert(
            self.key.clone(),
            ActiveEntry {
                tx,
                deployment_id,
                last_used_seq: seq,
                last_used_ms: now_ms,
                messages_processed,
            },
        );
        self.committed = true;
    }
}

impl Drop for SlotGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            if let Ok(mut guard) = self.manager.active.try_lock() {
                guard.reserved.remove(&self.key);
            }
        }
    }
}

fn effective_timeout_dur(runtime: &WasmtimeRuntime, ctx: &RequestCtx) -> Duration {
    let ms = ctx
        .timeout_ms
        .filter(|t| *t > 0)
        .unwrap_or_else(|| runtime.default_epoch_timeout_ms())
        .max(10);
    Duration::from_millis(ms)
}

fn flush_resident_stdio(runtime: &WasmtimeRuntime, ctx: &RequestCtx, res: &mut ResidentActor) {
    let stdout_all = res.stdout.contents();
    if stdout_all.len() > res.stdout_flushed {
        runtime.flush_stdio_slice(ctx, "info", &stdout_all[res.stdout_flushed..]);
        res.stdout_flushed = stdout_all.len();
    }
    let stderr_all = res.stderr.contents();
    if stderr_all.len() > res.stderr_flushed {
        runtime.flush_stdio_slice(ctx, "error", &stderr_all[res.stderr_flushed..]);
        res.stderr_flushed = stderr_all.len();
    }
}

async fn ensure_resident(
    runtime: &WasmtimeRuntime,
    key: &ActorKey,
    self_tx: &mpsc::Sender<ActorCommand>,
    ctx: &RequestCtx,
    resident: &mut Option<ResidentActor>,
    messages_processed: u64,
) -> Result<()> {
    if resident
        .as_ref()
        .is_some_and(|r| r.deployment_id != ctx.deployment.id)
    {
        *resident = None;
        let mut guard = runtime.actors.active.lock().await;
        guard.entries.remove(key);
    }

    if resident.is_some() {
        runtime.actors.warm_hits.fetch_add(1, Ordering::Relaxed);
        let seq = runtime.actors.next_seq();
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = runtime.actors.active.lock().await;
        if let Some(entry) = guard.entries.get_mut(key) {
            entry.last_used_seq = seq;
            entry.last_used_ms = now_ms;
        }
        return Ok(());
    }

    let slot = runtime.actors.reserve_active_slot(key).await;
    let loaded = match runtime.get_or_load_component(&ctx.deployment).await {
        Ok(l) => l,
        Err(e) => {
            drop(slot);
            let mut guard = runtime.actors.active.lock().await;
            guard.reserved.remove(key);
            return Err(e);
        }
    };
    let Some(actor_pre) = loaded.actor_pre.clone() else {
        drop(slot);
        let mut guard = runtime.actors.active.lock().await;
        guard.reserved.remove(key);
        return Err(FerroError::InvalidArgument(
            "deployed component does not export ferropod:actor/handler@0.1.0".into(),
        ));
    };

    let actor_ctx = ActorContext {
        project_id: key.project_id.clone(),
        actor_class: key.actor_class.clone(),
        actor_id: key.actor_id.clone(),
    };
    let (mut store, stdout, stderr) = match runtime.build_actor_store(ctx, actor_ctx) {
        Ok(parts) => parts,
        Err(e) => {
            drop(slot);
            let mut guard = runtime.actors.active.lock().await;
            guard.reserved.remove(key);
            return Err(e);
        }
    };

    let timeout_dur = effective_timeout_dur(runtime, ctx);
    let inst_res = tokio::time::timeout(timeout_dur, async {
        actor_pre
            .instantiate_async(&mut store)
            .await
            .map_err(WasmtimeRuntime::map_exec_err)
    })
    .await;

    let instance = match inst_res {
        Ok(Ok(inst)) => inst,
        Ok(Err(e)) => {
            drop(slot);
            let mut guard = runtime.actors.active.lock().await;
            guard.reserved.remove(key);
            return Err(e);
        }
        Err(_) => {
            drop(slot);
            let mut guard = runtime.actors.active.lock().await;
            guard.reserved.remove(key);
            return Err(FerroError::Internal(anyhow!(
                "actor instantiation timed out after {}ms",
                timeout_dur.as_millis()
            )));
        }
    };

    runtime.actors.cold_starts.fetch_add(1, Ordering::Relaxed);
    if runtime.actors.take_hibernated(key) {
        runtime.actors.rehydrations.fetch_add(1, Ordering::Relaxed);
    }

    slot.commit(
        self_tx.clone(),
        ctx.deployment.id.clone(),
        messages_processed,
    )
    .await;

    *resident = Some(ResidentActor {
        store,
        instance,
        deployment_id: ctx.deployment.id.clone(),
        stdout,
        stderr,
        stdout_flushed: 0,
        stderr_flushed: 0,
    });
    Ok(())
}

fn prepare_store_for_invocation(
    runtime: &WasmtimeRuntime,
    res: &mut ResidentActor,
    ctx: &RequestCtx,
) -> Duration {
    let timeout_dur = effective_timeout_dur(runtime, ctx);
    let data = res.store.data_mut();
    data.hostcalls_used = 0;
    data.ctx = ctx.clone();
    data.hooks.invocation_deadline = tokio::time::Instant::now() + timeout_dur;
    data.hooks.outbound_http_used.store(0, Ordering::Relaxed);
    res.store.epoch_deadline_async_yield_and_update(1);
    timeout_dur
}

async fn drop_resident_on_fault(
    runtime: &WasmtimeRuntime,
    key: &ActorKey,
    resident: &mut Option<ResidentActor>,
) {
    *resident = None;
    let mut guard = runtime.actors.active.lock().await;
    guard.entries.remove(key);
}

async fn update_active_after_exec(
    runtime: &WasmtimeRuntime,
    key: &ActorKey,
    messages_processed: u64,
) {
    let seq = runtime.actors.next_seq();
    let now_ms = Utc::now().timestamp_millis();
    let mut guard = runtime.actors.active.lock().await;
    if let Some(entry) = guard.entries.get_mut(key) {
        entry.last_used_seq = seq;
        entry.last_used_ms = now_ms;
        entry.messages_processed = messages_processed;
    }
}

async fn execute_message_cmd(
    runtime: &WasmtimeRuntime,
    key: &ActorKey,
    self_tx: &mpsc::Sender<ActorCommand>,
    resident: &mut Option<ResidentActor>,
    messages_processed: &mut u64,
    ctx: RequestCtx,
    message: ActorMessage,
) -> Result<ActorResponse> {
    runtime
        .actors
        .total_messages
        .fetch_add(1, Ordering::Relaxed);
    ensure_resident(runtime, key, self_tx, &ctx, resident, *messages_processed).await?;

    let res = resident.as_mut().expect("resident ensured");
    let timeout_dur = prepare_store_for_invocation(runtime, res, &ctx);

    let wit_msg = actor_wit::exports::ferropod::actor::handler::ActorMessage {
        kind: message.kind,
        payload: message.payload,
        headers: message.headers,
        request_id: message.request_id,
    };

    let actor_id = key.actor_id.clone();
    let call_res = tokio::time::timeout(timeout_dur, async {
        res.instance
            .ferropod_actor_handler()
            .call_on_message(&mut res.store, &actor_id, &wit_msg)
            .await
            .map_err(WasmtimeRuntime::map_exec_err)
    })
    .await;

    flush_resident_stdio(runtime, &ctx, res);

    match call_res {
        Ok(Ok(Ok(wit_resp))) => {
            *messages_processed += 1;
            update_active_after_exec(runtime, key, *messages_processed).await;
            Ok(ActorResponse {
                status: wit_resp.status,
                body: wit_resp.body,
                headers: wit_resp.headers,
            })
        }
        Ok(Ok(Err(guest_err))) => {
            update_active_after_exec(runtime, key, *messages_processed).await;
            Err(FerroError::Internal(anyhow!(
                "actor on-message error: {guest_err}"
            )))
        }
        Ok(Err(wasm_err)) => {
            drop_resident_on_fault(runtime, key, resident).await;
            Err(wasm_err)
        }
        Err(_) => {
            drop_resident_on_fault(runtime, key, resident).await;
            Err(FerroError::Internal(anyhow!(
                "actor on-message timed out (epoch interrupt) after {}ms",
                timeout_dur.as_millis()
            )))
        }
    }
}

async fn execute_alarm_cmd(
    runtime: &WasmtimeRuntime,
    key: &ActorKey,
    self_tx: &mpsc::Sender<ActorCommand>,
    resident: &mut Option<ResidentActor>,
    messages_processed: &mut u64,
    ctx: RequestCtx,
    scheduled_at_ms: i64,
) -> Result<()> {
    runtime.actors.total_alarms.fetch_add(1, Ordering::Relaxed);
    ensure_resident(runtime, key, self_tx, &ctx, resident, *messages_processed).await?;

    let res = resident.as_mut().expect("resident ensured");
    let timeout_dur = prepare_store_for_invocation(runtime, res, &ctx);

    let actor_id = key.actor_id.clone();
    let call_res = tokio::time::timeout(timeout_dur, async {
        res.instance
            .ferropod_actor_handler()
            .call_on_alarm(&mut res.store, &actor_id, scheduled_at_ms)
            .await
            .map_err(WasmtimeRuntime::map_exec_err)
    })
    .await;

    flush_resident_stdio(runtime, &ctx, res);

    match call_res {
        Ok(Ok(Ok(()))) => {
            *messages_processed += 1;
            update_active_after_exec(runtime, key, *messages_processed).await;
            Ok(())
        }
        Ok(Ok(Err(guest_err))) => {
            update_active_after_exec(runtime, key, *messages_processed).await;
            Err(FerroError::Internal(anyhow!(
                "actor on-alarm error: {guest_err}"
            )))
        }
        Ok(Err(wasm_err)) => {
            drop_resident_on_fault(runtime, key, resident).await;
            Err(wasm_err)
        }
        Err(_) => {
            drop_resident_on_fault(runtime, key, resident).await;
            Err(FerroError::Internal(anyhow!(
                "actor on-alarm timed out (epoch interrupt) after {}ms",
                timeout_dur.as_millis()
            )))
        }
    }
}

async fn run_actor_owner(
    runtime: Arc<WasmtimeRuntime>,
    key: ActorKey,
    mut rx: mpsc::Receiver<ActorCommand>,
    self_tx: mpsc::Sender<ActorCommand>,
) {
    let mut resident: Option<ResidentActor> = None;
    let mut messages_processed: u64 = 0;
    let mut pending_cmd: Option<ActorCommand> = None;
    let idle_timeout = runtime.actors.idle_timeout;

    loop {
        let cmd = if let Some(c) = pending_cmd.take() {
            c
        } else if idle_timeout > Duration::ZERO && resident.is_some() {
            tokio::select! {
                biased;
                maybe_cmd = rx.recv() => {
                    match maybe_cmd {
                        Some(c) => c,
                        None => break,
                    }
                }
                _ = tokio::time::sleep(idle_timeout) => {
                    // Respect strict lock order: mailboxes -> active.
                    let mut mb_guard = runtime.actors.mailboxes.lock().await;
                    match rx.try_recv() {
                        Ok(c) => {
                            drop(mb_guard);
                            c
                        }
                        Err(_) => {
                            if resident.take().is_some() {
                                runtime
                                    .actors
                                    .hibernations_idle
                                    .fetch_add(1, Ordering::Relaxed);
                                runtime.actors.mark_hibernated(&key);
                            }
                            {
                                let mut act_guard = runtime.actors.active.lock().await;
                                act_guard.entries.remove(&key);
                                act_guard.reserved.remove(&key);
                            }
                            mb_guard.remove(&key);
                            break;
                        }
                    }
                }
            }
        } else {
            match rx.recv().await {
                Some(c) => c,
                None => break,
            }
        };

        match cmd {
            ActorCommand::Message {
                ctx,
                message,
                reply,
            } => {
                let res = execute_message_cmd(
                    &runtime,
                    &key,
                    &self_tx,
                    &mut resident,
                    &mut messages_processed,
                    ctx,
                    message,
                )
                .await;
                let _ = reply.send(res);
            }
            ActorCommand::Alarm {
                ctx,
                scheduled_at_ms,
                reply,
            } => {
                let res = execute_alarm_cmd(
                    &runtime,
                    &key,
                    &self_tx,
                    &mut resident,
                    &mut messages_processed,
                    ctx,
                    scheduled_at_ms,
                )
                .await;
                let _ = reply.send(res);
            }
            ActorCommand::Hibernate { reason, ack } => {
                if resident.take().is_some() {
                    match reason {
                        HibernateReason::Lru => {
                            runtime
                                .actors
                                .hibernations_lru
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        HibernateReason::Shutdown => {}
                    }
                    runtime.actors.mark_hibernated(&key);
                }
                {
                    let mut act_guard = runtime.actors.active.lock().await;
                    act_guard.entries.remove(&key);
                    act_guard.reserved.remove(&key);
                }
                let _ = ack.send(());

                let mut mb_guard = runtime.actors.mailboxes.lock().await;
                match rx.try_recv() {
                    Ok(next) => {
                        pending_cmd = Some(next);
                    }
                    Err(_) => {
                        mb_guard.remove(&key);
                        break;
                    }
                }
            }
        }
    }

    // Defensive cleanup in case loop exited via channel close.
    drop(resident);
    let mut act_guard = runtime.actors.active.lock().await;
    act_guard.entries.remove(&key);
    act_guard.reserved.remove(&key);
}
