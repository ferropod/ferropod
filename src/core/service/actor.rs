use base64::Engine as _;
use chrono::Utc;
use futures_util::stream::{self, StreamExt};
use serde::Serialize;
use tracing::warn;
use uuid::Uuid;

use crate::core::model::{
    ActorMessage, ActorResponse, ActorRuntimeStats, Caller, FerroError, LogEntry, RequestCtx,
    Result, TargetEnv,
};
use crate::storage::actor_store::ActorAlarm;

use super::PlatformService;

const MAX_ACTOR_SEGMENT_LEN: usize = 128;

#[derive(Debug, Clone, Serialize)]
pub struct ActorKvStateEntry {
    pub key: String,
    pub value_base64: String,
    pub value_utf8: Option<String>,
    pub size: usize,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ActorStateView {
    pub project_id: String,
    pub actor_class: String,
    pub actor_id: String,
    pub active: bool,
    pub alarm_ms: Option<i64>,
    pub kv: Vec<ActorKvStateEntry>,
}

fn validate_actor_segment(label: &str, raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_ACTOR_SEGMENT_LEN {
        return Err(FerroError::InvalidArgument(format!(
            "{label} must be between 1 and {MAX_ACTOR_SEGMENT_LEN} characters"
        )));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(FerroError::InvalidArgument(format!(
            "invalid {label} '{raw}': only ASCII alphanumeric, '-', '_', and '.' are allowed"
        )));
    }
    Ok(trimmed.to_string())
}

impl PlatformService {
    /// Deliver a message to a Stateful Actor `(project, class, actor_id)` with strict per-ID serial execution.
    pub async fn send_actor_message(
        &self,
        caller: &Caller,
        project_id_or_name: &str,
        actor_class: &str,
        actor_id: &str,
        target_env: Option<TargetEnv>,
        mut message: ActorMessage,
    ) -> Result<(String, ActorResponse)> {
        let proj = self.get_project_internal(project_id_or_name).await?;
        Self::require_project_deploy(caller, &proj.id)?;

        let cls = validate_actor_segment("actor class", actor_class)?;
        let aid = validate_actor_segment("actor_id", actor_id)?;
        if message.request_id.trim().is_empty() {
            message.request_id = format!("act_{}", Uuid::new_v4().simple());
        }

        let dep_id = match target_env.unwrap_or(TargetEnv::Prod) {
            TargetEnv::Prod => proj.active_deployment_id.clone(),
            TargetEnv::Preview => proj.preview_deployment_id.clone(),
        }
        .ok_or_else(|| {
            FerroError::NotFound(format!(
                "project '{}' has no deployment for target env",
                proj.name
            ))
        })?;

        let dep = self
            .projects
            .get_deployment(&dep_id)
            .await?
            .ok_or_else(|| FerroError::NotFound(format!("deployment '{dep_id}'")))?;
        if dep.artifact_path.is_none() {
            return Err(FerroError::NotFound(format!(
                "deployment '{}' has no worker artifact",
                dep.id
            )));
        }

        let ctx = RequestCtx::new(proj.id.clone(), message.request_id.clone(), dep.clone())
            .with_project_limits(&proj);
        let resp = self
            .runtime
            .handle_actor_message(ctx, &cls, &aid, message)
            .await?;
        Ok((dep.id, resp))
    }

    /// Inspect persisted KV entries, pending alarm, and active residency of a Stateful Actor.
    pub async fn get_actor_state(
        &self,
        caller: &Caller,
        project_id_or_name: &str,
        actor_class: &str,
        actor_id: &str,
    ) -> Result<ActorStateView> {
        let proj = self.get_project_internal(project_id_or_name).await?;
        Self::require_project_read(caller, &proj.id)?;

        let cls = validate_actor_segment("actor class", actor_class)?;
        let aid = validate_actor_segment("actor_id", actor_id)?;

        let entries = self
            .actors
            .list(&proj.id, &cls, &aid, None, Some(10_000))
            .await?;
        let alarm_ms = self.actors.get_alarm(&proj.id, &cls, &aid).await?;
        let active = self.runtime.is_actor_active(&proj.id, &cls, &aid).await;

        let kv = entries
            .into_iter()
            .map(|e| {
                let value_utf8 = std::str::from_utf8(&e.value).ok().map(str::to_string);
                let size = e.value.len();
                let value_base64 = base64::engine::general_purpose::STANDARD.encode(&e.value);
                ActorKvStateEntry {
                    key: e.key,
                    value_base64,
                    value_utf8,
                    size,
                    updated_at: e.updated_at,
                }
            })
            .collect();

        Ok(ActorStateView {
            project_id: proj.id,
            actor_class: cls,
            actor_id: aid,
            active,
            alarm_ms,
            kv,
        })
    }

    /// Return Stateful Actor runtime statistics and currently active instances for a project.
    pub async fn get_actor_stats(
        &self,
        caller: &Caller,
        project_id_or_name: &str,
    ) -> Result<ActorRuntimeStats> {
        let proj = self.get_project_internal(project_id_or_name).await?;
        Self::require_project_read(caller, &proj.id)?;
        Ok(self.runtime.actor_stats(&proj.id).await)
    }

    /// Expose a wait future for new actor alarms so the maintenance dispatcher can wake promptly.
    pub fn actor_alarm_notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.actors.alarm_notified()
    }

    async fn dispatch_single_alarm(&self, alarm: ActorAlarm) {
        let proj = match self.projects.get_project(&alarm.project_id).await {
            Ok(Some(p)) => p,
            Ok(None) => {
                let _ = self
                    .actors
                    .complete_alarm(
                        &alarm.project_id,
                        &alarm.actor_class,
                        &alarm.actor_id,
                        alarm.scheduled_at_ms,
                    )
                    .await;
                return;
            }
            Err(e) => {
                warn!(error = %e, project_id = %alarm.project_id, "failed to load project for actor alarm");
                let _ = self
                    .actors
                    .release_alarm_claim(
                        &alarm.project_id,
                        &alarm.actor_class,
                        &alarm.actor_id,
                        alarm.scheduled_at_ms,
                        5_000,
                    )
                    .await;
                return;
            }
        };

        let Some(dep_id) = proj.active_deployment_id.as_deref() else {
            let _ = self
                .actors
                .complete_alarm(
                    &alarm.project_id,
                    &alarm.actor_class,
                    &alarm.actor_id,
                    alarm.scheduled_at_ms,
                )
                .await;
            return;
        };

        let dep = match self.projects.get_deployment(dep_id).await {
            Ok(Some(d)) if d.artifact_path.is_some() => d,
            _ => {
                let _ = self
                    .actors
                    .complete_alarm(
                        &alarm.project_id,
                        &alarm.actor_class,
                        &alarm.actor_id,
                        alarm.scheduled_at_ms,
                    )
                    .await;
                return;
            }
        };

        let request_id = format!("alarm_{}", Uuid::new_v4().simple());
        let ctx =
            RequestCtx::new(proj.id.clone(), request_id.clone(), dep).with_project_limits(&proj);

        match self
            .runtime
            .handle_actor_alarm(
                ctx,
                &alarm.actor_class,
                &alarm.actor_id,
                alarm.scheduled_at_ms,
            )
            .await
        {
            Ok(()) => {
                if let Err(e) = self
                    .actors
                    .complete_alarm(
                        &alarm.project_id,
                        &alarm.actor_class,
                        &alarm.actor_id,
                        alarm.scheduled_at_ms,
                    )
                    .await
                {
                    warn!(error = %e, "failed to complete fired actor alarm");
                }
            }
            Err(e) => {
                warn!(
                    error = %e,
                    project_id = %alarm.project_id,
                    actor_class = %alarm.actor_class,
                    actor_id = %alarm.actor_id,
                    "actor alarm handler failed"
                );
                self.logs.emit(LogEntry {
                    id: None,
                    ts: Utc::now().timestamp_millis(),
                    project_id: Some(alarm.project_id.clone()),
                    request_id: Some(request_id),
                    source: "runtime".into(),
                    level: "error".into(),
                    message: format!(
                        "Actor alarm '{}/{}' failed: {e}",
                        alarm.actor_class, alarm.actor_id
                    ),
                    meta_json: None,
                });
                let _ = self
                    .actors
                    .release_alarm_claim(
                        &alarm.project_id,
                        &alarm.actor_class,
                        &alarm.actor_id,
                        alarm.scheduled_at_ms,
                        5_000,
                    )
                    .await;
            }
        }
    }

    /// Claim and dispatch due actor alarms (rehydrating hibernated actors as needed).
    pub async fn dispatch_due_actor_alarms_tick(&self) -> Result<usize> {
        let now_ms = Utc::now().timestamp_millis();
        let alarms = self.actors.claim_due_alarms(now_ms, 30_000, 32).await?;
        let count = alarms.len();
        if count == 0 {
            return Ok(0);
        }
        stream::iter(alarms)
            .for_each_concurrent(16, |alarm| async move {
                self.dispatch_single_alarm(alarm).await;
            })
            .await;
        Ok(count)
    }
}
