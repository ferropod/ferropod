use std::collections::HashMap;
use std::time::Instant;

use axum::{
    extract::{Path, State},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use base64::Engine as _;
use serde::Deserialize;
use uuid::Uuid;

use crate::core::model::{ActorMessage, FerroError, TargetEnv};
use crate::core::service::PlatformService;
use crate::gateway::guard::ApiError;

use super::AuthCaller;

fn default_message_kind() -> String {
    "message".to_string()
}

#[derive(Debug, Deserialize)]
pub(super) struct ActorSendReq {
    #[serde(default = "default_message_kind")]
    kind: String,
    payload: Option<String>,
    payload_base64: Option<String>,
    json: Option<serde_json::Value>,
    #[serde(default)]
    headers: HashMap<String, String>,
    target_env: Option<TargetEnv>,
}

pub(super) fn actor_routes(prefix: &str) -> Router<PlatformService> {
    Router::new()
        .route(
            &format!("{prefix}/{{id}}/actors/stats"),
            get(get_actor_stats),
        )
        .route(
            &format!("{prefix}/{{id}}/actors/{{class}}/{{actor_id}}/send"),
            post(send_actor_message),
        )
        .route(
            &format!("{prefix}/{{id}}/actors/{{class}}/{{actor_id}}/state"),
            get(get_actor_state),
        )
}

pub(super) async fn send_actor_message(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path((id, class, actor_id)): Path<(String, String, String)>,
    Json(req): Json<ActorSendReq>,
) -> Result<impl IntoResponse, ApiError> {
    let started = Instant::now();
    let payload = if let Some(b64) = req.payload_base64 {
        base64::engine::general_purpose::STANDARD
            .decode(b64.trim())
            .map_err(|e| {
                ApiError(FerroError::InvalidArgument(format!(
                    "invalid payload_base64: {e}"
                )))
            })?
    } else if let Some(text) = req.payload {
        text.into_bytes()
    } else if let Some(val) = req.json {
        val.to_string().into_bytes()
    } else {
        Vec::new()
    };

    let headers: Vec<(String, String)> = req.headers.into_iter().collect();
    let message = ActorMessage {
        kind: req.kind,
        payload,
        headers,
        request_id: format!("act_{}", Uuid::new_v4().simple()),
    };

    let (deployment_id, resp) = svc
        .send_actor_message(&caller, &id, &class, &actor_id, req.target_env, message)
        .await
        .map_err(ApiError)?;

    let mut resp_headers = serde_json::Map::new();
    for (k, v) in resp.headers {
        resp_headers.insert(k, serde_json::Value::String(v));
    }
    let body_base64 = base64::engine::general_purpose::STANDARD.encode(&resp.body);
    let body_text = String::from_utf8_lossy(&resp.body).into_owned();

    Ok(Json(serde_json::json!({
        "status": resp.status,
        "headers": resp_headers,
        "body": body_text,
        "body_base64": body_base64,
        "deployment_id": deployment_id,
        "actor_class": class,
        "actor_id": actor_id,
        "latency_ms": started.elapsed().as_secs_f64() * 1000.0,
    })))
}

pub(super) async fn get_actor_state(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path((id, class, actor_id)): Path<(String, String, String)>,
) -> Result<impl IntoResponse, ApiError> {
    let state = svc
        .get_actor_state(&caller, &id, &class, &actor_id)
        .await
        .map_err(ApiError)?;
    Ok(Json(state))
}

pub(super) async fn get_actor_stats(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let stats = svc.get_actor_stats(&caller, &id).await.map_err(ApiError)?;
    Ok(Json(stats))
}
