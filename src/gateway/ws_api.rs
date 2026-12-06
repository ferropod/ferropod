use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{Request, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use base64::Engine as _;
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tracing::{debug, warn};
use uuid::Uuid;

use crate::core::model::{Deployment, FerroError, RequestCtx, TargetEnv, WsConnectEvent};
use crate::core::service::PlatformService;
use crate::gateway::guard::ApiError;
use crate::gateway::local_api::has_unsafe_path_segments;
use crate::gateway::ws_hub::{WsConnectionCommand, WsPayload};
use crate::gateway::ws_proto::{
    self, WsFrameReader, WsMessage, WsProtoError, DEFAULT_MAX_WS_PAYLOAD_BYTES,
};
use crate::web::api::AuthCaller;

#[derive(Debug, Deserialize)]
pub struct WsConnectQuery {
    env: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct WsStatsQuery {
    project_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct WsBroadcastReq {
    project_id: Option<String>,
    room: Option<String>,
    tag: Option<String>,
    conn_id: Option<String>,
    message: Option<String>,
    binary_base64: Option<String>,
    exclude_conn_id: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct WsBroadcastResp {
    pub project_id: String,
    pub delivered: usize,
}

fn parse_target_env(raw: Option<&str>) -> std::result::Result<Option<TargetEnv>, ApiError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None | Some("prod") | Some("production") => Ok(Some(TargetEnv::Prod)),
        Some("preview") => Ok(Some(TargetEnv::Preview)),
        Some(other) => Err(ApiError(FerroError::InvalidArgument(format!(
            "invalid env '{other}', expected 'prod' or 'preview'"
        )))),
    }
}

pub async fn ws_project_root_handler(
    State(svc): State<PlatformService>,
    Path(project_id): Path<String>,
    Query(q): Query<WsConnectQuery>,
    req: Request<Body>,
) -> Response {
    handle_ws_project_request(svc, project_id, "/".to_string(), q, req).await
}

pub async fn ws_project_subpath_handler(
    State(svc): State<PlatformService>,
    Path((project_id, rest)): Path<(String, String)>,
    Query(q): Query<WsConnectQuery>,
    req: Request<Body>,
) -> Response {
    let subpath = format!("/{}", rest.trim_start_matches('/'));
    handle_ws_project_request(svc, project_id, subpath, q, req).await
}

async fn handle_ws_project_request(
    svc: PlatformService,
    project_id: String,
    subpath: String,
    q: WsConnectQuery,
    req: Request<Body>,
) -> Response {
    if has_unsafe_path_segments(req.uri().path()) || has_unsafe_path_segments(&subpath) {
        return (StatusCode::BAD_REQUEST, "invalid request path").into_response();
    }
    if !ws_proto::is_websocket_upgrade(req.headers()) {
        return (
            StatusCode::UPGRADE_REQUIRED,
            "WebSocket upgrade required (Upgrade: websocket)",
        )
            .into_response();
    }
    let target_env = match parse_target_env(q.env.as_deref()) {
        Ok(env) => env,
        Err(err) => return err.into_response(),
    };
    let (proj, dep) = match svc.resolve_ws_deployment(&project_id, target_env).await {
        Ok(pair) => pair,
        Err(err) => return ApiError(err).into_response(),
    };
    if !svc.deployment_supports_websocket(&dep).await {
        return (
            StatusCode::BAD_REQUEST,
            "deployment does not export ferropod:websocket/handler",
        )
            .into_response();
    }
    handle_ws_upgrade_for_deployment(svc, proj.id, dep, req, Some(subpath)).await
}

/// Perform an RFC 6455 HTTP/1.1 Upgrade and spawn a hibernating WebSocket session task.
pub async fn handle_ws_upgrade_for_deployment(
    svc: PlatformService,
    project_id: String,
    dep: Deployment,
    req: Request<Body>,
    override_path: Option<String>,
) -> Response {
    let accept = match ws_proto::validate_handshake(req.method(), req.headers()) {
        Ok(accept) => accept,
        Err(WsProtoError::HandshakeError(code, msg)) => return (code, msg).into_response(),
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };

    let path = override_path.unwrap_or_else(|| req.uri().path().to_string());
    let query = req.uri().query().unwrap_or("").to_string();
    let headers: Vec<(String, String)> = req
        .headers()
        .iter()
        .filter_map(|(name, val)| {
            val.to_str()
                .ok()
                .map(|v| (name.as_str().to_string(), v.to_string()))
        })
        .collect();

    let on_upgrade = hyper::upgrade::on(req);
    let resp = ws_proto::handshake_response(&accept);

    tokio::spawn(async move {
        let upgraded = match on_upgrade.await {
            Ok(up) => up,
            Err(e) => {
                debug!(project_id = %project_id, error = %e, "websocket upgrade failed");
                return;
            }
        };
        let io = TokioIo::new(upgraded);
        run_ws_session(svc, project_id, dep, io, path, query, headers).await;
    });

    resp
}

async fn run_ws_session<S>(
    svc: PlatformService,
    project_id: String,
    dep: Deployment,
    io: S,
    path: String,
    query: String,
    headers: Vec<(String, String)>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let conn_id = format!("ws_{}", Uuid::new_v4().simple());
    let (mut cmd_rx, conn_guard) = match svc.ws_hub().register_connection(&project_id, &conn_id) {
        Ok(pair) => pair,
        Err(e) => {
            let (_, mut write_half) = tokio::io::split(io);
            let _ = ws_proto::write_close(&mut write_half, 1013, &e.to_string()).await;
            return;
        }
    };

    let (read_half, mut write_half) = tokio::io::split(io);

    let connect_ctx = RequestCtx::new(
        project_id.clone(),
        format!("wsc_{}", Uuid::new_v4().simple()),
        dep.clone(),
    );
    let connect_event = WsConnectEvent {
        conn_id: conn_id.clone(),
        path,
        query,
        headers,
    };
    if let Err(e) = svc.invoke_ws_connect(connect_ctx, connect_event).await {
        warn!(project_id = %project_id, conn_id = %conn_id, error = %e, "ws on-connect rejected");
        let _ = ws_proto::write_close(&mut write_half, 1008, &e.to_string()).await;
        drop(cmd_rx);
        drop(conn_guard);
        return;
    }

    let mut reader = WsFrameReader::new(read_half, DEFAULT_MAX_WS_PAYLOAD_BYTES, true);
    let (close_code, close_reason, needs_drain): (u16, String, bool) = loop {
        tokio::select! {
            frame_res = reader.next_message() => {
                match frame_res {
                    Ok(Some(WsMessage::Ping(data))) => {
                        if ws_proto::write_pong(&mut write_half, &data).await.is_err() {
                            break (1006, "write error".into(), false);
                        }
                    }
                    Ok(Some(WsMessage::Pong(_))) => {}
                    Ok(Some(msg @ (WsMessage::Text(_) | WsMessage::Binary(_)))) => {
                        let payload = match msg {
                            WsMessage::Text(t) => WsPayload::Text(t),
                            WsMessage::Binary(b) => WsPayload::Binary(b),
                            _ => unreachable!(),
                        };
                        svc.ws_hub().record_message_in();
                        let msg_ctx = RequestCtx::new(
                            project_id.clone(),
                            format!("wsm_{}", Uuid::new_v4().simple()),
                            dep.clone(),
                        );
                        if let Err(e) = svc.invoke_ws_message(msg_ctx, &conn_id, payload).await {
                            warn!(project_id = %project_id, conn_id = %conn_id, error = %e, "ws on-message failed");
                            let _ = ws_proto::write_close(&mut write_half, 1011, "worker error").await;
                            break (1011, "worker error".into(), false);
                        }
                    }
                    Ok(Some(WsMessage::Close(info))) => {
                        let (c, r) = info.unwrap_or((1000, String::new()));
                        let _ = ws_proto::write_close(&mut write_half, c, &r).await;
                        break (c, r, false);
                    }
                    Ok(None) => {
                        break (1006, "connection closed".into(), false);
                    }
                    Err(e) => {
                        let code = e.close_code();
                        let reason = match e {
                            WsProtoError::PayloadTooLarge => "message too big".to_string(),
                            WsProtoError::InvalidUtf8 => "invalid UTF-8".to_string(),
                            WsProtoError::ProtocolError(msg) => msg.to_string(),
                            WsProtoError::Io(_) | WsProtoError::HandshakeError(_, _) => {
                                break (1006, "io error".into(), false);
                            }
                        };
                        let _ = ws_proto::write_close(&mut write_half, code, &reason).await;
                        break (code, reason, true);
                    }
                }
            }
            cmd_opt = cmd_rx.recv() => {
                match cmd_opt {
                    Some(WsConnectionCommand::Send(payload)) => {
                        let res = match payload {
                            WsPayload::Text(t) => ws_proto::write_text(&mut write_half, &t).await,
                            WsPayload::Binary(b) => ws_proto::write_binary(&mut write_half, &b).await,
                        };
                        if res.is_err() {
                            break (1006, "write error".into(), false);
                        }
                    }
                    Some(WsConnectionCommand::Close { code, reason }) => {
                        let _ = ws_proto::write_close(&mut write_half, code, &reason).await;
                        break (code, reason, false);
                    }
                    None => {
                        break (1000, "closed".into(), false);
                    }
                }
            }
        }
    };

    // Stop buffering new outbound commands before invoking on-close so any room broadcast
    // during on-close skips this closing socket while still allowing attachment inspection.
    drop(cmd_rx);
    let _ = write_half.shutdown().await;
    // Drain unread bytes briefly only after protocol/size errors so closing the TCP socket
    // does not emit a kernel RST before the peer reads our Close frame.
    let mut read_half = reader.into_inner();
    if needs_drain {
        let _ = tokio::time::timeout(std::time::Duration::from_millis(50), async {
            let mut sink = [0u8; 8192];
            let mut drained = 0usize;
            while drained < 2 * 1024 * 1024 {
                match read_half.read(&mut sink).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => drained += n,
                }
            }
        })
        .await;
    }
    drop(read_half);
    drop(write_half);

    let close_ctx = RequestCtx::new(
        project_id.clone(),
        format!("wsx_{}", Uuid::new_v4().simple()),
        dep,
    );
    if let Err(e) = svc
        .invoke_ws_close(close_ctx, &conn_id, close_code, &close_reason)
        .await
    {
        debug!(project_id = %project_id, conn_id = %conn_id, error = %e, "ws on-close failed");
    }
    drop(conn_guard);
}

pub async fn ws_stats_handler(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Query(q): Query<WsStatsQuery>,
) -> std::result::Result<impl IntoResponse, ApiError> {
    let stats = svc
        .ws_stats(&caller, q.project_id.as_deref())
        .await
        .map_err(ApiError)?;
    Ok(Json(stats))
}

pub async fn ws_broadcast_handler(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Json(req): Json<WsBroadcastReq>,
) -> std::result::Result<impl IntoResponse, ApiError> {
    let payload = match (req.message, req.binary_base64) {
        (Some(msg), None) => WsPayload::Text(msg),
        (None, Some(b64)) => {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(b64.trim())
                .map_err(|e| {
                    ApiError(FerroError::InvalidArgument(format!(
                        "invalid binary_base64 payload: {e}"
                    )))
                })?;
            WsPayload::Binary(bytes)
        }
        (Some(_), Some(_)) => {
            return Err(ApiError(FerroError::InvalidArgument(
                "specify either 'message' or 'binary_base64', not both".into(),
            )));
        }
        (None, None) => {
            return Err(ApiError(FerroError::InvalidArgument(
                "either 'message' or 'binary_base64' is required".into(),
            )));
        }
    };

    let (project_id, delivered) = svc
        .ws_broadcast(
            &caller,
            req.project_id.as_deref(),
            req.room.as_deref(),
            req.tag.as_deref(),
            req.conn_id.as_deref(),
            payload,
            req.exclude_conn_id.as_deref(),
        )
        .await
        .map_err(ApiError)?;

    Ok(Json(WsBroadcastResp {
        project_id,
        delivered,
    }))
}
