use std::time::Duration;

use anyhow::anyhow;

use crate::core::model::{Deployment, FerroError, RequestCtx, Result, WsConnectEvent};
use crate::gateway::ws_hub::WsPayload;
use crate::gateway::ws_proto::DEFAULT_MAX_WS_PAYLOAD_BYTES;

use super::host_bindings::HostState;
use super::{wit_ws_handler, wit_ws_hub, WasmtimeRuntime};

fn payload_to_ws(payload: wit_ws_hub::Payload) -> std::result::Result<WsPayload, String> {
    match payload {
        wit_ws_hub::Payload::Text(s) => {
            if s.len() > DEFAULT_MAX_WS_PAYLOAD_BYTES {
                return Err(format!(
                    "websocket text payload ({} bytes) exceeds {} byte limit",
                    s.len(),
                    DEFAULT_MAX_WS_PAYLOAD_BYTES
                ));
            }
            Ok(WsPayload::Text(s))
        }
        wit_ws_hub::Payload::Binary(b) => {
            if b.len() > DEFAULT_MAX_WS_PAYLOAD_BYTES {
                return Err(format!(
                    "websocket binary payload ({} bytes) exceeds {} byte limit",
                    b.len(),
                    DEFAULT_MAX_WS_PAYLOAD_BYTES
                ));
            }
            Ok(WsPayload::Binary(b))
        }
    }
}

impl wit_ws_hub::Host for HostState {
    async fn send(
        &mut self,
        conn_id: String,
        data: wit_ws_hub::Payload,
    ) -> std::result::Result<bool, String> {
        self.consume_hostcall("ws.send")?;
        let payload = payload_to_ws(data)?;
        self.svc
            .ws_hub()
            .send(&self.ctx.project_id, &conn_id, payload)
            .await
            .map_err(|e| e.to_string())
    }

    async fn broadcast_room(
        &mut self,
        room: String,
        data: wit_ws_hub::Payload,
        exclude_conn_id: Option<String>,
    ) -> std::result::Result<u32, String> {
        self.consume_hostcall("ws.broadcast_room")?;
        let payload = payload_to_ws(data)?;
        let count = self
            .svc
            .ws_hub()
            .broadcast_room(
                &self.ctx.project_id,
                &room,
                payload,
                exclude_conn_id.as_deref(),
            )
            .await
            .map_err(|e| e.to_string())?;
        Ok(u32::try_from(count).unwrap_or(u32::MAX))
    }

    async fn broadcast_tag(
        &mut self,
        tag: String,
        data: wit_ws_hub::Payload,
        exclude_conn_id: Option<String>,
    ) -> std::result::Result<u32, String> {
        self.consume_hostcall("ws.broadcast_tag")?;
        let payload = payload_to_ws(data)?;
        let count = self
            .svc
            .ws_hub()
            .broadcast_tag(
                &self.ctx.project_id,
                &tag,
                payload,
                exclude_conn_id.as_deref(),
            )
            .await
            .map_err(|e| e.to_string())?;
        Ok(u32::try_from(count).unwrap_or(u32::MAX))
    }

    async fn join_room(
        &mut self,
        conn_id: String,
        room: String,
    ) -> std::result::Result<bool, String> {
        self.consume_hostcall("ws.join_room")?;
        self.svc
            .ws_hub()
            .join_room(&self.ctx.project_id, &conn_id, &room)
            .map_err(|e| e.to_string())
    }

    async fn leave_room(
        &mut self,
        conn_id: String,
        room: String,
    ) -> std::result::Result<bool, String> {
        self.consume_hostcall("ws.leave_room")?;
        self.svc
            .ws_hub()
            .leave_room(&self.ctx.project_id, &conn_id, &room)
            .map_err(|e| e.to_string())
    }

    async fn add_tag(&mut self, conn_id: String, tag: String) -> std::result::Result<bool, String> {
        self.consume_hostcall("ws.add_tag")?;
        self.svc
            .ws_hub()
            .add_tag(&self.ctx.project_id, &conn_id, &tag)
            .map_err(|e| e.to_string())
    }

    async fn close(
        &mut self,
        conn_id: String,
        code: u16,
        reason: String,
    ) -> std::result::Result<bool, String> {
        self.consume_hostcall("ws.close")?;
        self.svc
            .ws_hub()
            .close(&self.ctx.project_id, &conn_id, code, &reason)
            .await
            .map_err(|e| e.to_string())
    }

    async fn set_attachment(
        &mut self,
        conn_id: String,
        data: Option<Vec<u8>>,
    ) -> std::result::Result<(), String> {
        self.consume_hostcall("ws.set_attachment")?;
        let found = self
            .svc
            .ws_hub()
            .set_attachment(&self.ctx.project_id, &conn_id, data)
            .map_err(|e| e.to_string())?;
        if !found {
            return Err(format!("websocket connection '{conn_id}' not found"));
        }
        Ok(())
    }

    async fn get_attachment(
        &mut self,
        conn_id: String,
    ) -> std::result::Result<Option<Vec<u8>>, String> {
        self.consume_hostcall("ws.get_attachment")?;
        Ok(self
            .svc
            .ws_hub()
            .get_attachment(&self.ctx.project_id, &conn_id))
    }
}

pub(super) enum WsDispatchEvent<'a> {
    Connect(WsConnectEvent),
    Message {
        conn_id: &'a str,
        msg: WsPayload,
    },
    Close {
        conn_id: &'a str,
        code: u16,
        reason: &'a str,
    },
}

impl WasmtimeRuntime {
    pub(super) async fn supports_ws_component(&self, deployment: &Deployment) -> Result<bool> {
        if deployment.artifact_path.is_none() {
            return Ok(false);
        }
        let loaded = self.get_or_load_component(deployment).await?;
        Ok(loaded.ws_pre.is_some())
    }

    /// Invoke a single WebSocket lifecycle event on-demand and drop the `Store` immediately
    /// after returning so idle sockets remain parked with zero active Wasm instances.
    pub(super) async fn invoke_ws_event(
        &self,
        ctx: RequestCtx,
        event: WsDispatchEvent<'_>,
    ) -> Result<()> {
        let loaded = self.get_or_load_component(&ctx.deployment).await?;
        let ws_pre = loaded.ws_pre.clone().ok_or_else(|| {
            FerroError::InvalidArgument("worker does not export ferropod:websocket/handler".into())
        })?;

        let svc = self.service()?;
        let _inv_guard = svc.ws_hub().begin_wasm_invocation();
        let (mut store, stdout, stderr) = self.build_store(&ctx)?;

        let eff_timeout_ms = ctx
            .timeout_ms
            .filter(|t| *t > 0)
            .unwrap_or_else(|| self.default_epoch_timeout_ms())
            .max(10);
        let timeout_dur = Duration::from_millis(eff_timeout_ms);

        let exec = tokio::time::timeout(timeout_dur, async {
            let worker = ws_pre
                .instantiate_async(&mut store)
                .await
                .map_err(Self::map_exec_err)?;
            let handler = worker.ferropod_websocket_handler();
            match event {
                WsDispatchEvent::Connect(ev) => {
                    let wit_ev = wit_ws_handler::ConnectEvent {
                        conn_id: ev.conn_id,
                        path: ev.path,
                        query: ev.query,
                        headers: ev.headers,
                    };
                    handler
                        .call_on_connect(&mut store, &wit_ev)
                        .await
                        .map_err(Self::map_exec_err)
                }
                WsDispatchEvent::Message { conn_id, msg } => {
                    let wit_msg = match msg {
                        WsPayload::Text(t) => wit_ws_handler::Message::Text(t),
                        WsPayload::Binary(b) => wit_ws_handler::Message::Binary(b),
                    };
                    handler
                        .call_on_message(&mut store, conn_id, &wit_msg)
                        .await
                        .map_err(Self::map_exec_err)
                }
                WsDispatchEvent::Close {
                    conn_id,
                    code,
                    reason,
                } => handler
                    .call_on_close(&mut store, conn_id, code, reason)
                    .await
                    .map_err(Self::map_exec_err),
            }
        })
        .await;

        self.flush_stdio_logs(&ctx, &stdout, &stderr);
        drop(store);

        let guest_res = match exec {
            Ok(res) => res?,
            Err(_) => {
                return Err(FerroError::Internal(anyhow!(
                    "websocket worker execution timed out (epoch interrupt) after {}ms",
                    eff_timeout_ms
                )));
            }
        };

        guest_res.map_err(|e| FerroError::Internal(anyhow!("websocket worker error: {e}")))
    }
}
