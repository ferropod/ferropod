use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use axum::http::{Method, StatusCode};
use base64::Engine as _;
use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};

use ferropod::core::model::{ProjectOpts, TargetEnv, TokenScope};
use ferropod::core::service::CreateDeploymentInput;
use ferropod::gateway::router::build_router;
use ferropod::gateway::ws_hub::{LocalWsPubSub, WsHubRegistry, WsPubSub, WsPubSubMessage};
use ferropod::gateway::ws_proto::{
    compute_accept_key, write_frame, OpCode, WsFrameReader, WsMessage, DEFAULT_MAX_WS_PAYLOAD_BYTES,
};

use crate::common::{json_req, setup_harness, TestHarness};

static WS_WORKER_WASM: OnceLock<Vec<u8>> = OnceLock::new();

fn ws_test_worker_bytes() -> Bytes {
    let bytes = WS_WORKER_WASM.get_or_init(|| {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let worker_manifest = manifest_dir.join("tests/fixtures/ws_test_worker/Cargo.toml");
        let target_dir = PathBuf::from("/root/Project/ferropod/target/ws-test-worker");
        let status = Command::new("cargo")
            .args([
                "build",
                "--manifest-path",
                worker_manifest.to_str().unwrap(),
                "--target",
                "wasm32-wasip2",
                "--release",
                "--target-dir",
                target_dir.to_str().unwrap(),
            ])
            .status()
            .expect("failed to invoke cargo build for ws_test_worker");
        assert!(status.success(), "building ws_test_worker failed");
        let wasm_path = target_dir.join("wasm32-wasip2/release/ws_test_worker.wasm");
        std::fs::read(&wasm_path).expect("failed to read compiled ws_test_worker.wasm")
    });
    Bytes::from(bytes.clone())
}

struct RawWsClient {
    reader: WsFrameReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}

impl RawWsClient {
    async fn connect(
        addr: SocketAddr,
        host_header: &str,
        path_and_query: &str,
    ) -> std::result::Result<Self, (u16, String)> {
        let mut stream = TcpStream::connect(addr)
            .await
            .expect("connect to gateway tcp listener");

        let nonce = uuid::Uuid::new_v4().into_bytes();
        let key = base64::engine::general_purpose::STANDARD.encode(nonce);
        let expected_accept = compute_accept_key(&key);

        let req = format!(
            "GET {path_and_query} HTTP/1.1\r\n\
             Host: {host_header}\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Key: {key}\r\n\
             Sec-WebSocket-Version: 13\r\n\
             \r\n"
        );
        stream.write_all(req.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();

        let mut buf = Vec::with_capacity(1024);
        let mut tmp = [0u8; 1024];
        let header_end = loop {
            let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut tmp))
                .await
                .expect("timed out reading HTTP upgrade response")
                .expect("read upgrade response");
            assert!(n > 0, "unexpected EOF during HTTP upgrade");
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
            assert!(buf.len() < 16 * 1024, "HTTP response headers too large");
        };

        let head_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
        let trailing = &buf[header_end + 4..];

        let mut lines = head_str.split("\r\n");
        let status_line = lines.next().unwrap_or("");
        let status_code = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        if status_code != 101 {
            return Err((status_code, head_str));
        }

        let mut accept_hdr = None;
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                if k.trim().eq_ignore_ascii_case("sec-websocket-accept") {
                    accept_hdr = Some(v.trim().to_string());
                }
            }
        }
        assert_eq!(
            accept_hdr.as_deref(),
            Some(expected_accept.as_str()),
            "Sec-WebSocket-Accept mismatch"
        );

        let (read_half, write_half) = stream.into_split();
        let reader = WsFrameReader::with_initial_bytes(
            read_half,
            DEFAULT_MAX_WS_PAYLOAD_BYTES * 2,
            false,
            trailing,
        );
        Ok(Self {
            reader,
            writer: write_half,
        })
    }

    async fn send_text(&mut self, text: &str) {
        let mask = [0x12, 0x34, 0x56, 0x78];
        write_frame(
            &mut self.writer,
            true,
            OpCode::Text,
            Some(mask),
            text.as_bytes(),
        )
        .await
        .unwrap();
    }

    async fn send_binary(&mut self, data: &[u8]) {
        let mask = [0x21, 0x43, 0x65, 0x87];
        write_frame(&mut self.writer, true, OpCode::Binary, Some(mask), data)
            .await
            .unwrap();
    }

    async fn send_ping(&mut self, data: &[u8]) {
        let mask = [0xaa, 0xbb, 0xcc, 0xdd];
        write_frame(&mut self.writer, true, OpCode::Ping, Some(mask), data)
            .await
            .unwrap();
    }

    async fn send_fragmented_text(&mut self, parts: &[&str]) {
        let mask = [0x9a, 0xbc, 0xde, 0xf0];
        for (i, part) in parts.iter().enumerate() {
            let fin = i + 1 == parts.len();
            let opcode = if i == 0 {
                OpCode::Text
            } else {
                OpCode::Continuation
            };
            write_frame(&mut self.writer, fin, opcode, Some(mask), part.as_bytes())
                .await
                .unwrap();
        }
    }

    async fn send_close(&mut self, code: u16, reason: &str) {
        let mask = [0x55, 0x66, 0x77, 0x88];
        let mut payload = Vec::with_capacity(2 + reason.len());
        payload.extend_from_slice(&code.to_be_bytes());
        payload.extend_from_slice(reason.as_bytes());
        write_frame(&mut self.writer, true, OpCode::Close, Some(mask), &payload)
            .await
            .unwrap();
    }

    async fn send_raw(&mut self, bytes: &[u8]) {
        self.writer.write_all(bytes).await.unwrap();
        self.writer.flush().await.unwrap();
    }

    async fn recv_message(&mut self) -> Option<WsMessage> {
        tokio::time::timeout(Duration::from_secs(5), self.reader.next_message())
            .await
            .expect("timed out waiting for server WebSocket frame")
            .expect("frame decode error")
    }

    async fn expect_text_matching(&mut self, needle: &str) -> String {
        match self.recv_message().await {
            Some(WsMessage::Text(t)) => {
                assert!(t.contains(needle), "expected '{needle}' in '{t}'");
                t
            }
            other => panic!("expected Text containing '{needle}', got {other:?}"),
        }
    }
}

async fn spawn_gateway(h: &TestHarness) -> (SocketAddr, axum::Router) {
    let app = build_router(h.svc.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app_clone = app.clone();
    tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app_clone.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });
    (addr, app)
}

async fn deploy_ws_project(h: &TestHarness, name: &str, wasm: Bytes) -> String {
    let proj = h
        .svc
        .create_project_with_opts(&h.admin, name, ProjectOpts::default())
        .await
        .unwrap();
    let dep = h
        .svc
        .create_deployment(
            &h.admin,
            &proj.id,
            CreateDeploymentInput {
                artifact_path: Some("ws_worker.wasm".into()),
                artifact_bytes: Some(wasm),
                target_env: Some(TargetEnv::Prod),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(dep.status, "active");
    proj.id
}

struct SpyWsPubSub {
    calls: AtomicUsize,
    messages: Mutex<Vec<WsPubSubMessage>>,
    inner: LocalWsPubSub,
}

impl SpyWsPubSub {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            messages: Mutex::new(Vec::new()),
            inner: LocalWsPubSub,
        }
    }
}

#[async_trait]
impl WsPubSub for SpyWsPubSub {
    async fn publish(&self, registry: &WsHubRegistry, msg: WsPubSubMessage) -> usize {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.messages.lock().unwrap().push(msg.clone());
        self.inner.publish(registry, msg).await
    }

    async fn close_connection(
        &self,
        registry: &WsHubRegistry,
        project_id: &str,
        conn_id: &str,
        code: u16,
        reason: &str,
    ) -> bool {
        self.inner
            .close_connection(registry, project_id, conn_id, code, reason)
            .await
    }
}

#[tokio::test]
async fn native_ws_frames_protocol_errors_and_route_upgrade() {
    let h = setup_harness().await;
    let wasm = ws_test_worker_bytes();
    let proj_id = deploy_ws_project(&h, "ws-proto-app", wasm).await;
    h.svc
        .upsert_route(&h.admin, "ws.example.test", &proj_id, TargetEnv::Prod)
        .await
        .unwrap();
    let (addr, _) = spawn_gateway(&h).await;

    // 1. Host-routed WebSocket upgrade + Text + Binary + Ping/Pong + Fragmentation
    let mut c1 = RawWsClient::connect(addr, "ws.example.test", "/chat?user=alice")
        .await
        .expect("upgrade on custom route");
    c1.expect_text_matching("connected:").await;

    // Ping -> auto-Pong (without invoking Wasm)
    let inv_before_ping = h.svc.ws_hub().stats(None).total_wasm_invocations;
    c1.send_ping(b"heartbeat-42").await;
    assert_eq!(
        c1.recv_message().await,
        Some(WsMessage::Pong(b"heartbeat-42".to_vec()))
    );
    assert_eq!(
        h.svc.ws_hub().stats(None).total_wasm_invocations,
        inv_before_ping,
        "Ping/Pong must be handled in Rust host without waking Wasm"
    );

    // Binary frame round-trip
    let bin = vec![0x00, 0xfe, 0x01, 0x7f, 0xff];
    c1.send_binary(&bin).await;
    assert_eq!(c1.recv_message().await, Some(WsMessage::Binary(bin)));

    // Fragmented Text frame reassembly
    c1.send_fragmented_text(&["frag-", "hello-", "world"]).await;
    assert_eq!(
        c1.recv_message().await,
        Some(WsMessage::Text("echo:frag-hello-world".into()))
    );

    // Worker-initiated close via hub::close
    c1.send_text("close:4001:bye-from-worker").await;
    assert_eq!(
        c1.recv_message().await,
        Some(WsMessage::Close(Some((4001, "bye-from-worker".into()))))
    );

    // 2. Oversized frame (> 1 MiB) -> Close 1009
    let mut c2 = RawWsClient::connect(addr, "127.0.0.1", &format!("/_ws/{proj_id}/stream"))
        .await
        .expect("upgrade on /_ws/{project_id}");
    c2.expect_text_matching("connected:").await;
    let oversized = vec![b'x'; DEFAULT_MAX_WS_PAYLOAD_BYTES + 128];
    let mask = [0x11, 0x22, 0x33, 0x44];
    write_frame(&mut c2.writer, true, OpCode::Text, Some(mask), &oversized)
        .await
        .unwrap();
    match c2.recv_message().await {
        Some(WsMessage::Close(Some((code, _)))) => assert_eq!(code, 1009),
        other => panic!("expected Close(1009) for oversized frame, got {other:?}"),
    }

    // 3. Protocol error (unmasked client frame) -> Close 1002
    let mut c3 = RawWsClient::connect(addr, "127.0.0.1", &format!("/_ws/{proj_id}"))
        .await
        .expect("upgrade");
    c3.expect_text_matching("connected:").await;
    // Send raw unmasked Text frame: FIN=1, opcode=1, masked=0, len=2, "hi"
    c3.send_raw(&[0x81, 0x02, b'h', b'i']).await;
    match c3.recv_message().await {
        Some(WsMessage::Close(Some((code, _)))) => assert_eq!(code, 1002),
        other => panic!("expected Close(1002) for unmasked frame, got {other:?}"),
    }

    // 4. on-connect rejection (?reject=1) -> Close 1008
    let mut c4 = RawWsClient::connect(addr, "127.0.0.1", &format!("/_ws/{proj_id}?reject=1"))
        .await
        .expect("HTTP upgrade completes before on-connect decides");
    match c4.recv_message().await {
        Some(WsMessage::Close(Some((code, reason)))) => {
            assert_eq!(code, 1008);
            assert!(reason.contains("rejected by worker"));
        }
        other => panic!("expected Close(1008) on rejected connect, got {other:?}"),
    }
}

#[tokio::test]
async fn ws_rooms_tags_hibernation_attachments_on_close_and_custom_pubsub() {
    let h = setup_harness().await;
    let wasm = ws_test_worker_bytes();
    let proj_a = deploy_ws_project(&h, "ws-room-a", wasm.clone()).await;
    let proj_b = deploy_ws_project(&h, "ws-room-b", wasm).await;
    let (addr, app) = spawn_gateway(&h).await;

    // Install custom WsPubSub spy hook
    let spy = Arc::new(SpyWsPubSub::new());
    h.svc.ws_hub().set_pubsub(spy.clone());

    // Connect 2 clients to proj_a and 1 client to proj_b (same room name "lobby"!)
    let mut a1 = RawWsClient::connect(
        addr,
        "127.0.0.1",
        &format!("/_ws/{proj_a}?room=lobby&tag=vip&user=alice"),
    )
    .await
    .unwrap();
    a1.expect_text_matching("connected:").await;

    let mut a2 = RawWsClient::connect(
        addr,
        "127.0.0.1",
        &format!("/_ws/{proj_a}?room=lobby&user=bob"),
    )
    .await
    .unwrap();
    a2.expect_text_matching("connected:").await;

    let mut b1 = RawWsClient::connect(
        addr,
        "127.0.0.1",
        &format!("/_ws/{proj_b}?room=lobby&tag=vip&user=mallory"),
    )
    .await
    .unwrap();
    b1.expect_text_matching("connected:").await;

    // Hibernation verification: 3 sockets are connected, 0 active Wasm instances!
    let stats = h.svc.ws_hub().stats(None);
    assert_eq!(stats.active_sockets, 3);
    assert_eq!(
        stats.active_wasm_invocations, 0,
        "idle sockets must remain hibernated with 0 active Wasm instances"
    );
    assert_eq!(stats.active_rooms, 2); // proj_a:lobby and proj_b:lobby
    assert_eq!(stats.active_tags, 2); // proj_a:vip and proj_b:vip

    // Attachment preserved across hibernation (on-connect set user=alice, on-message reads it!)
    a1.send_text("whoami").await;
    assert_eq!(
        a1.recv_message().await,
        Some(WsMessage::Text("att:alice".into()))
    );
    assert_eq!(h.svc.ws_hub().stats(None).active_wasm_invocations, 0);

    // Room fan-out in proj_a (broadcast to others in room) — must NOT reach proj_b!
    a1.send_text("room_others:lobby:hello-room").await;
    a1.expect_text_matching("room_others_sent:1").await;
    assert_eq!(
        a2.recv_message().await,
        Some(WsMessage::Text("hello-room".into()))
    );

    // Tag fan-out in proj_a (only a1 has tag "vip")
    a2.send_text("tag_send:vip:vip-alert").await;
    a2.expect_text_matching("tag_sent:1").await;
    assert_eq!(
        a1.recv_message().await,
        Some(WsMessage::Text("vip-alert".into()))
    );

    // Verify b1 in proj_b received NONE of proj_a's room/tag broadcasts
    b1.send_text("whoami").await;
    assert_eq!(
        b1.recv_message().await,
        Some(WsMessage::Text("att:mallory".into()))
    );

    // Verify custom WsPubSub hook intercepted all published messages
    assert!(spy.calls.load(Ordering::Relaxed) >= 5);

    // Verify on-close reads attachment & notifies room when a2 disconnects!
    a2.send_text("attach:notify_room:lobby:bob").await;
    assert_eq!(
        a2.recv_message().await,
        Some(WsMessage::Text("attached".into()))
    );
    a2.send_close(1000, "goodbye").await;
    assert_eq!(
        a2.recv_message().await,
        Some(WsMessage::Close(Some((1000, "goodbye".into()))))
    );
    drop(a2);

    // a1 receives the on-close room notification from bob's on_close handler!
    assert_eq!(
        a1.recv_message().await,
        Some(WsMessage::Text("closed:bob:1000".into()))
    );

    // Wait briefly for a2's conn_guard drop to finish after on-close
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Check RBAC-protected REST API: GET /_api/v1/ws/stats and POST /_api/v1/ws/broadcast
    let (unauth_code, _) = json_req(&app, Method::GET, "/_api/v1/ws/stats", None, None).await;
    assert_eq!(unauth_code, StatusCode::UNAUTHORIZED);

    let (_tok_a_meta, tok_a) = h
        .svc
        .create_token(
            &h.admin,
            "proj-a-tok",
            TokenScope::Project(proj_a.clone()),
            None,
        )
        .await
        .unwrap();
    let (_tok_ro_meta, tok_ro) = h
        .svc
        .create_token(&h.admin, "ro-tok", TokenScope::Readonly, None)
        .await
        .unwrap();

    // Project A token can read its own stats, forbidden from Project B stats
    let (st_ok, st_body) =
        json_req(&app, Method::GET, "/_api/v1/ws/stats", Some(&tok_a), None).await;
    assert_eq!(st_ok, StatusCode::OK);
    let st_json: serde_json::Value = serde_json::from_slice(&st_body).unwrap();
    assert_eq!(st_json["project_sockets"], 1);
    assert_eq!(st_json["active_wasm_invocations"], 0);

    let (st_forbid, _) = json_req(
        &app,
        Method::GET,
        &format!("/_api/v1/ws/stats?project_id={proj_b}"),
        Some(&tok_a),
        None,
    )
    .await;
    assert_eq!(st_forbid, StatusCode::FORBIDDEN);

    // Readonly token cannot broadcast; Project A token cannot broadcast to Project B; Admin/Project A can broadcast to Project A
    let (ro_bcast, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/ws/broadcast",
        Some(&tok_ro),
        Some(serde_json::json!({
            "project_id": proj_a,
            "room": "lobby",
            "message": "nope"
        })),
    )
    .await;
    assert_eq!(ro_bcast, StatusCode::FORBIDDEN);

    let (cross_bcast, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/ws/broadcast",
        Some(&tok_a),
        Some(serde_json::json!({
            "project_id": proj_b,
            "room": "lobby",
            "message": "cross-tenant"
        })),
    )
    .await;
    assert_eq!(cross_bcast, StatusCode::FORBIDDEN);

    let (ok_bcast, bcast_body) = json_req(
        &app,
        Method::POST,
        "/_api/v1/ws/broadcast",
        Some(&tok_a),
        Some(serde_json::json!({
            "project_id": proj_a,
            "room": "lobby",
            "message": "from-api"
        })),
    )
    .await;
    assert_eq!(ok_bcast, StatusCode::OK);
    let bcast_json: serde_json::Value = serde_json::from_slice(&bcast_body).unwrap();
    assert_eq!(bcast_json["delivered"], 1);
    assert_eq!(
        a1.recv_message().await,
        Some(WsMessage::Text("from-api".into()))
    );

    // Cleanly close remaining clients
    a1.send_close(1000, "done").await;
    assert_eq!(
        a1.recv_message().await,
        Some(WsMessage::Close(Some((1000, "done".into()))))
    );
    drop(a1);
    b1.send_close(1000, "done").await;
    assert_eq!(
        b1.recv_message().await,
        Some(WsMessage::Close(Some((1000, "done".into()))))
    );
    drop(b1);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let final_stats = h.svc.ws_hub().stats(None);
        if final_stats.active_sockets == 0 && final_stats.active_wasm_invocations == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for active_sockets to reach 0, got {final_stats:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
