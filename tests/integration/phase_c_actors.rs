//! Phase C Items 12, 13 & 14: Stateful Actors (Durable Objects-style execution),
//! warm in-memory state + idle hibernation/rehydration, LRU eviction,
//! atomic per-actor KV transactions, durable alarms, and RBAC-checked API endpoints.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::process::Command;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use bytes::Bytes;
use futures_util::future::join_all;
use http_body_util::BodyExt;
use tokio::sync::watch;
use tower::ServiceExt;

use ferropod::config::Config;
use ferropod::core::model::{Bindings, TargetEnv, TokenScope};
use ferropod::core::service::CreateDeploymentInput;
use ferropod::dispatcher::maintenance::run_maintenance_loop;
use ferropod::gateway::router::build_router;
use ferropod::runtime::wit_compat::{
    WitCompatibilityRegistry, EMBEDDED_ACTOR_WIT, EMBEDDED_PLATFORM_WIT,
};
use ferropod::runtime::WasmtimeRuntime;
use ferropod::storage::actor_store::{ActorTxOp, TursoActorStore};

use crate::common::{setup_harness, setup_harness_with, TestHarness};

static TEST_ACTOR_WASM: OnceLock<Vec<u8>> = OnceLock::new();

fn test_actor_wasm_bytes() -> Bytes {
    let bytes = TEST_ACTOR_WASM.get_or_init(|| {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let actor_manifest = manifest_dir.join("tests/fixtures/test_actor/Cargo.toml");
        let target_dir = std::env::var_os("CARGO_TARGET_DIR")
            .map(|p| PathBuf::from(p).join("test-actor"))
            .unwrap_or_else(|| manifest_dir.join("target/test-actor"));
        let status = Command::new("cargo")
            .args([
                "build",
                "--manifest-path",
                actor_manifest.to_str().unwrap(),
                "--target",
                "wasm32-wasip2",
                "--release",
                "--target-dir",
                target_dir.to_str().unwrap(),
            ])
            .status()
            .expect("failed to invoke cargo build for test_actor");
        assert!(status.success(), "building test_actor failed");
        let wasm_path = target_dir.join("wasm32-wasip2/release/test_actor.wasm");
        std::fs::read(&wasm_path).expect("failed to read compiled test_actor.wasm")
    });
    Bytes::from(bytes.clone())
}

async fn api_call(
    app: &axum::Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let req = if let Some(val) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        builder.body(Body::from(val.to_string())).unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let raw = resp.into_body().collect().await.unwrap().to_bytes();
    let json = serde_json::from_slice(&raw).unwrap_or_else(
        |_| serde_json::json!({ "raw": String::from_utf8_lossy(&raw).into_owned() }),
    );
    (status, json)
}

async fn deploy_actor_app(h: &TestHarness, name: &str) -> (String, axum::Router) {
    let wasm = test_actor_wasm_bytes();
    let proj = h.svc.create_project(&h.admin, name, None).await.unwrap();
    let (artifact_path, _, _) = h
        .svc
        .upload_project_artifact(&h.admin, &proj.id, "actor.wasm", wasm)
        .await
        .unwrap();
    let dep = h
        .svc
        .create_deployment(
            &h.admin,
            &proj.id,
            CreateDeploymentInput {
                artifact_path: Some(artifact_path),
                bindings: Bindings::default(),
                target_env: Some(TargetEnv::Prod),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    h.svc
        .promote_deployment(&h.admin, &proj.id, Some(&dep.id))
        .await
        .unwrap();
    let app = build_router(h.svc.clone());
    (proj.id, app)
}

async fn send_actor(
    app: &axum::Router,
    token: &str,
    project_id: &str,
    class: &str,
    actor_id: &str,
    kind: &str,
    payload: Option<&str>,
) -> (StatusCode, serde_json::Value) {
    let mut body = serde_json::json!({ "kind": kind });
    if let Some(p) = payload {
        body["payload"] = serde_json::Value::String(p.to_string());
    }
    api_call(
        app,
        Method::POST,
        &format!("/_api/v1/apps/{project_id}/actors/{class}/{actor_id}/send"),
        Some(token),
        Some(body),
    )
    .await
}

fn parse_actor_body(resp_json: &serde_json::Value) -> serde_json::Value {
    let body_str = resp_json["body"]
        .as_str()
        .expect("actor response missing string body");
    serde_json::from_str(body_str).expect("actor body is not valid JSON")
}

#[tokio::test]
async fn wit_compat_registers_actor_namespace_and_preserves_platform_baseline() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = Config::for_profile(
        ferropod::config::Profile::LowMem,
        "127.0.0.1:0".parse().unwrap(),
        tmp.path().to_path_buf(),
        "actor-wit-compat-test-master-key-32b".into(),
    );
    let rt = WasmtimeRuntime::new(cfg).unwrap();
    let registry = WitCompatibilityRegistry::default_policy();
    registry.verify_wit_contract(EMBEDDED_PLATFORM_WIT).unwrap();
    registry
        .verify_actor_wit_contract(EMBEDDED_ACTOR_WIT)
        .unwrap();

    let wasm = test_actor_wasm_bytes();
    let report = rt.inspect_component_wit(&wasm).unwrap();
    assert!(report.compatible);
    assert!(
        report.detected_worlds.contains(&"actor-worker".to_string()),
        "expected actor-worker in detected_worlds, got {:?}",
        report.detected_worlds
    );
    assert!(
        report
            .matched_interfaces
            .iter()
            .any(|m| m.name.starts_with("ferropod:actor/storage@0.1.0")),
        "missing ferropod:actor/storage@0.1.0 match: {:?}",
        report.matched_interfaces
    );
    assert!(
        report
            .matched_interfaces
            .iter()
            .any(|m| m.name.starts_with("ferropod:actor/handler@0.1.0")),
        "missing ferropod:actor/handler@0.1.0 match: {:?}",
        report.matched_interfaces
    );
}

#[tokio::test]
async fn actor_strict_serial_execution_under_concurrent_requests_and_parallel_distinct_ids() {
    // Admin API concurrency permits are `max_concurrency / 2`; raise it so all 24 requests
    // reach the actor mailbox concurrently instead of being rejected at the HTTP gate.
    let h = setup_harness_with(|cfg| {
        cfg.max_concurrency = 256;
    })
    .await;
    let (pid, app) = deploy_actor_app(&h, "actor-serial-app").await;

    // 24 concurrent requests to the SAME actor ID with an internal 5ms read-modify-write delay.
    // Any concurrent overlap inside the guest would drop increments below 24.
    let mut futs = Vec::with_capacity(24);
    for _ in 0..24 {
        futs.push(send_actor(
            &app,
            &h.admin_token,
            &pid,
            "counter",
            "room-alpha",
            "inc_slow",
            None,
        ));
    }
    let results = join_all(futs).await;

    let mut mem_counts = BTreeSet::new();
    let mut persisted_counts = BTreeSet::new();
    for (status, json) in results {
        assert_eq!(status, StatusCode::OK, "unexpected response: {json}");
        assert_eq!(json["status"], 200);
        let inner = parse_actor_body(&json);
        mem_counts.insert(inner["mem_count"].as_u64().unwrap());
        persisted_counts.insert(inner["persisted_count"].as_u64().unwrap());
    }
    let expected: BTreeSet<u64> = (1..=24).collect();
    assert_eq!(mem_counts, expected);
    assert_eq!(persisted_counts, expected);

    // Verify durable state via GET /state.
    let (st_code, st_json) = api_call(
        &app,
        Method::GET,
        &format!("/_api/v1/apps/{pid}/actors/counter/room-alpha/state"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(st_code, StatusCode::OK);
    assert_eq!(st_json["active"], true);
    let kv = st_json["kv"].as_array().unwrap();
    let p_entry = kv.iter().find(|e| e["key"] == "persisted_count").unwrap();
    assert_eq!(p_entry["value_utf8"], "24");

    // Distinct actor IDs run concurrently (4 * 150ms should finish well under 450ms).
    let started = Instant::now();
    let parallel_futs = (1..=4).map(|i| {
        let aid = format!("parallel-{i}");
        let app = app.clone();
        let tok = h.admin_token.clone();
        let pid = pid.clone();
        async move { send_actor(&app, &tok, &pid, "counter", &aid, "slow_echo", Some("150")).await }
    });
    let parallel_res = join_all(parallel_futs).await;
    let elapsed = started.elapsed();
    for (status, json) in parallel_res {
        assert_eq!(status, StatusCode::OK, "parallel actor error: {json}");
    }
    assert!(
        elapsed < Duration::from_millis(450),
        "distinct actor IDs appear serialized; elapsed={elapsed:?}"
    );
}

#[tokio::test]
async fn actor_warm_state_idle_hibernation_and_transparent_wakeup() {
    let h = setup_harness_with(|cfg| {
        cfg.actor_idle_timeout_secs = 1;
    })
    .await;
    let (pid, app) = deploy_actor_app(&h, "actor-hibernate-app").await;

    for expected in 1..=3u64 {
        let (status, json) = send_actor(
            &app,
            &h.admin_token,
            &pid,
            "session",
            "user-42",
            "inc",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "inc failed: {json}");
        let body = parse_actor_body(&json);
        assert_eq!(body["mem_count"], expected);
        assert_eq!(body["persisted_count"], expected);
    }

    let (stats_code, stats_warm) = api_call(
        &app,
        Method::GET,
        &format!("/_api/v1/apps/{pid}/actors/stats"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(stats_code, StatusCode::OK);
    assert_eq!(stats_warm["active_actors"], 1);
    assert!(stats_warm["warm_hits"].as_u64().unwrap() >= 2);

    // Wait for idle hibernation (1s timeout -> active_actors drops to 0).
    let mut hibernated = false;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(150)).await;
        let (code, s) = api_call(
            &app,
            Method::GET,
            &format!("/_api/v1/apps/{pid}/actors/stats"),
            Some(&h.admin_token),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::OK);
        if s["active_actors"] == 0 && s["hibernations_idle"].as_u64().unwrap() >= 1 {
            hibernated = true;
            break;
        }
    }
    assert!(hibernated, "actor did not hibernate within idle timeout");

    let (st_code, st_hib) = api_call(
        &app,
        Method::GET,
        &format!("/_api/v1/apps/{pid}/actors/session/user-42/state"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(st_code, StatusCode::OK);
    assert_eq!(st_hib["active"], false);

    // Transparent wake-up: linear memory resets (mem_count == 1) while durable KV continues (persisted_count == 4).
    let (wake_code, wake_json) = send_actor(
        &app,
        &h.admin_token,
        &pid,
        "session",
        "user-42",
        "inc",
        None,
    )
    .await;
    assert_eq!(wake_code, StatusCode::OK);
    let wake_body = parse_actor_body(&wake_json);
    assert_eq!(
        wake_body["mem_count"], 1,
        "expected fresh Wasm linear memory after hibernation"
    );
    assert_eq!(wake_body["persisted_count"], 4);

    let (_, stats_after) = api_call(
        &app,
        Method::GET,
        &format!("/_api/v1/apps/{pid}/actors/stats"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(stats_after["active_actors"], 1);
    assert!(stats_after["rehydrations"].as_u64().unwrap() >= 1);
}

#[tokio::test]
async fn actor_atomic_commit_tx_commit_and_rollback() {
    // 1) Direct TursoActorStore atomic rollback test
    let tmp = tempfile::tempdir().unwrap();
    let store = TursoActorStore::open(&tmp.path().join("actors.db"))
        .await
        .unwrap();
    store
        .put("prj", "cls", "id1", "k1", b"initial")
        .await
        .unwrap();
    let err = store
        .commit_tx(
            "prj",
            "cls",
            "id1",
            vec![
                ActorTxOp::Put {
                    key: "k1".into(),
                    value: b"mutated".to_vec(),
                },
                ActorTxOp::Put {
                    key: "k2".into(),
                    value: b"new_key".to_vec(),
                },
                ActorTxOp::Put {
                    key: String::new(),
                    value: b"bad".to_vec(),
                },
            ],
        )
        .await;
    assert!(err.is_err(), "expected empty key in commit_tx to fail");
    assert_eq!(
        store.get("prj", "cls", "id1", "k1").await.unwrap(),
        Some(b"initial".to_vec())
    );
    assert_eq!(store.get("prj", "cls", "id1", "k2").await.unwrap(), None);

    // 2) End-to-end Wasm guest commit_tx commit & rollback via HTTP API
    let h = setup_harness().await;
    let (pid, app) = deploy_actor_app(&h, "actor-tx-app").await;

    let (c_code, c_json) = send_actor(
        &app,
        &h.admin_token,
        &pid,
        "ledger",
        "acct-1",
        "tx_commit",
        None,
    )
    .await;
    assert_eq!(c_code, StatusCode::OK, "tx_commit failed: {c_json}");
    let c_body = parse_actor_body(&c_json);
    assert_eq!(c_body["committed"], true);
    assert_eq!(c_body["keys"], serde_json::json!(["tx_a", "tx_b"]));

    let (r_code, r_json) = send_actor(
        &app,
        &h.admin_token,
        &pid,
        "ledger",
        "acct-1",
        "tx_rollback",
        None,
    )
    .await;
    assert_eq!(r_code, StatusCode::OK, "tx_rollback failed: {r_json}");
    let r_body = parse_actor_body(&r_json);
    assert_eq!(r_body["rolled_back"], true);
    assert_eq!(r_body["tx_a"], "before");
    assert_eq!(r_body["ghost_exists"], false);

    // Check delete & list operations as well.
    let (l_code, l_json) = send_actor(
        &app,
        &h.admin_token,
        &pid,
        "ledger",
        "acct-1",
        "kv_list",
        Some("tx_"),
    )
    .await;
    assert_eq!(l_code, StatusCode::OK);
    assert_eq!(parse_actor_body(&l_json)["count"], 2);

    let (d_code, _) = send_actor(
        &app,
        &h.admin_token,
        &pid,
        "ledger",
        "acct-1",
        "kv_delete",
        Some("tx_b"),
    )
    .await;
    assert_eq!(d_code, StatusCode::OK);

    let (_, st_json) = api_call(
        &app,
        Method::GET,
        &format!("/_api/v1/apps/{pid}/actors/ledger/acct-1/state"),
        Some(&h.admin_token),
        None,
    )
    .await;
    let keys: Vec<&str> = st_json["kv"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["key"].as_str())
        .collect();
    assert_eq!(keys, vec!["tx_a"]);
}

#[tokio::test]
async fn actor_durable_alarm_wakes_hibernated_actor() {
    let h = setup_harness_with(|cfg| {
        cfg.actor_idle_timeout_secs = 1;
    })
    .await;
    let (pid, app) = deploy_actor_app(&h, "actor-alarm-app").await;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let maint_svc = h.svc.clone();
    let maint_handle = tokio::spawn(async move {
        run_maintenance_loop(maint_svc, shutdown_rx).await;
    });

    // Schedule + cancel sanity check first.
    let (s0, _) = send_actor(
        &app,
        &h.admin_token,
        &pid,
        "timer",
        "job-cancel",
        "schedule_alarm",
        Some("60000"),
    )
    .await;
    assert_eq!(s0, StatusCode::OK);
    let (c0, c0_json) = send_actor(
        &app,
        &h.admin_token,
        &pid,
        "timer",
        "job-cancel",
        "cancel_alarm",
        None,
    )
    .await;
    assert_eq!(c0, StatusCode::OK);
    assert_eq!(parse_actor_body(&c0_json)["cleared"], true);

    // Schedule alarm 1600ms from now so the actor (idle_timeout=1s) hibernates before alarm fires.
    let (s1, s1_json) = send_actor(
        &app,
        &h.admin_token,
        &pid,
        "timer",
        "job-wake",
        "schedule_alarm",
        Some("1600"),
    )
    .await;
    assert_eq!(s1, StatusCode::OK, "schedule_alarm failed: {s1_json}");
    let scheduled_at = parse_actor_body(&s1_json)["scheduled_at_ms"]
        .as_i64()
        .unwrap();

    // Confirm alarm is recorded in state.
    let (_, st_before) = api_call(
        &app,
        Method::GET,
        &format!("/_api/v1/apps/{pid}/actors/timer/job-wake/state"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(st_before["alarm_ms"], scheduled_at);

    // Wait for actor to hibernate (active_actors == 0) before the alarm triggers.
    let mut saw_hibernated = false;
    for _ in 0..15 {
        tokio::time::sleep(Duration::from_millis(120)).await;
        let (_, st) = api_call(
            &app,
            Method::GET,
            &format!("/_api/v1/apps/{pid}/actors/stats"),
            Some(&h.admin_token),
            None,
        )
        .await;
        if st["active_actors"] == 0 {
            saw_hibernated = true;
            break;
        }
    }
    assert!(saw_hibernated, "actor did not hibernate before alarm fired");

    // Wait for durable alarm to wake the hibernated actor and persist alarm_count == 1.
    let mut alarm_fired = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(150)).await;
        let (_, st) = api_call(
            &app,
            Method::GET,
            &format!("/_api/v1/apps/{pid}/actors/timer/job-wake/state"),
            Some(&h.admin_token),
            None,
        )
        .await;
        let has_alarm_count = st["kv"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["key"] == "alarm_count" && e["value_utf8"] == "1");
        if has_alarm_count && st["alarm_ms"].is_null() {
            alarm_fired = true;
            break;
        }
    }
    assert!(alarm_fired, "durable alarm did not wake hibernated actor");

    let (_, stats) = api_call(
        &app,
        Method::GET,
        &format!("/_api/v1/apps/{pid}/actors/stats"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert!(stats["total_alarms"].as_u64().unwrap() >= 1);
    assert!(stats["rehydrations"].as_u64().unwrap() >= 1);

    let _ = shutdown_tx.send(true);
    let _ = maint_handle.await;
}

#[tokio::test]
async fn actor_lru_eviction_above_max_active_actors() {
    let h = setup_harness_with(|cfg| {
        cfg.max_active_actors = 2;
        cfg.actor_idle_timeout_secs = 60;
    })
    .await;
    let (pid, app) = deploy_actor_app(&h, "actor-lru-app").await;

    // Activate a1, then a2 -> both warm.
    let (s1, j1) = send_actor(&app, &h.admin_token, &pid, "room", "a1", "inc", None).await;
    assert_eq!(s1, StatusCode::OK);
    assert_eq!(parse_actor_body(&j1)["mem_count"], 1);

    let (s2, j2) = send_actor(&app, &h.admin_token, &pid, "room", "a2", "inc", None).await;
    assert_eq!(s2, StatusCode::OK);
    assert_eq!(parse_actor_body(&j2)["mem_count"], 1);

    // Touch a1 so a2 becomes the LRU victim.
    let (s1b, j1b) = send_actor(&app, &h.admin_token, &pid, "room", "a1", "inc", None).await;
    assert_eq!(s1b, StatusCode::OK);
    assert_eq!(parse_actor_body(&j1b)["mem_count"], 2);

    // Activate a3 -> exceeds max_active_actors (2), evicting LRU victim a2.
    let (s3, j3) = send_actor(&app, &h.admin_token, &pid, "room", "a3", "inc", None).await;
    assert_eq!(s3, StatusCode::OK);
    assert_eq!(parse_actor_body(&j3)["mem_count"], 1);

    let (_, stats) = api_call(
        &app,
        Method::GET,
        &format!("/_api/v1/apps/{pid}/actors/stats"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(stats["active_actors"], 2);
    assert_eq!(stats["max_active_actors"], 2);
    assert!(stats["hibernations_lru"].as_u64().unwrap() >= 1);
    let active_ids: Vec<&str> = stats["actors"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|a| a["actor_id"].as_str())
        .collect();
    assert_eq!(active_ids, vec!["a1", "a3"]);

    // a1 is still warm in memory (mem_count == 3).
    let (_, j1c) = send_actor(&app, &h.admin_token, &pid, "room", "a1", "inc", None).await;
    assert_eq!(parse_actor_body(&j1c)["mem_count"], 3);

    // a2 was evicted so its linear memory reset (mem_count == 1) while persisted_count resumed (2).
    let (_, j2b) = send_actor(&app, &h.admin_token, &pid, "room", "a2", "inc", None).await;
    let b2b = parse_actor_body(&j2b);
    assert_eq!(b2b["mem_count"], 1);
    assert_eq!(b2b["persisted_count"], 2);
}

#[tokio::test]
async fn actor_endpoints_enforce_rbac_and_project_scope() {
    let h = setup_harness().await;
    let (pid1, app) = deploy_actor_app(&h, "actor-rbac-app-1").await;
    let proj2 = h
        .svc
        .create_project(&h.admin, "actor-rbac-app-2", None)
        .await
        .unwrap();

    let (_, ro_tok) = h
        .svc
        .create_token(&h.admin, "ro", TokenScope::Readonly, None)
        .await
        .unwrap();
    let (_, p1_tok) = h
        .svc
        .create_token(&h.admin, "p1", TokenScope::Project(pid1.clone()), None)
        .await
        .unwrap();
    let (_, p1_read_tok) = h
        .svc
        .create_token(
            &h.admin,
            "p1-read",
            TokenScope::parse(&format!("project:{pid1}:read")).unwrap(),
            None,
        )
        .await
        .unwrap();
    let (_, p2_tok) = h
        .svc
        .create_token(&h.admin, "p2", TokenScope::Project(proj2.id), None)
        .await
        .unwrap();

    // Unauthenticated -> 401
    let (st, _) = api_call(
        &app,
        Method::POST,
        &format!("/_api/v1/apps/{pid1}/actors/room/x/send"),
        None,
        Some(serde_json::json!({"kind": "inc"})),
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
    let (st, _) = api_call(
        &app,
        Method::GET,
        &format!("/_api/v1/apps/{pid1}/actors/room/x/state"),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
    let (st, _) = api_call(
        &app,
        Method::GET,
        &format!("/_api/v1/apps/{pid1}/actors/stats"),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    // Other project token -> 403 on all endpoints
    assert_eq!(
        send_actor(&app, &p2_tok, &pid1, "room", "x", "inc", None)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        api_call(
            &app,
            Method::GET,
            &format!("/_api/v1/apps/{pid1}/actors/room/x/state"),
            Some(&p2_tok),
            None,
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        api_call(
            &app,
            Method::GET,
            &format!("/_api/v1/apps/{pid1}/actors/stats"),
            Some(&p2_tok),
            None,
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );

    // Readonly and project:read tokens can read state/stats, but cannot send
    for read_tok in [&ro_tok, &p1_read_tok] {
        assert_eq!(
            send_actor(&app, read_tok, &pid1, "room", "x", "inc", None)
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            api_call(
                &app,
                Method::GET,
                &format!("/_api/v1/apps/{pid1}/actors/room/x/state"),
                Some(read_tok),
                None,
            )
            .await
            .0,
            StatusCode::OK
        );
        assert_eq!(
            api_call(
                &app,
                Method::GET,
                &format!("/_api/v1/apps/{pid1}/actors/stats"),
                Some(read_tok),
                None,
            )
            .await
            .0,
            StatusCode::OK
        );
    }

    // Matching project token can send, read state, and read stats
    assert_eq!(
        send_actor(&app, &p1_tok, &pid1, "room", "x", "inc", None)
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        api_call(
            &app,
            Method::GET,
            &format!("/_api/v1/apps/{pid1}/actors/room/x/state"),
            Some(&p1_tok),
            None,
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        api_call(
            &app,
            Method::GET,
            &format!("/_api/v1/apps/{pid1}/actors/stats"),
            Some(&p1_tok),
            None,
        )
        .await
        .0,
        StatusCode::OK
    );
}
