//! Regression tests verifying P0-P3 source-audit remediations across Gateway, RBAC,
//! Queue/Cron, Wasmtime runtime, AI gateway, Turso/KV storage, and Ops APIs.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;

use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{header, Method, Request, StatusCode};
use axum::routing::post;
use axum::Router;
use bytes::Bytes;
use chrono::{Datelike, TimeZone, Utc, Weekday};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tower::ServiceExt;

use ferropod::config::LocalApiConfig;
use ferropod::core::model::{
    Bindings, BucketOpts, Caller, CronJobOpts, EnqueueOpts, JobStatus, KvNamespaceOpts,
    ProjectOpts, QueueConfig, RouteOpts, SearchIndexOpts, TargetEnv, TokenScope, UserDbOpts,
};
use ferropod::core::service::{cron_matches_timestamp_tz, CreateDeploymentInput};
use ferropod::core::traits::{KvStore, QueueStore, RegistryStore};
use ferropod::gateway::router::build_router;
use ferropod::storage::{core_store::TursoCoreStore, user_db::validate_user_db_write_sql};

use crate::common::{json_req, setup_harness, setup_harness_with};

static AUDIT_TEST_WORKER_WASM: OnceLock<Vec<u8>> = OnceLock::new();

fn test_worker_wasm_bytes() -> Bytes {
    let bytes = AUDIT_TEST_WORKER_WASM.get_or_init(|| {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let worker_manifest = manifest_dir.join("tests/fixtures/test_worker/Cargo.toml");
        let target_dir = manifest_dir.join("target/test-worker");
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
            .expect("failed to invoke cargo build for test_worker");
        assert!(status.success(), "building test_worker failed");
        let wasm_path = target_dir.join("wasm32-wasip2/release/test_worker.wasm");
        std::fs::read(&wasm_path).expect("failed to read compiled test_worker.wasm")
    });
    Bytes::from(bytes.clone())
}

async fn send_router_req(
    app: &Router,
    method: Method,
    uri: &str,
    host: Option<&str>,
    token: Option<&str>,
    extra_headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, Bytes) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(h) = host {
        builder = builder.header(header::HOST, h);
    }
    if let Some(tok) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    for (k, v) in extra_headers {
        builder = builder.header(*k, *v);
    }
    let req = if let Some(val) = body {
        builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(val.to_string()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, bytes)
}

#[tokio::test]
async fn p0_panel_domain_hijack_p1_non_admin_quotas_and_p2_settings_redaction() {
    let h = setup_harness_with(|cfg| {
        let local = LocalApiConfig::validated(
            "local.example.test",
            Some("/_local"),
            "127.0.0.1:9".parse().unwrap(),
            &["127.0.0.1:8080".parse().unwrap()],
        )
        .unwrap();
        cfg.local_api = Some(local);
    })
    .await;
    let app = build_router(h.svc.clone());

    // P2: Readonly caller receives redacted sensitive platform settings on GET /_api/v1/settings
    let (_rm, ro_tok) = h
        .svc
        .create_token(&h.admin, "ro-settings", TokenScope::Readonly, None)
        .await
        .unwrap();
    let (st_set, body_set) =
        json_req(&app, Method::GET, "/_api/v1/settings", Some(&ro_tok), None).await;
    assert_eq!(st_set, StatusCode::OK);
    let set_json: Value = serde_json::from_slice(&body_set).unwrap();
    assert!(set_json["effective"]["alert_webhook_url"].is_null());
    assert!(set_json["overrides"]["alert_webhook_url"].is_null());
    assert!(set_json["runtime"]["local_api_upstream"].is_null());
    assert_eq!(set_json["runtime"]["data_dir"].as_str(), Some("[redacted]"));
    assert_eq!(
        set_json["runtime"]["tls_cert_cache_dir"].as_str(),
        Some("[redacted]")
    );
    assert_eq!(
        set_json["runtime"]["insecure_default_master_key"].as_bool(),
        Some(false)
    );

    // P2: Explicit transaction control SQL statements are rejected in user DB writes
    assert!(validate_user_db_write_sql("BEGIN; INSERT INTO t VALUES (1); COMMIT;").is_err());
    assert!(validate_user_db_write_sql("ROLLBACK").is_err());
    assert!(validate_user_db_write_sql("INSERT INTO t VALUES (1)").is_ok());

    // P0 #1: panel_domain isolation + route host validation
    let (st, _) = json_req(
        &app,
        Method::PATCH,
        "/_api/v1/settings",
        Some(&h.admin_token),
        Some(json!({
            "panel_domain": "panel.example.com",
            "restrict_panel_to_domain": true,
            "confirm_lockout_risk": true
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let proj = h
        .svc
        .create_project(&h.admin, "hijack-quota-test", None)
        .await
        .unwrap();
    let pcaller = Caller::project("proj-tok", proj.id.clone());

    for host in [
        "panel.example.com",
        "localhost",
        "evil.localhost",
        "127.0.0.1",
        "[::1]",
    ] {
        let err = h
            .svc
            .upsert_route(&pcaller, host, &proj.id, TargetEnv::Prod)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                ferropod::core::model::FerroError::Forbidden(_)
                    | ferropod::core::model::FerroError::InvalidArgument(_)
            ),
            "expected Forbidden/InvalidArgument for '{host}', got: {err:?}"
        );
    }

    let admin_err = h
        .svc
        .upsert_route(&h.admin, "panel.example.com", &proj.id, TargetEnv::Prod)
        .await
        .unwrap_err();
    assert!(matches!(
        admin_err,
        ferropod::core::model::FerroError::Conflict(_)
            | ferropod::core::model::FerroError::InvalidArgument(_)
            | ferropod::core::model::FerroError::Forbidden(_)
    ));

    let (st_hz, _) = send_router_req(
        &app,
        Method::GET,
        "/_healthz",
        Some("panel.example.com"),
        None,
        &[],
        None,
    )
    .await;
    assert_eq!(st_hz, StatusCode::OK);

    // P1 #9: Non-admin callers cannot raise quotas above defaults or un-readonly a DB
    let err_proj = h
        .svc
        .update_project(
            &pcaller,
            &proj.id,
            ProjectOpts {
                max_concurrency: Some(10_000),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err_proj,
        ferropod::core::model::FerroError::Forbidden(_)
    ));

    let db = h
        .svc
        .create_user_db_with_opts(
            &h.admin,
            "q-db",
            UserDbOpts {
                project_id: Some(proj.id.clone()),
                read_only: Some(true),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    for bad_opts in [
        UserDbOpts {
            max_size_mb: Some(100_000),
            ..Default::default()
        },
        UserDbOpts {
            cache_size_kb: Some(1_000_000),
            ..Default::default()
        },
        UserDbOpts {
            query_timeout_ms: Some(90_000),
            ..Default::default()
        },
        UserDbOpts {
            read_only: Some(false),
            ..Default::default()
        },
    ] {
        let e = h
            .svc
            .update_user_db(&pcaller, &db.id, bad_opts)
            .await
            .unwrap_err();
        assert!(matches!(e, ferropod::core::model::FerroError::Forbidden(_)));
    }

    let idx = h
        .svc
        .create_search_index_with_opts(
            &h.admin,
            "q-idx",
            SearchIndexOpts {
                project_id: Some(proj.id.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let e_search = h
        .svc
        .update_search_index(
            &pcaller,
            &idx.id,
            SearchIndexOpts {
                writer_budget_mb: Some(1024),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        e_search,
        ferropod::core::model::FerroError::Forbidden(_)
    ));

    let cj = h
        .svc
        .create_cron_job_with_opts(
            &h.admin,
            "q-cron",
            CronJobOpts {
                project_id: Some(proj.id.clone()),
                schedule: Some("@every 60s".into()),
                target: Some("/_internal/cron".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let e_cron = h
        .svc
        .update_cron_job_with_opts(
            &pcaller,
            &cj.id,
            CronJobOpts {
                timeout_ms: Some(120_000),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        e_cron,
        ferropod::core::model::FerroError::Forbidden(_)
    ));

    let _kv = h
        .svc
        .create_kv_namespace_with_opts(
            &h.admin,
            "q-kv",
            KvNamespaceOpts {
                project_id: Some(proj.id.clone()),
                max_value_bytes: Some(1024),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let e_kv = h
        .svc
        .update_kv_namespace(
            &pcaller,
            "q-kv",
            KvNamespaceOpts {
                max_value_bytes: Some(8192),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        e_kv,
        ferropod::core::model::FerroError::Forbidden(_)
    ));

    let _bk = h
        .svc
        .create_bucket_with_opts(
            &h.admin,
            "q-bk",
            BucketOpts {
                project_id: Some(proj.id.clone()),
                quota_mb: Some(10),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let e_bk = h
        .svc
        .update_bucket_with_opts(
            &pcaller,
            "q-bk",
            BucketOpts {
                quota_mb: Some(100),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        e_bk,
        ferropod::core::model::FerroError::Forbidden(_)
    ));
}

#[tokio::test]
async fn p0_fenced_queue_p1_cron_and_p2_kv_no_resurrection() {
    let h = setup_harness().await;

    // P0 #2: Fenced queue operations ignore stale attempt tokens
    h.queue
        .create_queue(QueueConfig {
            group: None,
            name: "fenced-q".into(),
            project_id: None,
            consumer_project_id: None,
            description: None,
            max_concurrency: 1,
            rate_limit_per_sec: None,
            batch_size: 10,
            lease_secs: 60,
            max_attempts: 5,
            retry_backoff_secs: 1,
            dlq_retention_secs: None,
            ephemeral: false,
            max_pending_jobs: None,
            created_at: 0,
        })
        .await
        .unwrap();

    let id1 = h
        .queue
        .enqueue(
            "fenced-q",
            Bytes::from_static(b"job-1"),
            EnqueueOpts::default(),
        )
        .await
        .unwrap();
    let batch1 = h.queue.claim_batch("fenced-q", 1, 0).await.unwrap();
    assert_eq!(batch1[0].attempts, 1);

    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(h.queue.reap_expired().await.unwrap(), 1);

    let batch2 = h.queue.claim_batch("fenced-q", 1, 60).await.unwrap();
    assert_eq!(batch2[0].attempts, 2);

    h.queue.ack_batch_fenced(&[(id1, 1)]).await.unwrap();
    assert!(h
        .queue
        .nack_fenced(id1, 1, 5, "stale nack")
        .await
        .unwrap()
        .is_none());
    h.queue
        .mark_dead_fenced(id1, 1, "stale dead")
        .await
        .unwrap();

    let st = h.queue.stats("fenced-q").await.unwrap();
    assert_eq!((st.pending, st.running, st.dead), (0, 1, 0));

    h.queue.ack_batch_fenced(&[(id1, 2)]).await.unwrap();
    let st_done = h.queue.stats("fenced-q").await.unwrap();
    assert_eq!((st_done.pending, st_done.running, st_done.dead), (0, 0, 0));

    let id2 = h
        .queue
        .enqueue(
            "fenced-q",
            Bytes::from_static(b"job-2"),
            EnqueueOpts::default(),
        )
        .await
        .unwrap();
    let _b2 = h.queue.claim_batch("fenced-q", 1, 60).await.unwrap();
    assert_eq!(
        h.queue.nack_fenced(id2, 1, 1, "retry me").await.unwrap(),
        Some(JobStatus::Pending)
    );
    h.queue.purge("fenced-q").await.unwrap();

    let id3 = h
        .queue
        .enqueue(
            "fenced-q",
            Bytes::from_static(b"job-3"),
            EnqueueOpts::default(),
        )
        .await
        .unwrap();
    let _b3 = h.queue.claim_batch("fenced-q", 1, 60).await.unwrap();
    h.queue
        .mark_dead_fenced(id3, 1, "fatal error")
        .await
        .unwrap();
    let st_dead = h.queue.stats("fenced-q").await.unwrap();
    assert_eq!((st_dead.pending, st_dead.running, st_dead.dead), (0, 0, 1));

    // P1 #11: Cron DOW range "5-7", manual trigger last_run_at preservation, and partial status updates
    let fri = Utc.with_ymd_and_hms(2026, 12, 4, 12, 0, 0).unwrap();
    let sat = Utc.with_ymd_and_hms(2026, 12, 5, 12, 0, 0).unwrap();
    let sun = Utc.with_ymd_and_hms(2026, 12, 6, 12, 0, 0).unwrap();
    let mon = Utc.with_ymd_and_hms(2026, 12, 7, 12, 0, 0).unwrap();
    assert_eq!(fri.weekday(), Weekday::Fri);
    assert_eq!(sat.weekday(), Weekday::Sat);
    assert_eq!(sun.weekday(), Weekday::Sun);
    assert_eq!(mon.weekday(), Weekday::Mon);
    assert!(cron_matches_timestamp_tz("0 12 * * 5-7", fri.timestamp(), "UTC").unwrap());
    assert!(cron_matches_timestamp_tz("0 12 * * 5-7", sat.timestamp(), "UTC").unwrap());
    assert!(cron_matches_timestamp_tz("0 12 * * 5-7", sun.timestamp(), "UTC").unwrap());
    assert!(!cron_matches_timestamp_tz("0 12 * * 5-7", mon.timestamp(), "UTC").unwrap());

    let cj = h
        .svc
        .create_cron_job(
            &h.admin,
            "manual-cron",
            None,
            "0 12 * * 5-7",
            "/_internal/cron",
        )
        .await
        .unwrap();
    assert_eq!(cj.last_run_at, None);
    let after_trig = h.svc.trigger_cron_job(&h.admin, &cj.id).await.unwrap();
    assert_eq!(after_trig.last_run_at, None);
    let persisted = h
        .svc
        .list_cron_jobs(&h.admin)
        .await
        .unwrap()
        .into_iter()
        .find(|j| j.id == cj.id)
        .unwrap();
    assert_eq!(persisted.last_run_at, None);

    let core = TursoCoreStore::open(&h._tmp.path().join("core_partial.db"))
        .await
        .unwrap();
    core.create_cron_job(persisted.clone()).await.unwrap();
    let mut user_edited = persisted;
    user_edited.schedule = "@every 120s".into();
    user_edited.enabled = false;
    core.update_cron_job(&user_edited).await.unwrap();
    core.update_cron_run_status(&user_edited.id, Some(999_000), "ok", 999_000)
        .await
        .unwrap();
    let final_job = core.get_cron_job(&user_edited.id).await.unwrap().unwrap();
    assert_eq!(final_job.schedule, "@every 120s");
    assert!(!final_job.enabled);
    assert_eq!(final_job.last_run_at, Some(999_000));
    assert_eq!(final_job.last_status.as_deref(), Some("ok"));

    // P2: Ephemeral KV overwrite deletes shadowed persistent key
    h.kv.put(
        "ns-ephem",
        "k1",
        Bytes::from_static(b"old-persistent"),
        None,
        None,
        false,
    )
    .await
    .unwrap();
    h.kv.put(
        "ns-ephem",
        "k1",
        Bytes::from_static(b"new-ephemeral"),
        None,
        Some(1),
        true,
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(
        h.kv.get("ns-ephem", "k1").await.unwrap().is_none(),
        "old persistent value must not resurrect after ephemeral key expires"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_wasm_cpu_loop_timeout_and_429_no_auto_rollback() {
    let h = setup_harness_with(|cfg| {
        cfg.wasm_epoch_timeout_ms = 250;
    })
    .await;
    let app = build_router(h.svc.clone());
    let wasm = test_worker_wasm_bytes();

    // 1. CPU infinite loop via cooperative epoch yield keeps /_healthz responsive
    let loop_proj = h
        .svc
        .create_project(&h.admin, "loop-app", None)
        .await
        .unwrap();
    h.svc
        .create_deployment(
            &h.admin,
            &loop_proj.id,
            CreateDeploymentInput {
                artifact_path: Some("worker.wasm".into()),
                artifact_bytes: Some(wasm.clone()),
                target_env: Some(TargetEnv::Prod),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    h.svc
        .upsert_route(
            &h.admin,
            "loop.example.test",
            &loop_proj.id,
            TargetEnv::Prod,
        )
        .await
        .unwrap();

    let (st_ok, _) = send_router_req(
        &app,
        Method::GET,
        "/api/data",
        Some("loop.example.test"),
        None,
        &[],
        None,
    )
    .await;
    assert_eq!(st_ok, StatusCode::OK);

    let mut loop_handles = Vec::new();
    for _ in 0..2 {
        let app_clone = app.clone();
        loop_handles.push(tokio::spawn(async move {
            send_router_req(
                &app_clone,
                Method::GET,
                "/loop",
                Some("loop.example.test"),
                None,
                &[],
                None,
            )
            .await
        }));
    }

    tokio::time::sleep(Duration::from_millis(30)).await;
    let (st_hz, _) = tokio::time::timeout(
        Duration::from_millis(200),
        send_router_req(&app, Method::GET, "/_healthz", None, None, &[], None),
    )
    .await
    .expect("/_healthz should not stall while workers loop");
    assert_eq!(st_hz, StatusCode::OK);

    for handle in loop_handles {
        let (st, _) = handle.await.unwrap();
        assert_eq!(st, StatusCode::GATEWAY_TIMEOUT);
    }

    // 2. 429 rate-limit responses do NOT increment 5xx tracker or trigger auto-rollback
    let rb_proj = h
        .svc
        .create_project(&h.admin, "rb-429-app", None)
        .await
        .unwrap();
    let _dep1 = h
        .svc
        .create_deployment(
            &h.admin,
            &rb_proj.id,
            CreateDeploymentInput {
                artifact_path: Some("v1.wasm".into()),
                artifact_bytes: Some(wasm.clone()),
                target_env: Some(TargetEnv::Prod),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let dep2 = h
        .svc
        .create_deployment(
            &h.admin,
            &rb_proj.id,
            CreateDeploymentInput {
                artifact_path: Some("v2.wasm".into()),
                artifact_bytes: Some(wasm),
                target_env: Some(TargetEnv::Prod),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let (st_set, _) = json_req(
        &app,
        Method::PATCH,
        "/_api/v1/settings",
        Some(&h.admin_token),
        Some(json!({
            "auto_rollback_enabled": true,
            "auto_rollback_min_requests": 2,
            "auto_rollback_error_rate_pct": 50
        })),
    )
    .await;
    assert_eq!(st_set, StatusCode::OK);

    h.svc
        .upsert_route_with_opts(
            &h.admin,
            "rb429.example.test",
            &rb_proj.id,
            TargetEnv::Prod,
            RouteOpts {
                rate_limit_rpm: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let (st1, _) = send_router_req(
        &app,
        Method::GET,
        "/api/data",
        Some("rb429.example.test"),
        None,
        &[],
        None,
    )
    .await;
    assert_eq!(st1, StatusCode::OK);

    for _ in 0..4 {
        let (st, _) = send_router_req(
            &app,
            Method::GET,
            "/api/data",
            Some("rb429.example.test"),
            None,
            &[],
            None,
        )
        .await;
        assert_eq!(st, StatusCode::TOO_MANY_REQUESTS);
    }

    let after = h.svc.get_project(&h.admin, &rb_proj.id).await.unwrap();
    assert_eq!(
        after.active_deployment_id.as_deref(),
        Some(dep2.id.as_str())
    );
}

#[tokio::test]
async fn p1_xff_over_2048_auth_fail_limiter_and_proxy_loop_508() {
    let h = setup_harness_with(|cfg| {
        let local = LocalApiConfig::validated(
            "local.example.test",
            Some("/_local"),
            "127.0.0.1:9".parse().unwrap(),
            &["127.0.0.1:8080".parse().unwrap()],
        )
        .unwrap();
        cfg.local_api = Some(local);
    })
    .await;
    let app = build_router(h.svc.clone());

    let (st_trust, _) = json_req(
        &app,
        Method::PATCH,
        "/_api/v1/settings",
        Some(&h.admin_token),
        Some(json!({ "trust_proxy_headers": true })),
    )
    .await;
    assert_eq!(st_trust, StatusCode::OK);

    let proj = h
        .svc
        .create_project(&h.admin, "xff-app", None)
        .await
        .unwrap();
    h.svc
        .create_deployment(
            &h.admin,
            &proj.id,
            CreateDeploymentInput {
                artifact_path: Some("v1.wasm".into()),
                artifact_bytes: Some(test_worker_wasm_bytes()),
                target_env: Some(TargetEnv::Prod),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // P2: Dynamic proxy route receiving x-ferropod-proxy-hop >= 1 returns 508 Loop Detected
    h.svc
        .upsert_route_with_opts(
            &h.admin,
            "dynproxy.example.test",
            &proj.id,
            TargetEnv::Prod,
            RouteOpts {
                proxy_prefix: Some("/_proxy".into()),
                proxy_upstream: Some("https://example.com".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let (st_loop, _) = send_router_req(
        &app,
        Method::GET,
        "/_proxy/hello",
        Some("dynproxy.example.test"),
        None,
        &[("x-ferropod-proxy-hop", "8")],
        None,
    )
    .await;
    assert_eq!(st_loop, StatusCode::LOOP_DETECTED);

    h.svc
        .upsert_route_with_opts(
            &h.admin,
            "xff.example.test",
            &proj.id,
            TargetEnv::Prod,
            RouteOpts {
                rate_limit_rpm: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // P1 #6: Long XFF (>2048 bytes) still parses rightmost client IP cleanly
    let mut long_xff = vec!["10.0.0.1"; 350].join(", ");
    long_xff.push_str(", 198.51.100.77");
    assert!(long_xff.len() > 2048);

    let send_with_proxy_ip = |uri: &str, host: &str, xff: &str, tok: Option<&str>| {
        let mut builder = Request::builder()
            .method(Method::GET)
            .uri(uri)
            .header(header::HOST, host)
            .header("x-forwarded-for", xff);
        if let Some(t) = tok {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {t}"));
        }
        let mut req = builder.body(Body::empty()).unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 4444))));
        app.clone().oneshot(req)
    };

    let r1 = send_with_proxy_ip("/api/data", "xff.example.test", &long_xff, None)
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);

    let r2 = send_with_proxy_ip("/api/data", "xff.example.test", &long_xff, None)
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::TOO_MANY_REQUESTS);

    // P1 #7: auth_fail_limiter is isolated from general rate_limiter traffic
    let mut locked = false;
    for i in 0..35 {
        let noise_ip = format!("192.0.2.{}", (i % 200) + 1);
        let _ = send_with_proxy_ip("/_healthz", "xff.example.test", &noise_ip, None).await;

        let resp = send_with_proxy_ip(
            "/_api/v1/projects",
            "xff.example.test",
            "203.0.113.88",
            Some("wrong-token"),
        )
        .await
        .unwrap();
        if resp.status() == StatusCode::TOO_MANY_REQUESTS {
            locked = true;
            break;
        }
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }
    assert!(
        locked,
        "expected auth_fail_limiter to lock out invalid token attempts"
    );
}

#[tokio::test]
async fn p1_ai_streaming_accounting_and_metrics_rbac() {
    let h = setup_harness_with(|cfg| {
        cfg.wasm_allow_private_outbound = true;
    })
    .await;
    let app = build_router(h.svc.clone());

    let mock_ai = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            let sse = "data: {\"id\":\"cmpl-1\",\"choices\":[{\"delta\":{\"content\":\"hello world\"}}]}\n\n\
                       data: [DONE]\n\n";
            axum::response::Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "text/event-stream")
                .body(Body::from(sse))
                .unwrap()
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ai_addr = listener.local_addr().unwrap();
    let _srv = tokio::spawn(async move {
        axum::serve(listener, mock_ai).await.unwrap();
    });

    let (st_prov, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/ai/providers",
        Some(&h.admin_token),
        Some(json!({
            "name": "budget-mock",
            "base_url": format!("http://{ai_addr}/v1"),
            "api_key": "sk-test",
            "default_model": "gpt-mock",
            "monthly_token_budget": 10
        })),
    )
    .await;
    assert_eq!(st_prov, StatusCode::CREATED);

    let proj = h
        .svc
        .create_project(&h.admin, "ai-budget-app", None)
        .await
        .unwrap();
    let (_tm, proj_tok) = h
        .svc
        .create_token(
            &h.admin,
            "p-tok",
            TokenScope::Project(proj.id.clone()),
            None,
        )
        .await
        .unwrap();

    let (st_m1, _) = json_req(&app, Method::GET, "/_api/v1/metrics", Some(&proj_tok), None).await;
    assert_eq!(st_m1, StatusCode::FORBIDDEN);
    let (st_m2, _) = json_req(
        &app,
        Method::GET,
        "/_api/v1/metrics/prometheus",
        Some(&proj_tok),
        None,
    )
    .await;
    assert_eq!(st_m2, StatusCode::FORBIDDEN);

    let resp = send_router_req(
        &app,
        Method::POST,
        "/_ai/v1/chat/completions",
        None,
        Some(&proj_tok),
        &[],
        Some(json!({
            "stream": true,
            "messages": [{ "role": "user", "content": "please provide a detailed explanation of token budgets here" }]
        })),
    )
    .await;
    assert_eq!(resp.0, StatusCode::OK);
    assert!(String::from_utf8_lossy(&resp.1).contains("hello world"));

    tokio::time::sleep(Duration::from_millis(80)).await;

    let (st_over, _) = json_req(
        &app,
        Method::POST,
        "/_ai/v1/chat/completions",
        Some(&proj_tok),
        Some(json!({
            "max_tokens": 5,
            "messages": [{ "role": "user", "content": "hi" }]
        })),
    )
    .await;
    assert_eq!(st_over, StatusCode::TOO_MANY_REQUESTS);

    let bindings = Bindings {
        ai: HashMap::from([("AI".into(), "budget-mock".into())]),
        ..Default::default()
    };
    let roundtrip: Bindings =
        serde_json::from_str(&serde_json::to_string(&bindings).unwrap()).unwrap();
    assert_eq!(
        roundtrip.ai.get("AI").map(String::as_str),
        Some("budget-mock")
    );
}
