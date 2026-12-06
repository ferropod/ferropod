use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::OnceLock;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use bytes::Bytes;
use chrono::Utc;
use tempfile::TempDir;
use tower::ServiceExt;

use ferropod::config::{Config, Profile};
use ferropod::core::model::{
    Bindings, BlobAuth, Caller, EnqueueOpts, FerroError, LogEntry, LogQuery, ProjectOpts,
    QueueConfig, ResourceKind, ScopeAction, ScopeGrant, SearchIndexOpts, TargetEnv, TokenScope,
    UserDbOpts,
};
use ferropod::core::service::CreateDeploymentInput;
use ferropod::gateway::router::build_router;
use ferropod::runtime::wit_compat::{
    WitCompatibilityRegistry, WitDirection, WitInterfaceId, WitInterfacePolicy, WitSemver,
    WitSupportStatus, BASELINE_PLATFORM_VERSION, EMBEDDED_PLATFORM_WIT,
};
use ferropod::runtime::WasmtimeRuntime;

use crate::common::{json_req, setup_harness};

static PHASE_A_WORKER_WASM: OnceLock<Vec<u8>> = OnceLock::new();

fn phase_a_test_worker_bytes() -> Bytes {
    let bytes = PHASE_A_WORKER_WASM.get_or_init(|| {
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

async fn raw_req(
    app: &axum::Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Bytes,
) -> (StatusCode, Bytes) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let req = builder.body(Body::from(body)).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = http_body_util::BodyExt::collect(resp.into_body())
        .await
        .unwrap()
        .to_bytes();
    (status, bytes)
}

#[test]
fn token_scope_parsing_and_backward_compatibility() {
    // Legacy three-tier scopes remain exact variants and round-trip identically.
    assert_eq!(TokenScope::parse("admin").unwrap(), TokenScope::Admin);
    assert_eq!(TokenScope::Admin.as_str(), "admin");
    assert_eq!(TokenScope::parse("readonly").unwrap(), TokenScope::Readonly);
    assert_eq!(TokenScope::Readonly.as_str(), "readonly");
    assert_eq!(
        TokenScope::parse("project:prj_abc").unwrap(),
        TokenScope::Project("prj_abc".into())
    );
    assert_eq!(
        TokenScope::Project("prj_abc".into()).as_str(),
        "project:prj_abc"
    );

    // Canonical collapsing and roundtrip invariant: TokenScope::parse(&scope.as_str()) == Ok(scope)
    assert_eq!(TokenScope::parse("admin,admin").unwrap(), TokenScope::Admin);
    assert_eq!(
        TokenScope::parse("readonly,readonly").unwrap(),
        TokenScope::Readonly
    );
    assert_eq!(
        TokenScope::parse("project:prj_abc:write").unwrap(),
        TokenScope::Project("prj_abc".into())
    );
    assert_eq!(
        TokenScope::parse("project:prj_abc,project:prj_abc").unwrap(),
        TokenScope::Project("prj_abc".into())
    );
    assert_eq!(
        TokenScope::parse("project:prj_abc,project:prj_abc:write").unwrap(),
        TokenScope::Project("prj_abc".into())
    );
    for raw in [
        "admin",
        "readonly",
        "project:prj_1",
        "project:prj_1:write",
        "admin,admin",
        "readonly,readonly",
        "project:prj_1,project:prj_1",
        "admin,readonly",
        "project:prj_1:read",
        "project:prj_1:deploy",
        "project:prj_1:kv:read",
        "project:prj_1:bucket:read",
        "project:prj_1:queue:jobs:enqueue",
        "blob:assets-bkt:read",
        "project:prj_1:kv:read,project:prj_1:blob:write,project:prj_2:deploy",
    ] {
        let parsed = TokenScope::parse(raw).unwrap();
        assert_eq!(
            TokenScope::parse(&parsed.as_str()).unwrap(),
            parsed,
            "canonical roundtrip failed for '{raw}'"
        );
    }

    // Fine-grained single scopes
    let kv_r = TokenScope::parse("project:prj_1:kv:read").unwrap();
    assert_eq!(kv_r.as_str(), "project:prj_1:kv:read");
    assert_eq!(kv_r.single_project_id(), Some("prj_1"));
    assert!(kv_r.allows_resource(
        ResourceKind::Kv,
        ScopeAction::Read,
        Some("prj_1"),
        None,
        None
    ));
    assert!(!kv_r.allows_resource(
        ResourceKind::Kv,
        ScopeAction::Write,
        Some("prj_1"),
        None,
        None
    ));
    assert!(!kv_r.allows_resource(
        ResourceKind::Blob,
        ScopeAction::Read,
        Some("prj_1"),
        None,
        None
    ));

    // Targeted resource scopes (both project-prefixed and unscoped resource target syntax)
    let bucket_ro = TokenScope::parse("blob:assets-bkt:read").unwrap();
    assert_eq!(bucket_ro.as_str(), "blob:assets-bkt:read");
    assert_eq!(bucket_ro.single_project_id(), None);
    assert!(bucket_ro.allows_resource(
        ResourceKind::Blob,
        ScopeAction::Read,
        Some("prj_1"),
        None,
        Some("assets-bkt")
    ));
    assert!(!bucket_ro.allows_resource(
        ResourceKind::Blob,
        ScopeAction::Read,
        Some("prj_1"),
        None,
        Some("other-bkt")
    ));
    assert!(!bucket_ro.allows_resource(
        ResourceKind::Blob,
        ScopeAction::Write,
        Some("prj_1"),
        None,
        Some("assets-bkt")
    ));

    let single_q = TokenScope::parse("project:prj_1:queue:jobs:enqueue").unwrap();
    assert!(single_q.allows_resource(
        ResourceKind::Queue,
        ScopeAction::Enqueue,
        Some("prj_1"),
        None,
        Some("jobs")
    ));
    assert!(!single_q.allows_resource(
        ResourceKind::Queue,
        ScopeAction::Read,
        Some("prj_1"),
        None,
        Some("jobs")
    ));
    assert!(!single_q.allows_resource(
        ResourceKind::Queue,
        ScopeAction::Enqueue,
        Some("prj_1"),
        None,
        Some("other-q")
    ));

    // Comma-separated combinations (with whitespace and deduplication)
    let combo = TokenScope::parse(
        " project:prj_1:kv:read , project:prj_1:blob:write , project:prj_1:kv:read , project:prj_2:deploy ",
    )
    .unwrap();
    assert_eq!(
        combo,
        TokenScope::Scoped(vec![
            ScopeGrant::Resource {
                project_id: Some("prj_1".into()),
                kind: ResourceKind::Kv,
                target: None,
                action: ScopeAction::Read,
            },
            ScopeGrant::Resource {
                project_id: Some("prj_1".into()),
                kind: ResourceKind::Blob,
                target: None,
                action: ScopeAction::Write,
            },
            ScopeGrant::ProjectDeploy {
                project_id: "prj_2".into(),
            },
        ])
    );
    assert_eq!(combo.single_project_id(), None);
    assert_eq!(
        combo.as_str(),
        "project:prj_1:kv:read,project:prj_1:blob:write,project:prj_2:deploy"
    );

    // Invalid scopes must be rejected cleanly
    for bad in [
        "",
        "   ",
        "project:",
        "project:prj_1:",
        "project:prj_1:kv",
        "project:prj_1:kv:enqueue",
        "project:prj_1:logs:write",
        "project:prj_1:unknown:read",
        "admin,",
        ",readonly",
        "project:prj_1:kv:read,,project:prj_1:db:read",
        "deploy",
        "kv:ns:enqueue",
        "project:prj_1:kv:a:b:read",
    ] {
        assert!(
            TokenScope::parse(bad).is_err(),
            "expected invalid scope '{bad}' to be rejected"
        );
    }
}

#[tokio::test]
async fn fine_grained_scopes_enforced_across_services_and_http_api() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());

    let proj_a = h
        .svc
        .create_project_with_opts(&h.admin, "proj-a", ProjectOpts::default())
        .await
        .unwrap();
    let proj_b = h
        .svc
        .create_project_with_opts(&h.admin, "proj-b", ProjectOpts::default())
        .await
        .unwrap();

    // Provision resources for proj_a and proj_b
    h.svc
        .create_kv_namespace(&h.admin, "ns-a", Some(&proj_a.id))
        .await
        .unwrap();
    h.svc
        .create_kv_namespace(&h.admin, "ns-b", Some(&proj_b.id))
        .await
        .unwrap();
    h.svc
        .kv_put(
            &h.admin,
            "ns-a",
            "hello",
            Bytes::from_static(b"world-a"),
            None,
            Some(600),
            false,
        )
        .await
        .unwrap();

    h.svc
        .create_bucket(&h.admin, "bkt-a1", Some(&proj_a.id), false)
        .await
        .unwrap();
    h.svc
        .create_bucket(&h.admin, "bkt-a2", Some(&proj_a.id), false)
        .await
        .unwrap();
    h.svc
        .create_bucket(&h.admin, "bkt-b", Some(&proj_b.id), false)
        .await
        .unwrap();
    h.svc
        .put_object_stream(
            &BlobAuth::Caller(&h.admin),
            "bkt-a1",
            "doc.txt",
            Box::pin(futures_util::stream::once(async {
                Ok::<_, std::io::Error>(Bytes::from_static(b"secret-a1"))
            })),
            "text/plain",
            None,
        )
        .await
        .unwrap();
    h.svc
        .put_object_stream(
            &BlobAuth::Caller(&h.admin),
            "bkt-a2",
            "doc.txt",
            Box::pin(futures_util::stream::once(async {
                Ok::<_, std::io::Error>(Bytes::from_static(b"secret-a2"))
            })),
            "text/plain",
            None,
        )
        .await
        .unwrap();

    let db_a = h
        .svc
        .create_user_db_with_opts(
            &h.admin,
            "db-a",
            UserDbOpts {
                project_id: Some(proj_a.id.clone()),
                init_sql: Some("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO items VALUES (1, 'one');".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let db_b = h
        .svc
        .create_user_db_with_opts(
            &h.admin,
            "db-b",
            UserDbOpts {
                project_id: Some(proj_b.id.clone()),
                init_sql: Some("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let make_queue = |name: &str, project_id: &str| QueueConfig {
        group: None,
        name: name.into(),
        project_id: Some(project_id.into()),
        consumer_project_id: None,
        description: None,
        max_concurrency: 4,
        rate_limit_per_sec: None,
        batch_size: 10,
        lease_secs: 30,
        max_attempts: 3,
        retry_backoff_secs: 5,
        dlq_retention_secs: None,
        ephemeral: false,
        max_pending_jobs: None,
        created_at: Utc::now().timestamp(),
    };
    h.svc
        .queue_create(&h.admin, make_queue("q-a1", &proj_a.id))
        .await
        .unwrap();
    h.svc
        .queue_create(&h.admin, make_queue("q-a2", &proj_a.id))
        .await
        .unwrap();
    h.svc
        .queue_create(&h.admin, make_queue("q-b", &proj_b.id))
        .await
        .unwrap();

    let idx_a = h
        .svc
        .create_search_index_with_opts(
            &h.admin,
            "idx-a",
            SearchIndexOpts {
                project_id: Some(proj_a.id.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    h.svc
        .set_secret(&h.admin, &proj_a.id, "API_KEY", "super-secret")
        .await
        .unwrap();

    h.svc.emit_log(LogEntry {
        id: None,
        ts: Utc::now().timestamp_millis(),
        project_id: Some(proj_a.id.clone()),
        request_id: Some("req_a".into()),
        source: "runtime".into(),
        level: "info".into(),
        message: "proj-a log line".into(),
        meta_json: None,
    });
    h.svc.emit_log(LogEntry {
        id: None,
        ts: Utc::now().timestamp_millis(),
        project_id: Some(proj_b.id.clone()),
        request_id: Some("req_b".into()),
        source: "runtime".into(),
        level: "info".into(),
        message: "proj-b log line".into(),
        meta_json: None,
    });

    // Helper to mint tokens via HTTP POST /_api/v1/tokens (exercises parser + DB persistence + auth)
    async fn mint_token(app: &axum::Router, admin_tok: &str, name: &str, scope: &str) -> String {
        let (st, body) = json_req(
            app,
            Method::POST,
            "/_api/v1/tokens",
            Some(admin_tok),
            Some(serde_json::json!({ "name": name, "scope": scope })),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::CREATED,
            "mint '{scope}': {}",
            String::from_utf8_lossy(&body)
        );
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        v["token"].as_str().unwrap().to_string()
    }

    // 1. KV read-only token
    let kv_read_tok = mint_token(
        &app,
        &h.admin_token,
        "kv-ro",
        &format!("project:{}:kv:read", proj_a.id),
    )
    .await;
    // /_api/v1/status must still return 200 OK
    let (st, status_body) = json_req(
        &app,
        Method::GET,
        "/_api/v1/status",
        Some(&kv_read_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let status_json: serde_json::Value = serde_json::from_slice(&status_body).unwrap();
    assert_eq!(
        status_json["scope"],
        format!("project:{}:kv:read", proj_a.id)
    );
    assert_eq!(status_json["kv_namespaces"], 1);
    assert_eq!(status_json["buckets"], 0);
    assert_eq!(status_json["dbs"], 0);
    assert_eq!(status_json["queues"], 0);

    // Host metrics & system info remain forbidden
    let (st, _) = json_req(
        &app,
        Method::GET,
        "/_api/v1/metrics",
        Some(&kv_read_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = json_req(
        &app,
        Method::GET,
        "/_api/v1/system/info",
        Some(&kv_read_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Allowed: KV read on proj_a
    let (st, _) = json_req(
        &app,
        Method::GET,
        "/_api/v1/kv/ns-a/hello",
        Some(&kv_read_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    // Denied: KV write on proj_a
    let (st, _) = json_req(
        &app,
        Method::PUT,
        "/_api/v1/kv/ns-a/hello",
        Some(&kv_read_tok),
        Some(serde_json::json!({ "value": "nope" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    // Denied: KV read on proj_b, DB read, Blob read, Queue enqueue, Secrets, Logs
    let (st, _) = json_req(
        &app,
        Method::GET,
        "/_api/v1/kv/ns-b/hello",
        Some(&kv_read_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{}/query", db_a.id),
        Some(&kv_read_tok),
        Some(serde_json::json!({ "sql": "SELECT 1" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = raw_req(
        &app,
        Method::GET,
        "/_blob/bkt-a1/doc.txt",
        Some(&kv_read_tok),
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = json_req(
        &app,
        Method::GET,
        &format!("/_api/v1/apps/{}/secrets", proj_a.id),
        Some(&kv_read_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = json_req(&app, Method::GET, "/_api/v1/logs", Some(&kv_read_tok), None).await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. KV write-only token
    let kv_write_tok = mint_token(
        &app,
        &h.admin_token,
        "kv-wo",
        &format!("project:{}:kv:write", proj_a.id),
    )
    .await;
    let (st, _) = json_req(
        &app,
        Method::PUT,
        "/_api/v1/kv/ns-a/created",
        Some(&kv_write_tok),
        Some(serde_json::json!({ "value": "ok", "ttl_secs": 300 })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    // Strict write-only cannot read KV keys
    let (st, _) = json_req(
        &app,
        Method::GET,
        "/_api/v1/kv/ns-a/created",
        Some(&kv_write_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    // Cannot create bucket even in proj_a
    let (st, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/buckets",
        Some(&kv_write_tok),
        Some(serde_json::json!({ "name": "forbidden-bkt", "project_id": proj_a.id })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 3. Single-bucket read-only token (`blob:bkt-a1:read`)
    let single_bkt_ro = mint_token(&app, &h.admin_token, "bkt-a1-ro", "blob:bkt-a1:read").await;
    let (st, body) = raw_req(
        &app,
        Method::GET,
        "/_blob/bkt-a1/doc.txt",
        Some(&single_bkt_ro),
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body.as_ref(), b"secret-a1");
    // Cannot read sibling bucket bkt-a2 in same project!
    let (st, _) = raw_req(
        &app,
        Method::GET,
        "/_blob/bkt-a2/doc.txt",
        Some(&single_bkt_ro),
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    // Cannot write bkt-a1
    let (st, _) = raw_req(
        &app,
        Method::PUT,
        "/_blob/bkt-a1/new.txt",
        Some(&single_bkt_ro),
        Bytes::from_static(b"nope"),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 4. DB read vs DB write tokens
    let db_read_tok = mint_token(
        &app,
        &h.admin_token,
        "db-ro",
        &format!("project:{}:db:read", proj_a.id),
    )
    .await;
    let (st, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{}/query", db_a.id),
        Some(&db_read_tok),
        Some(serde_json::json!({ "sql": "SELECT * FROM items" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{}/execute", db_a.id),
        Some(&db_read_tok),
        Some(
            serde_json::json!({ "statements": [{ "sql": "INSERT INTO items VALUES (2, 'two')" }] }),
        ),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{}/query", db_b.id),
        Some(&db_read_tok),
        Some(serde_json::json!({ "sql": "SELECT 1" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let db_write_tok = mint_token(
        &app,
        &h.admin_token,
        "db-wo",
        &format!("project:{}:db:write", proj_a.id),
    )
    .await;
    let (st, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{}/execute", db_a.id),
        Some(&db_write_tok),
        Some(
            serde_json::json!({ "statements": [{ "sql": "INSERT INTO items VALUES (2, 'two')" }] }),
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{}/query", db_a.id),
        Some(&db_write_tok),
        Some(serde_json::json!({ "sql": "SELECT * FROM items" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 5. Queue enqueue-only & single-queue enqueue
    let q_enq_tok = mint_token(
        &app,
        &h.admin_token,
        "q-enq",
        &format!("project:{}:queue:enqueue", proj_a.id),
    )
    .await;
    let (st, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/queues/q-a1/enqueue",
        Some(&q_enq_tok),
        Some(serde_json::json!({ "payload": { "hello": 1 } })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    // Enqueue-only cannot inspect stats, purge, delete, or enqueue into proj_b
    let (st, _) = json_req(
        &app,
        Method::GET,
        "/_api/v1/queues/q-a1/stats",
        Some(&q_enq_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/queues/q-a1/purge",
        Some(&q_enq_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/queues/q-b/enqueue",
        Some(&q_enq_tok),
        Some(serde_json::json!({ "payload": { "x": 1 } })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let single_q_enq = mint_token(&app, &h.admin_token, "q-a1-only", "queue:q-a1:enqueue").await;
    let (st, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/queues/q-a1/enqueue",
        Some(&single_q_enq),
        Some(serde_json::json!({ "payload": { "ok": true } })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let (st, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/queues/q-a2/enqueue",
        Some(&single_q_enq),
        Some(serde_json::json!({ "payload": { "ok": false } })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 6. Deploy-only token (`project:<id>:deploy`)
    let deploy_tok = mint_token(
        &app,
        &h.admin_token,
        "ci-deployer",
        &format!("project:{}:deploy", proj_a.id),
    )
    .await;
    // Allowed: upload artifact, create deployment (even binding proj_a's assets_bucket), promote, rollback
    let (st, _) = raw_req(
        &app,
        Method::PUT,
        &format!("/_api/v1/apps/{}/artifacts/worker.wat", proj_a.id),
        Some(&deploy_tok),
        Bytes::from_static(b"(component)"),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, dep1_b) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/apps/{}/deployments", proj_a.id),
        Some(&deploy_tok),
        Some(serde_json::json!({
            "artifact_path": "worker.wat",
            "assets_bucket": "bkt-a1",
            "target_env": "prod"
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&dep1_b)
    );
    let (st, dep2_b) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/apps/{}/deployments", proj_a.id),
        Some(&deploy_tok),
        Some(serde_json::json!({
            "artifact_path": "worker.wat",
            "target_env": "preview"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let dep2: serde_json::Value = serde_json::from_slice(&dep2_b).unwrap();
    let (st, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/apps/{}/promote", proj_a.id),
        Some(&deploy_tok),
        Some(serde_json::json!({ "deployment_id": dep2["id"], "verify_health": false })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/apps/{}/rollback", proj_a.id),
        Some(&deploy_tok),
        Some(serde_json::json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Denied for deploy-only: secrets, KV, DB, Blob objects, Queue, Search, update_project, routes, proj_b deploy
    let (st, _) = json_req(
        &app,
        Method::GET,
        &format!("/_api/v1/apps/{}/secrets", proj_a.id),
        Some(&deploy_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = json_req(
        &app,
        Method::GET,
        "/_api/v1/kv/ns-a/hello",
        Some(&deploy_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = raw_req(
        &app,
        Method::GET,
        "/_blob/bkt-a1/doc.txt",
        Some(&deploy_tok),
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = json_req(
        &app,
        Method::PATCH,
        &format!("/_api/v1/apps/{}", proj_a.id),
        Some(&deploy_tok),
        Some(serde_json::json!({ "description": "mutated" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/routes",
        Some(&deploy_tok),
        Some(serde_json::json!({ "host": "a.example.com", "project": proj_a.id })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/apps/{}/deployments", proj_b.id),
        Some(&deploy_tok),
        Some(serde_json::json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 7. Comma-separated multi-project / multi-resource combination
    let combo_tok = mint_token(
        &app,
        &h.admin_token,
        "combo",
        &format!(
            "project:{}:kv:read,project:{}:queue:enqueue,project:{}:blob:read,project:{}:search:write",
            proj_a.id, proj_a.id, proj_b.id, proj_a.id
        ),
    )
    .await;
    let (st, _) = json_req(
        &app,
        Method::GET,
        "/_api/v1/kv/ns-a/hello",
        Some(&combo_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/queues/q-a2/enqueue",
        Some(&combo_tok),
        Some(serde_json::json!({ "payload": { "combo": true } })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let (st, _) = raw_req(
        &app,
        Method::GET,
        "/_blob/bkt-a1/doc.txt",
        Some(&combo_tok),
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = raw_req(
        &app,
        Method::PUT,
        "/_blob/bkt-b/item.txt",
        Some(&combo_tok),
        Bytes::from_static(b"x"),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/search/{}/docs", idx_a.id),
        Some(&combo_tok),
        Some(serde_json::json!({ "id": "d1", "title": "hello" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    // 8. Logs & Secrets isolation
    let logs_caller = Caller::with_scope(
        "logs-a",
        TokenScope::parse(&format!("project:{}:logs:read", proj_a.id)).unwrap(),
    );
    let logs_a = h
        .svc
        .query_logs(&logs_caller, LogQuery::default())
        .await
        .unwrap();
    assert!(logs_a
        .iter()
        .all(|e| e.project_id.as_deref() == Some(proj_a.id.as_str())));
    assert!(matches!(
        h.svc
            .query_logs(
                &logs_caller,
                LogQuery {
                    project_id: Some(proj_b.id.clone()),
                    ..Default::default()
                }
            )
            .await,
        Err(FerroError::Forbidden(_))
    ));

    let sec_ro = Caller::with_scope(
        "sec-ro",
        TokenScope::parse(&format!("project:{}:secrets:read", proj_a.id)).unwrap(),
    );
    assert_eq!(
        h.svc
            .get_secret(&sec_ro, &proj_a.id, "API_KEY")
            .await
            .unwrap()
            .as_deref(),
        Some("super-secret")
    );
    assert!(matches!(
        h.svc.set_secret(&sec_ro, &proj_a.id, "NEW", "val").await,
        Err(FerroError::Forbidden(_))
    ));
    assert!(matches!(
        h.svc
            .get_secret(&Caller::readonly("ro"), &proj_a.id, "API_KEY")
            .await,
        Err(FerroError::Forbidden(_))
    ));

    // 9. List tokens verifies persisted fine-grained scope round-trips from core.db
    let tokens = h.svc.list_tokens(&h.admin).await.unwrap();
    assert!(tokens
        .iter()
        .any(|t| t.name == "combo" && t.scope.as_str().contains("queue:enqueue")));

    // 10. Backward compatibility for legacy `readonly` and `project:<id>`
    let ro = Caller::readonly("ro");
    assert!(h.svc.kv_get(&ro, "ns-a", "hello").await.unwrap().is_some());
    assert!(matches!(
        h.svc
            .kv_put(
                &ro,
                "ns-a",
                "k",
                Bytes::from_static(b"v"),
                None,
                Some(60),
                false
            )
            .await,
        Err(FerroError::Forbidden(_))
    ));
    let proj_a_full = Caller::project("pa", &proj_a.id);
    assert!(h
        .svc
        .kv_put(
            &proj_a_full,
            "ns-a",
            "full",
            Bytes::from_static(b"ok"),
            None,
            Some(60),
            false
        )
        .await
        .is_ok());
    assert!(matches!(
        h.svc.kv_get(&proj_a_full, "ns-b", "hello").await,
        Err(FerroError::Forbidden(_))
    ));
    let _ = h
        .svc
        .queue_enqueue(
            &proj_a_full,
            "q-a1",
            Bytes::from_static(b"{}"),
            EnqueueOpts::default(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn wit_compatibility_registry_and_multi_version_policy() {
    // 1. Canonical wit/platform.wit passes 0.2.0 backward compatibility contract verification.
    let registry = WitCompatibilityRegistry::default_policy();
    let audit = registry
        .verify_wit_contract(EMBEDDED_PLATFORM_WIT)
        .expect("wit/platform.wit must satisfy ferropod:platform@0.2.0 baseline");
    assert_eq!(audit.baseline_version, BASELINE_PLATFORM_VERSION);
    assert_eq!(audit.package_header, "package ferropod:platform@0.2.0;");
    assert!(audit
        .verified_interfaces
        .contains(&"ferropod:platform/kv".to_string()));
    assert!(audit
        .verified_interfaces
        .contains(&"ferropod:platform/db".to_string()));
    assert!(audit
        .verified_interfaces
        .contains(&"ferropod:platform/bucket".to_string()));
    assert!(audit
        .verified_interfaces
        .contains(&"ferropod:platform/queue".to_string()));
    assert!(audit
        .verified_interfaces
        .contains(&"ferropod:platform/search".to_string()));
    assert!(audit
        .verified_interfaces
        .contains(&"ferropod:platform/ai".to_string()));
    assert!(audit.verified_worlds.contains(&"worker".to_string()));

    // 2. Contract audit catches accidental breaking changes to wit/platform.wit.
    let broken_version = EMBEDDED_PLATFORM_WIT.replace(
        "package ferropod:platform@0.2.0;",
        "package ferropod:platform@0.1.0;",
    );
    assert!(matches!(
        registry.verify_wit_contract(&broken_version),
        Err(FerroError::InvalidArgument(_))
    ));

    let missing_func = EMBEDDED_PLATFORM_WIT.replace(
        "get: func(binding: string, key: string)",
        "fetch: func(binding: string, key: string)",
    );
    assert!(matches!(
        registry.verify_wit_contract(&missing_func),
        Err(FerroError::InvalidArgument(_))
    ));

    // 3. Runtime component inspection & upload gate
    let tmp = TempDir::new().unwrap();
    let cfg = Config::for_profile(
        Profile::LowMem,
        "127.0.0.1:0".parse().unwrap(),
        tmp.path().to_path_buf(),
        "wit-compat-test-master-key-32bytes!".into(),
    );
    let rt = WasmtimeRuntime::new(cfg).unwrap();

    // 3a. Real compiled test_worker.wasm targeting ferropod:platform@0.2.0 passes inspection
    let worker_wasm = phase_a_test_worker_bytes();
    let report = rt
        .inspect_component_wit(&worker_wasm)
        .expect("ferropod:platform@0.2.0 test_worker must pass WIT compatibility check");
    assert!(report.compatible);
    assert!(report.errors.is_empty());
    assert!(report
        .matched_interfaces
        .iter()
        .any(|m| m.name == "ferropod:platform/kv@0.2.0" && m.direction == WitDirection::Import));
    assert!(report
        .matched_interfaces
        .iter()
        .any(|m| m.name == "ferropod:platform/queue-consumer@0.2.0"
            && m.direction == WitDirection::Export));
    assert!(report.detected_worlds.contains(&"http".to_string()));
    assert!(report.detected_worlds.contains(&"queue-worker".to_string()));
    assert!(report
        .detected_worlds
        .contains(&"scheduled-worker".to_string()));

    // 3b. Valid WAT importing ferropod:platform/kv@0.2.0 passes
    let valid_wat = br#"(component (import "ferropod:platform/kv@0.2.0" (instance)))"#;
    let valid_rep = rt.inspect_component_wit(valid_wat).unwrap();
    assert!(valid_rep.compatible);

    // 3c. Incompatible WAT versions/interfaces are rejected with explicit diagnostics
    let bad_old_ver = br#"(component (import "ferropod:platform/kv@0.1.0" (instance)))"#;
    let err_old = rt.inspect_component_wit(bad_old_ver).unwrap_err();
    assert!(
        err_old.to_string().contains("0.2.0"),
        "expected supported versions in error, got: {err_old}"
    );

    let bad_future_ver = br#"(component (import "ferropod:platform/kv@0.3.0" (instance)))"#;
    assert!(matches!(
        rt.inspect_component_wit(bad_future_ver),
        Err(FerroError::InvalidArgument(_))
    ));

    let bad_unversioned = br#"(component (import "ferropod:platform/kv" (instance)))"#;
    assert!(matches!(
        rt.inspect_component_wit(bad_unversioned),
        Err(FerroError::InvalidArgument(_))
    ));

    let bad_unknown = br#"(component (import "ferropod:platform/nonexistent@0.2.0" (instance)))"#;
    assert!(matches!(
        rt.inspect_component_wit(bad_unknown),
        Err(FerroError::InvalidArgument(_))
    ));

    // 3d. Upload artifact via PlatformService enforces WIT compatibility policy
    let h = setup_harness().await;
    let proj = h
        .svc
        .create_project_with_opts(&h.admin, "wit-app", ProjectOpts::default())
        .await
        .unwrap();
    let upload_err = h
        .svc
        .upload_project_artifact(
            &h.admin,
            &proj.id,
            "bad.wat",
            Bytes::from_static(bad_future_ver),
        )
        .await
        .unwrap_err();
    assert!(matches!(upload_err, FerroError::InvalidArgument(_)));

    // Uploading a valid ferropod:platform@0.2.0 component succeeds and executes
    let dep = h
        .svc
        .create_deployment(
            &h.admin,
            &proj.id,
            CreateDeploymentInput {
                artifact_path: Some("worker.wasm".into()),
                artifact_bytes: Some(worker_wasm),
                bindings: Bindings {
                    env: HashMap::from([("APP_MODE".into(), "compat".into())]),
                    ..Default::default()
                },
                target_env: Some(TargetEnv::Prod),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(dep.status, "active");

    // 4. Multi-version coexistence & deprecation lifecycle test
    let mut multi = WitCompatibilityRegistry::default_policy();
    multi.register_policy(WitInterfacePolicy {
        namespace: "ferropod".into(),
        package: "platform".into(),
        interface: "kv".into(),
        direction: WitDirection::Import,
        min_version: WitSemver::new(0, 1, 0),
        current_version: WitSemver::new(0, 1, 0),
        supported_versions: vec![WitSemver::new(0, 1, 0)],
        allow_0_2_patch_range: false,
        status: WitSupportStatus::Deprecated {
            replacement: Some("ferropod:platform/kv@0.2.0".into()),
            sunset_notice: "removed in v0.3".into(),
        },
        required_functions: vec![],
    });
    multi.register_policy(WitInterfacePolicy {
        namespace: "ferropod".into(),
        package: "platform".into(),
        interface: "kv".into(),
        direction: WitDirection::Import,
        min_version: WitSemver::new(0, 2, 1),
        current_version: WitSemver::new(0, 2, 1),
        supported_versions: vec![WitSemver::new(0, 2, 1)],
        allow_0_2_patch_range: false,
        status: WitSupportStatus::Active,
        required_functions: vec![],
    });

    let engine = wasmtime::Engine::new(wasmtime::Config::new().wasm_component_model(true)).unwrap();
    let comp_0_1 = wasmtime::component::Component::new(&engine, bad_old_ver).unwrap();
    let rep_0_1 = multi.validate_component(&comp_0_1, &engine).unwrap();
    assert!(rep_0_1.compatible);
    assert_eq!(rep_0_1.warnings.len(), 1);
    assert!(rep_0_1.warnings[0].contains("deprecated version 0.1.0"));

    let comp_0_2_0 = wasmtime::component::Component::new(&engine, valid_wat).unwrap();
    let rep_0_2_0 = multi.validate_component(&comp_0_2_0, &engine).unwrap();
    assert!(rep_0_2_0.compatible);
    assert!(rep_0_2_0.warnings.is_empty());

    let comp_0_2_1 = wasmtime::component::Component::new(
        &engine,
        br#"(component (import "ferropod:platform/kv@0.2.1" (instance)))"#,
    )
    .unwrap();
    let rep_0_2_1 = multi.validate_component(&comp_0_2_1, &engine).unwrap();
    assert!(rep_0_2_1.compatible);
    assert!(rep_0_2_1.warnings.is_empty());

    assert_eq!(
        WitInterfaceId::parse("ferropod:platform/kv@0.2.0")
            .unwrap()
            .qualified_name(),
        "ferropod:platform/kv"
    );
}
