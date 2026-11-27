//! Phase 2 security, privilege-escalation, SSRF, quota, snapshot-restore, and CLI remediation tests.

use std::net::SocketAddr;
use std::process::Command;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use chrono::{TimeZone, Utc};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tower::ServiceExt;

use crate::common::{json_req, setup_harness, setup_harness_with};
use ferropod::core::crypto::Crypto;
use ferropod::core::model::{BlobAuth, TargetEnv, TokenScope};
use ferropod::core::service::{cron_matches_timestamp_tz, CreateDeploymentInput};
use ferropod::gateway::router::build_router;
use ferropod::gateway::tls::build_dynamic_http_router;
use ferropod::update::validate_release_tag;

#[test]
fn c1_cli_master_key_bootstrap_systemd_and_subkeys() {
    let bin = env!("CARGO_BIN_EXE_ferropod");
    let tmp = tempfile::tempdir().unwrap();

    // 1. Weak/placeholder/short master keys are rejected immediately on `serve`
    for weak in [
        "dev-insecure-master-key-change-me",
        "change-this-strong-master-key",
        "CHANGE_ME_TO_A_STRONG_RANDOM_SECRET",
        "short-key-12b",
    ] {
        let out = Command::new(bin)
            .args([
                "serve",
                "--bind",
                "127.0.0.1:0",
                "--data-dir",
                tmp.path().to_str().unwrap(),
                "--master-key",
                weak,
            ])
            .output()
            .expect("spawn ferropod serve");
        assert!(
            !out.status.success(),
            "weak master key '{weak}' should fail startup"
        );
    }

    // 2. Existing core.db without master.key or FERROPOD_MASTER_KEY refuses to guess
    let existing_dir = tempfile::tempdir().unwrap();
    std::fs::write(existing_dir.path().join("core.db"), b"sqlite-placeholder").unwrap();
    let guess_out = Command::new(bin)
        .env_remove("FERROPOD_MASTER_KEY")
        .args([
            "token",
            "list",
            "--data-dir",
            existing_dir.path().to_str().unwrap(),
        ])
        .output()
        .expect("spawn ferropod token list");
    assert!(!guess_out.status.success());

    // 3. `install-systemd` strips newline injection and hardens unit directives
    let unit_out = Command::new(bin)
        .args([
            "install-systemd",
            "--data-dir",
            "/var/lib/ferropod\nExecStartPre=/bin/pwn",
            "--acme-domain",
            "app.example.com\r\nUser=root",
            "--acme-email",
            "ops@example.com\nGroup=wheel",
        ])
        .output()
        .expect("spawn ferropod install-systemd");
    assert!(unit_out.status.success());
    let unit_txt = String::from_utf8(unit_out.stdout).unwrap();
    assert!(unit_txt.contains("EnvironmentFile=-/etc/ferropod/ferropod.env"));
    assert!(unit_txt.contains("NoNewPrivileges=true"));
    assert!(unit_txt.contains("ProtectHome=true"));
    assert!(!unit_txt.contains("CHANGE_ME_TO_A_STRONG_RANDOM_SECRET"));
    assert!(!unit_txt.contains("\nExecStartPre="));
    assert!(!unit_txt.contains("\nUser=root"));
    assert!(!unit_txt.contains("\nGroup=wheel"));

    // 4. Crypto derives domain-separated subkeys for AES-GCM vs Blob HMAC
    let c = Crypto::from_master_key("0123456789abcdef0123456789abcdef");
    let exp = Utc::now().timestamp() + 300;
    let sig = c.sign_blob_op("get", "bkt", "obj.txt", exp);
    assert!(c
        .verify_blob_op("get", "bkt", "obj.txt", exp, &sig, exp - 1)
        .is_ok());
    // Legacy raw-SHA256(master_key) HMAC must no longer validate
    let legacy_key = {
        use sha2::{Digest, Sha256};
        Sha256::digest(b"0123456789abcdef0123456789abcdef")
    };
    let legacy_sig =
        Crypto::hmac_sha256_hex(&legacy_key, format!("get:bkt:obj.txt:{exp}").as_bytes());
    assert_ne!(sig, legacy_sig);
    assert!(c
        .verify_blob_op("get", "bkt", "obj.txt", exp, &legacy_sig, exp - 1)
        .is_err());
}

#[tokio::test]
async fn c2_h4_m4_privilege_escalation_ssrf_and_readonly_invoke_guards() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());
    let admin_tok = Some(h.admin_token.as_str());

    let proj = h
        .svc
        .create_project(&h.admin, "tenant-app", None)
        .await
        .unwrap();
    let (_, proj_token) = h
        .svc
        .create_token(
            &h.admin,
            "proj-scoped",
            TokenScope::Project(proj.id.clone()),
            None,
        )
        .await
        .unwrap();
    let (_, ro_token) = h
        .svc
        .create_token(&h.admin, "ro-scoped", TokenScope::Readonly, None)
        .await
        .unwrap();

    // 1. Project token cannot enable allow_private_outbound or exceed platform memory/timeout caps
    let (st_priv, _) = json_req(
        &app,
        Method::PATCH,
        &format!("/_api/v1/projects/{}", proj.id),
        Some(&proj_token),
        Some(json!({ "allow_private_outbound": true })),
    )
    .await;
    assert_eq!(st_priv, StatusCode::FORBIDDEN);

    let (st_mem, _) = json_req(
        &app,
        Method::PATCH,
        &format!("/_api/v1/projects/{}", proj.id),
        Some(&proj_token),
        Some(json!({ "wasm_max_memory_mb": 1024 })),
    )
    .await;
    assert_eq!(st_mem, StatusCode::FORBIDDEN);

    let (st_to, _) = json_req(
        &app,
        Method::PATCH,
        &format!("/_api/v1/projects/{}", proj.id),
        Some(&proj_token),
        Some(json!({ "timeout_ms": 120_000 })),
    )
    .await;
    assert_eq!(st_to, StatusCode::FORBIDDEN);

    // 2. Project token cannot point proxy_upstream to loopback/private/localhost; metadata blocked even for admin
    for bad_up in [
        "http://127.0.0.1:3000",
        "http://localhost:3000",
        "http://10.0.0.5:8080",
    ] {
        let (st_up, _) = json_req(
            &app,
            Method::POST,
            "/_api/v1/routes",
            Some(&proj_token),
            Some(json!({
                "host": "tenant.apps.test",
                "project": proj.id,
                "target_env": "prod",
                "proxy_prefix": "/api",
                "proxy_upstream": bad_up
            })),
        )
        .await;
        assert_eq!(
            st_up,
            StatusCode::FORBIDDEN,
            "project token must not bind private upstream {bad_up}"
        );
    }

    let (st_meta, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/routes",
        admin_tok,
        Some(json!({
            "host": "meta.apps.test",
            "project": proj.id,
            "target_env": "prod",
            "proxy_prefix": "/api",
            "proxy_upstream": "http://169.254.169.254"
        })),
    )
    .await;
    assert!(
        st_meta == StatusCode::FORBIDDEN || st_meta == StatusCode::BAD_REQUEST,
        "cloud metadata upstream must be rejected even for admin (got {st_meta})"
    );

    // 3. Reserved control-plane prefixes (/mcp, /_mcp, /_realtime, /_ai) rejected in proxy_prefix
    for reserved in ["/mcp", "/_mcp", "/_realtime", "/_ai"] {
        let (st_pfx, _) = json_req(
            &app,
            Method::POST,
            "/_api/v1/routes",
            admin_tok,
            Some(json!({
                "host": "resv.apps.test",
                "project": proj.id,
                "target_env": "prod",
                "proxy_prefix": reserved,
                "proxy_upstream": "https://93.184.216.34"
            })),
        )
        .await;
        assert_eq!(
            st_pfx,
            StatusCode::BAD_REQUEST,
            "reserved prefix {reserved} must be rejected"
        );
    }

    // 4. M4: When base_domain is configured, Project token cannot register external domains
    let (st_set, _) = json_req(
        &app,
        Method::PATCH,
        "/_api/v1/settings",
        admin_tok,
        Some(json!({ "base_domain": "apps.example.com" })),
    )
    .await;
    assert_eq!(st_set, StatusCode::OK);

    let (st_ext, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/routes",
        Some(&proj_token),
        Some(json!({
            "host": "unowned.attacker.org",
            "project": proj.id,
            "target_env": "prod"
        })),
    )
    .await;
    assert_eq!(st_ext, StatusCode::FORBIDDEN);

    let (st_sub, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/routes",
        Some(&proj_token),
        Some(json!({
            "host": "tenant.apps.example.com",
            "project": proj.id,
            "target_env": "prod"
        })),
    )
    .await;
    assert_eq!(st_sub, StatusCode::OK);

    // 5. H4: Readonly token cannot invoke project worker HTTP endpoint
    let (st_inv, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/projects/{}/invoke", proj.id),
        Some(&ro_token),
        Some(json!({ "method": "POST", "path": "/mutate" })),
    )
    .await;
    assert_eq!(st_inv, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn h2_h3_m4_m5_xff_rightmost_blob_lockout_preauth_redirect_and_headers() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());
    let admin_tok = Some(h.admin_token.as_str());

    // 1. H3: Unauthenticated requests to /_api/v1 (including large artifact PUT) and /_mcp fail 401 before body extraction,
    //    while /_api/v1/openapi.json and /_api/v1/llms.txt remain public.
    let (st_oa, _) = json_req(&app, Method::GET, "/_api/v1/openapi.json", None, None).await;
    assert_eq!(st_oa, StatusCode::OK);
    let (st_llms, _) = json_req(&app, Method::GET, "/_api/v1/llms.txt", None, None).await;
    assert_eq!(st_llms, StatusCode::OK);

    let unauth_art = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/_api/v1/projects/p1/artifacts/worker.wasm")
                .body(Body::from(vec![0u8; 1024]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_art.status(), StatusCode::UNAUTHORIZED);

    let unauth_mcp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/_mcp")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_mcp.status(), StatusCode::UNAUTHORIZED);

    // 2. H2: Rightmost X-Forwarded-For IP parsing prevents XFF-prepend rate-limit bypass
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
                target_env: Some(TargetEnv::Prod),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    json_req(
        &app,
        Method::PATCH,
        "/_api/v1/settings",
        admin_tok,
        Some(json!({ "trust_proxy_headers": true })),
    )
    .await;
    json_req(
        &app,
        Method::POST,
        "/_api/v1/routes",
        admin_tok,
        Some(json!({
            "host": "xff.example.test",
            "project": proj.id,
            "target_env": "prod",
            "rate_limit_rpm": 1
        })),
    )
    .await;

    let r1 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/")
                .header(header::HOST, "xff.example.test")
                .header("x-forwarded-for", "10.1.1.1, 198.51.100.88")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_ne!(r1.status(), StatusCode::TOO_MANY_REQUESTS);

    let r2 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/")
                .header(header::HOST, "xff.example.test")
                .header("x-forwarded-for", "10.2.2.2, 198.51.100.88")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::TOO_MANY_REQUESTS);

    // 3. H2: Anonymous 401s on private /_blob/ do NOT lock out client IP, whereas bad credentials DO
    h.svc
        .create_bucket(&h.admin, "priv-bkt", Some(&proj.id), false)
        .await
        .unwrap();
    h.svc
        .put_object_stream(
            &BlobAuth::Caller(&h.admin),
            "priv-bkt",
            "doc.txt",
            Box::pin(futures_util::stream::once(async {
                Ok::<_, std::io::Error>(Bytes::from_static(b"secret-blob"))
            })),
            "text/plain",
            None,
        )
        .await
        .unwrap();

    let peer_anon = ConnectInfo(SocketAddr::from(([198, 51, 100, 91], 40000)));
    for _ in 0..35 {
        let mut req = Request::builder()
            .uri("/_blob/priv-bkt/doc.txt")
            .header("x-forwarded-for", "198.51.100.91")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(peer_anon);
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }
    let mut authed_after_anon = Request::builder()
        .uri("/_blob/priv-bkt/doc.txt")
        .header("x-forwarded-for", "198.51.100.91")
        .header(header::AUTHORIZATION, format!("Bearer {}", h.admin_token))
        .body(Body::empty())
        .unwrap();
    authed_after_anon.extensions_mut().insert(peer_anon);
    let ok_resp = app.clone().oneshot(authed_after_anon).await.unwrap();
    assert_eq!(
        ok_resp.status(),
        StatusCode::OK,
        "anonymous private blob 401s must not trigger auth_fail IP lockout"
    );

    let peer_brute = ConnectInfo(SocketAddr::from(([198, 51, 100, 92], 40001)));
    let mut saw_lockout = false;
    for _ in 0..35 {
        let mut req = Request::builder()
            .uri("/_blob/priv-bkt/doc.txt")
            .header("x-forwarded-for", "198.51.100.92")
            .header(header::AUTHORIZATION, "Bearer fp_wrong_token")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(peer_brute);
        let resp = app.clone().oneshot(req).await.unwrap();
        if resp.status() == StatusCode::TOO_MANY_REQUESTS {
            saw_lockout = true;
            break;
        }
    }
    assert!(
        saw_lockout,
        "invalid credentials on /_blob/ must trigger 429 lockout"
    );

    // 4. M4: HTTP->HTTPS redirect rejects unrecognized spoofed Host headers with 400
    json_req(
        &app,
        Method::PATCH,
        "/_api/v1/settings",
        admin_tok,
        Some(json!({
            "panel_domain": "panel.safe.test",
            "http_redirect_https": true
        })),
    )
    .await;
    let dyn_http = build_dynamic_http_router(h.svc.clone(), app.clone(), 443);
    let spoof_redir = dyn_http
        .clone()
        .oneshot(
            Request::builder()
                .uri("/login")
                .header(header::HOST, "phishing.attacker.test")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(spoof_redir.status(), StatusCode::BAD_REQUEST);

    let valid_redir = dyn_http
        .clone()
        .oneshot(
            Request::builder()
                .uri("/_panel")
                .header(header::HOST, "panel.safe.test")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(valid_redir.status(), StatusCode::PERMANENT_REDIRECT);

    // 5. M5: /_panel security headers and /_api/v1/system/info RBAC
    let panel_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/_panel")
                .header(header::HOST, "panel.safe.test")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(panel_resp.status(), StatusCode::OK);
    assert_eq!(panel_resp.headers().get("x-frame-options").unwrap(), "DENY");
    assert_eq!(
        panel_resp.headers().get("x-content-type-options").unwrap(),
        "nosniff"
    );
    assert_eq!(
        panel_resp.headers().get("referrer-policy").unwrap(),
        "no-referrer"
    );
    assert!(panel_resp
        .headers()
        .get("content-security-policy")
        .is_some());

    let (_, proj_tok) = h
        .svc
        .create_token(
            &h.admin,
            "p-tok",
            TokenScope::Project(proj.id.clone()),
            None,
        )
        .await
        .unwrap();
    let (_, ro_tok) = h
        .svc
        .create_token(&h.admin, "r-tok", TokenScope::Readonly, None)
        .await
        .unwrap();

    let sys_proj = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/_api/v1/system/info")
                .header(header::HOST, "panel.safe.test")
                .header(header::AUTHORIZATION, format!("Bearer {proj_tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sys_proj.status(), StatusCode::FORBIDDEN);

    let sys_ro = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/_api/v1/system/info")
                .header(header::HOST, "panel.safe.test")
                .header(header::AUTHORIZATION, format!("Bearer {ro_tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sys_ro.status(), StatusCode::OK);
    let ro_json: Value =
        serde_json::from_slice(&sys_ro.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(ro_json["binary_path"], "");
    assert_eq!(ro_json["can_self_update"], false);
}

#[tokio::test]
async fn h7_m1_m2_blob_quotas_cors_tenant_isolation_fk_and_user_db_restore() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());
    let tok = Some(h.admin_token.as_str());

    let p1 = h.svc.create_project(&h.admin, "p1", None).await.unwrap();
    let p2 = h.svc.create_project(&h.admin, "p2", None).await.unwrap();
    let (_, p1_tok) = h
        .svc
        .create_token(&h.admin, "p1-t", TokenScope::Project(p1.id.clone()), None)
        .await
        .unwrap();
    let (_, p2_tok) = h
        .svc
        .create_token(&h.admin, "p2-t", TokenScope::Project(p2.id.clone()), None)
        .await
        .unwrap();

    // 1. M2: Reject invalid header chars in cache_control/cors_origins; match allowed CORS Origin with Vary
    let (st_bad_hdr, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/buckets",
        tok,
        Some(json!({
            "name": "bad-hdr-bkt",
            "cors_origins": "https://ok.test\r\nX-Injected: 1"
        })),
    )
    .await;
    assert_eq!(st_bad_hdr, StatusCode::BAD_REQUEST);

    let (st_bkt, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/buckets",
        tok,
        Some(json!({
            "name": "quota-cors-bkt",
            "project_id": p1.id,
            "public_read": true,
            "max_object_size_mb": 1,
            "quota_mb": 1,
            "cors_origins": "https://a.example.com, https://b.example.com"
        })),
    )
    .await;
    assert_eq!(st_bkt, StatusCode::CREATED);

    // 2. H7: Write valid object, then attempt >1 MiB overwrite -> aborts on .tmp WITHOUT deleting/overwriting existing object
    let put_v1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/_blob/quota-cors-bkt/keep.txt")
                .header(header::AUTHORIZATION, format!("Bearer {p1_tok}"))
                .header(header::CONTENT_TYPE, "text/plain")
                .body(Body::from("safe-original-v1"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_v1.status(), StatusCode::CREATED);

    let oversized = vec![b'X'; 1024 * 1024 + 4096];
    let put_big = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/_blob/quota-cors-bkt/keep.txt")
                .header(header::AUTHORIZATION, format!("Bearer {p1_tok}"))
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .body(Body::from(oversized))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_big.status(), StatusCode::BAD_REQUEST);

    let get_intact = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/_blob/quota-cors-bkt/keep.txt")
                .header(header::ORIGIN, "https://b.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_intact.status(), StatusCode::OK);
    assert_eq!(
        get_intact
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .unwrap(),
        "https://b.example.com"
    );
    assert!(get_intact.headers().get(header::VARY).is_some());
    let intact_bytes = get_intact.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&intact_bytes[..], b"safe-original-v1");

    let get_disallowed_origin = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/_blob/quota-cors-bkt/keep.txt")
                .header(header::ORIGIN, "https://evil.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(get_disallowed_origin
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        .is_none());

    // 3. M1: Cross-tenant bucket hijack after delete + recreate by another project is blocked
    json_req(
        &app,
        Method::POST,
        "/_api/v1/buckets",
        Some(&p1_tok),
        Some(json!({ "name": "reused-assets", "public_read": false })),
    )
    .await;
    let dep_p1 = h
        .svc
        .create_deployment(
            &h.admin,
            &p1.id,
            CreateDeploymentInput {
                assets_bucket: Some("reused-assets".into()),
                target_env: None,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    json_req(
        &app,
        Method::DELETE,
        "/_api/v1/buckets/reused-assets",
        Some(&p1_tok),
        None,
    )
    .await;
    let (st_recreate, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/buckets",
        Some(&p2_tok),
        Some(json!({ "name": "reused-assets", "public_read": false })),
    )
    .await;
    assert_eq!(st_recreate, StatusCode::CREATED);

    let (st_hijack_prom, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/projects/{}/promote", p1.id),
        Some(&p1_tok),
        Some(json!({ "deployment_id": dep_p1.id })),
    )
    .await;
    assert_eq!(st_hijack_prom, StatusCode::FORBIDDEN);

    // 4. User DB foreign_keys enforcement, comment-prefixed INSERT max_rows check, and full snapshot restore
    let (st_db, db_bytes) = json_req(
        &app,
        Method::POST,
        "/_api/v1/dbs",
        Some(&p1_tok),
        Some(json!({
            "name": "orders-db",
            "foreign_keys": true,
            "max_rows": 2
        })),
    )
    .await;
    assert_eq!(st_db, StatusCode::CREATED);
    let db_id = serde_json::from_slice::<Value>(&db_bytes).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    let (st_ddl, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{db_id}/execute"),
        Some(&p1_tok),
        Some(json!({
            "statements": [
                { "sql": "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)", "params": [] },
                { "sql": "CREATE TABLE items (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id))", "params": [] },
                { "sql": "INSERT INTO users (id, name) VALUES (1, 'alice')", "params": [] }
            ]
        })),
    )
    .await;
    assert_eq!(st_ddl, StatusCode::OK);

    // Foreign key violation must fail because foreign_keys=true enables PRAGMA foreign_keys = ON
    let (st_fk_fail, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{db_id}/execute"),
        Some(&p1_tok),
        Some(json!({
            "statements": [
                { "sql": "INSERT INTO items (id, user_id) VALUES (10, 999)", "params": [] }
            ]
        })),
    )
    .await;
    assert!(
        !st_fk_fail.is_success(),
        "FK violation must be rejected when foreign_keys=true"
    );

    // Insert 2nd row (reaches max_rows = 2), then comment-prefixed INSERT must be blocked by max_rows
    let (st_row2, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{db_id}/execute"),
        Some(&p1_tok),
        Some(json!({
            "statements": [{ "sql": "INSERT INTO items (id, user_id) VALUES (10, 1)", "params": [] }]
        })),
    )
    .await;
    assert_eq!(st_row2, StatusCode::OK);

    // Force row count cache expiry or test comment-prefixed INSERT detection on fresh max_rows=1 DB
    let (st_db_cap, db_cap_b) = json_req(
        &app,
        Method::POST,
        "/_api/v1/dbs",
        Some(&p1_tok),
        Some(json!({ "name": "cap-db", "max_rows": 1 })),
    )
    .await;
    assert_eq!(st_db_cap, StatusCode::CREATED);
    let cap_db_id = serde_json::from_slice::<Value>(&db_cap_b).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{cap_db_id}/execute"),
        Some(&p1_tok),
        Some(json!({
            "statements": [
                { "sql": "CREATE TABLE t (id INTEGER PRIMARY KEY)", "params": [] },
                { "sql": "INSERT INTO t VALUES (1)", "params": [] }
            ]
        })),
    )
    .await;
    // Invalidate 5s row-count cache via update_user_db so next write re-counts rows=1 >= max_rows=1
    json_req(
        &app,
        Method::PATCH,
        &format!("/_api/v1/dbs/{cap_db_id}"),
        Some(&p1_tok),
        Some(json!({ "max_rows": 1 })),
    )
    .await;
    let (st_comment_ins, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{cap_db_id}/execute"),
        Some(&p1_tok),
        Some(json!({
            "statements": [{ "sql": "/* bypass */ -- line\n INSERT INTO t VALUES (2)", "params": [] }]
        })),
    )
    .await;
    assert_eq!(st_comment_ins, StatusCode::BAD_REQUEST);

    // 5. Snapshot backup + User DB restore round-trip (verifies {safe_name}__{db_id}.db -> dbs/{db_id}.db!)
    let (st_bk, bk_b) = json_req(
        &app,
        Method::POST,
        "/_api/v1/backups",
        tok,
        Some(json!({ "label": "before-wipe" })),
    )
    .await;
    assert_eq!(st_bk, StatusCode::CREATED);
    let bk_name = serde_json::from_slice::<Value>(&bk_b).unwrap()["name"]
        .as_str()
        .unwrap()
        .to_string();

    // Mutate DB after backup (delete items + alice)
    let (st_del, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{db_id}/execute"),
        Some(&p1_tok),
        Some(json!({
            "statements": [
                { "sql": "DELETE FROM items", "params": [] },
                { "sql": "DELETE FROM users", "params": [] }
            ]
        })),
    )
    .await;
    assert_eq!(st_del, StatusCode::OK);

    // Restore with restart=true stages .pending_restore
    let (st_stage, stage_b) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/backups/{bk_name}/restore"),
        tok,
        Some(json!({ "restart": true })),
    )
    .await;
    assert_eq!(st_stage, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&stage_b).unwrap()["restarting"],
        true
    );
    assert!(h
        .svc
        .config()
        .data_dir
        .join(".pending_restore/core.db")
        .exists());
    let _ = tokio::fs::remove_dir_all(h.svc.config().data_dir.join(".pending_restore")).await;

    // Restore with restart=false restores User DB in place & evicts cached handle so alice is back!
    let (st_rest, _) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/backups/{bk_name}/restore"),
        tok,
        Some(json!({ "restart": false })),
    )
    .await;
    assert_eq!(st_rest, StatusCode::OK);

    let (st_q, q_b) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/dbs/{db_id}/query"),
        Some(&p1_tok),
        Some(json!({ "sql": "SELECT name FROM users WHERE id = 1", "params": [] })),
    )
    .await;
    assert_eq!(st_q, StatusCode::OK);
    let q_json: Value = serde_json::from_slice(&q_b).unwrap();
    assert_eq!(q_json["rows"][0][0], "alice");
}

#[tokio::test]
async fn direct_prod_gateway_auto_rollback_cron_tz_ai_ssrf_and_updater_guards() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());
    let tok = Some(h.admin_token.as_str());

    // 1. Direct `target_env: Prod` deployment arms health_tracker AND live HTTP 5xx through gateway triggers auto-rollback!
    let proj = h
        .svc
        .create_project(&h.admin, "rb-live", None)
        .await
        .unwrap();
    h.svc
        .create_bucket(&h.admin, "rb-good-bkt", Some(&proj.id), true)
        .await
        .unwrap();
    h.svc
        .put_object_stream(
            &BlobAuth::Caller(&h.admin),
            "rb-good-bkt",
            "index.html",
            Box::pin(futures_util::stream::once(async {
                Ok::<_, std::io::Error>(Bytes::from_static(b"healthy-v1"))
            })),
            "text/html",
            None,
        )
        .await
        .unwrap();

    // v1 healthy static deployment in Prod
    let dep1 = h
        .svc
        .create_deployment(
            &h.admin,
            &proj.id,
            CreateDeploymentInput {
                assets_bucket: Some("rb-good-bkt".into()),
                target_env: Some(TargetEnv::Prod),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Configure low min_requests=2 so 2 failing HTTP requests trigger live auto-rollback
    json_req(
        &app,
        Method::PATCH,
        "/_api/v1/settings",
        tok,
        Some(json!({
            "auto_rollback_enabled": true,
            "auto_rollback_min_requests": 2,
            "auto_rollback_error_rate_pct": 50
        })),
    )
    .await;
    h.svc
        .upsert_route(&h.admin, "rb.live.test", &proj.id, TargetEnv::Prod)
        .await
        .unwrap();

    // Upload empty WAT `(component)` (no incoming-handler export -> returns 502 on HTTP invocation)
    // and deploy directly to `TargetEnv::Prod` WITHOUT calling `/promote`!
    let (stored_art, _, _) = h
        .svc
        .upload_project_artifact(
            &h.admin,
            &proj.id,
            "broken.wat",
            Bytes::from_static(b"(component)"),
        )
        .await
        .unwrap();
    let dep2 = h
        .svc
        .create_deployment(
            &h.admin,
            &proj.id,
            CreateDeploymentInput {
                artifact_path: Some(stored_art),
                target_env: Some(TargetEnv::Prod),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_ne!(dep1.id, dep2.id);

    for _ in 0..2 {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/")
                    .header(header::HOST, "rb.live.test")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    }

    // Next request must serve rolled-back dep1 ("healthy-v1")!
    let recovered = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/")
                .header(header::HOST, "rb.live.test")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(recovered.status(), StatusCode::OK);
    let rec_body = recovered.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&rec_body[..], b"healthy-v1");

    // 2. Cron timezone validation & offset evaluation
    let ts_utc_16 = Utc
        .with_ymd_and_hms(2026, 5, 1, 16, 0, 0)
        .unwrap()
        .timestamp();
    // 16:00 UTC == 00:00+1 in Asia/Shanghai (+08:00)
    assert!(cron_matches_timestamp_tz("0 0 * * *", ts_utc_16, "Asia/Shanghai").unwrap());
    assert!(!cron_matches_timestamp_tz("0 0 * * *", ts_utc_16, "UTC").unwrap());
    assert!(cron_matches_timestamp_tz("0 0 * * *", ts_utc_16, "+08:00").unwrap());
    assert!(cron_matches_timestamp_tz("0 0 * * *", ts_utc_16, "Mars/Olympus").is_err());

    let (st_bad_tz, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/crons",
        tok,
        Some(json!({
            "name": "bad-tz-cron",
            "project_id": proj.id,
            "schedule": "0 0 * * *",
            "target": "/run",
            "timezone": "Invalid/Zone"
        })),
    )
    .await;
    assert_eq!(st_bad_tz, StatusCode::BAD_REQUEST);

    // 3. M3: AI Gateway SSRF guard (blocks 127.0.0.1 when wasm_allow_private_outbound=false, always blocks 169.254.169.254),
    //    cross-tenant cache isolation, and base_url redaction for non-admin callers
    let (st_ai_prov, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/ai/providers",
        tok,
        Some(json!({
            "name": "local-ssrf",
            "base_url": "http://127.0.0.1:9/v1",
            "api_key": "sk-secret",
            "default_model": "m1"
        })),
    )
    .await;
    assert!(
        st_ai_prov == StatusCode::CREATED
            || st_ai_prov == StatusCode::FORBIDDEN
            || st_ai_prov == StatusCode::BAD_REQUEST
    );
    if st_ai_prov == StatusCode::CREATED {
        let (st_call, _) = json_req(
            &app,
            Method::POST,
            "/_ai/v1/chat/completions",
            tok,
            Some(json!({ "provider": "local-ssrf", "messages": [{"role": "user", "content": "hi"}] })),
        )
        .await;
        assert_eq!(st_call, StatusCode::FORBIDDEN);
    }

    // Even when private outbound is enabled, 169.254.169.254 metadata IP is ALWAYS forbidden,
    // and AI cache keys are isolated per project while base_url is redacted for non-admin callers.
    let h_priv = setup_harness_with(|cfg| cfg.wasm_allow_private_outbound = true).await;
    let app_priv = build_router(h_priv.svc.clone());
    let priv_tok = Some(h_priv.admin_token.as_str());

    let (st_meta_ai, _) = json_req(
        &app_priv,
        Method::POST,
        "/_api/v1/ai/providers",
        priv_tok,
        Some(json!({
            "name": "meta-ssrf",
            "base_url": "http://169.254.169.254/latest/meta-data"
        })),
    )
    .await;
    if st_meta_ai == StatusCode::CREATED {
        let (st_meta_call, _) = json_req(
            &app_priv,
            Method::POST,
            "/_ai/v1/chat/completions",
            priv_tok,
            Some(json!({ "provider": "meta-ssrf", "messages": [] })),
        )
        .await;
        assert_eq!(st_meta_call, StatusCode::FORBIDDEN);
    }

    let upstream_hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = upstream_hits.clone();
    let mock_ai = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let n = hits_clone.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                Json(json!({
                    "id": format!("cmpl-{n}"),
                    "model": "mock",
                    "choices": [{ "message": { "role": "assistant", "content": format!("reply-{n}") } }],
                    "usage": { "prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2 }
                }))
            }
        }),
    );
    let ai_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ai_addr = ai_listener.local_addr().unwrap();
    let ai_srv = tokio::spawn(async move {
        let _ = axum::serve(ai_listener, mock_ai).await;
    });

    json_req(
        &app_priv,
        Method::POST,
        "/_api/v1/ai/providers",
        priv_tok,
        Some(json!({
            "name": "cached-mock",
            "base_url": format!("http://{ai_addr}/v1"),
            "default_model": "mock",
            "cache_ttl_secs": 300
        })),
    )
    .await;

    let pa = h_priv
        .svc
        .create_project(&h_priv.admin, "pa", None)
        .await
        .unwrap();
    let pb = h_priv
        .svc
        .create_project(&h_priv.admin, "pb", None)
        .await
        .unwrap();
    let (_, pa_tok) = h_priv
        .svc
        .create_token(&h_priv.admin, "pa-t", TokenScope::Project(pa.id), None)
        .await
        .unwrap();
    let (_, pb_tok) = h_priv
        .svc
        .create_token(&h_priv.admin, "pb-t", TokenScope::Project(pb.id), None)
        .await
        .unwrap();

    // Non-admin list_ai_providers redacts base_url
    let (st_list_pa, list_pa_b) = json_req(
        &app_priv,
        Method::GET,
        "/_api/v1/ai/providers",
        Some(&pa_tok),
        None,
    )
    .await;
    assert_eq!(st_list_pa, StatusCode::OK);
    let providers_pa: Value = serde_json::from_slice(&list_pa_b).unwrap();
    for prov in providers_pa.as_array().unwrap() {
        assert_eq!(
            prov["base_url"], "",
            "non-admin callers must not see internal AI provider base_url"
        );
    }

    // Identical prompt from Project A vs Project B must NOT share AI cache entry!
    let prompt_body = json!({
        "provider": "cached-mock",
        "messages": [{ "role": "user", "content": "shared-question" }]
    });
    let (st_a, b_a) = json_req(
        &app_priv,
        Method::POST,
        "/_ai/v1/chat/completions",
        Some(&pa_tok),
        Some(prompt_body.clone()),
    )
    .await;
    assert_eq!(st_a, StatusCode::OK);
    let (st_b, b_b) = json_req(
        &app_priv,
        Method::POST,
        "/_ai/v1/chat/completions",
        Some(&pb_tok),
        Some(prompt_body),
    )
    .await;
    assert_eq!(st_b, StatusCode::OK);
    assert_eq!(upstream_hits.load(Ordering::SeqCst), 2);
    assert_ne!(
        serde_json::from_slice::<Value>(&b_a).unwrap()["id"],
        serde_json::from_slice::<Value>(&b_b).unwrap()["id"]
    );
    ai_srv.abort();

    // 4. H8: Release tag validation & self-update check via child CLI process against mock GitHub API
    assert!(validate_release_tag("../v1.0.0").is_err());
    assert!(validate_release_tag("v1.0.0/../../etc").is_err());
    assert_eq!(validate_release_tag("1.2.3").unwrap(), "v1.2.3");

    let gh_auth_seen = Arc::new(AtomicUsize::new(0));
    let gh_auth_clone = gh_auth_seen.clone();
    let mock_gh = Router::new().route(
        "/repos/ferropod/ferropod/releases/latest",
        get(move |headers: HeaderMap| {
            if headers.get(header::AUTHORIZATION).is_some() {
                gh_auth_clone.fetch_add(1, Ordering::SeqCst);
            }
            async move {
                Json(json!({
                    "tag_name": "v99.0.0",
                    "name": "v99.0.0",
                    "prerelease": false,
                    "published_at": "2026-11-27T00:00:00Z",
                    "html_url": "https://github.com/ferropod/ferropod/releases/tag/v99.0.0",
                    "body": "Security release",
                    "assets": []
                }))
            }
        }),
    );
    let gh_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gh_addr = gh_listener.local_addr().unwrap();
    let gh_srv = tokio::spawn(async move {
        let _ = axum::serve(gh_listener, mock_gh).await;
    });

    let bin = env!("CARGO_BIN_EXE_ferropod");
    let check_out = tokio::process::Command::new(bin)
        .env("FERROPOD_UPDATE_API_BASE", format!("http://{gh_addr}"))
        .env("GITHUB_TOKEN", "ghp_test_token_123")
        .args(["update", "--check"])
        .output()
        .await
        .expect("spawn ferropod update --check");
    assert!(
        check_out.status.success(),
        "update --check stderr: {}",
        String::from_utf8_lossy(&check_out.stderr)
    );
    let check_stdout = String::from_utf8_lossy(&check_out.stdout);
    assert!(check_stdout.contains("99.0.0"));
    assert_eq!(gh_auth_seen.load(Ordering::SeqCst), 1);

    gh_srv.abort();
}
