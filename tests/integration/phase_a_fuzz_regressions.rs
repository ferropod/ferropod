use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use axum::body::Body;
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;

use ferropod::core::crypto::Crypto;
use ferropod::core::model::{
    AiProviderOpts, Bindings, BucketOpts, EnqueueOpts, JobOutcome, LogEntry, PlatformSettingsPatch,
    ProjectOpts, RouteOpts, SearchIndexOpts, SearchQueryInput, SqlValue, TargetEnv, TokenScope,
};
use ferropod::gateway::blob_api::{parse_byte_range, BlobQuery};
use ferropod::gateway::guard::{
    client_ip_from_headers, extract_bearer_token, hash_basic_auth, sanitize_request_id,
    verify_basic_auth,
};
use ferropod::gateway::router::build_router;

use crate::common::{json_req, setup_harness};

/// Deterministic PRNG (Xorshift64) so property regressions are 100% reproducible.
struct DetRng(u64);

impl DetRng {
    fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        if upper == 0 {
            return 0;
        }
        (self.next_u64() as usize) % upper
    }

    fn gen_bytes(&mut self, max_len: usize) -> Vec<u8> {
        let len = self.gen_range(max_len + 1);
        let mut out = Vec::with_capacity(len);
        for _ in 0..len {
            out.push((self.next_u64() & 0xff) as u8);
        }
        out
    }

    fn gen_lossy_string(&mut self, max_len: usize) -> String {
        let raw = self.gen_bytes(max_len);
        String::from_utf8_lossy(&raw).into_owned()
    }
}

#[test]
fn fuzz_regression_http_and_route_headers_edge_cases() {
    // 1. ASCII >256-byte X-Forwarded-For tail slicing + non-ASCII fallback to peer IP
    let mut headers = HeaderMap::new();
    let padding = "192.0.2.1, ".repeat(30); // >256 ASCII bytes before trailing IPs
    let xff = format!("{padding}203.0.113.9, 198.51.100.4");
    headers.insert("x-forwarded-for", HeaderValue::from_str(&xff).unwrap());
    let peer = Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
    assert_eq!(client_ip_from_headers(&headers, peer, true), "198.51.100.4");
    assert_eq!(client_ip_from_headers(&headers, peer, false), "10.0.0.1");

    // Non-ASCII bytes in X-Forwarded-For fail `to_str()` and safely fall back to peer IP
    headers.insert(
        "x-forwarded-for",
        HeaderValue::from_bytes(b"\xc3\xa9, 198.51.100.4").unwrap(),
    );
    assert_eq!(client_ip_from_headers(&headers, peer, true), "10.0.0.1");

    // IPv4-mapped IPv6 canonicalization
    headers.clear();
    headers.insert("x-real-ip", HeaderValue::from_static("::ffff:192.0.2.55"));
    assert_eq!(client_ip_from_headers(&headers, None, true), "192.0.2.55");
    assert_eq!(client_ip_from_headers(&headers, None, false), "anon");

    // 2. CRLF / control-char / >128-char request ID sanitization
    let dirty_id = format!("req-\r\nX-Injected: evil\x00\t{}", "a".repeat(200));
    let clean_id = sanitize_request_id(&dirty_id);
    assert!(clean_id.len() <= 128);
    assert!(clean_id
        .chars()
        .all(|c| c.is_ascii() && !c.is_ascii_control()));
    assert!(!clean_id.contains('\r') && !clean_id.contains('\n') && !clean_id.contains('\0'));

    // 3. Bearer extraction case sensitivity & fallback
    headers.clear();
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_static("bearer   fp_abc123  "),
    );
    assert_eq!(
        extract_bearer_token(&headers, Some("fp_query")).as_deref(),
        Some("fp_abc123")
    );
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_static("Bearer    "),
    );
    assert_eq!(
        extract_bearer_token(&headers, Some("fp_query")).as_deref(),
        Some("fp_query")
    );
    assert_eq!(extract_bearer_token(&headers, Some("   ")), None);

    // 4. Basic auth verification against malformed & valid hashes
    let stored = hash_basic_auth("alice", "s3cr3t!");
    let mut good_headers = HeaderMap::new();
    // "alice:s3cr3t!" in base64 -> YWxpY2U6czNjcjN0IQ==
    good_headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_static("Basic YWxpY2U6czNjcjN0IQ=="),
    );
    assert!(verify_basic_auth(&good_headers, "alice", &stored));
    assert!(!verify_basic_auth(&good_headers, "bob", &stored));
    assert!(!verify_basic_auth(&good_headers, "alice", "v2:badhex:bad"));
    assert!(!verify_basic_auth(&good_headers, "alice", "v2:not-split"));

    // 5. Range header boundary edge cases
    assert_eq!(
        parse_byte_range("bytes=0-0", 1),
        Some(ferropod::core::model::ByteRange {
            start: 0,
            end: Some(0)
        })
    );
    assert_eq!(parse_byte_range("bytes=-0", 100), None);
    assert_eq!(
        parse_byte_range("bytes=0-99999999", 10),
        Some(ferropod::core::model::ByteRange {
            start: 0,
            end: Some(9)
        })
    );
    assert_eq!(parse_byte_range("bytes=10-5", 100), None);
    assert_eq!(parse_byte_range("bytes=0-1, 2-3", 100), None);
    assert_eq!(parse_byte_range("bytes=0-", 0), None);
}

#[test]
fn fuzz_regression_http_and_route_headers_property_loop() {
    let mut rng = DetRng::new(0x5eed_f00d_cafe_0001);
    for _ in 0..512 {
        let mut headers = HeaderMap::new();
        for _ in 0..4 {
            let s = rng.gen_lossy_string(320);
            if let Ok(hv) = HeaderValue::from_str(&s) {
                headers.append(HeaderName::from_static("x-forwarded-for"), hv);
            }
        }
        let real_ip = rng.gen_lossy_string(96);
        if let Ok(hv) = HeaderValue::from_str(&real_ip) {
            headers.insert(HeaderName::from_static("x-real-ip"), hv);
        }
        let auth = rng.gen_lossy_string(128);
        if let Ok(hv) = HeaderValue::from_str(&auth) {
            headers.insert(header::AUTHORIZATION, hv);
        }

        let peer = match rng.gen_range(3) {
            0 => None,
            1 => Some(IpAddr::V4(Ipv4Addr::from(rng.next_u64() as u32))),
            _ => Some(IpAddr::V6(Ipv6Addr::from(
                (u128::from(rng.next_u64()) << 64) | u128::from(rng.next_u64()),
            ))),
        };
        let trust = rng.next_u64() & 1 == 0;
        let ip = client_ip_from_headers(&headers, peer, trust);
        assert!(!ip.is_empty());

        let raw_id = rng.gen_lossy_string(256);
        let sanitized = sanitize_request_id(&raw_id);
        assert!(sanitized.len() <= 128);
        assert!(sanitized
            .chars()
            .all(|c| c.is_ascii() && !c.is_ascii_control()));

        let qtok = rng.gen_lossy_string(64);
        if let Some(tok) = extract_bearer_token(&headers, Some(&qtok)) {
            assert!(!tok.trim().is_empty());
        }

        let exp_user = rng.gen_lossy_string(32);
        let exp_hash = rng.gen_lossy_string(96);
        let _ = verify_basic_auth(&headers, &exp_user, &exp_hash);

        let range_str = rng.gen_lossy_string(64);
        let total = rng.next_u64();
        if let Some(r) = parse_byte_range(&range_str, total) {
            assert!(r.start < total);
            if let Some(end) = r.end {
                assert!(end >= r.start && end < total);
            }
        }
    }
}

#[tokio::test]
async fn fuzz_regression_router_unsafe_paths_and_headers() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());

    for bad_path in [
        "/%2e%2e/etc/passwd",
        "/%2E%2E/secret",
        "/foo/%2f/bar",
        "/foo/%5c/bar",
        "/foo;matrix=1/bar",
        "/../escape",
        "/a/./b",
        "/_internal/metrics",
    ] {
        let req = Request::builder()
            .method(Method::GET)
            .uri(bad_path)
            .header(header::HOST, "example.test")
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert!(
            matches!(
                resp.status(),
                StatusCode::BAD_REQUEST | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
            ),
            "unexpected status {} for path {bad_path}",
            resp.status()
        );
    }

    // Healthz with tab & overlong X-Request-Id must sanitize and succeed
    let long_req_id = format!("ok-id\t{}", "x".repeat(200));
    let req = Request::builder()
        .method(Method::GET)
        .uri("/_healthz")
        .header("x-request-id", long_req_id)
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    if let Some(hdr) = resp.headers().get("x-request-id") {
        let s = hdr.to_str().unwrap();
        assert!(s.len() <= 128);
        assert!(!s.contains('\t'));
    }
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert!(std::str::from_utf8(&body).unwrap().contains("ok"));
}

#[test]
fn fuzz_regression_token_scope_parsing() {
    // Baseline valid scopes & authorization guarantees
    let admin = TokenScope::parse("admin").unwrap();
    assert!(admin.allows_admin());
    assert!(admin.allows_resource_write(None));
    assert_eq!(TokenScope::parse(&admin.as_str()).unwrap(), admin);

    let ro = TokenScope::parse("readonly").unwrap();
    assert!(!ro.allows_admin());
    assert!(ro.allows_project_read("p1"));
    assert!(!ro.allows_project_write("p1"));
    assert!(!ro.allows_resource_write(None));
    assert_eq!(TokenScope::parse(&ro.as_str()).unwrap(), ro);

    let proj = TokenScope::parse("project:proj_123").unwrap();
    assert!(!proj.allows_admin());
    assert!(proj.allows_project_read("proj_123"));
    assert!(proj.allows_project_write("proj_123"));
    assert!(!proj.allows_project_read("other"));
    assert!(!proj.allows_resource_write(None));
    assert_eq!(TokenScope::parse(&proj.as_str()).unwrap(), proj);

    // Known invalid inputs must be rejected cleanly
    for bad in [
        "",
        "   ",
        "project:",
        "superadmin",
        "admin\0",
        "readonly\n",
        "project",
        ":admin",
    ] {
        assert!(
            TokenScope::parse(bad).is_err(),
            "expected scope '{bad}' to be rejected"
        );
    }

    // Deterministic property fuzz loop
    let mut rng = DetRng::new(0x5eed_f00d_cafe_0002);
    for _ in 0..512 {
        let raw = rng.gen_lossy_string(96);
        if let Ok(scope) = TokenScope::parse(&raw) {
            let canonical = scope.as_str();
            let reparsed = TokenScope::parse(&canonical)
                .expect("canonical scope string must roundtrip cleanly");
            assert_eq!(scope, reparsed);
            if !scope.allows_admin() {
                assert!(!scope.allows_resource_write(None));
            }
        }
        let json_bytes = rng.gen_bytes(96);
        if let Ok(parsed) = serde_json::from_slice::<TokenScope>(&json_bytes) {
            let _ = parsed.as_str();
        }
        let env_raw = rng.gen_lossy_string(24);
        if let Ok(env) = TargetEnv::parse(&env_raw) {
            assert_eq!(TargetEnv::parse(env.as_str()).unwrap(), env);
        }
    }
}

#[test]
fn fuzz_regression_blob_presign_signatures_and_crypto() {
    let crypto = Crypto::from_master_key("phase-a-security-master-key-32bytes");
    let sig = crypto.sign_blob_op("get", "bucket-a", "dir/file.bin", 1_700_000_000);
    assert_eq!(sig.len(), 64);

    // Exact expiry boundary
    assert!(crypto
        .verify_blob_op(
            "get",
            "bucket-a",
            "dir/file.bin",
            1_700_000_000,
            &sig,
            1_700_000_000
        )
        .is_ok());
    assert!(crypto
        .verify_blob_op(
            "get",
            "bucket-a",
            "dir/file.bin",
            1_700_000_000,
            &sig,
            1_700_000_001
        )
        .is_err());

    // Tampered tuple components & malformed signatures
    for (op, bucket, key, exp, bad_sig) in [
        (
            "put",
            "bucket-a",
            "dir/file.bin",
            1_700_000_000,
            sig.as_str(),
        ),
        (
            "get",
            "bucket-b",
            "dir/file.bin",
            1_700_000_000,
            sig.as_str(),
        ),
        (
            "get",
            "bucket-a",
            "dir/other.bin",
            1_700_000_000,
            sig.as_str(),
        ),
        (
            "get",
            "bucket-a",
            "dir/file.bin",
            1_700_000_001,
            sig.as_str(),
        ),
        ("get", "bucket-a", "dir/file.bin", 1_700_000_000, ""),
        ("get", "bucket-a", "dir/file.bin", 1_700_000_000, "zzzz"),
        ("get", "bucket-a", "dir/file.bin", 1_700_000_000, "abc"),
        ("get", "bucket-a", "dir/file.bin", 1_700_000_000, &sig[..62]),
    ] {
        assert!(crypto
            .verify_blob_op(op, bucket, key, exp, bad_sig, 1_699_999_999)
            .is_err());
    }

    // Secret encryption roundtrip and malformed decrypt attempts
    let (nonce, ct) = crypto.encrypt_secret(b"top-secret-token").unwrap();
    assert_eq!(
        crypto.decrypt_secret(&nonce, &ct).unwrap(),
        b"top-secret-token"
    );
    assert!(crypto.decrypt_secret(&nonce[..11], &ct).is_err());
    assert!(crypto.decrypt_secret(&nonce, &[]).is_err());

    // Deterministic property fuzz loop
    let mut rng = DetRng::new(0x5eed_f00d_cafe_0003);
    for _ in 0..256 {
        let mk = rng.gen_lossy_string(64);
        let c = Crypto::from_master_key(&mk);
        let op = rng.gen_lossy_string(16);
        let bucket = rng.gen_lossy_string(32);
        let key = rng.gen_lossy_string(64);
        let exp = rng.next_u64() as i64;
        let now = rng.next_u64() as i64;
        let s = c.sign_blob_op(&op, &bucket, &key, exp);

        let res = c.verify_blob_op(&op, &bucket, &key, exp, &s, now);
        assert_eq!(res.is_ok(), now <= exp);

        let bogus_sig = rng.gen_lossy_string(140);
        let _ = c.verify_blob_op(&op, &bucket, &key, exp, &bogus_sig, now);

        let bad_nonce = rng.gen_bytes(24);
        let bad_ct = rng.gen_bytes(128);
        let _ = c.decrypt_secret(&bad_nonce, &bad_ct);

        let q_bytes = rng.gen_bytes(128);
        let _ = serde_json::from_slice::<BlobQuery>(&q_bytes);
    }
}

#[test]
fn fuzz_regression_wit_and_json_input_boundaries() {
    let adversarial_payloads: Vec<&[u8]> = vec![
        b"",
        b"null",
        b"{}",
        b"[]",
        br#"{"kv":{"a":"b"},"unknown":123}"#,
        br#"{"query":"","fuzzy":true,"vector":[NaN],"alpha":1e309}"#,
        br#"{"delay_secs":18446744073709551615,"priority":-2147483648,"dedup_key":"\u0000"}"#,
        br#"{"Retry":{"delay_secs":10,"error":"boom"}}"#,
        br#"{"instance_name":null,"wasm_max_memory_mb":0}"#,
        b"\xff\xfe\xfd\x00\x01\x02",
    ];

    for payload in &adversarial_payloads {
        let _ = serde_json::from_slice::<Bindings>(payload);
        let _ = serde_json::from_slice::<SqlValue>(payload);
        let _ = serde_json::from_slice::<SearchQueryInput>(payload);
        let _ = serde_json::from_slice::<SearchIndexOpts>(payload);
        let _ = serde_json::from_slice::<EnqueueOpts>(payload);
        let _ = serde_json::from_slice::<JobOutcome>(payload);
        let _ = serde_json::from_slice::<BucketOpts>(payload);
        let _ = serde_json::from_slice::<ProjectOpts>(payload);
        let _ = serde_json::from_slice::<RouteOpts>(payload);
        let _ = serde_json::from_slice::<AiProviderOpts>(payload);
        let _ = serde_json::from_slice::<PlatformSettingsPatch>(payload);
        let _ = serde_json::from_slice::<LogEntry>(payload);
    }

    // Deeply nested JSON must fail gracefully without stack overflow
    let deep = format!("{}{}", "[".repeat(512), "]".repeat(512));
    assert!(serde_json::from_str::<Bindings>(&deep).is_err());
    assert!(serde_json::from_str::<SqlValue>(&deep).is_err());

    // Deterministic property fuzz loop over JSON boundaries
    let mut rng = DetRng::new(0x5eed_f00d_cafe_0004);
    for _ in 0..256 {
        let data = rng.gen_bytes(256);
        if let Ok(v) = serde_json::from_slice::<Bindings>(&data) {
            let _ = serde_json::to_value(&v);
        }
        if let Ok(v) = serde_json::from_slice::<SqlValue>(&data) {
            let _ = serde_json::to_value(&v);
        }
        if let Ok(v) = serde_json::from_slice::<SearchQueryInput>(&data) {
            let _ = serde_json::to_value(&v);
        }
        if let Ok(v) = serde_json::from_slice::<EnqueueOpts>(&data) {
            let _ = serde_json::to_value(&v);
        }
        if let Ok(v) = serde_json::from_slice::<JobOutcome>(&data) {
            let _ = serde_json::to_value(&v);
        }
        if let Ok(v) = serde_json::from_slice::<PlatformSettingsPatch>(&data) {
            let _ = v.confirm_lockout_risk;
        }
    }
}

#[tokio::test]
async fn fuzz_regression_mcp_json_rpc_boundary() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());

    // Invalid JSON payload to /_mcp must return 4xx (not 5xx or panic)
    let req = Request::builder()
        .method(Method::POST)
        .uri("/_mcp")
        .header(header::AUTHORIZATION, format!("Bearer {}", h.admin_token))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from("{not-valid-json"))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert!(resp.status().is_client_error());

    // Unknown JSON-RPC method returns structured JSON-RPC error cleanly
    let (status, bytes) = json_req(
        &app,
        Method::POST,
        "/_mcp",
        Some(&h.admin_token),
        Some(serde_json::json!({
            "jsonrpc": "2.0",
            "id": 42,
            "method": "nonexistent/method",
            "params": { "nested": [1, 2, null] }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let parsed: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(parsed["id"], 42);
    assert!(parsed.get("error").is_some());
}
