use axum::body::Body;
use axum::http::{header, HeaderMap, HeaderValue, Method, Request, StatusCode};
use bytes::Bytes;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use http_body_util::BodyExt;
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tower::ServiceExt;

use ferropod::core::model::TokenScope;
use ferropod::gateway::router::build_router;
use ferropod::gateway::s3_api::serve_s3_listener;
use ferropod::gateway::s3_sigv4::{
    aws_uri_encode, canonicalize_query, canonicalize_uri, derive_signing_key, sign_request_headers,
    sign_string_to_sign, EMPTY_SHA256_HEX,
};

use crate::common::{json_req, setup_harness, setup_harness_with};

#[allow(clippy::too_many_arguments)]
async fn s3_signed_req(
    app: &axum::Router,
    ak: &str,
    sk: &str,
    method: Method,
    path: &str,
    query: Option<&str>,
    extra_headers: Vec<(&str, &str)>,
    body: Bytes,
) -> (StatusCode, HeaderMap, Bytes) {
    let payload_sha = hex::encode(Sha256::digest(&body));
    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, HeaderValue::from_static("127.0.0.1:8080"));
    for (k, v) in extra_headers {
        let name: axum::http::HeaderName = k.parse().unwrap();
        let val = HeaderValue::from_str(v).unwrap();
        headers.insert(name, val);
    }
    sign_request_headers(
        ak,
        sk,
        "us-east-1",
        &method,
        path,
        query,
        &mut headers,
        &payload_sha,
        Utc::now(),
    );

    let full_uri = match query {
        Some(q) if !q.is_empty() => format!("{path}?{q}"),
        _ => path.to_string(),
    };
    let mut builder = Request::builder().method(method).uri(&full_uri);
    for (k, v) in &headers {
        builder = builder.header(k, v);
    }
    let req = builder.body(Body::from(body)).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let resp_headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, resp_headers, bytes)
}

#[allow(clippy::too_many_arguments)]
fn build_presigned_query(
    ak: &str,
    sk: &str,
    host: &str,
    method: &Method,
    path: &str,
    extra_query: Vec<(&str, &str)>,
    expires_secs: i64,
    signed_at: DateTime<Utc>,
) -> String {
    let amz_date = signed_at.format("%Y%m%dT%H%M%SZ").to_string();
    let date_short = &amz_date[..8];
    let scope = format!("{date_short}/us-east-1/s3/aws4_request");
    let credential = format!("{ak}/{scope}");

    let mut params: Vec<(String, String)> = extra_query
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    params.push(("X-Amz-Algorithm".into(), "AWS4-HMAC-SHA256".into()));
    params.push(("X-Amz-Credential".into(), credential));
    params.push(("X-Amz-Date".into(), amz_date.clone()));
    params.push(("X-Amz-Expires".into(), expires_secs.to_string()));
    params.push(("X-Amz-SignedHeaders".into(), "host".into()));

    let raw_query_no_sig = params
        .iter()
        .map(|(k, v)| format!("{}={}", aws_uri_encode(k, true), aws_uri_encode(v, true)))
        .collect::<Vec<_>>()
        .join("&");

    let canon_uri = canonicalize_uri(path).unwrap();
    let canon_query = canonicalize_query(Some(&raw_query_no_sig), false).unwrap();
    let canon_headers = format!("host:{host}\n");
    let canon_req = format!(
        "{}\n{canon_uri}\n{canon_query}\n{canon_headers}\nhost\nUNSIGNED-PAYLOAD",
        method.as_str()
    );
    let canon_hash = hex::encode(Sha256::digest(canon_req.as_bytes()));
    let sts = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{canon_hash}");
    let signing_key = derive_signing_key(sk, date_short, "us-east-1", "s3");
    let sig = hex::encode(sign_string_to_sign(&signing_key, &sts));
    format!("{raw_query_no_sig}&X-Amz-Signature={sig}")
}

fn extract_xml_values(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(s) = rest.find(&open) {
        let after = &rest[s + open.len()..];
        if let Some(e) = after.find(&close) {
            out.push(after[..e].to_string());
            rest = &after[e + close.len()..];
        } else {
            break;
        }
    }
    out
}

#[tokio::test]
async fn s3_crud_range_etag_and_auth_checks() {
    let root_ak = "ROOTS3KEY1234";
    let root_sk = "root-secret-key-0123456789abcdef";
    let h = setup_harness_with(|cfg| {
        cfg.s3_access_key = Some(root_ak.to_string());
        cfg.s3_secret_key = Some(root_sk.to_string());
    })
    .await;
    let app = build_router(h.svc.clone());

    // Unauthenticated ListBuckets fails with 403 AccessDenied XML
    let resp = app
        .clone()
        .oneshot(Request::builder().uri("/_s3").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    let err_xml = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(err_xml.contains("<Code>AccessDenied</Code>"));

    // Create bucket
    let (st, _, _) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::PUT,
        "/_s3/media-bkt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Duplicate bucket returns 409 BucketAlreadyOwnedByYou
    let (st, _, body) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::PUT,
        "/_s3/media-bkt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    assert!(std::str::from_utf8(&body)
        .unwrap()
        .contains("BucketAlreadyOwnedByYou"));

    // ListBuckets shows media-bkt
    let (st, _, body) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::GET,
        "/_s3",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        extract_xml_values(std::str::from_utf8(&body).unwrap(), "Name"),
        vec!["media-bkt"]
    );

    // HeadBucket exists / missing
    let (st, _, _) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::HEAD,
        "/_s3/media-bkt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::HEAD,
        "/_s3/no-such-bkt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // PutObject
    let payload = Bytes::from_static(b"0123456789abcdefghijklmnopqrstuvwxyz");
    let (st, put_hdrs, _) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::PUT,
        "/_s3/media-bkt/folder/hello.txt",
        None,
        vec![("content-type", "text/plain")],
        payload.clone(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let put_etag = put_hdrs
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    // HeadObject matches ETag and Content-Length
    let (st, head_hdrs, head_body) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::HEAD,
        "/_s3/media-bkt/folder/hello.txt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(head_body.is_empty());
    assert_eq!(
        head_hdrs.get(header::ETAG).unwrap().to_str().unwrap(),
        put_etag
    );
    assert_eq!(
        head_hdrs
            .get(header::CONTENT_LENGTH)
            .unwrap()
            .to_str()
            .unwrap(),
        payload.len().to_string()
    );

    // GetObject full + If-None-Match 304 + Range 206 + InvalidRange 416
    let (st, get_hdrs, get_body) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::GET,
        "/_s3/media-bkt/folder/hello.txt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(get_body, payload);
    assert_eq!(
        get_hdrs.get(header::ETAG).unwrap().to_str().unwrap(),
        put_etag
    );

    let (st, _, _) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::GET,
        "/_s3/media-bkt/folder/hello.txt",
        None,
        vec![("if-none-match", &put_etag)],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_MODIFIED);

    let (st, range_hdrs, range_body) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::GET,
        "/_s3/media-bkt/folder/hello.txt",
        None,
        vec![("range", "bytes=10-15")],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::PARTIAL_CONTENT);
    assert_eq!(range_body.as_ref(), b"abcdef");
    assert_eq!(
        range_hdrs
            .get(header::CONTENT_RANGE)
            .unwrap()
            .to_str()
            .unwrap(),
        format!("bytes 10-15/{}", payload.len())
    );

    let (st, _, _) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::GET,
        "/_s3/media-bkt/folder/hello.txt",
        None,
        vec![("range", "bytes=999-1000")],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::RANGE_NOT_SATISFIABLE);

    // Tampered x-amz-content-sha256 rejected (sign with wrong payload hash)
    let mut bad_hdrs = HeaderMap::new();
    bad_hdrs.insert(header::HOST, HeaderValue::from_static("127.0.0.1:8080"));
    sign_request_headers(
        root_ak,
        root_sk,
        "us-east-1",
        &Method::PUT,
        "/_s3/media-bkt/bad.txt",
        None,
        &mut bad_hdrs,
        EMPTY_SHA256_HEX,
        Utc::now(),
    );
    let mut bad_req = Request::builder()
        .method(Method::PUT)
        .uri("/_s3/media-bkt/bad.txt");
    for (k, v) in &bad_hdrs {
        bad_req = bad_req.header(k, v);
    }
    let bad_resp = app
        .clone()
        .oneshot(bad_req.body(Body::from("non-empty")).unwrap())
        .await
        .unwrap();
    assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);

    // DeleteBucket fails with BucketNotEmpty while object exists
    let (st, _, body) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::DELETE,
        "/_s3/media-bkt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    assert!(std::str::from_utf8(&body)
        .unwrap()
        .contains("BucketNotEmpty"));

    // DeleteObject then DeleteBucket succeeds
    let (st, _, _) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::DELETE,
        "/_s3/media-bkt/folder/hello.txt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _, _) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::DELETE,
        "/_s3/media-bkt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn s3_presigned_query_urls_and_anonymous_public_read() {
    let root_ak = "PRESIGNROOT";
    let root_sk = "presign-secret-key-0123456789abcd";
    let h = setup_harness_with(|cfg| {
        cfg.s3_access_key = Some(root_ak.to_string());
        cfg.s3_secret_key = Some(root_sk.to_string());
    })
    .await;
    let app = build_router(h.svc.clone());

    // Create a public-read bucket
    let (st, _, _) = s3_signed_req(
        &app,
        root_ak,
        root_sk,
        Method::PUT,
        "/_s3/pub-bkt",
        None,
        vec![("x-amz-acl", "public-read")],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Presigned PUT
    let put_q = build_presigned_query(
        root_ak,
        root_sk,
        "127.0.0.1:8080",
        &Method::PUT,
        "/_s3/pub-bkt/pic.png",
        vec![],
        300,
        Utc::now(),
    );
    let put_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!("/_s3/pub-bkt/pic.png?{put_q}"))
                .header(header::HOST, "127.0.0.1:8080")
                .body(Body::from("png-bytes-123"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_resp.status(), StatusCode::OK);

    // Anonymous GET succeeds on public-read bucket
    let anon_get = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/_s3/pub-bkt/pic.png")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(anon_get.status(), StatusCode::OK);
    assert_eq!(
        anon_get
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .as_ref(),
        b"png-bytes-123"
    );

    // Presigned GET succeeds
    let get_q = build_presigned_query(
        root_ak,
        root_sk,
        "127.0.0.1:8080",
        &Method::GET,
        "/_s3/pub-bkt/pic.png",
        vec![],
        300,
        Utc::now(),
    );
    let pre_get = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/_s3/pub-bkt/pic.png?{get_q}"))
                .header(header::HOST, "127.0.0.1:8080")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pre_get.status(), StatusCode::OK);

    // Expired presigned URL fails with 403 AccessDenied
    let exp_q = build_presigned_query(
        root_ak,
        root_sk,
        "127.0.0.1:8080",
        &Method::GET,
        "/_s3/pub-bkt/pic.png",
        vec![],
        60,
        Utc::now() - ChronoDuration::seconds(120),
    );
    let exp_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/_s3/pub-bkt/pic.png?{exp_q}"))
                .header(header::HOST, "127.0.0.1:8080")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(exp_resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn s3_dynamic_credentials_crud_encrypted_and_token_scopes() {
    let h = setup_harness().await;
    let app = build_router(h.svc.clone());

    // Create two projects and two buckets
    let (st, prj_a_bytes) = json_req(
        &app,
        Method::POST,
        "/_api/v1/projects",
        Some(&h.admin_token),
        Some(serde_json::json!({ "name": "alpha" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let prj_a: serde_json::Value = serde_json::from_slice(&prj_a_bytes).unwrap();
    let pid_a = prj_a["id"].as_str().unwrap().to_string();

    let (st, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/buckets",
        Some(&h.admin_token),
        Some(serde_json::json!({ "name": "bkt-a", "project_id": pid_a })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, _) = json_req(
        &app,
        Method::POST,
        "/_api/v1/buckets",
        Some(&h.admin_token),
        Some(serde_json::json!({ "name": "bkt-b" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    // Non-admin API token cannot manage S3 credentials
    let (_, ro_tok) = h
        .svc
        .create_token(&h.admin, "ro", TokenScope::Readonly, None)
        .await
        .unwrap();
    let (st, _) = json_req(
        &app,
        Method::GET,
        "/_api/v1/s3/credentials",
        Some(&ro_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Create a single-bucket read-only S3 credential (`blob:bkt-a:read`)
    let (st, cred_ro_bytes) = json_req(
        &app,
        Method::POST,
        "/_api/v1/s3/credentials",
        Some(&h.admin_token),
        Some(serde_json::json!({
            "name": "reader-a",
            "scope": "blob:bkt-a:read",
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let cred_ro: serde_json::Value = serde_json::from_slice(&cred_ro_bytes).unwrap();
    let ro_id = cred_ro["credential"]["id"].as_str().unwrap().to_string();
    let ro_ak = cred_ro["access_key"].as_str().unwrap().to_string();
    let ro_sk = cred_ro["secret_key"].as_str().unwrap().to_string();

    // Create a project blob write S3 credential (`project:<pid_a>:blob:write`)
    let (st, cred_wr_bytes) = json_req(
        &app,
        Method::POST,
        "/_api/v1/s3/credentials",
        Some(&h.admin_token),
        Some(serde_json::json!({
            "name": "writer-a",
            "scope": format!("project:{pid_a}:blob:write"),
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let cred_wr: serde_json::Value = serde_json::from_slice(&cred_wr_bytes).unwrap();
    let wr_ak = cred_wr["access_key"].as_str().unwrap().to_string();
    let wr_sk = cred_wr["secret_key"].as_str().unwrap().to_string();

    // Verify secret is AES-256-GCM encrypted in core.db (never stored as plaintext on disk!)
    h.svc.flush_and_checkpoint().await.unwrap();
    let mut disk_bytes = std::fs::read(h.svc.config().core_db_path()).unwrap();
    for suffix in ["-wal", "-log"] {
        let sidecar = std::path::PathBuf::from(format!(
            "{}{suffix}",
            h.svc.config().core_db_path().display()
        ));
        if sidecar.exists() {
            disk_bytes.extend_from_slice(&std::fs::read(sidecar).unwrap());
        }
    }
    assert!(disk_bytes
        .windows(b"secret_ciphertext_b64".len())
        .any(|w| w == b"secret_ciphertext_b64"));
    assert!(!disk_bytes
        .windows(ro_sk.len())
        .any(|w| w == ro_sk.as_bytes()));
    assert!(!disk_bytes
        .windows(wr_sk.len())
        .any(|w| w == wr_sk.as_bytes()));

    // Listing credentials must never expose secret_key
    let (st, list_bytes) = json_req(
        &app,
        Method::GET,
        "/_api/v1/s3/credentials",
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let list_str = std::str::from_utf8(&list_bytes).unwrap();
    assert!(list_str.contains(&ro_ak));
    assert!(!list_str.contains(&ro_sk));

    // writer-a can PUT into bkt-a, cannot PUT into bkt-b, cannot GET from bkt-a (write-only scope!)
    let (st, _, _) = s3_signed_req(
        &app,
        &wr_ak,
        &wr_sk,
        Method::PUT,
        "/_s3/bkt-a/item.txt",
        None,
        vec![],
        Bytes::from_static(b"scoped-data"),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, _) = s3_signed_req(
        &app,
        &wr_ak,
        &wr_sk,
        Method::PUT,
        "/_s3/bkt-b/item.txt",
        None,
        vec![],
        Bytes::from_static(b"forbidden"),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _, _) = s3_signed_req(
        &app,
        &wr_ak,
        &wr_sk,
        Method::GET,
        "/_s3/bkt-a/item.txt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // reader-a sees ONLY bkt-a in ListBuckets, can GET bkt-a/item.txt, cannot PUT bkt-a, cannot GET bkt-b
    let (st, _, lb_body) = s3_signed_req(
        &app,
        &ro_ak,
        &ro_sk,
        Method::GET,
        "/_s3",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        extract_xml_values(std::str::from_utf8(&lb_body).unwrap(), "Name"),
        vec!["bkt-a"]
    );

    let (st, _, got) = s3_signed_req(
        &app,
        &ro_ak,
        &ro_sk,
        Method::GET,
        "/_s3/bkt-a/item.txt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(got.as_ref(), b"scoped-data");

    let (st, _, _) = s3_signed_req(
        &app,
        &ro_ak,
        &ro_sk,
        Method::PUT,
        "/_s3/bkt-a/item2.txt",
        None,
        vec![],
        Bytes::from_static(b"denied"),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _, _) = s3_signed_req(
        &app,
        &ro_ak,
        &ro_sk,
        Method::HEAD,
        "/_s3/bkt-b",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Disable reader-a via PATCH -> immediately rejected
    let (st, _) = json_req(
        &app,
        Method::PATCH,
        &format!("/_api/v1/s3/credentials/{ro_id}"),
        Some(&h.admin_token),
        Some(serde_json::json!({ "enabled": false })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, _) = s3_signed_req(
        &app,
        &ro_ak,
        &ro_sk,
        Method::GET,
        "/_s3/bkt-a/item.txt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Re-enable & rotate secret -> old secret fails, new secret works
    let (st, rot_bytes) = json_req(
        &app,
        Method::PATCH,
        &format!("/_api/v1/s3/credentials/{ro_id}"),
        Some(&h.admin_token),
        Some(serde_json::json!({ "enabled": true, "rotate_secret": true })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let rot_json: serde_json::Value = serde_json::from_slice(&rot_bytes).unwrap();
    let new_sk = rot_json["secret_key"].as_str().unwrap().to_string();
    assert_ne!(new_sk, ro_sk);

    let (st, _, _) = s3_signed_req(
        &app,
        &ro_ak,
        &ro_sk,
        Method::GET,
        "/_s3/bkt-a/item.txt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _, _) = s3_signed_req(
        &app,
        &ro_ak,
        &new_sk,
        Method::GET,
        "/_s3/bkt-a/item.txt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Revoke credential via DELETE -> 204, second DELETE -> 404, S3 rejected
    let (st, _) = json_req(
        &app,
        Method::DELETE,
        &format!("/_api/v1/s3/credentials/{ro_id}"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _) = json_req(
        &app,
        Method::DELETE,
        &format!("/_api/v1/s3/credentials/{ro_id}"),
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, _, _) = s3_signed_req(
        &app,
        &ro_ak,
        &new_sk,
        Method::GET,
        "/_s3/bkt-a/item.txt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn s3_list_objects_v2_pagination_delimiter_and_delete_objects() {
    let ak = "LISTDELAK123";
    let sk = "list-del-secret-key-0123456789ab";
    let h = setup_harness_with(|cfg| {
        cfg.s3_access_key = Some(ak.to_string());
        cfg.s3_secret_key = Some(sk.to_string());
    })
    .await;
    let app = build_router(h.svc.clone());

    let (st, _, _) = s3_signed_req(
        &app,
        ak,
        sk,
        Method::PUT,
        "/_s3/data-bkt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    for key in [
        "a.txt",
        "docs/guide.md",
        "docs/ref.md",
        "docs/sub/deep.md",
        "img/1.png",
        "img/2.png",
        "z.txt",
    ] {
        let path = format!("/_s3/data-bkt/{key}");
        let (st, _, _) = s3_signed_req(
            &app,
            ak,
            sk,
            Method::PUT,
            &path,
            None,
            vec![],
            Bytes::from(key.as_bytes().to_vec()),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }

    // ListObjectsV2 with prefix="docs/" and delimiter="/"
    let (st, _, body) = s3_signed_req(
        &app,
        ak,
        sk,
        Method::GET,
        "/_s3/data-bkt",
        Some("list-type=2&prefix=docs%2F&delimiter=%2F"),
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let xml = std::str::from_utf8(&body).unwrap();
    assert_eq!(
        extract_xml_values(xml, "Key"),
        vec!["docs/guide.md", "docs/ref.md"]
    );
    assert_eq!(
        extract_xml_values(xml, "Prefix"),
        vec!["docs/", "docs/sub/"]
    );
    assert_eq!(extract_xml_values(xml, "IsTruncated"), vec!["false"]);

    // Paginate root with delimiter="/" and max-keys=2 across all pages
    let mut all_keys = Vec::new();
    let mut all_cps = Vec::new();
    let mut token: Option<String> = None;
    let mut pages = 0;
    loop {
        pages += 1;
        let q = match token {
            Some(ref t) => format!(
                "list-type=2&delimiter=%2F&max-keys=2&continuation-token={}",
                aws_uri_encode(t, true)
            ),
            None => "list-type=2&delimiter=%2F&max-keys=2".to_string(),
        };
        let (st, _, body) = s3_signed_req(
            &app,
            ak,
            sk,
            Method::GET,
            "/_s3/data-bkt",
            Some(&q),
            vec![],
            Bytes::new(),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let page_xml = std::str::from_utf8(&body).unwrap();
        all_keys.extend(extract_xml_values(page_xml, "Key"));
        let cps = extract_xml_values(page_xml, "CommonPrefixes");
        for block in cps {
            all_cps.extend(extract_xml_values(&block, "Prefix"));
        }
        let trunc = extract_xml_values(page_xml, "IsTruncated");
        if trunc.first().map(String::as_str) == Some("true") {
            token = extract_xml_values(page_xml, "NextContinuationToken").pop();
            assert!(token.is_some());
        } else {
            break;
        }
    }
    assert_eq!(pages, 2);
    assert_eq!(all_keys, vec!["a.txt", "z.txt"]);
    assert_eq!(all_cps, vec!["docs/", "img/"]);

    // Batch DeleteObjects (POST ?delete)
    let delete_xml = r#"<?xml version="1.0" encoding="UTF-8"?>
    <Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <Object><Key>a.txt</Key></Object>
        <Object><Key>img/1.png</Key></Object>
        <Object><Key>nonexistent.txt</Key></Object>
    </Delete>"#;
    let (st, _, body) = s3_signed_req(
        &app,
        ak,
        sk,
        Method::POST,
        "/_s3/data-bkt",
        Some("delete="),
        vec![("content-type", "application/xml")],
        Bytes::from(delete_xml),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let del_resp = std::str::from_utf8(&body).unwrap();
    assert_eq!(
        extract_xml_values(del_resp, "Key"),
        vec!["a.txt", "img/1.png", "nonexistent.txt"]
    );

    // Verify deleted objects are gone
    let (st, _, _) = s3_signed_req(
        &app,
        ak,
        sk,
        Method::HEAD,
        "/_s3/data-bkt/a.txt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn s3_multipart_upload_complete_abort_and_dedicated_listener() {
    let ak = "MULTIAK12345";
    let sk = "multipart-secret-key-0123456789a";
    let h = setup_harness_with(|cfg| {
        cfg.s3_access_key = Some(ak.to_string());
        cfg.s3_secret_key = Some(sk.to_string());
    })
    .await;
    let app = build_router(h.svc.clone());

    let (st, _, _) = s3_signed_req(
        &app,
        ak,
        sk,
        Method::PUT,
        "/_s3/mp-bkt",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // 1. CreateMultipartUpload
    let (st, _, body) = s3_signed_req(
        &app,
        ak,
        sk,
        Method::POST,
        "/_s3/mp-bkt/large/file.bin",
        Some("uploads="),
        vec![("content-type", "application/octet-stream")],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let upload_id = extract_xml_values(std::str::from_utf8(&body).unwrap(), "UploadId")
        .pop()
        .unwrap();
    let staging_dir = h
        .svc
        .config()
        .blobs_dir()
        .join("_multipart")
        .join(&upload_id);
    assert!(staging_dir.exists(), "multipart staging dir should exist");

    // 2. UploadPart 1 & 2
    let part1 = Bytes::from(vec![b'A'; 4096]);
    let part2 = Bytes::from(vec![b'B'; 2048]);
    let (st, p1_hdrs, _) = s3_signed_req(
        &app,
        ak,
        sk,
        Method::PUT,
        "/_s3/mp-bkt/large/file.bin",
        Some(&format!("partNumber=1&uploadId={upload_id}")),
        vec![],
        part1.clone(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let etag1 = p1_hdrs
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    let (st, p2_hdrs, _) = s3_signed_req(
        &app,
        ak,
        sk,
        Method::PUT,
        "/_s3/mp-bkt/large/file.bin",
        Some(&format!("partNumber=2&uploadId={upload_id}")),
        vec![],
        part2.clone(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let etag2 = p2_hdrs
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    // Out-of-order completion fails with 400 InvalidPartOrder
    let bad_order_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, _) = s3_signed_req(
        &app,
        ak,
        sk,
        Method::POST,
        "/_s3/mp-bkt/large/file.bin",
        Some(&format!("uploadId={upload_id}")),
        vec![],
        Bytes::from(bad_order_xml),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 3. CompleteMultipartUpload
    let complete_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part></CompleteMultipartUpload>"
    );
    let (st, _, comp_body) = s3_signed_req(
        &app,
        ak,
        sk,
        Method::POST,
        "/_s3/mp-bkt/large/file.bin",
        Some(&format!("uploadId={upload_id}")),
        vec![("content-type", "application/xml")],
        Bytes::from(complete_xml),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let comp_xml = std::str::from_utf8(&comp_body).unwrap();
    assert!(!extract_xml_values(comp_xml, "ETag").is_empty());
    assert!(!staging_dir.exists(), "staging dir should be cleaned up");

    // Verify assembled object content
    let (st, _, got) = s3_signed_req(
        &app,
        ak,
        sk,
        Method::GET,
        "/_s3/mp-bkt/large/file.bin",
        None,
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let mut expected = Vec::with_capacity(part1.len() + part2.len());
    expected.extend_from_slice(&part1);
    expected.extend_from_slice(&part2);
    assert_eq!(got.as_ref(), expected.as_slice());

    // 4. AbortMultipartUpload removes staging dir and invalidates uploadId
    let (st, _, body) = s3_signed_req(
        &app,
        ak,
        sk,
        Method::POST,
        "/_s3/mp-bkt/aborted.bin",
        Some("uploads="),
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let abort_id = extract_xml_values(std::str::from_utf8(&body).unwrap(), "UploadId")
        .pop()
        .unwrap();
    let abort_dir = h
        .svc
        .config()
        .blobs_dir()
        .join("_multipart")
        .join(&abort_id);
    assert!(abort_dir.exists());

    let (st, _, _) = s3_signed_req(
        &app,
        ak,
        sk,
        Method::DELETE,
        "/_s3/mp-bkt/aborted.bin",
        Some(&format!("uploadId={abort_id}")),
        vec![],
        Bytes::new(),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    assert!(!abort_dir.exists());

    let (st, _, _) = s3_signed_req(
        &app,
        ak,
        sk,
        Method::PUT,
        "/_s3/mp-bkt/aborted.bin",
        Some(&format!("partNumber=1&uploadId={abort_id}")),
        vec![],
        Bytes::from_static(b"late"),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // 5. Dedicated path-style S3 TCP listener (`--s3-bind`) over real TCP socket
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let srv_handle = tokio::spawn(serve_s3_listener(listener, h.svc.clone(), stop_rx));

    let client = reqwest::Client::new();
    let host_str = addr.to_string();
    let mut tcp_hdrs = HeaderMap::new();
    tcp_hdrs.insert(header::HOST, HeaderValue::from_str(&host_str).unwrap());
    let tcp_body = Bytes::from_static(b"hello-over-tcp-s3");
    let tcp_sha = hex::encode(Sha256::digest(&tcp_body));
    sign_request_headers(
        ak,
        sk,
        "us-east-1",
        &Method::PUT,
        "/mp-bkt/tcp.txt",
        None,
        &mut tcp_hdrs,
        &tcp_sha,
        Utc::now(),
    );
    let mut r_req = client.put(format!("http://{host_str}/mp-bkt/tcp.txt"));
    for (k, v) in &tcp_hdrs {
        r_req = r_req.header(k.as_str(), v.to_str().unwrap());
    }
    let r_resp = r_req.body(tcp_body.to_vec()).send().await.unwrap();
    assert_eq!(r_resp.status().as_u16(), 200);

    let mut get_hdrs = HeaderMap::new();
    get_hdrs.insert(header::HOST, HeaderValue::from_str(&host_str).unwrap());
    sign_request_headers(
        ak,
        sk,
        "us-east-1",
        &Method::GET,
        "/mp-bkt/tcp.txt",
        None,
        &mut get_hdrs,
        EMPTY_SHA256_HEX,
        Utc::now(),
    );
    let mut r_get = client.get(format!("http://{host_str}/mp-bkt/tcp.txt"));
    for (k, v) in &get_hdrs {
        r_get = r_get.header(k.as_str(), v.to_str().unwrap());
    }
    let got_tcp = r_get.send().await.unwrap();
    assert_eq!(got_tcp.status().as_u16(), 200);
    assert_eq!(
        got_tcp.bytes().await.unwrap().as_ref(),
        b"hello-over-tcp-s3"
    );

    let _ = stop_tx.send(true);
    srv_handle.await.unwrap().unwrap();
}
