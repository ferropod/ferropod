use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, Method, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use bytes::Bytes;
use futures_util::StreamExt;
use hmac::{Hmac, Mac};
use http_body_util::BodyExt;
use serde_json::json;
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tower::ServiceExt;

use ferropod::config::{BlobBackend, Config, Profile, S3StorageConfig};
use ferropod::core::model::{AutoBackupConfig, BlobAuth, ByteRange, Caller, TokenScope};
use ferropod::core::service::{PlatformDeps, PlatformService};
use ferropod::core::traits::ObjectStore;
use ferropod::gateway::router::build_router;
use ferropod::storage::offsite_backup::{OffsiteBackupManager, OffsiteBackupManifest};
use ferropod::storage::s3_blob_store::S3BlobStore;
use ferropod::storage::s3_client::{S3Client, S3ClientConfig};
use ferropod::storage::{
    core_store::TursoCoreStore, kv_store::TursoKvStore, log_store::DailyLogStore,
    queue_store::TursoQueueStore, user_db::TursoUserDbManager,
};

use crate::common::{json_req, setup_harness, setup_harness_with};

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone)]
struct StoredMockObj {
    data: Vec<u8>,
    content_type: String,
    etag: String,
}

struct MockS3State {
    expected_bucket: String,
    expected_region: String,
    expected_access_key: String,
    expected_secret_key: String,
    objects: Mutex<BTreeMap<String, StoredMockObj>>,
    put_count: AtomicUsize,
    get_count: AtomicUsize,
    head_count: AtomicUsize,
    delete_count: AtomicUsize,
    list_count: AtomicUsize,
}

impl MockS3State {
    fn new(bucket: &str, region: &str, access_key: &str, secret_key: &str) -> Self {
        Self {
            expected_bucket: bucket.to_string(),
            expected_region: region.to_string(),
            expected_access_key: access_key.to_string(),
            expected_secret_key: secret_key.to_string(),
            objects: Mutex::new(BTreeMap::new()),
            put_count: AtomicUsize::new(0),
            get_count: AtomicUsize::new(0),
            head_count: AtomicUsize::new(0),
            delete_count: AtomicUsize::new(0),
            list_count: AtomicUsize::new(0),
        }
    }

    fn verify_sigv4(
        &self,
        method: &Method,
        raw_path: &str,
        raw_query: &str,
        headers: &axum::http::HeaderMap,
        body: &[u8],
    ) -> Result<(), (StatusCode, String)> {
        let auth = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .ok_or((StatusCode::FORBIDDEN, "Missing Authorization".to_string()))?;
        let rest = auth
            .strip_prefix("AWS4-HMAC-SHA256 ")
            .ok_or((StatusCode::FORBIDDEN, "Invalid auth scheme".to_string()))?;

        let mut credential = None;
        let mut signed_headers = None;
        let mut signature = None;
        for part in rest.split(',') {
            let p = part.trim();
            if let Some(v) = p.strip_prefix("Credential=") {
                credential = Some(v);
            } else if let Some(v) = p.strip_prefix("SignedHeaders=") {
                signed_headers = Some(v);
            } else if let Some(v) = p.strip_prefix("Signature=") {
                signature = Some(v);
            }
        }
        let credential = credential.ok_or((StatusCode::FORBIDDEN, "Missing Credential".into()))?;
        let signed_headers_str =
            signed_headers.ok_or((StatusCode::FORBIDDEN, "Missing SignedHeaders".into()))?;
        let signature_hex = signature.ok_or((StatusCode::FORBIDDEN, "Missing Signature".into()))?;

        let cred_parts: Vec<&str> = credential.split('/').collect();
        if cred_parts.len() != 5
            || cred_parts[0] != self.expected_access_key
            || cred_parts[2] != self.expected_region
            || cred_parts[3] != "s3"
            || cred_parts[4] != "aws4_request"
        {
            return Err((StatusCode::FORBIDDEN, "Credential mismatch".into()));
        }
        let date_stamp = cred_parts[1];

        let amz_date = headers
            .get("x-amz-date")
            .and_then(|v| v.to_str().ok())
            .ok_or((StatusCode::FORBIDDEN, "Missing x-amz-date".into()))?;
        if !amz_date.starts_with(date_stamp) {
            return Err((StatusCode::FORBIDDEN, "Date mismatch".into()));
        }

        let payload_hash_hdr = headers
            .get("x-amz-content-sha256")
            .and_then(|v| v.to_str().ok())
            .ok_or((StatusCode::FORBIDDEN, "Missing x-amz-content-sha256".into()))?;
        let actual_payload_hash = hex::encode(Sha256::digest(body));
        if payload_hash_hdr != actual_payload_hash {
            return Err((
                StatusCode::FORBIDDEN,
                format!(
                    "Payload hash mismatch: hdr={payload_hash_hdr} actual={actual_payload_hash}"
                ),
            ));
        }

        let mut canonical_query_pairs: Vec<(String, String)> = if raw_query.is_empty() {
            Vec::new()
        } else {
            raw_query
                .split('&')
                .filter(|s| !s.is_empty())
                .map(|pair| {
                    let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
                    (k.to_string(), v.to_string())
                })
                .collect()
        };
        canonical_query_pairs.sort();
        let canonical_query = canonical_query_pairs
            .into_iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");

        let mut canonical_headers = String::new();
        for hname in signed_headers_str.split(';') {
            let hval = headers.get(hname).and_then(|v| v.to_str().ok()).ok_or((
                StatusCode::FORBIDDEN,
                format!("Missing signed header {hname}"),
            ))?;
            canonical_headers.push_str(hname);
            canonical_headers.push(':');
            canonical_headers.push_str(hval.trim());
            canonical_headers.push('\n');
        }

        let canonical_request = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            method.as_str(),
            raw_path,
            canonical_query,
            canonical_headers,
            signed_headers_str,
            payload_hash_hdr
        );
        let canonical_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
        let scope = format!("{date_stamp}/{}/s3/aws4_request", self.expected_region);
        let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{canonical_hash}");

        let hmac = |k: &[u8], d: &[u8]| -> [u8; 32] {
            let mut m = <HmacSha256 as Mac>::new_from_slice(k).unwrap();
            m.update(d);
            let res = m.finalize().into_bytes();
            let mut out = [0u8; 32];
            out.copy_from_slice(&res);
            out
        };
        let k_date = hmac(
            format!("AWS4{}", self.expected_secret_key).as_bytes(),
            date_stamp.as_bytes(),
        );
        let k_region = hmac(&k_date, self.expected_region.as_bytes());
        let k_service = hmac(&k_region, b"s3");
        let k_signing = hmac(&k_service, b"aws4_request");
        let expected_sig = hex::encode(hmac(&k_signing, string_to_sign.as_bytes()));

        if expected_sig != signature_hex {
            return Err((StatusCode::FORBIDDEN, "SignatureDoesNotMatch".into()));
        }
        Ok(())
    }
}

fn decode_percent(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex_str, 16) {
                    out.push(val);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

fn xml_escape(raw: &str) -> String {
    raw.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

async fn mock_s3_handler(State(state): State<Arc<MockS3State>>, req: Request<Body>) -> Response {
    let method = req.method().clone();
    let uri = req.uri().clone();
    let raw_path = uri.path().to_string();
    let raw_query = uri.query().unwrap_or("").to_string();
    let headers = req.headers().clone();

    let body = match req.into_body().collect().await {
        Ok(b) => b.to_bytes(),
        Err(e) => {
            return (StatusCode::BAD_REQUEST, format!("read body: {e}")).into_response();
        }
    };

    if let Err((st, msg)) = state.verify_sigv4(&method, &raw_path, &raw_query, &headers, &body) {
        return (st, msg).into_response();
    }

    // Parse bucket & key from either virtual-host or path-style
    let host_hdr = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let vhost_prefix = format!("{}.", state.expected_bucket);
    let key = if host_hdr.starts_with(&vhost_prefix) {
        decode_percent(raw_path.trim_start_matches('/'))
    } else {
        let trimmed = raw_path.trim_start_matches('/');
        let Some((bucket, rest)) = trimmed
            .split_once('/')
            .or_else(|| (!trimmed.is_empty()).then_some((trimmed, "")))
        else {
            return (StatusCode::BAD_REQUEST, "missing bucket").into_response();
        };
        if decode_percent(bucket) != state.expected_bucket {
            return (StatusCode::NOT_FOUND, "NoSuchBucket").into_response();
        }
        decode_percent(rest)
    };

    // Parse query params
    let mut query_map = BTreeMap::new();
    for pair in raw_query.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        query_map.insert(decode_percent(k), decode_percent(v));
    }

    match method {
        Method::GET if query_map.get("list-type").map(String::as_str) == Some("2") => {
            state.list_count.fetch_add(1, Ordering::SeqCst);
            let prefix = query_map.get("prefix").cloned().unwrap_or_default();
            let cont_tok = query_map.get("continuation-token").cloned();
            let max_keys = query_map
                .get("max-keys")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(1000)
                .max(1);

            let guard = state.objects.lock().unwrap();
            let matching: Vec<(&String, &StoredMockObj)> = guard
                .iter()
                .filter(|(k, _)| k.starts_with(&prefix))
                .filter(|(k, _)| match &cont_tok {
                    Some(tok) => k.as_str() > tok.as_str(),
                    None => true,
                })
                .collect();

            let is_truncated = matching.len() > max_keys;
            let page: Vec<_> = matching.into_iter().take(max_keys).collect();
            let next_token = if is_truncated {
                page.last().map(|(k, _)| (*k).clone())
            } else {
                None
            };

            let mut xml = String::from(
                r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">"#,
            );
            xml.push_str(&format!(
                "<Name>{}</Name>",
                xml_escape(&state.expected_bucket)
            ));
            xml.push_str(&format!("<IsTruncated>{is_truncated}</IsTruncated>"));
            if let Some(tok) = next_token {
                xml.push_str(&format!(
                    "<NextContinuationToken>{}</NextContinuationToken>",
                    xml_escape(&tok)
                ));
            }
            for (k, obj) in page {
                xml.push_str(&format!(
                    "<Contents><Key>{}</Key><LastModified>2026-12-06T09:00:00Z</LastModified><ETag>&quot;{}&quot;</ETag><Size>{}</Size></Contents>",
                    xml_escape(k),
                    xml_escape(&obj.etag),
                    obj.data.len()
                ));
            }
            xml.push_str("</ListBucketResult>");
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/xml")],
                xml,
            )
                .into_response()
        }
        Method::PUT => {
            state.put_count.fetch_add(1, Ordering::SeqCst);
            let ct = headers
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/octet-stream")
                .to_string();
            let etag = hex::encode(Sha256::digest(&body));
            let mut guard = state.objects.lock().unwrap();
            guard.insert(
                key,
                StoredMockObj {
                    data: body.to_vec(),
                    content_type: ct,
                    etag: etag.clone(),
                },
            );
            (
                StatusCode::OK,
                [(header::ETAG, format!("\"{etag}\""))],
                Body::empty(),
            )
                .into_response()
        }
        Method::HEAD => {
            state.head_count.fetch_add(1, Ordering::SeqCst);
            let guard = state.objects.lock().unwrap();
            let Some(obj) = guard.get(&key) else {
                return (StatusCode::NOT_FOUND, Body::empty()).into_response();
            };
            (
                StatusCode::OK,
                [
                    (header::CONTENT_LENGTH, obj.data.len().to_string()),
                    (header::CONTENT_TYPE, obj.content_type.clone()),
                    (header::ETAG, format!("\"{}\"", obj.etag)),
                ],
                Body::empty(),
            )
                .into_response()
        }
        Method::GET => {
            state.get_count.fetch_add(1, Ordering::SeqCst);
            let guard = state.objects.lock().unwrap();
            let Some(obj) = guard.get(&key) else {
                return (StatusCode::NOT_FOUND, "NoSuchKey").into_response();
            };
            if let Some(range_hdr) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
                let Some(spec) = range_hdr.strip_prefix("bytes=") else {
                    return (StatusCode::RANGE_NOT_SATISFIABLE, Body::empty()).into_response();
                };
                let (s_str, e_str) = spec.split_once('-').unwrap_or((spec, ""));
                let Ok(start) = s_str.parse::<usize>() else {
                    return (StatusCode::RANGE_NOT_SATISFIABLE, Body::empty()).into_response();
                };
                let total = obj.data.len();
                if total == 0 || start >= total {
                    return (StatusCode::RANGE_NOT_SATISFIABLE, Body::empty()).into_response();
                }
                let end = if e_str.is_empty() {
                    total - 1
                } else {
                    e_str.parse::<usize>().unwrap_or(total - 1).min(total - 1)
                };
                if end < start {
                    return (StatusCode::RANGE_NOT_SATISFIABLE, Body::empty()).into_response();
                }
                let slice = obj.data[start..=end].to_vec();
                return (
                    StatusCode::PARTIAL_CONTENT,
                    [
                        (header::CONTENT_LENGTH, slice.len().to_string()),
                        (
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{total}"),
                        ),
                        (header::CONTENT_TYPE, obj.content_type.clone()),
                        (header::ETAG, format!("\"{}\"", obj.etag)),
                    ],
                    slice,
                )
                    .into_response();
            }
            (
                StatusCode::OK,
                [
                    (header::CONTENT_LENGTH, obj.data.len().to_string()),
                    (header::CONTENT_TYPE, obj.content_type.clone()),
                    (header::ETAG, format!("\"{}\"", obj.etag)),
                ],
                obj.data.clone(),
            )
                .into_response()
        }
        Method::DELETE => {
            state.delete_count.fetch_add(1, Ordering::SeqCst);
            let mut guard = state.objects.lock().unwrap();
            if guard.remove(&key).is_some() {
                (StatusCode::NO_CONTENT, Body::empty()).into_response()
            } else {
                (StatusCode::NOT_FOUND, Body::empty()).into_response()
            }
        }
        _ => (StatusCode::METHOD_NOT_ALLOWED, Body::empty()).into_response(),
    }
}

async fn spawn_mock_s3(
    bucket: &str,
    region: &str,
    access_key: &str,
    secret_key: &str,
) -> (SocketAddr, Arc<MockS3State>, tokio::task::JoinHandle<()>) {
    let state = Arc::new(MockS3State::new(bucket, region, access_key, secret_key));
    let app = Router::new()
        .fallback(mock_s3_handler)
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, state, handle)
}

fn s3_cfg_for(
    addr: SocketAddr,
    bucket: &str,
    region: &str,
    access_key: &str,
    secret_key: &str,
    prefix: &str,
    path_style: bool,
) -> S3StorageConfig {
    S3StorageConfig {
        endpoint: Some(format!("http://{addr}")),
        bucket: Some(bucket.to_string()),
        region: region.to_string(),
        access_key: Some(access_key.to_string()),
        secret_key: Some(secret_key.to_string()),
        prefix: prefix.to_string(),
        path_style,
    }
}

async fn setup_with_s3_backend_and_offsite(
    s3_backend_cfg: S3StorageConfig,
    offsite_cfg: S3StorageConfig,
) -> (TempDir, PlatformService, Caller, String, Arc<S3BlobStore>) {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = Config::for_profile(
        Profile::LowMem,
        "127.0.0.1:0".parse().unwrap(),
        tmp.path().to_path_buf(),
        "integration-test-master-key-32bytes".to_string(),
    );
    cfg.blob_gc_grace_secs = 0;
    cfg.blob_backend = BlobBackend::S3;
    cfg.s3_backend = s3_backend_cfg;
    cfg.offsite_backup = offsite_cfg;

    let core = Arc::new(TursoCoreStore::open(&cfg.core_db_path()).await.unwrap());
    let kv = Arc::new(
        TursoKvStore::open(&cfg.kv_db_path(), cfg.max_ephemeral_kv_entries)
            .await
            .unwrap(),
    );
    let queue = Arc::new(TursoQueueStore::open(&cfg.queue_db_path()).await.unwrap());
    let user_dbs =
        Arc::new(TursoUserDbManager::new(cfg.user_dbs_dir(), cfg.max_open_user_dbs).unwrap());
    let blobs = Arc::new(
        S3BlobStore::from_config(
            &cfg.s3_backend,
            cfg.data_dir.join(".tmp").join("s3_blobs"),
            core.clone(),
            cfg.blob_gc_grace_secs,
        )
        .unwrap(),
    );
    let logs = Arc::new(
        DailyLogStore::open(cfg.logs_dir(), cfg.log_channel_capacity)
            .await
            .unwrap(),
    );

    let svc = PlatformService::new(
        cfg,
        PlatformDeps {
            projects: core.clone(),
            secrets: core.clone(),
            tokens: core.clone(),
            registry: core.clone(),
            kv: kv.clone(),
            queue: queue.clone(),
            objects: blobs.clone(),
            db: user_dbs.clone(),
            logs: logs.clone(),
        },
    )
    .await
    .unwrap();

    let admin = Caller::system("test");
    let (_meta, admin_token) = svc
        .create_token(&admin, "test-admin", TokenScope::Admin, None)
        .await
        .unwrap();

    (tmp, svc, admin, admin_token, blobs)
}

#[tokio::test]
async fn s3_client_sigv4_crud_range_and_list_pagination() {
    let (addr, state, srv) =
        spawn_mock_s3("test-bucket", "us-east-1", "ak-test", "sk-secret").await;
    let client = S3Client::new(S3ClientConfig {
        endpoint: format!("http://{addr}"),
        bucket: "test-bucket".into(),
        region: "us-east-1".into(),
        access_key: "ak-test".into(),
        secret_key: "sk-secret".into(),
        path_style: true,
        connect_timeout_secs: 5,
        request_timeout_secs: 30,
    })
    .unwrap();

    // PutObject + HeadObject + GetObject
    client
        .put_object(
            "dir/hello world.txt",
            Bytes::from_static(b"0123456789abcdef"),
            "text/plain",
        )
        .await
        .unwrap();

    let head = client
        .head_object("dir/hello world.txt")
        .await
        .unwrap()
        .expect("object exists");
    assert_eq!(head.content_length, Some(16));

    let full = client
        .get_object_bytes("dir/hello world.txt")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&full[..], b"0123456789abcdef");

    // GetObject with Range
    let mut ranged = client
        .get_object(
            "dir/hello world.txt",
            Some(ByteRange {
                start: 4,
                end: Some(9),
            }),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ranged.content_range, Some((4, 9)));
    let mut slice = Vec::new();
    while let Some(chunk) = ranged.stream.next().await {
        slice.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(&slice, b"456789");

    // Out-of-bounds range returns InvalidArgument
    let oob = client
        .get_object(
            "dir/hello world.txt",
            Some(ByteRange {
                start: 99,
                end: Some(100),
            }),
        )
        .await;
    assert!(oob.is_err());

    // ListObjectsV2 pagination with max_keys=2 across 5 keys
    for i in 0..5 {
        client
            .put_object(
                &format!("items/k{i}.bin"),
                Bytes::from(format!("v{i}")),
                "application/octet-stream",
            )
            .await
            .unwrap();
    }
    let p1 = client
        .list_objects_v2(Some("items/"), None, Some(2))
        .await
        .unwrap();
    assert_eq!(p1.objects.len(), 2);
    assert!(p1.is_truncated);
    assert!(p1.next_continuation_token.is_some());

    let all = client.list_all_objects(Some("items/")).await.unwrap();
    let keys: Vec<_> = all.into_iter().map(|o| o.key).collect();
    assert_eq!(
        keys,
        vec![
            "items/k0.bin",
            "items/k1.bin",
            "items/k2.bin",
            "items/k3.bin",
            "items/k4.bin"
        ]
    );

    // DeleteObject -> 404 on subsequent Head/Get
    assert!(client.delete_object("dir/hello world.txt").await.unwrap());
    assert!(client
        .head_object("dir/hello world.txt")
        .await
        .unwrap()
        .is_none());
    assert!(client
        .get_object_bytes("dir/hello world.txt")
        .await
        .unwrap()
        .is_none());

    // Wrong secret key must be rejected by SigV4 verifier
    let bad_client = S3Client::new(S3ClientConfig {
        endpoint: format!("http://{addr}"),
        bucket: "test-bucket".into(),
        region: "us-east-1".into(),
        access_key: "ak-test".into(),
        secret_key: "wrong-secret".into(),
        path_style: true,
        connect_timeout_secs: 5,
        request_timeout_secs: 30,
    })
    .unwrap();
    assert!(bad_client.list_all_objects(None).await.is_err());
    assert!(state.put_count.load(Ordering::SeqCst) >= 6);

    srv.abort();
}

#[tokio::test]
async fn s3_blob_store_full_lifecycle_dedup_range_and_gc() {
    let (addr, s3_state, srv) = spawn_mock_s3("blob-bkt", "auto", "r2-ak", "r2-sk").await;
    let s3_cfg = s3_cfg_for(
        addr,
        "blob-bkt",
        "auto",
        "r2-ak",
        "r2-sk",
        "prod/node1",
        true,
    );
    let (_tmp, svc, admin, admin_token, blobs) =
        setup_with_s3_backend_and_offsite(s3_cfg, S3StorageConfig::default()).await;

    svc.create_bucket(&admin, "assets", None, false)
        .await
        .unwrap();

    let payload = b"hello external S3 ObjectStore backend!";
    let expected_sha = hex::encode(Sha256::digest(payload));
    let expected_s3_key = format!(
        "prod/node1/blobs/{}/{}/{}",
        &expected_sha[0..2],
        &expected_sha[2..4],
        expected_sha
    );

    // Upload via PlatformService -> S3BlobStore
    let stream1 = Box::pin(futures_util::stream::once(async {
        Ok(Bytes::from_static(
            b"hello external S3 ObjectStore backend!",
        ))
    }));
    let meta1 = svc
        .put_object_stream(
            &BlobAuth::Caller(&admin),
            "assets",
            "docs/readme.txt",
            stream1,
            "text/plain",
            Some("{\"v\":1}".into()),
        )
        .await
        .unwrap();
    assert_eq!(meta1.sha256, expected_sha);
    assert_eq!(s3_state.put_count.load(Ordering::SeqCst), 1);
    assert!(s3_state
        .objects
        .lock()
        .unwrap()
        .contains_key(&expected_s3_key));

    // Upload identical content under second key -> deduplicated via HeadObject, zero extra PutObject!
    let stream2 = Box::pin(futures_util::stream::once(async {
        Ok(Bytes::from_static(
            b"hello external S3 ObjectStore backend!",
        ))
    }));
    let meta2 = svc
        .put_object_stream(
            &BlobAuth::Caller(&admin),
            "assets",
            "docs/readme-copy.txt",
            stream2,
            "text/plain",
            None,
        )
        .await
        .unwrap();
    assert_eq!(meta2.sha256, expected_sha);
    assert_eq!(
        s3_state.put_count.load(Ordering::SeqCst),
        1,
        "identical blob content must not be re-uploaded to S3"
    );

    // Serve over HTTP router (GET + Range)
    let app = build_router(svc.clone());
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/_blob/assets/docs/readme.txt")
                .header(header::AUTHORIZATION, format!("Bearer {admin_token}"))
                .header(header::RANGE, "bytes=6-13")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"external");

    // Delete first reference -> blob still referenced by copy, GC removes 0
    assert!(svc
        .delete_object(&BlobAuth::Caller(&admin), "assets", "docs/readme.txt")
        .await
        .unwrap());
    assert_eq!(blobs.run_gc_batch(10).await.unwrap(), 0);
    assert!(s3_state
        .objects
        .lock()
        .unwrap()
        .contains_key(&expected_s3_key));

    // Delete second reference -> GC deletes S3 object
    assert!(svc
        .delete_object(&BlobAuth::Caller(&admin), "assets", "docs/readme-copy.txt")
        .await
        .unwrap());
    assert_eq!(blobs.run_gc_batch(10).await.unwrap(), 1);
    assert!(!s3_state
        .objects
        .lock()
        .unwrap()
        .contains_key(&expected_s3_key));

    srv.abort();
}

#[tokio::test]
async fn offsite_backup_encrypted_incremental_dedup_and_restore_fail_closed() {
    let (addr, s3_state, srv) = spawn_mock_s3("dr-bucket", "us-east-1", "dr-ak", "dr-sk").await;
    let offsite_cfg = s3_cfg_for(
        addr,
        "dr-bucket",
        "us-east-1",
        "dr-ak",
        "dr-sk",
        "site-a",
        true,
    );

    let h = setup_harness_with(|cfg| {
        cfg.offsite_backup = offsite_cfg.clone();
    })
    .await;

    // Seed platform state: project, KV namespace/entry, and user DB with a table & row.
    let _proj = h
        .svc
        .create_project(&h.admin, "dr-app", None)
        .await
        .unwrap();
    h.svc
        .create_kv_namespace(&h.admin, "dr-kv", None)
        .await
        .unwrap();
    h.svc
        .kv_put(
            &h.admin,
            "dr-kv",
            "hello",
            Bytes::from_static(b"world"),
            None,
            None,
            false,
        )
        .await
        .unwrap();
    let db_id = h
        .svc
        .create_user_db(&h.admin, "app_db", None)
        .await
        .unwrap();
    h.svc
        .execute_user_db_batch(
            &h.admin,
            &db_id,
            vec![
                (
                    "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)".into(),
                    vec![],
                ),
                (
                    "INSERT INTO items (id, name) VALUES (1, 'alpha')".into(),
                    vec![],
                ),
            ],
        )
        .await
        .unwrap();

    let app = build_router(h.svc.clone());

    // 1. Check status endpoint
    let (st, status_body) = json_req(
        &app,
        Method::GET,
        "/_api/v1/backups/offsite/status",
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let status_json: serde_json::Value = serde_json::from_slice(&status_body).unwrap();
    assert_eq!(status_json["enabled"], true);
    assert_eq!(status_json["bucket"], "dr-bucket");
    assert_eq!(status_json["prefix"], "site-a");

    // 2. First sync -> uploads all snapshot files + manifest.json
    let (st, sync1_body) = json_req(
        &app,
        Method::POST,
        "/_api/v1/backups/offsite/sync",
        Some(&h.admin_token),
        Some(json!({ "label": "initial" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sync1: serde_json::Value = serde_json::from_slice(&sync1_body).unwrap();
    let file_count = sync1["file_count"].as_u64().unwrap();
    let uploaded1 = sync1["uploaded_files"].as_u64().unwrap();
    let skipped1 = sync1["skipped_files"].as_u64().unwrap();
    assert!(file_count >= 4);
    assert!(uploaded1 >= 4);
    assert_eq!(uploaded1 + skipped1, file_count);
    let backup1_id = sync1["backup_id"].as_str().unwrap().to_string();

    // Verify encrypted objects in S3 start with magic FPBK01 and do NOT expose plaintext SQLite header
    {
        let guard = s3_state.objects.lock().unwrap();
        let enc_objects: Vec<_> = guard
            .iter()
            .filter(|(k, _)| k.starts_with("site-a/objects/"))
            .collect();
        assert!(!enc_objects.is_empty());
        for (_, obj) in enc_objects {
            assert!(obj.data.starts_with(b"FPBK01"));
            assert!(
                !obj.data.windows(15).any(|w| w == b"SQLite format 3"),
                "offsite object must be encrypted, not plaintext SQLite"
            );
        }
    }

    // 3. Second sync with unchanged state -> skips unchanged files!
    let puts_before_sync2 = s3_state.put_count.load(Ordering::SeqCst);
    let (st, sync2_body) = json_req(
        &app,
        Method::POST,
        "/_api/v1/backups/offsite/sync",
        Some(&h.admin_token),
        Some(json!({ "label": "unchanged" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sync2: serde_json::Value = serde_json::from_slice(&sync2_body).unwrap();
    assert_eq!(sync2["uploaded_files"].as_u64().unwrap(), 0);
    assert_eq!(sync2["skipped_files"].as_u64().unwrap(), file_count);
    assert_eq!(
        s3_state.put_count.load(Ordering::SeqCst) - puts_before_sync2,
        1,
        "second sync with no changes must only upload manifest.json"
    );

    // 4. Modify only the user DB -> third sync uploads only changed file(s), skips unchanged DBs
    h.svc
        .execute_user_db_batch(
            &h.admin,
            &db_id,
            vec![(
                "INSERT INTO items (id, name) VALUES (2, 'beta')".into(),
                vec![],
            )],
        )
        .await
        .unwrap();

    let (st, sync3_body) = json_req(
        &app,
        Method::POST,
        "/_api/v1/backups/offsite/sync",
        Some(&h.admin_token),
        Some(json!({ "label": "delta" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sync3: serde_json::Value = serde_json::from_slice(&sync3_body).unwrap();
    let uploaded3 = sync3["uploaded_files"].as_u64().unwrap();
    let skipped3 = sync3["skipped_files"].as_u64().unwrap();
    assert!(uploaded3 >= 1 && uploaded3 < file_count);
    assert!(skipped3 >= 2);
    let backup3_id = sync3["backup_id"].as_str().unwrap().to_string();

    // 5. Remote listing returns all 3 backups newest-first
    let (st, list_body) = json_req(
        &app,
        Method::GET,
        "/_api/v1/backups/offsite/snapshots",
        Some(&h.admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let list: Vec<serde_json::Value> = serde_json::from_slice(&list_body).unwrap();
    assert_eq!(list.len(), 3);
    assert_eq!(list[0]["backup_id"], backup3_id);
    assert_eq!(list[2]["backup_id"], backup1_id);

    // 6. Restore latest backup via REST endpoint into .pending_restore
    let (st, restore_body) = json_req(
        &app,
        Method::POST,
        "/_api/v1/backups/offsite/restore",
        Some(&h.admin_token),
        Some(json!({ "restart": false })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let restore_json: serde_json::Value = serde_json::from_slice(&restore_body).unwrap();
    assert_eq!(restore_json["backup_id"], backup3_id);
    assert_eq!(restore_json["restarting"], false);

    let pending_dir = h._tmp.path().join(".pending_restore");
    assert!(pending_dir.join("core.db").is_file());
    assert!(pending_dir.join("kv.db").is_file());
    assert!(pending_dir.join("queue.db").is_file());
    assert!(pending_dir.join("actors.db").is_file());
    let restored_user_db = pending_dir.join("dbs").join(format!("app_db__{db_id}.db"));
    assert!(restored_user_db.is_file());

    // Verify restored user DB opens cleanly and contains both committed rows from backup3
    let db = turso::Builder::new_local(restored_user_db.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn
        .query("SELECT id, name FROM items ORDER BY id ASC", ())
        .await
        .unwrap();
    let mut fetched = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        fetched.push((row.get::<i64>(0).unwrap(), row.get::<String>(1).unwrap()));
    }
    assert_eq!(
        fetched,
        vec![(1, "alpha".to_string()), (2, "beta".to_string())]
    );
    drop(conn);
    drop(db);

    // Also test restoring a specific older backup by name into .pending_restore
    let (st, restore1_body) = json_req(
        &app,
        Method::POST,
        &format!("/_api/v1/backups/offsite/{backup1_id}/restore"),
        Some(&h.admin_token),
        Some(json!({ "restart": false })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let restore1_json: serde_json::Value = serde_json::from_slice(&restore1_body).unwrap();
    assert_eq!(restore1_json["backup_id"], backup1_id);

    srv.abort();
}

#[tokio::test]
async fn offsite_restore_rejects_tampered_ciphertext_and_path_traversal_fail_closed() {
    let (addr, s3_state, srv) = spawn_mock_s3("sec-bucket", "us-east-1", "sec-ak", "sec-sk").await;
    let offsite_cfg = s3_cfg_for(
        addr,
        "sec-bucket",
        "us-east-1",
        "sec-ak",
        "sec-sk",
        "sec",
        true,
    );

    let h = setup_harness_with(|cfg| {
        cfg.offsite_backup = offsite_cfg.clone();
    })
    .await;
    let _proj = h
        .svc
        .create_project(&h.admin, "sec-app", None)
        .await
        .unwrap();

    let report = h
        .svc
        .sync_offsite_backup(&h.admin, Some("clean"), None)
        .await
        .unwrap();

    // Remove any previous .pending_restore and check tamper fails closed
    let restore_target = tempfile::tempdir().unwrap();
    let pending_path = restore_target.path().join(".pending_restore");

    // 1. Wrong master key must fail closed
    let wrong_mgr = OffsiteBackupManager::from_config(
        &offsite_cfg,
        "wrong-master-key-must-fail-decryption-000",
    )
    .unwrap();
    assert!(wrong_mgr
        .restore_from_offsite(Some(&report.backup_id), restore_target.path())
        .await
        .is_err());
    assert!(
        !pending_path.exists(),
        ".pending_restore must not exist after failed decryption"
    );

    // 2. Tampered ciphertext in S3 must fail closed
    let mgr =
        OffsiteBackupManager::from_config(&offsite_cfg, "integration-test-master-key-32bytes")
            .unwrap();
    let manifest = mgr.get_manifest(&report.backup_id).await.unwrap().unwrap();
    let core_entry = manifest
        .files
        .iter()
        .find(|f| f.rel_path == "core.db")
        .unwrap()
        .clone();

    let original_ct = {
        let mut guard = s3_state.objects.lock().unwrap();
        let obj = guard.get_mut(&core_entry.object_key).unwrap();
        let orig = obj.data.clone();
        let last_idx = obj.data.len() - 1;
        obj.data[last_idx] ^= 0x55;
        orig
    };

    let tamper_res = mgr
        .restore_from_offsite(Some(&report.backup_id), restore_target.path())
        .await;
    assert!(tamper_res.is_err(), "tampered ciphertext must be rejected");
    assert!(
        !pending_path.exists(),
        ".pending_restore must not exist after tampered ciphertext rejection"
    );

    // Restore original ciphertext
    {
        let mut guard = s3_state.objects.lock().unwrap();
        guard.get_mut(&core_entry.object_key).unwrap().data = original_ct;
    }

    // 3. Manifest path traversal injection must fail closed
    let mut evil_manifest: OffsiteBackupManifest = manifest.clone();
    evil_manifest.files[0].rel_path = "../../etc/shadow".to_string();
    {
        let mut guard = s3_state.objects.lock().unwrap();
        guard.get_mut(&report.manifest_key).unwrap().data =
            serde_json::to_vec(&evil_manifest).unwrap();
    }
    let traversal_res = mgr
        .restore_from_offsite(Some(&report.backup_id), restore_target.path())
        .await;
    assert!(
        traversal_res.is_err(),
        "path traversal in manifest must be rejected"
    );
    assert!(!pending_path.exists());

    srv.abort();
}

#[tokio::test]
async fn scheduled_auto_backup_syncs_offsite_and_default_fs_has_zero_overhead() {
    // Default harness has blob_backend = Fs and offsite_backup disabled
    let h_default = setup_harness().await;
    assert_eq!(h_default.svc.config().blob_backend, BlobBackend::Fs);
    assert!(!h_default.svc.offsite_backup_enabled());

    let app_default = build_router(h_default.svc.clone());
    let (st, status_bytes) = json_req(
        &app_default,
        Method::GET,
        "/_api/v1/backups/offsite/status",
        Some(&h_default.admin_token),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let status_val: serde_json::Value = serde_json::from_slice(&status_bytes).unwrap();
    assert_eq!(status_val["enabled"], false);

    let (st_sync, _) = json_req(
        &app_default,
        Method::POST,
        "/_api/v1/backups/offsite/sync",
        Some(&h_default.admin_token),
        None,
    )
    .await;
    assert_eq!(st_sync, StatusCode::BAD_REQUEST);

    // Readonly token must be forbidden (403)
    let (_ro_meta, ro_tok) = h_default
        .svc
        .create_token(&h_default.admin, "ro", TokenScope::Readonly, None)
        .await
        .unwrap();
    let (st_ro, _) = json_req(
        &app_default,
        Method::GET,
        "/_api/v1/backups/offsite/status",
        Some(&ro_tok),
        None,
    )
    .await;
    assert_eq!(st_ro, StatusCode::FORBIDDEN);

    // Scheduled auto-backup automatically syncs to offsite when configured
    let (addr, _s3_state, srv) =
        spawn_mock_s3("auto-bucket", "us-east-1", "auto-ak", "auto-sk").await;
    let offsite_cfg = s3_cfg_for(
        addr,
        "auto-bucket",
        "us-east-1",
        "auto-ak",
        "auto-sk",
        "auto",
        true,
    );
    let h_offsite = setup_harness_with(|cfg| {
        cfg.offsite_backup = offsite_cfg;
    })
    .await;

    h_offsite
        .svc
        .update_auto_backup_config(
            &h_offsite.admin,
            AutoBackupConfig {
                enabled: true,
                interval_hours: 1,
                max_backups: 3,
                last_backup_at_ms: None,
            },
        )
        .await
        .unwrap();

    h_offsite.svc.run_maintenance_once().await;

    let remote_list = h_offsite
        .svc
        .list_offsite_backups(&h_offsite.admin)
        .await
        .unwrap();
    assert_eq!(remote_list.len(), 1);
    assert!(remote_list[0].backup_id.ends_with("_auto"));

    srv.abort();
}
