use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::Duration;

use axum::{
    body::Body,
    extract::{ConnectInfo, OriginalUri, State},
    http::{header, HeaderMap, HeaderValue, Method, Request, StatusCode},
    middleware,
    response::{IntoResponse, Response},
    routing::any,
    Router,
};
use base64::Engine as _;
use chrono::{DateTime, Utc};
use http_body_util::{BodyExt, LengthLimitError, Limited};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio::sync::watch;
use tokio_util::io::ReaderStream;
use tower_http::limit::RequestBodyLimitLayer;
use tracing::{info, warn};
use uuid::Uuid;

use crate::core::model::{
    BlobAuth, BucketOpts, ByteRange, ByteStream, Caller, FerroError, ObjectMeta, ResourceKind,
    ScopeAction,
};
use crate::core::service::PlatformService;
use crate::gateway::blob_api::{etag_matches, parse_byte_range};
use crate::gateway::guard::{access_log_middleware, client_ip_from_headers};
use crate::gateway::s3_sigv4::{
    authenticate_s3_request, aws_uri_encode, parse_raw_query_pairs, percent_decode_strict,
    S3AuthError,
};

const MAX_XML_BODY_BYTES: usize = 2 * 1024 * 1024;
const MULTIPART_CHUNK_SIZE: usize = 64 * 1024;

/// Build the Axum router for the S3-compatible XML API (mounted at `/_s3` or root `/`).
pub fn router() -> Router<PlatformService> {
    Router::new()
        .route("/", any(handle_s3_request))
        .fallback(any(handle_s3_request))
}

/// Build the standalone router used by the optional `--s3-bind` dedicated TCP listener.
pub fn standalone_router(svc: PlatformService) -> Router {
    router()
        .layer(RequestBodyLimitLayer::new(
            svc.config().max_blob_upload_bytes,
        ))
        .layer(middleware::from_fn_with_state(
            svc.clone(),
            access_log_middleware,
        ))
        .with_state(svc)
}

/// Serve the optional dedicated path-style S3 TCP listener until `shutdown` fires.
pub async fn serve_s3_listener(
    listener: tokio::net::TcpListener,
    svc: PlatformService,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let bound_addr = listener.local_addr()?;
    let app = standalone_router(svc);
    let drain_timeout = crate::gateway::fd_handoff::graceful_drain_timeout();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    info!(bind = %bound_addr, "ferropod S3 API listening");

    let drain_deadline = async move {
        while !*shutdown.borrow() {
            if shutdown.changed().await.is_err() {
                break;
            }
        }
        let _ = shutdown_tx.send(());
        tokio::time::sleep(drain_timeout).await;
    };

    let serve_fut = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        let _ = shutdown_rx.await;
    });

    tokio::select! {
        res = serve_fut => {
            res?;
        }
        _ = drain_deadline => {
            warn!(
                timeout_secs = drain_timeout.as_secs(),
                "S3 listener graceful shutdown timed out; closing remaining connections"
            );
        }
    }
    Ok(())
}

/// Helper to spawn the dedicated S3 listener cleanly with a stop signal future.
pub async fn wait_and_forward_shutdown<F>(stop_fut: F, tx: watch::Sender<bool>)
where
    F: Future<Output = ()> + Send,
{
    stop_fut.await;
    let _ = tx.send(true);
}

#[derive(Debug, Clone)]
struct S3Error {
    status: StatusCode,
    code: &'static str,
    message: String,
    resource: String,
}

impl S3Error {
    fn new(
        status: StatusCode,
        code: &'static str,
        message: impl Into<String>,
        resource: impl Into<String>,
    ) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            resource: resource.into(),
        }
    }

    fn from_auth(err: S3AuthError, resource: &str) -> Self {
        Self {
            status: err.status,
            code: err.code,
            message: err.message,
            resource: resource.to_string(),
        }
    }

    fn from_ferro(err: FerroError, resource: &str, bucket_ctx: bool) -> Self {
        match err {
            FerroError::NotFound(msg) => {
                let code = if bucket_ctx || msg.starts_with("bucket ") {
                    "NoSuchBucket"
                } else {
                    "NoSuchKey"
                };
                Self::new(StatusCode::NOT_FOUND, code, msg, resource)
            }
            FerroError::Conflict(msg) => Self::new(
                StatusCode::CONFLICT,
                "BucketAlreadyOwnedByYou",
                msg,
                resource,
            ),
            FerroError::InvalidArgument(msg) => {
                Self::new(StatusCode::BAD_REQUEST, "InvalidArgument", msg, resource)
            }
            FerroError::Unauthorized(msg) | FerroError::Forbidden(msg) => {
                Self::new(StatusCode::FORBIDDEN, "AccessDenied", msg, resource)
            }
            FerroError::RateLimited(msg) => {
                Self::new(StatusCode::SERVICE_UNAVAILABLE, "SlowDown", msg, resource)
            }
            FerroError::NotImplemented(msg) => {
                Self::new(StatusCode::NOT_IMPLEMENTED, "NotImplemented", msg, resource)
            }
            FerroError::Internal(e) => Self::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalError",
                e.to_string(),
                resource,
            ),
        }
    }

    fn into_xml_response(self, request_id: &str) -> Response {
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error>\n  <Code>{}</Code>\n  <Message>{}</Message>\n  <Resource>{}</Resource>\n  <RequestId>{}</RequestId>\n</Error>",
            xml_escape(self.code),
            xml_escape(&self.message),
            xml_escape(&self.resource),
            xml_escape(request_id),
        );
        Response::builder()
            .status(self.status)
            .header(header::CONTENT_TYPE, "application/xml")
            .header("x-amz-request-id", request_id)
            .body(Body::from(body))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    }
}

fn xml_escape(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c if c.is_control() && !matches!(c, '\n' | '\r' | '\t') => {}
            c => out.push(c),
        }
    }
    out
}

fn xml_unescape(raw: &str) -> Result<String, &'static str> {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        let after = &rest[amp + 1..];
        let Some(semi) = after.find(';') else {
            return Err("unterminated XML entity");
        };
        let entity = &after[..semi];
        match entity {
            "amp" => out.push('&'),
            "lt" => out.push('<'),
            "gt" => out.push('>'),
            "quot" => out.push('"'),
            "apos" => out.push('\''),
            s if s.starts_with("#x") || s.starts_with("#X") => {
                let cp = u32::from_str_radix(&s[2..], 16).map_err(|_| "invalid hex XML entity")?;
                let ch = char::from_u32(cp).ok_or("invalid XML codepoint")?;
                out.push(ch);
            }
            s if s.starts_with('#') => {
                let cp = s[1..]
                    .parse::<u32>()
                    .map_err(|_| "invalid decimal XML entity")?;
                let ch = char::from_u32(cp).ok_or("invalid XML codepoint")?;
                out.push(ch);
            }
            _ => return Err("unknown XML entity"),
        }
        rest = &after[semi + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

fn format_iso8601_millis(ts_secs: i64) -> String {
    let dt = DateTime::<Utc>::from_timestamp(ts_secs, 0).unwrap_or_else(Utc::now);
    dt.format("%Y-%m-%dT%H:%M:%S.000Z").to_string()
}

fn format_http_date(ts_secs: i64) -> String {
    let dt = DateTime::<Utc>::from_timestamp(ts_secs, 0).unwrap_or_else(Utc::now);
    dt.format("%a, %d %b %Y %H:%M:%S GMT").to_string()
}

fn validate_bucket_name(name: &str) -> Result<(), S3Error> {
    if name.is_empty()
        || name.len() > 128
        || name == "."
        || name == ".."
        || name.starts_with('.')
        || name.ends_with('.')
        || name.contains("..")
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
    {
        return Err(S3Error::new(
            StatusCode::BAD_REQUEST,
            "InvalidBucketName",
            format!("invalid bucket name '{name}'"),
            format!("/{name}"),
        ));
    }
    Ok(())
}

fn decode_path_segment(raw: &str, resource: &str) -> Result<String, S3Error> {
    let bytes = percent_decode_strict(raw).map_err(|e| S3Error::from_auth(e, resource))?;
    String::from_utf8(bytes).map_err(|_| {
        S3Error::new(
            StatusCode::BAD_REQUEST,
            "InvalidURI",
            "non-UTF8 path segment",
            resource,
        )
    })
}

fn parse_bucket_and_key(
    inner_path: &str,
    resource: &str,
) -> Result<(Option<String>, Option<String>), S3Error> {
    let trimmed = inner_path.trim_start_matches('/');
    if trimmed.is_empty() {
        return Ok((None, None));
    }
    let (raw_bucket, raw_key_opt) = match trimmed.split_once('/') {
        Some((b, k)) => (b, Some(k)),
        None => (trimmed, None),
    };
    let bucket = decode_path_segment(raw_bucket, resource)?;
    validate_bucket_name(&bucket)?;

    let Some(raw_key) = raw_key_opt else {
        return Ok((Some(bucket), None));
    };
    if raw_key.is_empty() {
        return Ok((Some(bucket), None));
    }

    let mut key_segments = Vec::new();
    for seg in raw_key.split('/') {
        let decoded = decode_path_segment(seg, resource)?;
        if decoded.is_empty()
            || decoded == "."
            || decoded == ".."
            || decoded.contains('\0')
            || decoded.contains('\\')
            || decoded.contains('/')
        {
            return Err(S3Error::new(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "invalid object key",
                resource,
            ));
        }
        key_segments.push(decoded);
    }
    Ok((Some(bucket), Some(key_segments.join("/"))))
}

fn sha256_verifying_stream(stream: ByteStream, expected_hex: Option<String>) -> ByteStream {
    let Some(expected) = expected_hex else {
        return stream;
    };
    use futures_util::StreamExt;
    Box::pin(futures_util::stream::unfold(
        (stream, Some(Sha256::new()), expected),
        |(mut inner, hasher_opt, expected)| async move {
            let mut hasher = hasher_opt?;
            match inner.next().await {
                Some(Ok(chunk)) => {
                    hasher.update(&chunk);
                    Some((Ok(chunk), (inner, Some(hasher), expected)))
                }
                Some(Err(e)) => Some((Err(e), (inner, None, expected))),
                None => {
                    let actual = hex::encode(hasher.finalize());
                    if actual != expected {
                        Some((
                            Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "x-amz-content-sha256 mismatch",
                            )),
                            (inner, None, expected),
                        ))
                    } else {
                        None
                    }
                }
            }
        },
    ))
}

async fn enforce_anon_bucket_rate_limit(
    svc: &PlatformService,
    bucket: &str,
    headers: &HeaderMap,
    peer_ip: Option<IpAddr>,
    resource: &str,
) -> Result<(), S3Error> {
    let Ok(Some(meta)) = svc.get_bucket_meta(bucket).await else {
        return Ok(());
    };
    let rpm = meta
        .rate_limit_rpm
        .filter(|r| *r > 0)
        .unwrap_or(crate::core::service::DEFAULT_BLOB_RATE_LIMIT_RPM);
    if rpm == 0 {
        return Ok(());
    }
    let ip = client_ip_from_headers(headers, peer_ip, svc.effective_trust_proxy_headers());
    let rl_key = format!("s3:{bucket}:{ip}");
    let (allowed, _, _) = svc.rate_limiter().check_and_record(&rl_key, rpm);
    if !allowed {
        svc.metrics()
            .rate_limited_total
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Err(S3Error::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "SlowDown",
            "bucket rate limit exceeded",
            resource,
        ));
    }
    Ok(())
}

async fn handle_s3_request(State(svc): State<PlatformService>, req: Request<Body>) -> Response {
    let request_id = req
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .unwrap_or_else(|| format!("s3_{}", Uuid::new_v4().simple()));

    match dispatch_s3(&svc, req, &request_id).await {
        Ok(mut resp) => {
            if let Ok(hv) = HeaderValue::from_str(&request_id) {
                resp.headers_mut().insert("x-amz-request-id", hv);
            }
            resp
        }
        Err(err) => err.into_xml_response(&request_id),
    }
}

async fn dispatch_s3(
    svc: &PlatformService,
    req: Request<Body>,
    request_id: &str,
) -> Result<Response, S3Error> {
    let (parts, body) = req.into_parts();
    let method = parts.method.clone();
    let headers = parts.headers;
    let peer_ip = parts
        .extensions
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip());

    let inner_path = parts.uri.path().to_string();
    let full_uri = parts
        .extensions
        .get::<OriginalUri>()
        .map(|u| &u.0)
        .unwrap_or(&parts.uri);
    let sig_path = full_uri.path().to_string();
    let sig_query = full_uri.query().map(str::to_string);
    let uri_authority = full_uri.authority().map(|a| a.as_str().to_string());
    let resource = sig_path.clone();

    let query_pairs = parse_raw_query_pairs(sig_query.as_deref())
        .map_err(|e| S3Error::from_auth(e, &resource))?;
    let mut query_map: BTreeMap<String, String> = BTreeMap::new();
    for (k, v) in query_pairs {
        query_map.insert(k, v);
    }

    let auth_opt = authenticate_s3_request(
        svc,
        &method,
        &sig_path,
        sig_query.as_deref(),
        uri_authority.as_deref(),
        &headers,
    )
    .await
    .map_err(|e| S3Error::from_auth(e, &resource))?;

    let (bucket_opt, key_opt) = parse_bucket_and_key(&inner_path, &resource)?;

    match (bucket_opt, key_opt) {
        (None, None) => {
            let auth = auth_opt.ok_or_else(|| {
                S3Error::new(
                    StatusCode::FORBIDDEN,
                    "AccessDenied",
                    "Access Denied",
                    &resource,
                )
            })?;
            if method != Method::GET {
                return Err(S3Error::new(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "MethodNotAllowed",
                    "The specified method is not allowed against this resource.",
                    &resource,
                ));
            }
            handle_list_buckets(svc, &auth.caller, request_id).await
        }
        (Some(bucket), None) => {
            let auth = auth_opt.ok_or_else(|| {
                S3Error::new(
                    StatusCode::FORBIDDEN,
                    "AccessDenied",
                    "Access Denied",
                    &resource,
                )
            })?;
            match method {
                Method::PUT => {
                    handle_create_bucket(svc, &auth.caller, &bucket, &headers, &resource).await
                }
                Method::HEAD => handle_head_bucket(svc, &auth.caller, &bucket, &resource).await,
                Method::DELETE => handle_delete_bucket(svc, &auth.caller, &bucket, &resource).await,
                Method::GET => {
                    if query_map.contains_key("uploads") {
                        handle_list_multipart_uploads(svc, &auth.caller, &bucket, &resource).await
                    } else {
                        handle_list_objects_v2(svc, &auth.caller, &bucket, &query_map, &resource)
                            .await
                    }
                }
                Method::POST if query_map.contains_key("delete") => {
                    handle_delete_objects(svc, &auth.caller, &bucket, body, &resource).await
                }
                _ => Err(S3Error::new(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "MethodNotAllowed",
                    "The specified method is not allowed against this resource.",
                    &resource,
                )),
            }
        }
        (Some(bucket), Some(key)) => match method {
            Method::GET => {
                if query_map.contains_key("uploadId") {
                    let auth = auth_opt.ok_or_else(|| {
                        S3Error::new(
                            StatusCode::FORBIDDEN,
                            "AccessDenied",
                            "Access Denied",
                            &resource,
                        )
                    })?;
                    let upload_id = query_map.get("uploadId").map(String::as_str).unwrap_or("");
                    handle_list_parts(svc, &auth.caller, &bucket, &key, upload_id, &resource).await
                } else {
                    if auth_opt.is_none() {
                        enforce_anon_bucket_rate_limit(svc, &bucket, &headers, peer_ip, &resource)
                            .await?;
                    }
                    let caller_ref = auth_opt.as_ref().map(|a| &a.caller);
                    handle_get_object(svc, caller_ref, &bucket, &key, &headers, &resource).await
                }
            }
            Method::HEAD => {
                if auth_opt.is_none() {
                    enforce_anon_bucket_rate_limit(svc, &bucket, &headers, peer_ip, &resource)
                        .await?;
                }
                let caller_ref = auth_opt.as_ref().map(|a| &a.caller);
                handle_head_object(svc, caller_ref, &bucket, &key, &resource).await
            }
            Method::PUT => {
                let auth = auth_opt.ok_or_else(|| {
                    S3Error::new(
                        StatusCode::FORBIDDEN,
                        "AccessDenied",
                        "Access Denied",
                        &resource,
                    )
                })?;
                if let Some(upload_id) = query_map.get("uploadId") {
                    let part_raw = query_map.get("partNumber").ok_or_else(|| {
                        S3Error::new(
                            StatusCode::BAD_REQUEST,
                            "InvalidArgument",
                            "missing partNumber query parameter",
                            &resource,
                        )
                    })?;
                    let part_number = part_raw.parse::<u32>().map_err(|_| {
                        S3Error::new(
                            StatusCode::BAD_REQUEST,
                            "InvalidArgument",
                            "invalid partNumber",
                            &resource,
                        )
                    })?;
                    handle_upload_part(
                        svc,
                        &auth.caller,
                        &bucket,
                        &key,
                        upload_id,
                        part_number,
                        auth.expected_payload_sha256,
                        body,
                        &resource,
                    )
                    .await
                } else {
                    handle_put_object(
                        svc,
                        &auth.caller,
                        &bucket,
                        &key,
                        &headers,
                        auth.expected_payload_sha256,
                        body,
                        &resource,
                    )
                    .await
                }
            }
            Method::POST => {
                let auth = auth_opt.ok_or_else(|| {
                    S3Error::new(
                        StatusCode::FORBIDDEN,
                        "AccessDenied",
                        "Access Denied",
                        &resource,
                    )
                })?;
                if query_map.contains_key("uploads") {
                    handle_create_multipart_upload(
                        svc,
                        &auth.caller,
                        &bucket,
                        &key,
                        &headers,
                        &resource,
                    )
                    .await
                } else if let Some(upload_id) = query_map.get("uploadId") {
                    handle_complete_multipart_upload(
                        svc,
                        &auth.caller,
                        &bucket,
                        &key,
                        upload_id,
                        body,
                        &resource,
                    )
                    .await
                } else {
                    Err(S3Error::new(
                        StatusCode::METHOD_NOT_ALLOWED,
                        "MethodNotAllowed",
                        "unsupported POST operation",
                        &resource,
                    ))
                }
            }
            Method::DELETE => {
                let auth = auth_opt.ok_or_else(|| {
                    S3Error::new(
                        StatusCode::FORBIDDEN,
                        "AccessDenied",
                        "Access Denied",
                        &resource,
                    )
                })?;
                if let Some(upload_id) = query_map.get("uploadId") {
                    handle_abort_multipart_upload(
                        svc,
                        &auth.caller,
                        &bucket,
                        &key,
                        upload_id,
                        &resource,
                    )
                    .await
                } else {
                    handle_delete_object(svc, &auth.caller, &bucket, &key, &resource).await
                }
            }
            _ => Err(S3Error::new(
                StatusCode::METHOD_NOT_ALLOWED,
                "MethodNotAllowed",
                "The specified method is not allowed against this resource.",
                &resource,
            )),
        },
        (None, Some(_)) => unreachable!(),
    }
}

fn xml_ok_response(xml_body: String) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(xml_body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn handle_list_buckets(
    svc: &PlatformService,
    caller: &Caller,
    _request_id: &str,
) -> Result<Response, S3Error> {
    let buckets = svc
        .list_buckets(caller)
        .await
        .map_err(|e| S3Error::from_ferro(e, "/", false))?;

    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  <Owner>\n    <ID>ferropod</ID>\n    <DisplayName>ferropod</DisplayName>\n  </Owner>\n  <Buckets>\n",
    );
    for b in buckets {
        xml.push_str(&format!(
            "    <Bucket>\n      <Name>{}</Name>\n      <CreationDate>{}</CreationDate>\n    </Bucket>\n",
            xml_escape(&b.name),
            format_iso8601_millis(b.created_at),
        ));
    }
    xml.push_str("  </Buckets>\n</ListAllMyBucketsResult>");
    Ok(xml_ok_response(xml))
}

async fn handle_create_bucket(
    svc: &PlatformService,
    caller: &Caller,
    bucket: &str,
    headers: &HeaderMap,
    resource: &str,
) -> Result<Response, S3Error> {
    let project_id = headers
        .get("x-ferropod-project-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let public_read = headers
        .get("x-amz-acl")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|acl| acl.trim().eq_ignore_ascii_case("public-read"));

    svc.create_bucket_with_opts(
        caller,
        bucket,
        BucketOpts {
            project_id,
            public_read: Some(public_read),
            ..Default::default()
        },
    )
    .await
    .map_err(|e| S3Error::from_ferro(e, resource, true))?;

    let mut builder = Response::builder().status(StatusCode::OK);
    if let Ok(hv) = HeaderValue::from_str(&format!("/{bucket}")) {
        builder = builder.header(header::LOCATION, hv);
    }
    Ok(builder
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::OK.into_response()))
}

async fn require_bucket_scope(
    svc: &PlatformService,
    caller: &Caller,
    bucket: &str,
    action: ScopeAction,
    resource: &str,
) -> Result<crate::core::model::BucketMeta, S3Error> {
    let meta = svc
        .get_bucket_meta(bucket)
        .await
        .map_err(|e| S3Error::from_ferro(e, resource, true))?
        .ok_or_else(|| {
            S3Error::new(
                StatusCode::NOT_FOUND,
                "NoSuchBucket",
                format!("The specified bucket does not exist: {bucket}"),
                resource,
            )
        })?;
    if !caller.scope.allows_resource(
        ResourceKind::Blob,
        action,
        meta.project_id.as_deref(),
        None,
        Some(bucket),
    ) {
        return Err(S3Error::new(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            format!("{} access denied for bucket '{bucket}'", action.as_str()),
            resource,
        ));
    }
    Ok(meta)
}

async fn handle_head_bucket(
    svc: &PlatformService,
    caller: &Caller,
    bucket: &str,
    resource: &str,
) -> Result<Response, S3Error> {
    let _meta = require_bucket_scope(svc, caller, bucket, ScopeAction::Read, resource).await?;
    Ok(Response::builder()
        .status(StatusCode::OK)
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::OK.into_response()))
}

async fn handle_delete_bucket(
    svc: &PlatformService,
    caller: &Caller,
    bucket: &str,
    resource: &str,
) -> Result<Response, S3Error> {
    let _meta = require_bucket_scope(svc, caller, bucket, ScopeAction::Write, resource).await?;
    let existing = svc
        .objects
        .list(bucket, None, 1)
        .await
        .map_err(|e| S3Error::from_ferro(e, resource, true))?;
    if !existing.is_empty() {
        return Err(S3Error::new(
            StatusCode::CONFLICT,
            "BucketNotEmpty",
            "The bucket you tried to delete is not empty.",
            resource,
        ));
    }
    svc.delete_bucket(caller, bucket)
        .await
        .map_err(|e| S3Error::from_ferro(e, resource, true))?;
    cleanup_bucket_multipart_uploads(svc, bucket).await;
    Ok(Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::NO_CONTENT.into_response()))
}

#[allow(clippy::too_many_arguments)]
async fn handle_put_object(
    svc: &PlatformService,
    caller: &Caller,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
    expected_payload_sha256: Option<String>,
    body: Body,
    resource: &str,
) -> Result<Response, S3Error> {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            mime_guess::from_path(key)
                .first_or_octet_stream()
                .essence_str()
                .to_string()
        });

    let raw_stream: ByteStream = Box::pin(futures_util::TryStreamExt::map_err(
        body.into_data_stream(),
        |e| std::io::Error::other(e.to_string()),
    ));
    let verified_stream = sha256_verifying_stream(raw_stream, expected_payload_sha256);

    let meta = svc
        .put_object_stream(
            &BlobAuth::Caller(caller),
            bucket,
            key,
            verified_stream,
            &content_type,
            None,
        )
        .await
        .map_err(|err| {
            let msg = err.to_string();
            if msg.contains("x-amz-content-sha256 mismatch") {
                S3Error::new(
                    StatusCode::BAD_REQUEST,
                    "XAmzContentSHA256Mismatch",
                    "The provided 'x-amz-content-sha256' header does not match what was computed.",
                    resource,
                )
            } else {
                S3Error::from_ferro(err, resource, false)
            }
        })?;

    let etag = format!("\"{}\"", meta.sha256);
    let mut builder = Response::builder().status(StatusCode::OK);
    if let Ok(hv) = HeaderValue::from_str(&etag) {
        builder = builder.header(header::ETAG, hv);
    }
    Ok(builder
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::OK.into_response()))
}

async fn handle_get_object(
    svc: &PlatformService,
    caller: Option<&Caller>,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
    resource: &str,
) -> Result<Response, S3Error> {
    let auth = match caller {
        Some(c) => BlobAuth::Caller(c),
        None => BlobAuth::Anonymous,
    };
    let head_meta = svc
        .head_object(&auth, bucket, key)
        .await
        .map_err(|e| S3Error::from_ferro(e, resource, false))?
        .ok_or_else(|| {
            S3Error::new(
                StatusCode::NOT_FOUND,
                "NoSuchKey",
                "The specified key does not exist.",
                resource,
            )
        })?;

    let etag = format!("\"{}\"", head_meta.sha256);
    if let Some(im) = headers.get(header::IF_MATCH).and_then(|v| v.to_str().ok()) {
        if !etag_matches(im, &etag) {
            return Err(S3Error::new(
                StatusCode::PRECONDITION_FAILED,
                "PreconditionFailed",
                "At least one pre-condition you specified did not hold.",
                resource,
            ));
        }
    }
    if let Some(inm) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
    {
        if etag_matches(inm, &etag) {
            let mut builder = Response::builder().status(StatusCode::NOT_MODIFIED);
            if let Ok(hv) = HeaderValue::from_str(&etag) {
                builder = builder.header(header::ETAG, hv);
            }
            return Ok(builder
                .body(Body::empty())
                .unwrap_or_else(|_| StatusCode::NOT_MODIFIED.into_response()));
        }
    }

    let range: Option<ByteRange> = match headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        Some(raw) => match parse_byte_range(raw, head_meta.size) {
            Some(r) => Some(r),
            None => {
                return Err(S3Error::new(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    "InvalidRange",
                    "The requested range is not satisfiable",
                    resource,
                ));
            }
        },
        None => None,
    };

    let (meta, stream, len, span) = svc
        .get_object_stream(&auth, bucket, key, range)
        .await
        .map_err(|e| S3Error::from_ferro(e, resource, false))?
        .ok_or_else(|| {
            S3Error::new(
                StatusCode::NOT_FOUND,
                "NoSuchKey",
                "The specified key does not exist.",
                resource,
            )
        })?;

    let ct = HeaderValue::from_str(meta.content_type.trim())
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    let mut builder = Response::builder()
        .status(if span.is_some() {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        })
        .header(header::CONTENT_TYPE, ct)
        .header(header::CONTENT_LENGTH, len.to_string())
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::LAST_MODIFIED, format_http_date(meta.updated_at));
    if let Ok(hv) = HeaderValue::from_str(&etag) {
        builder = builder.header(header::ETAG, hv);
    }
    if let Some((start, end)) = span {
        builder = builder.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{}", meta.size),
        );
    }
    Ok(builder
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()))
}

async fn handle_head_object(
    svc: &PlatformService,
    caller: Option<&Caller>,
    bucket: &str,
    key: &str,
    resource: &str,
) -> Result<Response, S3Error> {
    let auth = match caller {
        Some(c) => BlobAuth::Caller(c),
        None => BlobAuth::Anonymous,
    };
    let meta = svc
        .head_object(&auth, bucket, key)
        .await
        .map_err(|e| S3Error::from_ferro(e, resource, false))?
        .ok_or_else(|| {
            S3Error::new(
                StatusCode::NOT_FOUND,
                "NoSuchKey",
                "The specified key does not exist.",
                resource,
            )
        })?;

    let ct = HeaderValue::from_str(meta.content_type.trim())
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, ct)
        .header(header::CONTENT_LENGTH, meta.size.to_string())
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::LAST_MODIFIED, format_http_date(meta.updated_at));
    if let Ok(hv) = HeaderValue::from_str(&format!("\"{}\"", meta.sha256)) {
        builder = builder.header(header::ETAG, hv);
    }
    Ok(builder
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::OK.into_response()))
}

async fn handle_delete_object(
    svc: &PlatformService,
    caller: &Caller,
    bucket: &str,
    key: &str,
    resource: &str,
) -> Result<Response, S3Error> {
    let _ = svc
        .delete_object(&BlobAuth::Caller(caller), bucket, key)
        .await
        .map_err(|e| S3Error::from_ferro(e, resource, false))?;
    Ok(Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::NO_CONTENT.into_response()))
}

#[derive(Debug, Serialize, Deserialize)]
struct ListV2Continuation {
    last_key: String,
    #[serde(default)]
    skip_cp: Option<String>,
}

fn encode_continuation_token(tok: &ListV2Continuation) -> String {
    let json = serde_json::to_vec(tok).unwrap_or_default();
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json)
}

fn decode_continuation_token(raw: &str) -> Result<ListV2Continuation, S3Error> {
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(raw.trim())
        .map_err(|_| {
            S3Error::new(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "invalid continuation-token",
                "/",
            )
        })?;
    serde_json::from_slice(&bytes).map_err(|_| {
        S3Error::new(
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            "invalid continuation-token",
            "/",
        )
    })
}

async fn handle_list_objects_v2(
    svc: &PlatformService,
    caller: &Caller,
    bucket: &str,
    query: &BTreeMap<String, String>,
    resource: &str,
) -> Result<Response, S3Error> {
    let _meta = require_bucket_scope(svc, caller, bucket, ScopeAction::Read, resource).await?;

    if let Some(lt) = query.get("list-type") {
        if lt != "2" {
            return Err(S3Error::new(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "only list-type=2 is supported",
                resource,
            ));
        }
    }

    let prefix = query.get("prefix").map(String::as_str).unwrap_or("");
    let delimiter = query
        .get("delimiter")
        .map(String::as_str)
        .filter(|d| !d.is_empty());
    let continuation_token_raw = query
        .get("continuation-token")
        .map(String::as_str)
        .filter(|s| !s.is_empty());
    let start_after = query
        .get("start-after")
        .map(String::as_str)
        .filter(|s| !s.is_empty());
    let max_keys: usize = match query.get("max-keys") {
        Some(raw) => {
            let parsed = raw.trim().parse::<usize>().map_err(|_| {
                S3Error::new(
                    StatusCode::BAD_REQUEST,
                    "InvalidArgument",
                    "invalid max-keys",
                    resource,
                )
            })?;
            parsed.min(1000)
        }
        None => 1000,
    };
    let encoding_url = query
        .get("encoding-type")
        .is_some_and(|e| e.eq_ignore_ascii_case("url"));

    let (mut db_cursor, mut active_skip_cp) = if let Some(tok_str) = continuation_token_raw {
        let tok = decode_continuation_token(tok_str)?;
        (Some(tok.last_key), tok.skip_cp)
    } else {
        (start_after.map(str::to_string), None)
    };

    let mut contents: Vec<ObjectMeta> = Vec::new();
    let mut common_prefixes: Vec<String> = Vec::new();
    let mut seen_cps: BTreeSet<String> = BTreeSet::new();
    let mut is_truncated = false;
    let mut next_token: Option<String> = None;

    if max_keys > 0 {
        let mut last_emitted_key: Option<String> = None;
        let mut last_emitted_cp: Option<String> = None;

        'outer: loop {
            let (page, next_page_cursor) = svc
                .list_objects_page(
                    &BlobAuth::Caller(caller),
                    bucket,
                    (!prefix.is_empty()).then_some(prefix),
                    db_cursor.as_deref(),
                    1000,
                )
                .await
                .map_err(|e| S3Error::from_ferro(e, resource, false))?;

            for obj in page {
                if let Some(ref skip) = active_skip_cp {
                    if obj.key.starts_with(skip.as_str()) {
                        continue;
                    }
                    active_skip_cp = None;
                }

                let rel = obj.key.strip_prefix(prefix).unwrap_or(&obj.key);
                if let Some(delim) = delimiter {
                    if let Some(idx) = rel.find(delim) {
                        let cp = format!("{prefix}{}", &rel[..idx + delim.len()]);
                        if seen_cps.contains(&cp) {
                            last_emitted_key = Some(obj.key);
                            continue;
                        }
                        if contents.len() + common_prefixes.len() >= max_keys {
                            is_truncated = true;
                            if let Some(lk) = last_emitted_key {
                                next_token = Some(encode_continuation_token(&ListV2Continuation {
                                    last_key: lk,
                                    skip_cp: last_emitted_cp,
                                }));
                            }
                            break 'outer;
                        }
                        seen_cps.insert(cp.clone());
                        common_prefixes.push(cp.clone());
                        last_emitted_key = Some(obj.key);
                        last_emitted_cp = Some(cp);
                        continue;
                    }
                }

                if contents.len() + common_prefixes.len() >= max_keys {
                    is_truncated = true;
                    if let Some(lk) = last_emitted_key {
                        next_token = Some(encode_continuation_token(&ListV2Continuation {
                            last_key: lk,
                            skip_cp: last_emitted_cp,
                        }));
                    }
                    break 'outer;
                }
                last_emitted_key = Some(obj.key.clone());
                last_emitted_cp = None;
                contents.push(obj);
            }

            if next_page_cursor.is_none() {
                break;
            }
            db_cursor = next_page_cursor;
        }
    }

    let key_count = contents.len() + common_prefixes.len();
    let enc_str = |s: &str| -> String {
        if encoding_url {
            aws_uri_encode(s, false)
        } else {
            s.to_string()
        }
    };

    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n",
    );
    xml.push_str(&format!("  <Name>{}</Name>\n", xml_escape(bucket)));
    xml.push_str(&format!(
        "  <Prefix>{}</Prefix>\n",
        xml_escape(&enc_str(prefix))
    ));
    if let Some(delim) = delimiter {
        xml.push_str(&format!(
            "  <Delimiter>{}</Delimiter>\n",
            xml_escape(&enc_str(delim))
        ));
    }
    if encoding_url {
        xml.push_str("  <EncodingType>url</EncodingType>\n");
    }
    if let Some(ct) = continuation_token_raw {
        xml.push_str(&format!(
            "  <ContinuationToken>{}</ContinuationToken>\n",
            xml_escape(ct)
        ));
    }
    if let Some(sa) = start_after {
        if continuation_token_raw.is_none() {
            xml.push_str(&format!(
                "  <StartAfter>{}</StartAfter>\n",
                xml_escape(&enc_str(sa))
            ));
        }
    }
    xml.push_str(&format!("  <KeyCount>{key_count}</KeyCount>\n"));
    xml.push_str(&format!("  <MaxKeys>{max_keys}</MaxKeys>\n"));
    xml.push_str(&format!("  <IsTruncated>{is_truncated}</IsTruncated>\n"));
    if let Some(nt) = next_token {
        xml.push_str(&format!(
            "  <NextContinuationToken>{}</NextContinuationToken>\n",
            xml_escape(&nt)
        ));
    }

    for obj in contents {
        xml.push_str(&format!(
            "  <Contents>\n    <Key>{}</Key>\n    <LastModified>{}</LastModified>\n    <ETag>\"{}\"</ETag>\n    <Size>{}</Size>\n    <StorageClass>STANDARD</StorageClass>\n  </Contents>\n",
            xml_escape(&enc_str(&obj.key)),
            format_iso8601_millis(obj.updated_at),
            xml_escape(&obj.sha256),
            obj.size,
        ));
    }
    for cp in common_prefixes {
        xml.push_str(&format!(
            "  <CommonPrefixes>\n    <Prefix>{}</Prefix>\n  </CommonPrefixes>\n",
            xml_escape(&enc_str(&cp)),
        ));
    }
    xml.push_str("</ListBucketResult>");
    Ok(xml_ok_response(xml))
}

async fn read_xml_body(body: Body, resource: &str) -> Result<String, S3Error> {
    let collected = tokio::time::timeout(
        Duration::from_secs(30),
        Limited::new(body, MAX_XML_BODY_BYTES).collect(),
    )
    .await
    .map_err(|_| {
        S3Error::new(
            StatusCode::REQUEST_TIMEOUT,
            "RequestTimeout",
            "timed out reading XML request body",
            resource,
        )
    })?
    .map_err(|e| {
        if e.is::<LengthLimitError>() {
            S3Error::new(
                StatusCode::BAD_REQUEST,
                "MalformedXML",
                "XML body exceeds maximum size",
                resource,
            )
        } else {
            S3Error::new(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "failed to read request body",
                resource,
            )
        }
    })?;
    String::from_utf8(collected.to_bytes().to_vec()).map_err(|_| {
        S3Error::new(
            StatusCode::BAD_REQUEST,
            "MalformedXML",
            "XML request body must be valid UTF-8",
            resource,
        )
    })
}

fn strip_xml_prolog_and_comments(raw: &str) -> String {
    let mut s = raw.trim().trim_start_matches('\u{feff}').to_string();
    loop {
        let trimmed = s.trim_start();
        if let Some(after_decl) = trimmed.strip_prefix("<?") {
            if let Some(end) = after_decl.find("?>") {
                s = after_decl[end + 2..].to_string();
                continue;
            }
        }
        break;
    }
    let mut no_comments = String::with_capacity(s.len());
    let mut rest = s.as_str();
    while let Some(start) = rest.find("<!--") {
        no_comments.push_str(&rest[..start]);
        if let Some(end) = rest[start + 4..].find("-->") {
            rest = &rest[start + 4 + end + 3..];
        } else {
            break;
        }
    }
    no_comments.push_str(rest);
    no_comments
}

/// Extract inner XML slice for a single root tag (ignoring attributes like `xmlns`).
fn extract_root_tag_inner<'a>(xml: &'a str, root: &str) -> Result<&'a str, &'static str> {
    let trimmed = xml.trim();
    let open_prefix = format!("<{root}");
    let after_prefix = trimmed
        .strip_prefix(&open_prefix)
        .ok_or("missing expected root element")?;
    let next_ch = after_prefix.chars().next().ok_or("malformed root tag")?;
    if !matches!(next_ch, '>' | ' ' | '\t' | '\r' | '\n') {
        return Err("unexpected root element");
    }
    let gt = after_prefix.find('>').ok_or("unclosed root start tag")?;
    let body_and_tail = &after_prefix[gt + 1..];
    let close_tag = format!("</{root}>");
    let end_idx = body_and_tail
        .rfind(&close_tag)
        .ok_or("missing root closing tag")?;
    if !body_and_tail[end_idx + close_tag.len()..].trim().is_empty() {
        return Err("trailing content after root closing tag");
    }
    Ok(&body_and_tail[..end_idx])
}

/// Extract all `<tag>...</tag>` blocks sequentially from `src`.
fn extract_tag_blocks<'a>(mut src: &'a str, tag: &str) -> Result<Vec<&'a str>, &'static str> {
    let mut out = Vec::new();
    let open_prefix = format!("<{tag}");
    let close_tag = format!("</{tag}>");
    while let Some(pos) = src.find(&open_prefix) {
        let after = &src[pos + open_prefix.len()..];
        let next_ch = after.chars().next().ok_or("malformed tag")?;
        if !matches!(next_ch, '>' | ' ' | '\t' | '\r' | '\n' | '/') {
            src = after;
            continue;
        }
        let gt = after.find('>').ok_or("unclosed start tag")?;
        if after[..gt].trim_end().ends_with('/') {
            out.push("");
            src = &after[gt + 1..];
            continue;
        }
        let content_start = &after[gt + 1..];
        let close_pos = content_start
            .find(&close_tag)
            .ok_or("missing closing tag")?;
        out.push(&content_start[..close_pos]);
        src = &content_start[close_pos + close_tag.len()..];
    }
    Ok(out)
}

fn extract_first_tag_text(src: &str, tag: &str) -> Result<Option<String>, &'static str> {
    let blocks = extract_tag_blocks(src, tag)?;
    match blocks.first() {
        Some(inner) => Ok(Some(xml_unescape(inner.trim())?)),
        None => Ok(None),
    }
}

fn parse_delete_objects_xml(raw: &str) -> Result<(bool, Vec<String>), &'static str> {
    let cleaned = strip_xml_prolog_and_comments(raw);
    let inner = extract_root_tag_inner(&cleaned, "Delete")?;
    let quiet =
        extract_first_tag_text(inner, "Quiet")?.is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let object_blocks = extract_tag_blocks(inner, "Object")?;
    if object_blocks.is_empty() || object_blocks.len() > 1000 {
        return Err("Delete must contain between 1 and 1000 Object elements");
    }
    let mut keys = Vec::with_capacity(object_blocks.len());
    for block in object_blocks {
        let key = extract_first_tag_text(block, "Key")?.ok_or("Object missing Key element")?;
        if key.is_empty() {
            return Err("Object Key cannot be empty");
        }
        keys.push(key);
    }
    Ok((quiet, keys))
}

fn parse_complete_multipart_xml(raw: &str) -> Result<Vec<(u32, String)>, &'static str> {
    let cleaned = strip_xml_prolog_and_comments(raw);
    let inner = extract_root_tag_inner(&cleaned, "CompleteMultipartUpload")?;
    let part_blocks = extract_tag_blocks(inner, "Part")?;
    if part_blocks.is_empty() {
        return Err("CompleteMultipartUpload must contain at least one Part");
    }
    let mut parts = Vec::with_capacity(part_blocks.len());
    for block in part_blocks {
        let pn_raw =
            extract_first_tag_text(block, "PartNumber")?.ok_or("Part missing PartNumber")?;
        let pn = pn_raw
            .trim()
            .parse::<u32>()
            .map_err(|_| "invalid PartNumber")?;
        let etag = extract_first_tag_text(block, "ETag")?.ok_or("Part missing ETag")?;
        parts.push((pn, etag.trim().trim_matches('"').to_string()));
    }
    Ok(parts)
}

async fn handle_delete_objects(
    svc: &PlatformService,
    caller: &Caller,
    bucket: &str,
    body: Body,
    resource: &str,
) -> Result<Response, S3Error> {
    let _meta = require_bucket_scope(svc, caller, bucket, ScopeAction::Write, resource).await?;
    let xml_str = read_xml_body(body, resource).await?;
    let (quiet, keys) = parse_delete_objects_xml(&xml_str).map_err(|msg| {
        S3Error::new(
            StatusCode::BAD_REQUEST,
            "MalformedXML",
            format!("The XML you provided was not well-formed or did not validate against our published schema: {msg}"),
            resource,
        )
    })?;

    let mut deleted_keys = Vec::new();
    let mut errors: Vec<(String, String)> = Vec::new();

    for key in keys {
        match svc
            .delete_object(&BlobAuth::Caller(caller), bucket, &key)
            .await
        {
            Ok(_) => {
                if !quiet {
                    deleted_keys.push(key);
                }
            }
            Err(err) => {
                errors.push((key, err.to_string()));
            }
        }
    }

    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n",
    );
    for key in deleted_keys {
        xml.push_str(&format!(
            "  <Deleted>\n    <Key>{}</Key>\n  </Deleted>\n",
            xml_escape(&key)
        ));
    }
    for (key, msg) in errors {
        xml.push_str(&format!(
            "  <Error>\n    <Key>{}</Key>\n    <Code>InternalError</Code>\n    <Message>{}</Message>\n  </Error>\n",
            xml_escape(&key),
            xml_escape(&msg)
        ));
    }
    xml.push_str("</DeleteResult>");
    Ok(xml_ok_response(xml))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MultipartUploadMeta {
    upload_id: String,
    bucket: String,
    key: String,
    content_type: String,
    created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MultipartPartMeta {
    part_number: u32,
    etag: String,
    size: u64,
}

fn multipart_root(svc: &PlatformService) -> PathBuf {
    svc.config.blobs_dir().join("_multipart")
}

fn validate_upload_id<'a>(upload_id: &'a str, resource: &str) -> Result<&'a str, S3Error> {
    let trimmed = upload_id.trim();
    if trimmed.is_empty()
        || trimmed.len() > 64
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(S3Error::new(
            StatusCode::NOT_FOUND,
            "NoSuchUpload",
            "The specified upload does not exist.",
            resource,
        ));
    }
    Ok(trimmed)
}

fn upload_dir(svc: &PlatformService, upload_id: &str) -> PathBuf {
    multipart_root(svc).join(upload_id)
}

async fn load_multipart_meta(
    svc: &PlatformService,
    upload_id: &str,
    bucket: &str,
    key: &str,
    resource: &str,
) -> Result<(PathBuf, MultipartUploadMeta), S3Error> {
    let clean_id = validate_upload_id(upload_id, resource)?;
    let dir = upload_dir(svc, clean_id);
    let meta_path = dir.join("meta.json");
    let raw = tokio::fs::read(&meta_path).await.map_err(|_| {
        S3Error::new(
            StatusCode::NOT_FOUND,
            "NoSuchUpload",
            "The specified upload does not exist.",
            resource,
        )
    })?;
    let meta: MultipartUploadMeta = serde_json::from_slice(&raw).map_err(|_| {
        S3Error::new(
            StatusCode::NOT_FOUND,
            "NoSuchUpload",
            "corrupt multipart upload metadata",
            resource,
        )
    })?;
    if meta.bucket != bucket || meta.key != key {
        return Err(S3Error::new(
            StatusCode::NOT_FOUND,
            "NoSuchUpload",
            "The specified upload does not exist for this bucket/key.",
            resource,
        ));
    }
    Ok((dir, meta))
}

async fn cleanup_bucket_multipart_uploads(svc: &PlatformService, bucket: &str) {
    let root = multipart_root(svc);
    let Ok(mut rd) = tokio::fs::read_dir(&root).await else {
        return;
    };
    while let Ok(Some(entry)) = rd.next_entry().await {
        let meta_path = entry.path().join("meta.json");
        if let Ok(raw) = tokio::fs::read(&meta_path).await {
            if let Ok(meta) = serde_json::from_slice::<MultipartUploadMeta>(&raw) {
                if meta.bucket == bucket {
                    let _ = tokio::fs::remove_dir_all(entry.path()).await;
                }
            }
        }
    }
}

async fn handle_create_multipart_upload(
    svc: &PlatformService,
    caller: &Caller,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
    resource: &str,
) -> Result<Response, S3Error> {
    let b_meta = require_bucket_scope(svc, caller, bucket, ScopeAction::Write, resource).await?;
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            mime_guess::from_path(key)
                .first_or_octet_stream()
                .essence_str()
                .to_string()
        });

    if let Some(ref allowed) = b_meta.allowed_content_types {
        let actual_essence = content_type
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let ok = allowed
            .split(',')
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .any(|pat| {
                if pat == "*/*" || pat == "*" {
                    true
                } else if let Some(pfx) = pat.strip_suffix("/*") {
                    actual_essence.starts_with(&format!("{pfx}/"))
                } else {
                    actual_essence == pat
                }
            });
        if !ok {
            return Err(S3Error::new(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                format!("content-type '{content_type}' is not allowed in bucket '{bucket}'"),
                resource,
            ));
        }
    }

    let upload_id = Uuid::new_v4().simple().to_string();
    let dir = upload_dir(svc, &upload_id);
    tokio::fs::create_dir_all(&dir).await.map_err(|e| {
        S3Error::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            format!("failed to create multipart upload dir: {e}"),
            resource,
        )
    })?;

    let meta = MultipartUploadMeta {
        upload_id: upload_id.clone(),
        bucket: bucket.to_string(),
        key: key.to_string(),
        content_type,
        created_at: Utc::now().timestamp(),
    };
    let meta_bytes = serde_json::to_vec(&meta).map_err(|e| {
        S3Error::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            e.to_string(),
            resource,
        )
    })?;
    tokio::fs::write(dir.join("meta.json"), &meta_bytes)
        .await
        .map_err(|e| {
            S3Error::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalError",
                format!("failed to persist multipart metadata: {e}"),
                resource,
            )
        })?;

    let xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<InitiateMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  <Bucket>{}</Bucket>\n  <Key>{}</Key>\n  <UploadId>{}</UploadId>\n</InitiateMultipartUploadResult>",
        xml_escape(bucket),
        xml_escape(key),
        xml_escape(&upload_id),
    );
    Ok(xml_ok_response(xml))
}

#[allow(clippy::too_many_arguments)]
async fn handle_upload_part(
    svc: &PlatformService,
    caller: &Caller,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: u32,
    expected_payload_sha256: Option<String>,
    body: Body,
    resource: &str,
) -> Result<Response, S3Error> {
    if !(1..=10_000).contains(&part_number) {
        return Err(S3Error::new(
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            "partNumber must be between 1 and 10000",
            resource,
        ));
    }
    let b_meta = require_bucket_scope(svc, caller, bucket, ScopeAction::Write, resource).await?;
    let (dir, _meta) = load_multipart_meta(svc, upload_id, bucket, key, resource).await?;

    let tmp_path = dir.join(format!(
        "part_{part_number:05}.tmp.{}",
        Uuid::new_v4().simple()
    ));
    let bin_path = dir.join(format!("part_{part_number:05}.bin"));
    let part_meta_path = dir.join(format!("part_{part_number:05}.json"));

    let mut file = tokio::fs::File::create(&tmp_path).await.map_err(|e| {
        S3Error::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            format!("failed to create part temp file: {e}"),
            resource,
        )
    })?;

    let max_bytes = b_meta
        .max_object_size_mb
        .filter(|m| *m > 0)
        .map(|m| (m as u64).saturating_mul(1024 * 1024));

    let mut stream = body.into_data_stream();
    let mut hasher = Sha256::new();
    let mut size = 0u64;

    use futures_util::StreamExt;
    let write_res: Result<(), S3Error> = async {
        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res.map_err(|e| {
                S3Error::new(
                    StatusCode::BAD_REQUEST,
                    "InvalidRequest",
                    format!("failed reading part stream: {e}"),
                    resource,
                )
            })?;
            size = size.saturating_add(chunk.len() as u64);
            if let Some(limit) = max_bytes {
                if size > limit {
                    return Err(S3Error::new(
                        StatusCode::BAD_REQUEST,
                        "EntityTooLarge",
                        "part exceeds bucket max_object_size_mb",
                        resource,
                    ));
                }
            }
            hasher.update(&chunk);
            file.write_all(&chunk).await.map_err(|e| {
                S3Error::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalError",
                    format!("failed writing part data: {e}"),
                    resource,
                )
            })?;
        }
        file.flush().await.map_err(|e| {
            S3Error::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalError",
                format!("failed flushing part: {e}"),
                resource,
            )
        })?;
        file.sync_data().await.map_err(|e| {
            S3Error::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalError",
                format!("failed syncing part: {e}"),
                resource,
            )
        })?;
        Ok(())
    }
    .await;

    if let Err(err) = write_res {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(err);
    }
    drop(file);

    let sha_hex = hex::encode(hasher.finalize());
    if let Some(expected) = expected_payload_sha256 {
        if sha_hex != expected {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(S3Error::new(
                StatusCode::BAD_REQUEST,
                "XAmzContentSHA256Mismatch",
                "The provided 'x-amz-content-sha256' header does not match what was computed.",
                resource,
            ));
        }
    }

    if let Err(e) = tokio::fs::rename(&tmp_path, &bin_path).await {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(S3Error::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            format!("failed finalizing part file: {e}"),
            resource,
        ));
    }

    let part_meta = MultipartPartMeta {
        part_number,
        etag: sha_hex.clone(),
        size,
    };
    let meta_bytes = serde_json::to_vec(&part_meta).map_err(|e| {
        S3Error::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            e.to_string(),
            resource,
        )
    })?;
    tokio::fs::write(&part_meta_path, &meta_bytes)
        .await
        .map_err(|e| {
            S3Error::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalError",
                format!("failed writing part metadata: {e}"),
                resource,
            )
        })?;

    let mut builder = Response::builder().status(StatusCode::OK);
    if let Ok(hv) = HeaderValue::from_str(&format!("\"{sha_hex}\"")) {
        builder = builder.header(header::ETAG, hv);
    }
    Ok(builder
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::OK.into_response()))
}

fn concat_part_files_stream(part_paths: Vec<PathBuf>) -> ByteStream {
    use futures_util::StreamExt;
    enum State {
        NextFile(std::vec::IntoIter<PathBuf>),
        Reading(ReaderStream<tokio::fs::File>, std::vec::IntoIter<PathBuf>),
        Done,
    }
    Box::pin(futures_util::stream::unfold(
        State::NextFile(part_paths.into_iter()),
        |state| async move {
            let mut cur = state;
            loop {
                match cur {
                    State::Done => return None,
                    State::NextFile(mut iter) => match iter.next() {
                        Some(path) => match tokio::fs::File::open(&path).await {
                            Ok(file) => {
                                let rs = ReaderStream::with_capacity(file, MULTIPART_CHUNK_SIZE);
                                cur = State::Reading(rs, iter);
                            }
                            Err(e) => return Some((Err(e), State::Done)),
                        },
                        None => return None,
                    },
                    State::Reading(mut rs, iter) => match rs.next().await {
                        Some(Ok(bytes)) => {
                            return Some((Ok(bytes), State::Reading(rs, iter)));
                        }
                        Some(Err(e)) => {
                            return Some((Err(e), State::Done));
                        }
                        None => {
                            cur = State::NextFile(iter);
                        }
                    },
                }
            }
        },
    ))
}

async fn handle_complete_multipart_upload(
    svc: &PlatformService,
    caller: &Caller,
    bucket: &str,
    key: &str,
    upload_id: &str,
    body: Body,
    resource: &str,
) -> Result<Response, S3Error> {
    let _b_meta = require_bucket_scope(svc, caller, bucket, ScopeAction::Write, resource).await?;
    let (dir, meta) = load_multipart_meta(svc, upload_id, bucket, key, resource).await?;

    let xml_str = read_xml_body(body, resource).await?;
    let req_parts = parse_complete_multipart_xml(&xml_str).map_err(|msg| {
        S3Error::new(
            StatusCode::BAD_REQUEST,
            "MalformedXML",
            format!("invalid CompleteMultipartUpload XML: {msg}"),
            resource,
        )
    })?;

    let mut prev_part_num = 0u32;
    let mut part_paths = Vec::with_capacity(req_parts.len());

    for (part_number, expected_etag) in req_parts {
        if part_number <= prev_part_num {
            return Err(S3Error::new(
                StatusCode::BAD_REQUEST,
                "InvalidPartOrder",
                "The list of parts was not in ascending order. Parts list must be specified in order by part number.",
                resource,
            ));
        }
        prev_part_num = part_number;

        let part_meta_path = dir.join(format!("part_{part_number:05}.json"));
        let part_bin_path = dir.join(format!("part_{part_number:05}.bin"));
        let raw_meta = tokio::fs::read(&part_meta_path).await.map_err(|_| {
            S3Error::new(
                StatusCode::BAD_REQUEST,
                "InvalidPart",
                format!(
                    "One or more of the specified parts could not be found (part {part_number})."
                ),
                resource,
            )
        })?;
        let part_meta: MultipartPartMeta = serde_json::from_slice(&raw_meta).map_err(|_| {
            S3Error::new(
                StatusCode::BAD_REQUEST,
                "InvalidPart",
                format!("corrupt part metadata for part {part_number}"),
                resource,
            )
        })?;
        if part_meta.etag != expected_etag || tokio::fs::metadata(&part_bin_path).await.is_err() {
            return Err(S3Error::new(
                StatusCode::BAD_REQUEST,
                "InvalidPart",
                format!("part {part_number} entity tag did not match"),
                resource,
            ));
        }
        part_paths.push(part_bin_path);
    }

    let combined_stream = concat_part_files_stream(part_paths);
    let obj_meta = svc
        .put_object_stream(
            &BlobAuth::Caller(caller),
            bucket,
            key,
            combined_stream,
            &meta.content_type,
            None,
        )
        .await
        .map_err(|e| S3Error::from_ferro(e, resource, false))?;

    let _ = tokio::fs::remove_dir_all(&dir).await;

    let xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  <Location>/{}/{}</Location>\n  <Bucket>{}</Bucket>\n  <Key>{}</Key>\n  <ETag>\"{}\"</ETag>\n</CompleteMultipartUploadResult>",
        xml_escape(bucket),
        xml_escape(key),
        xml_escape(bucket),
        xml_escape(key),
        xml_escape(&obj_meta.sha256),
    );
    let mut resp = xml_ok_response(xml);
    if let Ok(hv) = HeaderValue::from_str(&format!("\"{}\"", obj_meta.sha256)) {
        resp.headers_mut().insert(header::ETAG, hv);
    }
    Ok(resp)
}

async fn handle_abort_multipart_upload(
    svc: &PlatformService,
    caller: &Caller,
    bucket: &str,
    key: &str,
    upload_id: &str,
    resource: &str,
) -> Result<Response, S3Error> {
    let _b_meta = require_bucket_scope(svc, caller, bucket, ScopeAction::Write, resource).await?;
    let (dir, _meta) = load_multipart_meta(svc, upload_id, bucket, key, resource).await?;
    tokio::fs::remove_dir_all(&dir).await.map_err(|e| {
        S3Error::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            format!("failed to remove multipart upload dir: {e}"),
            resource,
        )
    })?;
    Ok(Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::NO_CONTENT.into_response()))
}

async fn handle_list_parts(
    svc: &PlatformService,
    caller: &Caller,
    bucket: &str,
    key: &str,
    upload_id: &str,
    resource: &str,
) -> Result<Response, S3Error> {
    let _b_meta = require_bucket_scope(svc, caller, bucket, ScopeAction::Read, resource).await?;
    let (dir, _meta) = load_multipart_meta(svc, upload_id, bucket, key, resource).await?;

    let mut parts = Vec::new();
    if let Ok(mut rd) = tokio::fs::read_dir(&dir).await {
        while let Ok(Some(entry)) = rd.next_entry().await {
            let fname = entry.file_name().to_string_lossy().to_string();
            if fname.starts_with("part_") && fname.ends_with(".json") {
                if let Ok(raw) = tokio::fs::read(entry.path()).await {
                    if let Ok(pm) = serde_json::from_slice::<MultipartPartMeta>(&raw) {
                        parts.push(pm);
                    }
                }
            }
        }
    }
    parts.sort_by_key(|p| p.part_number);

    let mut xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListPartsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  <Bucket>{}</Bucket>\n  <Key>{}</Key>\n  <UploadId>{}</UploadId>\n  <IsTruncated>false</IsTruncated>\n",
        xml_escape(bucket),
        xml_escape(key),
        xml_escape(upload_id),
    );
    for p in parts {
        xml.push_str(&format!(
            "  <Part>\n    <PartNumber>{}</PartNumber>\n    <ETag>\"{}\"</ETag>\n    <Size>{}</Size>\n  </Part>\n",
            p.part_number,
            xml_escape(&p.etag),
            p.size,
        ));
    }
    xml.push_str("</ListPartsResult>");
    Ok(xml_ok_response(xml))
}

async fn handle_list_multipart_uploads(
    svc: &PlatformService,
    caller: &Caller,
    bucket: &str,
    resource: &str,
) -> Result<Response, S3Error> {
    let _b_meta = require_bucket_scope(svc, caller, bucket, ScopeAction::Read, resource).await?;
    let root = multipart_root(svc);
    let mut uploads = Vec::new();
    if let Ok(mut rd) = tokio::fs::read_dir(&root).await {
        while let Ok(Some(entry)) = rd.next_entry().await {
            let meta_path = entry.path().join("meta.json");
            if let Ok(raw) = tokio::fs::read(&meta_path).await {
                if let Ok(meta) = serde_json::from_slice::<MultipartUploadMeta>(&raw) {
                    if meta.bucket == bucket {
                        uploads.push(meta);
                    }
                }
            }
        }
    }
    uploads.sort_by(|a, b| {
        a.key
            .cmp(&b.key)
            .then_with(|| a.created_at.cmp(&b.created_at))
    });

    let mut xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListMultipartUploadsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  <Bucket>{}</Bucket>\n  <IsTruncated>false</IsTruncated>\n",
        xml_escape(bucket),
    );
    for u in uploads {
        xml.push_str(&format!(
            "  <Upload>\n    <Key>{}</Key>\n    <UploadId>{}</UploadId>\n    <Initiated>{}</Initiated>\n  </Upload>\n",
            xml_escape(&u.key),
            xml_escape(&u.upload_id),
            format_iso8601_millis(u.created_at),
        ));
    }
    xml.push_str("</ListMultipartUploadsResult>");
    Ok(xml_ok_response(xml))
}

/// Remove unused import warning when `Path` isn't referenced directly.
#[allow(dead_code)]
fn _touch_path(_p: &Path) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xml_parsers_handle_namespaces_entities_and_reject_malformed() {
        let del_xml = r#"<?xml version="1.0" encoding="UTF-8"?>
        <Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
            <Quiet>true</Quiet>
            <Object><Key>dir/a&amp;b.txt</Key></Object>
            <Object><Key>dir/c.txt</Key></Object>
        </Delete>"#;
        let (quiet, keys) = parse_delete_objects_xml(del_xml).unwrap();
        assert!(quiet);
        assert_eq!(keys, vec!["dir/a&b.txt", "dir/c.txt"]);

        assert!(parse_delete_objects_xml("<Delete></Delete>").is_err());
        assert!(parse_delete_objects_xml("<Delete><Object><Key>x</Key>").is_err());

        let cmp_xml = r#"<CompleteMultipartUpload>
            <Part><PartNumber>1</PartNumber><ETag>"abc123"</ETag></Part>
            <Part><PartNumber>2</PartNumber><ETag>def456</ETag></Part>
        </CompleteMultipartUpload>"#;
        let parts = parse_complete_multipart_xml(cmp_xml).unwrap();
        assert_eq!(parts, vec![(1, "abc123".into()), (2, "def456".into())]);
    }
}
