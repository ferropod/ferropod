use std::net::{IpAddr, SocketAddr};

use axum::{
    body::Body,
    extract::{ConnectInfo, FromRequestParts, Path, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, put},
    Json, Router,
};
use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};

use crate::core::model::{BlobAuth, ByteRange, ByteStream, Caller, FerroError};
use crate::core::service::PlatformService;
use crate::gateway::guard::{
    authenticate_caller, client_ip_from_headers, extract_bearer_token, ApiError,
};

const BLOB_CSP_HEADER: &str =
    "sandbox; default-src 'none'; img-src 'self' data:; media-src 'self'; style-src 'unsafe-inline'";

pub(crate) fn etag_matches(if_none_match: &str, current_etag: &str) -> bool {
    let target = current_etag.trim().trim_start_matches("W/");
    if_none_match.split(',').any(|candidate| {
        let tok = candidate.trim();
        tok == "*" || tok.trim_start_matches("W/") == target
    })
}

#[derive(Debug, Deserialize)]
pub struct BlobQuery {
    pub op: Option<String>,
    pub exp: Option<i64>,
    pub sig: Option<String>,
    pub token: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    pub prefix: Option<String>,
    pub cursor: Option<String>,
    pub limit: Option<usize>,
    pub token: Option<String>,
}

#[derive(Debug, Serialize)]
struct DeleteResp {
    deleted: bool,
}

enum OwnedBlobAuth {
    Caller(Caller),
    Presigned { op: String, exp: i64, sig: String },
    Anonymous,
}

impl OwnedBlobAuth {
    fn as_ref(&self) -> BlobAuth<'_> {
        match self {
            Self::Caller(c) => BlobAuth::Caller(c),
            Self::Presigned { op, exp, sig } => BlobAuth::Presigned { op, exp: *exp, sig },
            Self::Anonymous => BlobAuth::Anonymous,
        }
    }
}

async fn resolve_blob_auth(
    svc: &PlatformService,
    headers: &HeaderMap,
    q: &BlobQuery,
) -> std::result::Result<OwnedBlobAuth, ApiError> {
    if let (Some(op), Some(exp), Some(sig)) = (&q.op, q.exp, &q.sig) {
        return Ok(OwnedBlobAuth::Presigned {
            op: op.clone(),
            exp,
            sig: sig.clone(),
        });
    }
    if extract_bearer_token(headers, q.token.as_deref()).is_some() {
        let caller = authenticate_caller(svc, headers, q.token.as_deref()).await?;
        return Ok(OwnedBlobAuth::Caller(caller));
    }
    Ok(OwnedBlobAuth::Anonymous)
}

struct OptionalPeerIp(Option<IpAddr>);

impl<S> FromRequestParts<S> for OptionalPeerIp
where
    S: Send + Sync,
{
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> std::result::Result<Self, Self::Rejection> {
        let ip = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ci| ci.0.ip());
        Ok(Self(ip))
    }
}

async fn enforce_bucket_rate_limit(
    svc: &PlatformService,
    bucket: &str,
    headers: &HeaderMap,
    peer_ip: Option<IpAddr>,
) -> std::result::Result<(), Box<Response>> {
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
    let rl_key = format!("blob:{bucket}:{ip}");
    let (allowed, _remaining, reset_secs) = svc.rate_limiter().check_and_record(&rl_key, rpm);
    if !allowed {
        svc.metrics()
            .rate_limited_total
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Err(Box::new(
            (
                StatusCode::TOO_MANY_REQUESTS,
                [
                    ("retry-after", reset_secs.to_string()),
                    ("x-ratelimit-limit", rpm.to_string()),
                    ("x-ratelimit-remaining", "0".to_string()),
                ],
                Json(serde_json::json!({ "error": "bucket rate limit exceeded" })),
            )
                .into_response(),
        ));
    }
    Ok(())
}

fn safe_content_type_header(ct: &str) -> HeaderValue {
    HeaderValue::from_str(ct.trim())
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"))
}

fn apply_bucket_headers(
    mut builder: axum::http::response::Builder,
    cache_control: Option<&str>,
    cors_origins: Option<&str>,
    req_headers: &HeaderMap,
) -> axum::http::response::Builder {
    if let Some(cc) = cache_control.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(hv) = HeaderValue::from_str(cc) {
            builder = builder.header(header::CACHE_CONTROL, hv);
        }
    }
    if let Some(cors) = cors_origins.map(str::trim).filter(|s| !s.is_empty()) {
        let origins: Vec<&str> = cors
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if origins.contains(&"*") {
            builder = builder.header(
                header::ACCESS_CONTROL_ALLOW_ORIGIN,
                HeaderValue::from_static("*"),
            );
        } else if !origins.is_empty() {
            builder = builder.header(header::VARY, HeaderValue::from_static("Origin"));
            if let Some(req_origin) = req_headers
                .get(header::ORIGIN)
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                if origins.iter().any(|o| o.eq_ignore_ascii_case(req_origin)) {
                    if let Ok(hv) = HeaderValue::from_str(req_origin) {
                        builder = builder.header(header::ACCESS_CONTROL_ALLOW_ORIGIN, hv);
                    }
                }
            }
        }
    }
    builder
}

pub fn router() -> Router<PlatformService> {
    Router::new().route("/{bucket}", get(list_objects)).route(
        "/{bucket}/{*key}",
        put(put_object)
            .get(get_object)
            .head(head_object)
            .delete(delete_object)
            .options(options_object),
    )
}

async fn options_object(
    State(svc): State<PlatformService>,
    Path((bucket, _key)): Path<(String, String)>,
    OptionalPeerIp(peer_ip): OptionalPeerIp,
    headers: HeaderMap,
) -> std::result::Result<Response, ApiError> {
    if let Err(resp) = enforce_bucket_rate_limit(&svc, &bucket, &headers, peer_ip).await {
        return Ok(*resp);
    }
    let mut builder = Response::builder().status(StatusCode::NO_CONTENT);
    if let Ok(Some(b_meta)) = svc.get_bucket_meta(&bucket).await {
        if b_meta.cors_origins.is_some() {
            builder = apply_bucket_headers(builder, None, b_meta.cors_origins.as_deref(), &headers)
                .header(
                    header::ACCESS_CONTROL_ALLOW_METHODS,
                    HeaderValue::from_static("GET, HEAD, PUT, DELETE, OPTIONS"),
                )
                .header(
                    header::ACCESS_CONTROL_ALLOW_HEADERS,
                    HeaderValue::from_static("Authorization, Content-Type, Range, If-None-Match"),
                );
        }
    }
    Ok(builder
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::NO_CONTENT.into_response()))
}

async fn put_object(
    State(svc): State<PlatformService>,
    Path((bucket, key)): Path<(String, String)>,
    Query(q): Query<BlobQuery>,
    OptionalPeerIp(peer_ip): OptionalPeerIp,
    headers: HeaderMap,
    body: Body,
) -> std::result::Result<Response, ApiError> {
    if let Err(resp) = enforce_bucket_rate_limit(&svc, &bucket, &headers, peer_ip).await {
        return Ok(*resp);
    }
    let auth = resolve_blob_auth(&svc, &headers, &q).await?;

    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            mime_guess::from_path(&key)
                .first_or_octet_stream()
                .essence_str()
                .to_string()
        });

    let stream: ByteStream = Box::pin(
        body.into_data_stream()
            .map_err(|e| std::io::Error::other(e.to_string())),
    );
    let meta = svc
        .put_object_stream(&auth.as_ref(), &bucket, &key, stream, &content_type, None)
        .await
        .map_err(ApiError)?;
    Ok((StatusCode::CREATED, Json(meta)).into_response())
}

async fn get_object(
    State(svc): State<PlatformService>,
    Path((bucket, key)): Path<(String, String)>,
    Query(q): Query<BlobQuery>,
    OptionalPeerIp(peer_ip): OptionalPeerIp,
    headers: HeaderMap,
) -> std::result::Result<Response, ApiError> {
    if let Err(resp) = enforce_bucket_rate_limit(&svc, &bucket, &headers, peer_ip).await {
        return Ok(*resp);
    }
    let auth = resolve_blob_auth(&svc, &headers, &q).await?;
    let auth_ref = auth.as_ref();

    let head_meta = svc
        .head_object(&auth_ref, &bucket, &key)
        .await
        .map_err(ApiError)?
        .ok_or_else(|| ApiError(FerroError::NotFound(format!("object '{bucket}/{key}'"))))?;

    let etag = format!("\"{}\"", head_meta.sha256);
    if let Some(inm) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
    {
        if etag_matches(inm, &etag) {
            let mut builder = Response::builder()
                .status(StatusCode::NOT_MODIFIED)
                .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
                .header(header::CONTENT_SECURITY_POLICY, BLOB_CSP_HEADER);
            if let Ok(hv) = HeaderValue::from_str(&etag) {
                builder = builder.header(header::ETAG, hv);
            }
            if let Ok(Some(b_meta)) = svc.get_bucket_meta(&bucket).await {
                builder = apply_bucket_headers(
                    builder,
                    b_meta.cache_control.as_deref(),
                    b_meta.cors_origins.as_deref(),
                    &headers,
                );
            }
            return Ok(builder.body(Body::empty()).unwrap_or_else(|_| {
                (StatusCode::INTERNAL_SERVER_ERROR, "invalid blob response").into_response()
            }));
        }
    }

    let range = match headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        Some(raw) => match parse_byte_range(raw, head_meta.size) {
            Some(r) => Some(r),
            None => {
                return Ok(Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, format!("bytes */{}", head_meta.size))
                    .body(Body::empty())
                    .unwrap_or_else(|_| {
                        (
                            StatusCode::RANGE_NOT_SATISFIABLE,
                            "unsatisfiable byte range",
                        )
                            .into_response()
                    }));
            }
        },
        None => None,
    };

    let (meta, stream, len, span) = svc
        .get_object_stream(&auth_ref, &bucket, &key, range)
        .await
        .map_err(ApiError)?
        .ok_or_else(|| ApiError(FerroError::NotFound(format!("object '{bucket}/{key}'"))))?;

    let mut builder = Response::builder()
        .status(if span.is_some() {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        })
        .header(
            header::CONTENT_TYPE,
            safe_content_type_header(&meta.content_type),
        )
        .header(header::CONTENT_LENGTH, len.to_string())
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::CONTENT_SECURITY_POLICY, BLOB_CSP_HEADER);
    if let Ok(hv) = HeaderValue::from_str(&etag) {
        builder = builder.header(header::ETAG, hv);
    }

    if let Some((start, end)) = span {
        builder = builder.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{}", meta.size),
        );
    }

    if let Ok(Some(b_meta)) = svc.get_bucket_meta(&bucket).await {
        builder = apply_bucket_headers(
            builder,
            b_meta.cache_control.as_deref(),
            b_meta.cors_origins.as_deref(),
            &headers,
        );
    }

    Ok(builder.body(Body::from_stream(stream)).unwrap_or_else(|_| {
        (StatusCode::INTERNAL_SERVER_ERROR, "invalid blob response").into_response()
    }))
}

async fn head_object(
    State(svc): State<PlatformService>,
    Path((bucket, key)): Path<(String, String)>,
    Query(q): Query<BlobQuery>,
    OptionalPeerIp(peer_ip): OptionalPeerIp,
    headers: HeaderMap,
) -> std::result::Result<Response, ApiError> {
    if let Err(resp) = enforce_bucket_rate_limit(&svc, &bucket, &headers, peer_ip).await {
        return Ok(*resp);
    }
    let auth = resolve_blob_auth(&svc, &headers, &q).await?;
    let meta = svc
        .head_object(&auth.as_ref(), &bucket, &key)
        .await
        .map_err(ApiError)?
        .ok_or_else(|| ApiError(FerroError::NotFound(format!("object '{bucket}/{key}'"))))?;

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            safe_content_type_header(&meta.content_type),
        )
        .header(header::CONTENT_LENGTH, meta.size.to_string())
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::CONTENT_SECURITY_POLICY, BLOB_CSP_HEADER);
    if let Ok(hv) = HeaderValue::from_str(&format!("\"{}\"", meta.sha256)) {
        builder = builder.header(header::ETAG, hv);
    }

    if let Ok(Some(b_meta)) = svc.get_bucket_meta(&bucket).await {
        builder = apply_bucket_headers(
            builder,
            b_meta.cache_control.as_deref(),
            b_meta.cors_origins.as_deref(),
            &headers,
        );
    }

    Ok(builder.body(Body::empty()).unwrap_or_else(|_| {
        (StatusCode::INTERNAL_SERVER_ERROR, "invalid blob response").into_response()
    }))
}

async fn delete_object(
    State(svc): State<PlatformService>,
    Path((bucket, key)): Path<(String, String)>,
    Query(q): Query<BlobQuery>,
    OptionalPeerIp(peer_ip): OptionalPeerIp,
    headers: HeaderMap,
) -> std::result::Result<Response, ApiError> {
    if let Err(resp) = enforce_bucket_rate_limit(&svc, &bucket, &headers, peer_ip).await {
        return Ok(*resp);
    }
    let auth = resolve_blob_auth(&svc, &headers, &q).await?;
    let deleted = svc
        .delete_object(&auth.as_ref(), &bucket, &key)
        .await
        .map_err(ApiError)?;
    if !deleted {
        return Err(ApiError(FerroError::NotFound(format!(
            "object '{bucket}/{key}'"
        ))));
    }
    Ok(Json(DeleteResp { deleted }).into_response())
}

async fn list_objects(
    State(svc): State<PlatformService>,
    Path(bucket): Path<String>,
    Query(q): Query<ListQuery>,
    OptionalPeerIp(peer_ip): OptionalPeerIp,
    headers: HeaderMap,
) -> std::result::Result<Response, ApiError> {
    if let Err(resp) = enforce_bucket_rate_limit(&svc, &bucket, &headers, peer_ip).await {
        return Ok(*resp);
    }
    let auth = if extract_bearer_token(&headers, q.token.as_deref()).is_some() {
        OwnedBlobAuth::Caller(authenticate_caller(&svc, &headers, q.token.as_deref()).await?)
    } else {
        OwnedBlobAuth::Anonymous
    };
    let (items, next_cursor) = svc
        .list_objects_page(
            &auth.as_ref(),
            &bucket,
            q.prefix.as_deref(),
            q.cursor.as_deref(),
            q.limit.unwrap_or(200),
        )
        .await
        .map_err(ApiError)?;
    let mut resp = Json(items).into_response();
    if let Some(cur) = next_cursor {
        if let Ok(hv) = HeaderValue::from_str(&cur) {
            resp.headers_mut().insert("x-next-cursor", hv);
        }
    }
    Ok(resp)
}

pub fn parse_byte_range(header_val: &str, total_size: u64) -> Option<ByteRange> {
    let spec = header_val.trim().strip_prefix("bytes=")?;
    if spec.contains(',') || total_size == 0 {
        return None;
    }
    let (start_s, end_s) = spec.split_once('-')?;
    if start_s.is_empty() {
        let suffix = end_s.parse::<u64>().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total_size.saturating_sub(suffix);
        return Some(ByteRange {
            start,
            end: Some(total_size - 1),
        });
    }
    let start = start_s.parse::<u64>().ok()?;
    if start >= total_size {
        return None;
    }
    let end = if end_s.is_empty() {
        None
    } else {
        let e = end_s.parse::<u64>().ok()?;
        if e < start {
            return None;
        }
        Some(e.min(total_size - 1))
    };
    Some(ByteRange { start, end })
}
