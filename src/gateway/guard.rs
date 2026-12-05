use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::{
    extract::{ConnectInfo, Request, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use chrono::Utc;
use serde::Serialize;
use uuid::Uuid;

use crate::core::model::{Caller, FerroError, LogEntry};
use crate::core::service::{
    GatewayMetrics, PlatformService, DEFAULT_API_IP_RPM, DEFAULT_INGRESS_IP_RPM,
};

const RATE_LIMITER_SHARDS: usize = 16;
const MAX_KEYS_PER_SHARD: usize = 1024;
const RATE_WINDOW: Duration = Duration::from_secs(60);
pub const AUTH_FAIL_RPM: u32 = 30;

#[derive(Debug, Clone, Copy)]
struct WindowSlot {
    window_start: Instant,
    prev_count: u32,
    curr_count: u32,
}

impl WindowSlot {
    fn effective_and_remaining(&mut self, now: Instant) -> (u32, u64) {
        let elapsed = now.saturating_duration_since(self.window_start);
        if elapsed >= RATE_WINDOW * 2 {
            self.prev_count = 0;
            self.curr_count = 0;
            self.window_start = now;
        } else if elapsed >= RATE_WINDOW {
            self.prev_count = self.curr_count;
            self.curr_count = 0;
            self.window_start += RATE_WINDOW;
        }

        let elapsed_secs = now
            .saturating_duration_since(self.window_start)
            .as_secs()
            .min(60);
        let remaining_secs = 60 - elapsed_secs;
        let weighted_prev = ((u64::from(self.prev_count) * remaining_secs) / 60) as u32;
        let effective = self.curr_count.saturating_add(weighted_prev);
        (effective, remaining_secs.max(1))
    }
}

/// Sharded O(1)-memory sliding-window per-key rate limiter (60-second window).
#[derive(Debug)]
pub struct SlidingWindowRateLimiter {
    hash_builder: RandomState,
    shards: [Mutex<HashMap<String, WindowSlot>>; RATE_LIMITER_SHARDS],
}

impl Default for SlidingWindowRateLimiter {
    fn default() -> Self {
        Self {
            hash_builder: RandomState::new(),
            shards: std::array::from_fn(|_| Mutex::new(HashMap::new())),
        }
    }
}

impl SlidingWindowRateLimiter {
    fn shard_index(&self, key: &str) -> usize {
        (self.hash_builder.hash_one(key) as usize) % RATE_LIMITER_SHARDS
    }

    pub fn is_limited(&self, key: &str, max_per_min: u32) -> (bool, u64) {
        if max_per_min == 0 {
            return (false, 0);
        }
        let now = Instant::now();
        let shard = &self.shards[self.shard_index(key)];
        let map = shard.lock().unwrap_or_else(|e| e.into_inner());
        let Some(&slot_copy) = map.get(key) else {
            return (false, 0);
        };
        let mut slot = slot_copy;
        let (effective, reset_secs) = slot.effective_and_remaining(now);
        (effective >= max_per_min, reset_secs)
    }

    pub fn check_and_record(&self, key: &str, max_per_min: u32) -> (bool, u32, u64) {
        if max_per_min == 0 {
            return (true, 0, 0);
        }
        let now = Instant::now();
        let shard = &self.shards[self.shard_index(key)];
        let mut map = shard.lock().unwrap_or_else(|e| e.into_inner());
        if map.len() >= MAX_KEYS_PER_SHARD && !map.contains_key(key) {
            let expiry = RATE_WINDOW * 2;
            map.retain(|_, slot| now.saturating_duration_since(slot.window_start) < expiry);
            if map.len() >= MAX_KEYS_PER_SHARD {
                if let Some(evict_key) = map
                    .iter()
                    .min_by_key(|(_, s)| (s.window_start, s.curr_count))
                    .map(|(k, _)| k.clone())
                {
                    map.remove(&evict_key);
                }
            }
        }
        let slot = map.entry(key.to_string()).or_insert(WindowSlot {
            window_start: now,
            prev_count: 0,
            curr_count: 0,
        });
        let (effective, reset_secs) = slot.effective_and_remaining(now);
        if effective >= max_per_min {
            return (false, 0, reset_secs);
        }

        slot.curr_count = slot.curr_count.saturating_add(1);
        let remaining = max_per_min.saturating_sub(effective + 1);
        (true, remaining, reset_secs)
    }
}

pub(crate) fn canonical_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(v6)),
        v4 @ IpAddr::V4(_) => v4,
    }
}

fn parse_valid_ip(raw: &str) -> Option<IpAddr> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return None;
    }
    trimmed.parse::<IpAddr>().ok().map(canonical_ip)
}

/// Returns `true` if any proxy forwarding header is present on the request.
pub(crate) fn has_external_proxy_headers(headers: &HeaderMap) -> bool {
    headers.contains_key("x-forwarded-for")
        || headers.contains_key("x-real-ip")
        || headers.contains_key("forwarded")
}

/// Extract client IP from proxy headers (when trusted) or TCP peer address.
/// Walks `X-Forwarded-For` right-to-left (`rsplit(',')`) and validates `IpAddr` syntax.
pub fn client_ip_from_headers(
    headers: &HeaderMap,
    peer_ip: Option<IpAddr>,
    trust_proxy: bool,
) -> String {
    if trust_proxy {
        let xff_headers: Vec<_> = headers.get_all("x-forwarded-for").iter().collect();
        for val in xff_headers.into_iter().rev() {
            if let Ok(xff) = val.to_str() {
                let tail = if xff.len() > 256 {
                    let mut start = xff.len() - 256;
                    while start < xff.len() && !xff.is_char_boundary(start) {
                        start += 1;
                    }
                    let slice = &xff[start..];
                    match slice.find(',') {
                        Some(comma) => &slice[comma + 1..],
                        None => slice,
                    }
                } else {
                    xff
                };
                for entry in tail.rsplit(',') {
                    if let Some(ip) = parse_valid_ip(entry) {
                        return ip.to_string();
                    }
                }
            }
        }
        if let Some(real_ip) = headers.get("x-real-ip").and_then(|v| v.to_str().ok()) {
            if let Some(ip) = parse_valid_ip(real_ip) {
                return ip.to_string();
            }
        }
    }
    peer_ip
        .map(|ip| canonical_ip(ip).to_string())
        .unwrap_or_else(|| "anon".to_string())
}

pub fn sanitize_request_id(raw: &str) -> String {
    raw.trim()
        .chars()
        .filter(|c| c.is_ascii() && !c.is_ascii_control())
        .take(128)
        .collect()
}

pub fn is_auth_locked_out(svc: &PlatformService, client_ip: &str) -> Option<u64> {
    let key = format!("auth_fail:{client_ip}");
    let (limited, retry_after) = svc.auth_fail_limiter().is_limited(&key, AUTH_FAIL_RPM);
    if limited {
        Some(retry_after)
    } else {
        None
    }
}

pub fn record_auth_failure(svc: &PlatformService, client_ip: &str) {
    let key = format!("auth_fail:{client_ip}");
    svc.auth_fail_limiter()
        .check_and_record(&key, AUTH_FAIL_RPM);
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

/// HTTP error wrapper translating [`FerroError`] into status codes and JSON payloads.
pub struct ApiError(pub FerroError);

impl From<FerroError> for ApiError {
    fn from(value: FerroError) -> Self {
        Self(value)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            FerroError::NotFound(_) => StatusCode::NOT_FOUND,
            FerroError::Conflict(_) => StatusCode::CONFLICT,
            FerroError::InvalidArgument(_) => StatusCode::BAD_REQUEST,
            FerroError::Unauthorized(_) => StatusCode::UNAUTHORIZED,
            FerroError::Forbidden(_) => StatusCode::FORBIDDEN,
            FerroError::RateLimited(_) => StatusCode::TOO_MANY_REQUESTS,
            FerroError::NotImplemented(_) => StatusCode::NOT_IMPLEMENTED,
            FerroError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (
            status,
            Json(ErrorBody {
                error: self.0.to_string(),
            }),
        )
            .into_response()
    }
}

const BASIC_AUTH_ROUNDS: usize = 10_000;

fn compute_basic_auth_v2_digest(salt_bytes: &[u8], user: &str, password: &str) -> String {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;

    let mut mac =
        <HmacSha256 as Mac>::new_from_slice(salt_bytes).expect("HMAC accepts arbitrary salt");
    mac.update(b"ferropod:basic-auth:v2:");
    mac.update(user.as_bytes());
    mac.update(b":");
    mac.update(password.as_bytes());
    let mut state = mac.finalize().into_bytes();
    for _ in 1..BASIC_AUTH_ROUNDS {
        let mut iter_mac =
            <HmacSha256 as Mac>::new_from_slice(salt_bytes).expect("HMAC accepts arbitrary salt");
        iter_mac.update(&state);
        state = iter_mac.finalize().into_bytes();
    }
    hex::encode(state)
}

fn legacy_basic_auth_hash(user: &str, password: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(b"ferropod:basic-auth:v1:");
    hasher.update(user.as_bytes());
    hasher.update(b":");
    hasher.update(password.as_bytes());
    hex::encode(hasher.finalize())
}

/// Hash a route Basic Auth credential pair using salted iterated HMAC-SHA256.
pub fn hash_basic_auth(user: &str, password: &str) -> String {
    use rand::RngCore;
    let mut salt = [0u8; 16];
    rand::rngs::OsRng.fill_bytes(&mut salt);
    let digest = compute_basic_auth_v2_digest(&salt, user, password);
    format!("v2:{}:{digest}", hex::encode(salt))
}

/// Verify HTTP `Authorization: Basic ...` header in constant time against stored credential hash.
pub fn verify_basic_auth(
    headers: &axum::http::HeaderMap,
    expected_user: &str,
    expected_hash: &str,
) -> bool {
    use base64::Engine as _;
    use sha2::{Digest, Sha256};

    let Some(raw_auth) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let Some(b64) = raw_auth
        .strip_prefix("Basic ")
        .or_else(|| raw_auth.strip_prefix("basic "))
    else {
        return false;
    };
    let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(b64.trim()) else {
        return false;
    };
    let Ok(cred) = std::str::from_utf8(&decoded) else {
        return false;
    };
    let Some((user, pass)) = cred.split_once(':') else {
        return false;
    };

    // Always compute password hash and fixed-length username digests to prevent username timing leaks.
    let (actual_cmp, expected_cmp) = if let Some(rest) = expected_hash.strip_prefix("v2:") {
        if let Some((salt_hex, expected_hex)) = rest.split_once(':') {
            let salt_bytes = hex::decode(salt_hex).unwrap_or_default();
            if salt_bytes.len() == 16 && expected_hex.len() == 64 {
                (
                    compute_basic_auth_v2_digest(&salt_bytes, user, pass),
                    expected_hex.to_string(),
                )
            } else {
                (
                    compute_basic_auth_v2_digest(&[0u8; 16], user, pass),
                    String::new(),
                )
            }
        } else {
            (
                compute_basic_auth_v2_digest(&[0u8; 16], user, pass),
                String::new(),
            )
        }
    } else {
        (
            legacy_basic_auth_hash(user, pass),
            expected_hash.to_string(),
        )
    };

    let user_digest = Sha256::digest(user.as_bytes());
    let expected_user_digest = Sha256::digest(expected_user.as_bytes());
    let mut diff = 0u8;
    for (&a, &b) in user_digest.iter().zip(expected_user_digest.iter()) {
        diff |= a ^ b;
    }

    let dummy_hash = [0u8; 64];
    let (cmp_slice, len_mismatch) =
        if expected_cmp.len() == actual_cmp.len() && !expected_cmp.is_empty() {
            (expected_cmp.as_bytes(), 0u8)
        } else {
            (&dummy_hash[..], 1u8)
        };
    for (&a, &b) in actual_cmp.as_bytes().iter().zip(cmp_slice.iter()) {
        diff |= a ^ b;
    }
    (diff | len_mismatch) == 0
}

/// Extract bearer token from `Authorization` header (or optional `?token=` query param).
pub fn extract_bearer_token(
    req_headers: &axum::http::HeaderMap,
    query_token: Option<&str>,
) -> Option<String> {
    if let Some(auth) = req_headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(tok) = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("bearer "))
        {
            let t = tok.trim();
            if !t.is_empty() {
                return Some(t.to_string());
            }
        }
    }
    query_token
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

pub async fn authenticate_caller(
    svc: &PlatformService,
    headers: &axum::http::HeaderMap,
    query_token: Option<&str>,
) -> std::result::Result<Caller, ApiError> {
    let raw = extract_bearer_token(headers, query_token)
        .ok_or_else(|| ApiError(FerroError::Unauthorized("missing bearer token".into())))?;
    let tok = svc.authenticate_token(&raw).await.map_err(ApiError)?;
    Ok(Caller::from_token(&tok))
}

/// Restrict control-plane/admin routes (`/_panel`, `/_api/v1`, `/_mcp`) to the configured `panel_domain`
/// (plus direct unproxied loopback sockets for local CLI/recovery access) when `restrict_panel_to_domain` is enabled.
pub async fn panel_domain_guard_middleware(
    State(svc): State<PlatformService>,
    req: Request,
    next: Next,
) -> Response {
    let Some(allowed_domain) = svc.effective_panel_restriction() else {
        return next.run(req).await;
    };
    let Some(raw_host) = crate::gateway::extract_request_host(&req) else {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    };
    if crate::core::service::normalize_host(raw_host) == allowed_domain {
        return next.run(req).await;
    }
    let peer_is_loopback = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .is_some_and(|ci| canonical_ip(ci.0.ip()).is_loopback());
    if peer_is_loopback
        && !has_external_proxy_headers(req.headers())
        && crate::core::service::is_loopback_host(raw_host)
    {
        return next.run(req).await;
    }
    (StatusCode::NOT_FOUND, "not found").into_response()
}

fn request_has_blob_credentials(req: &Request) -> bool {
    if req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| !s.trim().is_empty())
    {
        return true;
    }
    req.uri().query().is_some_and(|query| {
        query.split('&').any(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            matches!(k, "token" | "sig") && !v.trim().is_empty()
        })
    })
}

struct ActiveRequestGuard(Arc<GatewayMetrics>);

impl Drop for ActiveRequestGuard {
    fn drop(&mut self) {
        self.0.active_http_requests.fetch_sub(1, Ordering::Relaxed);
    }
}

fn rate_limited_response(retry_after: Option<u64>, msg: &str) -> Response {
    let body = Json(ErrorBody {
        error: msg.to_string(),
    });
    match retry_after {
        Some(secs) => (
            StatusCode::TOO_MANY_REQUESTS,
            [("retry-after", secs.to_string())],
            body,
        )
            .into_response(),
        None => (StatusCode::TOO_MANY_REQUESTS, body).into_response(),
    }
}

/// Request ID injection, global concurrency limiting, and non-blocking access logging middleware.
pub async fn access_log_middleware(
    State(svc): State<PlatformService>,
    mut req: Request,
    next: Next,
) -> Response {
    let metrics = svc.metrics().clone();
    let method = req.method().to_string();
    let path = req.uri().path().to_string();
    let host = crate::gateway::extract_request_host(&req)
        .unwrap_or("")
        .to_string();

    let is_control_plane = path == "/_healthz"
        || path == "/_panel"
        || path.starts_with("/_panel/")
        || path.starts_with("/_api/v1/")
        || path == "/_mcp"
        || path == "/mcp";

    let permit = if is_control_plane {
        svc.try_acquire_admin_permit()
    } else {
        svc.try_acquire_http_permit()
    };
    let Some(permit) = permit else {
        metrics.rate_limited_total.fetch_add(1, Ordering::Relaxed);
        return rate_limited_response(None, "server concurrency limit reached");
    };

    metrics.active_http_requests.fetch_add(1, Ordering::Relaxed);
    let _active_guard = ActiveRequestGuard(metrics.clone());

    let req_id = req
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(sanitize_request_id)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("req_{}", Uuid::new_v4().simple()));

    if let Ok(hv) = HeaderValue::from_str(&req_id) {
        req.headers_mut().insert("x-request-id", hv);
    }

    let peer_ip = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip());
    let client_ip =
        client_ip_from_headers(req.headers(), peer_ip, svc.effective_trust_proxy_headers());

    if path != "/_healthz" {
        let ingress_key = format!("ingress:{client_ip}");
        let (allowed, _, retry_after) = svc
            .rate_limiter()
            .check_and_record(&ingress_key, DEFAULT_INGRESS_IP_RPM);
        if !allowed {
            metrics.rate_limited_total.fetch_add(1, Ordering::Relaxed);
            return rate_limited_response(Some(retry_after), "global ingress rate limit exceeded");
        }
    }

    let is_api_or_mcp = path.starts_with("/_api/v1/") || path == "/_mcp" || path == "/mcp";
    let is_blob_path = path == "/_blob" || path.starts_with("/_blob/");
    let is_auth_precheck_path = is_api_or_mcp
        || path.starts_with("/_ai/")
        || path.starts_with("/_realtime/")
        || is_blob_path;

    if is_auth_precheck_path {
        if let Some(retry_after) = is_auth_locked_out(&svc, &client_ip) {
            metrics.rate_limited_total.fetch_add(1, Ordering::Relaxed);
            return rate_limited_response(
                Some(retry_after),
                "too many failed authentication attempts, please retry later",
            );
        }
    }

    if is_api_or_mcp {
        let api_key = format!("api:{client_ip}");
        let (allowed, _, retry_after) = svc
            .rate_limiter()
            .check_and_record(&api_key, DEFAULT_API_IP_RPM);
        if !allowed {
            metrics.rate_limited_total.fetch_add(1, Ordering::Relaxed);
            return rate_limited_response(Some(retry_after), "API rate limit exceeded");
        }
    }

    let should_record_auth_fail = if is_blob_path {
        request_has_blob_credentials(&req)
    } else {
        is_auth_precheck_path
    };

    let started = Instant::now();
    let mut res = next.run(req).await;
    drop(permit);

    let elapsed_ms = started.elapsed().as_millis() as u64;
    let status = res.status().as_u16();
    if status == 401 && should_record_auth_fail {
        record_auth_failure(&svc, &client_ip);
    }
    metrics.record_http(status, elapsed_ms);
    if let Ok(hv) = HeaderValue::from_str(&req_id) {
        res.headers_mut().insert("x-request-id", hv);
    }

    // Skip logging healthy /_healthz probes to avoid log churn
    let skip_log = path == "/_healthz" && status < 400;
    if !skip_log {
        let level = if status >= 500 {
            "error"
        } else if status >= 400 {
            "warn"
        } else {
            "info"
        };
        svc.emit_log(LogEntry {
            id: None,
            ts: Utc::now().timestamp_millis(),
            project_id: None,
            request_id: Some(req_id),
            source: "access".to_string(),
            level: level.to_string(),
            message: format!("{method} {path} -> {status} ({elapsed_ms}ms)"),
            meta_json: Some(
                serde_json::json!({
                    "method": method,
                    "path": path,
                    "host": host,
                    "status": status,
                    "duration_ms": elapsed_ms,
                })
                .to_string(),
            ),
        });
    }

    res
}

#[cfg(test)]
mod tests {
    use super::SlidingWindowRateLimiter;

    #[test]
    fn rate_limiter_enforces_limit_and_isolates_keys() {
        let rl = SlidingWindowRateLimiter::default();

        // max_per_min == 0 disables rate limiting.
        assert_eq!(
            rl.check_and_record("route:unlimited:1.2.3.4", 0),
            (true, 0, 0)
        );

        // Allows up to max_per_min for key A and rejects the next request.
        assert_eq!(rl.check_and_record("route:a:1.1.1.1", 3), (true, 2, 60));
        assert_eq!(rl.check_and_record("route:a:1.1.1.1", 3), (true, 1, 60));
        assert_eq!(rl.check_and_record("route:a:1.1.1.1", 3), (true, 0, 60));
        let (allowed, remaining, reset_secs) = rl.check_and_record("route:a:1.1.1.1", 3);
        assert!(!allowed);
        assert_eq!(remaining, 0);
        assert!((1..=60).contains(&reset_secs));

        // Independent keys (across shards) remain unaffected.
        for i in 0..32 {
            let key = format!("route:b:10.0.0.{i}");
            let (ok, rem, _) = rl.check_and_record(&key, 2);
            assert!(ok);
            assert_eq!(rem, 1);
        }
    }

    #[test]
    fn client_ip_walks_xff_right_to_left_and_validates_ip() {
        use super::client_ip_from_headers;
        use axum::http::{HeaderMap, HeaderValue};
        use std::net::IpAddr;

        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            "x-forwarded-for",
            HeaderValue::from_static("spoofed, 198.51.100.10, 203.0.113.42"),
        );
        let peer: IpAddr = "10.0.0.1".parse().unwrap();
        assert_eq!(
            client_ip_from_headers(&hdrs, Some(peer), true),
            "203.0.113.42"
        );
        assert_eq!(client_ip_from_headers(&hdrs, Some(peer), false), "10.0.0.1");

        let mut bad_hdrs = HeaderMap::new();
        bad_hdrs.insert("x-forwarded-for", HeaderValue::from_static("not-an-ip"));
        bad_hdrs.insert("x-real-ip", HeaderValue::from_static("::ffff:192.0.2.99"));
        assert_eq!(
            client_ip_from_headers(&bad_hdrs, Some(peer), true),
            "192.0.2.99"
        );
    }

    #[test]
    fn basic_auth_constant_time_verification() {
        use super::{hash_basic_auth, verify_basic_auth};
        use axum::http::{header, HeaderMap, HeaderValue};
        use base64::Engine as _;

        let expected_hash = hash_basic_auth("alice", "s3cr3t");
        let mut ok_hdrs = HeaderMap::new();
        ok_hdrs.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD.encode("alice:s3cr3t")
            ))
            .unwrap(),
        );
        assert!(verify_basic_auth(&ok_hdrs, "alice", &expected_hash));
        assert!(!verify_basic_auth(&ok_hdrs, "bob", &expected_hash));
        assert!(!verify_basic_auth(&ok_hdrs, "alice", "malformed"));
    }
}
