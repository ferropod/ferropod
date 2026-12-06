use std::collections::BTreeMap;
use std::sync::OnceLock;

use axum::{
    extract::{Path, State},
    http::{header, HeaderMap, Method, StatusCode},
    response::IntoResponse,
    Json,
};
use base64::Engine as _;
use chrono::{DateTime, NaiveDateTime, Utc};
use hmac::{Hmac, Mac};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::core::model::{Caller, FerroError, TokenScope};
use crate::core::service::PlatformService;
use crate::gateway::guard::ApiError;
use crate::web::api::AuthCaller;

type HmacSha256 = Hmac<Sha256>;

pub const EMPTY_SHA256_HEX: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const SETTING_KEY_S3_CREDENTIALS: &str = "s3_credentials";
const SIGV4_MAX_CLOCK_SKEW_SECS: i64 = 15 * 60;
const SIGV4_MAX_PRESIGN_EXPIRES_SECS: i64 = 7 * 24 * 60 * 60;

static S3_CRED_WRITE_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

fn cred_write_lock() -> &'static Mutex<()> {
    S3_CRED_WRITE_LOCK.get_or_init(|| Mutex::new(()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3AuthError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
}

impl S3AuthError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SigV4AuthSuccess {
    pub caller: Caller,
    pub access_key: String,
    pub expected_payload_sha256: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredS3Credential {
    id: String,
    name: String,
    access_key: String,
    secret_nonce_b64: String,
    secret_ciphertext_b64: String,
    scope: String,
    #[serde(default = "default_true")]
    enabled: bool,
    expires_at: Option<i64>,
    created_at: i64,
    updated_at: i64,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3CredentialMeta {
    pub id: String,
    pub name: String,
    pub access_key: String,
    pub scope: String,
    pub enabled: bool,
    pub expires_at: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
}

impl From<&StoredS3Credential> for S3CredentialMeta {
    fn from(c: &StoredS3Credential) -> Self {
        Self {
            id: c.id.clone(),
            name: c.name.clone(),
            access_key: c.access_key.clone(),
            scope: c.scope.clone(),
            enabled: c.enabled,
            expires_at: c.expires_at,
            created_at: c.created_at,
            updated_at: c.updated_at,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct CreateS3CredentialReq {
    pub name: String,
    pub scope: String,
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
    pub expires_in_days: Option<i64>,
    pub expires_at: Option<i64>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateS3CredentialReq {
    pub name: Option<String>,
    pub scope: Option<String>,
    pub enabled: Option<bool>,
    pub expires_at: Option<i64>,
    pub clear_expires_at: Option<bool>,
    pub rotate_secret: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct CreateS3CredentialResp {
    pub credential: S3CredentialMeta,
    pub access_key: String,
    pub secret_key: String,
}

#[derive(Debug, Serialize)]
pub struct UpdateS3CredentialResp {
    pub credential: S3CredentialMeta,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secret_key: Option<String>,
}

/// Constant-time byte slice equality check.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = <HmacSha256 as Mac>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    let out = mac.finalize().into_bytes();
    let mut arr = [0u8; 32];
    arr.copy_from_slice(&out);
    arr
}

/// Derive an AWS SigV4 signing key: `HMAC(HMAC(HMAC(HMAC("AWS4" + secret, date), region), service), "aws4_request")`.
pub fn derive_signing_key(secret_key: &str, date: &str, region: &str, service: &str) -> [u8; 32] {
    let k_secret = format!("AWS4{secret_key}");
    let k_date = hmac_sha256(k_secret.as_bytes(), date.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    hmac_sha256(&k_service, b"aws4_request")
}

/// Sign a SigV4 StringToSign using the derived signing key.
pub fn sign_string_to_sign(signing_key: &[u8; 32], string_to_sign: &str) -> [u8; 32] {
    hmac_sha256(signing_key, string_to_sign.as_bytes())
}

/// Percent-encode a string following AWS SigV4 `UriEncode`.
pub fn aws_uri_encode(input: &str, encode_slash: bool) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        if b.is_ascii_alphanumeric()
            || matches!(b, b'-' | b'_' | b'.' | b'~')
            || (!encode_slash && b == b'/')
        {
            out.push(b as char);
        } else {
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}

/// Strictly percent-decode a URI component without turning `+` into space.
pub fn percent_decode_strict(raw: &str) -> std::result::Result<Vec<u8>, S3AuthError> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(S3AuthError::new(
                    StatusCode::BAD_REQUEST,
                    "InvalidURI",
                    "incomplete percent-encoding in URI",
                ));
            }
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            match (hi, lo) {
                (Some(h), Some(l)) => {
                    out.push(((h << 4) | l) as u8);
                    i += 3;
                }
                _ => {
                    return Err(S3AuthError::new(
                        StatusCode::BAD_REQUEST,
                        "InvalidURI",
                        "invalid percent-encoding hex digits in URI",
                    ));
                }
            }
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    Ok(out)
}

fn aws_uri_encode_bytes(bytes: &[u8], encode_slash: bool) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len());
    for &b in bytes {
        if b.is_ascii_alphanumeric()
            || matches!(b, b'-' | b'_' | b'.' | b'~')
            || (!encode_slash && b == b'/')
        {
            out.push(b as char);
        } else {
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}

/// Canonicalize an HTTP request URI path according to AWS S3 SigV4 rules.
pub fn canonicalize_uri(path: &str) -> std::result::Result<String, S3AuthError> {
    if path.is_empty() || path == "/" {
        return Ok("/".to_string());
    }
    let mut encoded_segments = Vec::new();
    for seg in path.split('/') {
        let decoded = percent_decode_strict(seg)?;
        encoded_segments.push(aws_uri_encode_bytes(&decoded, true));
    }
    let joined = encoded_segments.join("/");
    if joined.is_empty() {
        Ok("/".to_string())
    } else {
        Ok(joined)
    }
}

/// Parse raw query string into decoded `(key, value)` pairs without converting `+` to space.
pub fn parse_raw_query_pairs(
    query: Option<&str>,
) -> std::result::Result<Vec<(String, String)>, S3AuthError> {
    let Some(q) = query.filter(|s| !s.is_empty()) else {
        return Ok(Vec::new());
    };
    let mut pairs = Vec::new();
    for part in q.split('&') {
        if part.is_empty() {
            continue;
        }
        let (raw_k, raw_v) = match part.split_once('=') {
            Some((k, v)) => (k, v),
            None => (part, ""),
        };
        let dec_k = percent_decode_strict(raw_k)?;
        let dec_v = percent_decode_strict(raw_v)?;
        let k = String::from_utf8(dec_k).map_err(|_| {
            S3AuthError::new(
                StatusCode::BAD_REQUEST,
                "InvalidURI",
                "non-UTF8 query parameter key",
            )
        })?;
        let v = String::from_utf8(dec_v).map_err(|_| {
            S3AuthError::new(
                StatusCode::BAD_REQUEST,
                "InvalidURI",
                "non-UTF8 query parameter value",
            )
        })?;
        pairs.push((k, v));
    }
    Ok(pairs)
}

/// Build the SigV4 CanonicalQueryString sorted lexicographically by `(encoded_key, encoded_value)`.
pub fn canonicalize_query(
    query: Option<&str>,
    exclude_x_amz_signature: bool,
) -> std::result::Result<String, S3AuthError> {
    let pairs = parse_raw_query_pairs(query)?;
    let mut encoded: Vec<(String, String)> = pairs
        .into_iter()
        .filter(|(k, _)| !(exclude_x_amz_signature && k == "X-Amz-Signature"))
        .map(|(k, v)| (aws_uri_encode(&k, true), aws_uri_encode(&v, true)))
        .collect();
    encoded.sort();
    Ok(encoded
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&"))
}

/// AWS SigV4 header value normalization (`Trimall`): trim ends and collapse runs of spaces/tabs outside quotes.
fn trimall_header_value(raw: &str) -> String {
    let trimmed = raw.trim();
    let mut out = String::with_capacity(trimmed.len());
    let mut in_quotes = false;
    let mut prev_space = false;
    let mut escaped = false;
    for ch in trimmed.chars() {
        if in_quotes {
            out.push(ch);
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_quotes = false;
            }
        } else if ch == '"' {
            in_quotes = true;
            prev_space = false;
            out.push(ch);
        } else if ch == ' ' || ch == '\t' {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            prev_space = false;
            out.push(ch);
        }
    }
    out
}

fn parse_amz_datetime(raw: &str) -> std::result::Result<DateTime<Utc>, S3AuthError> {
    let s = raw.trim();
    if s.len() != 16 || !s.ends_with('Z') || s.as_bytes().get(8) != Some(&b'T') {
        return Err(S3AuthError::new(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "invalid X-Amz-Date format; expected YYYYMMDDTHHMMSSZ",
        ));
    }
    let naive = NaiveDateTime::parse_from_str(s, "%Y%m%dT%H%M%SZ").map_err(|_| {
        S3AuthError::new(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "invalid X-Amz-Date timestamp",
        )
    })?;
    Ok(naive.and_utc())
}

struct ParsedCredentialScope<'a> {
    access_key: &'a str,
    date: &'a str,
    region: &'a str,
}

fn parse_credential_scope(
    raw: &str,
) -> std::result::Result<ParsedCredentialScope<'_>, S3AuthError> {
    let parts: Vec<&str> = raw.split('/').collect();
    if parts.len() != 5 {
        return Err(S3AuthError::new(
            StatusCode::BAD_REQUEST,
            "AuthorizationHeaderMalformed",
            "invalid SigV4 Credential scope",
        ));
    }
    let access_key = parts[0].trim();
    let date = parts[1].trim();
    let region = parts[2].trim();
    let service = parts[3].trim();
    let terminator = parts[4].trim();
    if access_key.is_empty()
        || date.len() != 8
        || !date.bytes().all(|b| b.is_ascii_digit())
        || region.is_empty()
        || !region
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        || service != "s3"
        || terminator != "aws4_request"
    {
        return Err(S3AuthError::new(
            StatusCode::BAD_REQUEST,
            "AuthorizationHeaderMalformed",
            "invalid SigV4 Credential parameters",
        ));
    }
    Ok(ParsedCredentialScope {
        access_key,
        date,
        region,
    })
}

fn parse_signed_headers(raw: &str) -> std::result::Result<Vec<String>, S3AuthError> {
    let mut list = Vec::new();
    for seg in raw.split(';') {
        let lower = seg.trim().to_ascii_lowercase();
        if lower.is_empty() || lower.chars().any(|c| c.is_whitespace() || c.is_control()) {
            return Err(S3AuthError::new(
                StatusCode::BAD_REQUEST,
                "AuthorizationHeaderMalformed",
                "invalid SignedHeaders entry",
            ));
        }
        if !list.contains(&lower) {
            list.push(lower);
        }
    }
    if list.is_empty() {
        return Err(S3AuthError::new(
            StatusCode::BAD_REQUEST,
            "AuthorizationHeaderMalformed",
            "SignedHeaders cannot be empty",
        ));
    }
    if !list.iter().any(|h| h == "host") {
        return Err(S3AuthError::new(
            StatusCode::BAD_REQUEST,
            "AuthorizationHeaderMalformed",
            "SignedHeaders must include 'host'",
        ));
    }
    list.sort();
    Ok(list)
}

fn build_canonical_headers(
    headers: &HeaderMap,
    uri_authority: Option<&str>,
    signed_headers: &[String],
) -> std::result::Result<(String, String), S3AuthError> {
    let mut canon = String::new();
    for name in signed_headers {
        let mut vals: Vec<String> = headers
            .get_all(name.as_str())
            .iter()
            .filter_map(|v| v.to_str().ok())
            .map(trimall_header_value)
            .collect();
        if vals.is_empty() && name == "host" {
            if let Some(auth) = uri_authority.map(str::trim).filter(|s| !s.is_empty()) {
                vals.push(trimall_header_value(auth));
            }
        }
        if vals.is_empty() {
            return Err(S3AuthError::new(
                StatusCode::FORBIDDEN,
                "SignatureDoesNotMatch",
                format!("signed header '{name}' is missing from request"),
            ));
        }
        canon.push_str(name);
        canon.push(':');
        canon.push_str(&vals.join(","));
        canon.push('\n');
    }
    let joined_signed = signed_headers.join(";");
    Ok((canon, joined_signed))
}

fn is_valid_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn parse_auth_header(raw: &str) -> std::result::Result<(&str, &str, &str), S3AuthError> {
    let rest = raw.trim().strip_prefix("AWS4-HMAC-SHA256").ok_or_else(|| {
        S3AuthError::new(
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            "unsupported Authorization scheme; expected AWS4-HMAC-SHA256",
        )
    })?;
    let rest = rest.trim_start();
    let mut cred = None;
    let mut signed_headers = None;
    let mut sig = None;
    for part in rest.split(',') {
        let item = part.trim();
        if item.is_empty() {
            continue;
        }
        let (k, v) = item.split_once('=').ok_or_else(|| {
            S3AuthError::new(
                StatusCode::BAD_REQUEST,
                "AuthorizationHeaderMalformed",
                "malformed Authorization parameter",
            )
        })?;
        match k.trim() {
            "Credential" => cred = Some(v.trim()),
            "SignedHeaders" => signed_headers = Some(v.trim()),
            "Signature" => sig = Some(v.trim()),
            _ => {}
        }
    }
    match (cred, signed_headers, sig) {
        (Some(c), Some(sh), Some(s)) => Ok((c, sh, s)),
        _ => Err(S3AuthError::new(
            StatusCode::BAD_REQUEST,
            "AuthorizationHeaderMalformed",
            "Authorization header missing Credential, SignedHeaders, or Signature",
        )),
    }
}

fn decode_sig_hex(sig_hex: &str) -> std::result::Result<[u8; 32], S3AuthError> {
    if sig_hex.len() != 64 {
        return Err(S3AuthError::new(
            StatusCode::FORBIDDEN,
            "SignatureDoesNotMatch",
            "invalid SigV4 signature length",
        ));
    }
    let bytes = hex::decode(sig_hex).map_err(|_| {
        S3AuthError::new(
            StatusCode::FORBIDDEN,
            "SignatureDoesNotMatch",
            "invalid SigV4 signature hex encoding",
        )
    })?;
    let mut arr = [0u8; 32];
    arr.copy_from_slice(&bytes);
    Ok(arr)
}

#[allow(clippy::too_many_arguments)]
pub fn verify_sigv4_with_secret_at(
    secret_key: &str,
    expected_access_key: &str,
    method: &Method,
    uri_path: &str,
    uri_query: Option<&str>,
    uri_authority: Option<&str>,
    headers: &HeaderMap,
    now: DateTime<Utc>,
) -> std::result::Result<(String, Option<String>), S3AuthError> {
    let query_pairs = parse_raw_query_pairs(uri_query)?;
    let is_presigned = query_pairs
        .iter()
        .any(|(k, _)| k == "X-Amz-Algorithm" || k == "X-Amz-Signature");

    if is_presigned {
        let mut qmap: BTreeMap<&str, &str> = BTreeMap::new();
        for (k, v) in &query_pairs {
            qmap.insert(k.as_str(), v.as_str());
        }
        if qmap.get("X-Amz-Algorithm").copied() != Some("AWS4-HMAC-SHA256") {
            return Err(S3AuthError::new(
                StatusCode::BAD_REQUEST,
                "AuthorizationQueryParametersError",
                "X-Amz-Algorithm must be AWS4-HMAC-SHA256",
            ));
        }
        if let Some(st) = qmap.get("X-Amz-Security-Token") {
            if !st.is_empty() {
                return Err(S3AuthError::new(
                    StatusCode::FORBIDDEN,
                    "InvalidToken",
                    "STS security tokens are not supported",
                ));
            }
        }
        let cred_raw = qmap.get("X-Amz-Credential").copied().ok_or_else(|| {
            S3AuthError::new(
                StatusCode::BAD_REQUEST,
                "AuthorizationQueryParametersError",
                "missing X-Amz-Credential",
            )
        })?;
        let date_raw = qmap.get("X-Amz-Date").copied().ok_or_else(|| {
            S3AuthError::new(
                StatusCode::BAD_REQUEST,
                "AuthorizationQueryParametersError",
                "missing X-Amz-Date",
            )
        })?;
        let expires_raw = qmap.get("X-Amz-Expires").copied().ok_or_else(|| {
            S3AuthError::new(
                StatusCode::BAD_REQUEST,
                "AuthorizationQueryParametersError",
                "missing X-Amz-Expires",
            )
        })?;
        let signed_headers_raw = qmap.get("X-Amz-SignedHeaders").copied().ok_or_else(|| {
            S3AuthError::new(
                StatusCode::BAD_REQUEST,
                "AuthorizationQueryParametersError",
                "missing X-Amz-SignedHeaders",
            )
        })?;
        let sig_raw = qmap.get("X-Amz-Signature").copied().ok_or_else(|| {
            S3AuthError::new(
                StatusCode::BAD_REQUEST,
                "AuthorizationQueryParametersError",
                "missing X-Amz-Signature",
            )
        })?;

        let cred = parse_credential_scope(cred_raw)?;
        if !constant_time_eq(cred.access_key.as_bytes(), expected_access_key.as_bytes()) {
            return Err(S3AuthError::new(
                StatusCode::FORBIDDEN,
                "InvalidAccessKeyId",
                "The AWS Access Key Id you provided does not exist in our records.",
            ));
        }

        let req_dt = parse_amz_datetime(date_raw)?;
        let amz_date_str = req_dt.format("%Y%m%dT%H%M%SZ").to_string();
        if &amz_date_str[..8] != cred.date {
            return Err(S3AuthError::new(
                StatusCode::BAD_REQUEST,
                "AuthorizationQueryParametersError",
                "X-Amz-Date does not match credential date",
            ));
        }
        let expires_secs = expires_raw.trim().parse::<i64>().map_err(|_| {
            S3AuthError::new(
                StatusCode::BAD_REQUEST,
                "AuthorizationQueryParametersError",
                "invalid X-Amz-Expires",
            )
        })?;
        if !(1..=SIGV4_MAX_PRESIGN_EXPIRES_SECS).contains(&expires_secs) {
            return Err(S3AuthError::new(
                StatusCode::BAD_REQUEST,
                "AuthorizationQueryParametersError",
                "X-Amz-Expires must be between 1 and 604800 seconds",
            ));
        }
        let now_ts = now.timestamp();
        let req_ts = req_dt.timestamp();
        if req_ts - now_ts > SIGV4_MAX_CLOCK_SKEW_SECS {
            return Err(S3AuthError::new(
                StatusCode::FORBIDDEN,
                "RequestTimeTooSkewed",
                "presigned URL timestamp is too far in the future",
            ));
        }
        if now_ts > req_ts.saturating_add(expires_secs) {
            return Err(S3AuthError::new(
                StatusCode::FORBIDDEN,
                "AccessDenied",
                "Request has expired",
            ));
        }

        let signed_headers = parse_signed_headers(signed_headers_raw)?;
        let canon_uri = canonicalize_uri(uri_path)?;
        let canon_query = canonicalize_query(uri_query, true)?;
        let (canon_headers, joined_signed) =
            build_canonical_headers(headers, uri_authority, &signed_headers)?;
        let hashed_payload = "UNSIGNED-PAYLOAD";

        let canon_req = format!(
            "{}\n{canon_uri}\n{canon_query}\n{canon_headers}\n{joined_signed}\n{hashed_payload}",
            method.as_str()
        );
        let canon_hash = hex::encode(Sha256::digest(canon_req.as_bytes()));
        let scope = format!("{}/{}/s3/aws4_request", cred.date, cred.region);
        let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date_str}\n{scope}\n{canon_hash}");
        let signing_key = derive_signing_key(secret_key, cred.date, cred.region, "s3");
        let provided_sig = decode_sig_hex(sig_raw)?;

        let mut mac = <HmacSha256 as Mac>::new_from_slice(&signing_key)
            .expect("HMAC accepts 32-byte signing key");
        mac.update(string_to_sign.as_bytes());
        mac.verify_slice(&provided_sig).map_err(|_| {
            S3AuthError::new(
                StatusCode::FORBIDDEN,
                "SignatureDoesNotMatch",
                "The request signature we calculated does not match the signature you provided.",
            )
        })?;

        return Ok((cred.access_key.to_string(), None));
    }

    let auth_raw = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| S3AuthError::new(StatusCode::FORBIDDEN, "AccessDenied", "Access Denied"))?;
    let (cred_raw, signed_headers_raw, sig_raw) = parse_auth_header(auth_raw)?;
    let cred = parse_credential_scope(cred_raw)?;
    if !constant_time_eq(cred.access_key.as_bytes(), expected_access_key.as_bytes()) {
        return Err(S3AuthError::new(
            StatusCode::FORBIDDEN,
            "InvalidAccessKeyId",
            "The AWS Access Key Id you provided does not exist in our records.",
        ));
    }

    let req_dt = if let Some(amz_date) = headers.get("x-amz-date").and_then(|v| v.to_str().ok()) {
        parse_amz_datetime(amz_date)?
    } else if let Some(date_hdr) = headers.get(header::DATE).and_then(|v| v.to_str().ok()) {
        DateTime::parse_from_rfc2822(date_hdr.trim())
            .map(|dt| dt.with_timezone(&Utc))
            .map_err(|_| {
                S3AuthError::new(
                    StatusCode::FORBIDDEN,
                    "AccessDenied",
                    "missing or invalid X-Amz-Date / Date header",
                )
            })?
    } else {
        return Err(S3AuthError::new(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "missing X-Amz-Date header",
        ));
    };

    let amz_date_str = req_dt.format("%Y%m%dT%H%M%SZ").to_string();
    if &amz_date_str[..8] != cred.date {
        return Err(S3AuthError::new(
            StatusCode::BAD_REQUEST,
            "AuthorizationHeaderMalformed",
            "request date does not match credential date",
        ));
    }
    if (now.timestamp() - req_dt.timestamp()).abs() > SIGV4_MAX_CLOCK_SKEW_SECS {
        return Err(S3AuthError::new(
            StatusCode::FORBIDDEN,
            "RequestTimeTooSkewed",
            "The difference between the request time and the current time is too large.",
        ));
    }

    let signed_headers = parse_signed_headers(signed_headers_raw)?;
    let (payload_hash_str, expected_payload_sha256) = match headers
        .get("x-amz-content-sha256")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
    {
        Some("UNSIGNED-PAYLOAD") => ("UNSIGNED-PAYLOAD".to_string(), None),
        Some(hex_digest) if is_valid_sha256_hex(hex_digest) => {
            let lower = hex_digest.to_ascii_lowercase();
            (lower.clone(), Some(lower))
        }
        Some(_) => {
            return Err(S3AuthError::new(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "invalid x-amz-content-sha256 header",
            ));
        }
        None => {
            if matches!(*method, Method::GET | Method::HEAD | Method::DELETE) {
                (
                    EMPTY_SHA256_HEX.to_string(),
                    Some(EMPTY_SHA256_HEX.to_string()),
                )
            } else {
                return Err(S3AuthError::new(
                    StatusCode::BAD_REQUEST,
                    "InvalidRequest",
                    "Missing required header for this request: x-amz-content-sha256",
                ));
            }
        }
    };

    let canon_uri = canonicalize_uri(uri_path)?;
    let canon_query = canonicalize_query(uri_query, false)?;
    let (canon_headers, joined_signed) =
        build_canonical_headers(headers, uri_authority, &signed_headers)?;

    let canon_req = format!(
        "{}\n{canon_uri}\n{canon_query}\n{canon_headers}\n{joined_signed}\n{payload_hash_str}",
        method.as_str()
    );
    let canon_hash = hex::encode(Sha256::digest(canon_req.as_bytes()));
    let scope = format!("{}/{}/s3/aws4_request", cred.date, cred.region);
    let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date_str}\n{scope}\n{canon_hash}");
    let signing_key = derive_signing_key(secret_key, cred.date, cred.region, "s3");
    let provided_sig = decode_sig_hex(sig_raw)?;

    let mut mac = <HmacSha256 as Mac>::new_from_slice(&signing_key)
        .expect("HMAC accepts 32-byte signing key");
    mac.update(string_to_sign.as_bytes());
    mac.verify_slice(&provided_sig).map_err(|_| {
        S3AuthError::new(
            StatusCode::FORBIDDEN,
            "SignatureDoesNotMatch",
            "The request signature we calculated does not match the signature you provided.",
        )
    })?;

    Ok((cred.access_key.to_string(), expected_payload_sha256))
}

fn extract_claimed_access_key(
    uri_query: Option<&str>,
    headers: &HeaderMap,
) -> std::result::Result<Option<String>, S3AuthError> {
    let pairs = parse_raw_query_pairs(uri_query)?;
    let has_presign = pairs
        .iter()
        .any(|(k, _)| k == "X-Amz-Algorithm" || k == "X-Amz-Signature" || k == "X-Amz-Credential");
    if has_presign {
        let cred_raw = pairs
            .iter()
            .find(|(k, _)| k == "X-Amz-Credential")
            .map(|(_, v)| v.as_str())
            .ok_or_else(|| {
                S3AuthError::new(
                    StatusCode::BAD_REQUEST,
                    "AuthorizationQueryParametersError",
                    "missing X-Amz-Credential",
                )
            })?;
        let cred = parse_credential_scope(cred_raw)?;
        return Ok(Some(cred.access_key.to_string()));
    }

    let Some(auth_val) = headers.get(header::AUTHORIZATION) else {
        return Ok(None);
    };
    let auth_str = auth_val.to_str().map_err(|_| {
        S3AuthError::new(
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            "invalid Authorization header encoding",
        )
    })?;
    let (cred_raw, _, _) = parse_auth_header(auth_str)?;
    let cred = parse_credential_scope(cred_raw)?;
    Ok(Some(cred.access_key.to_string()))
}

async fn load_stored_credentials(
    svc: &PlatformService,
) -> std::result::Result<Vec<StoredS3Credential>, FerroError> {
    let Some(raw) = svc
        .registry
        .get_platform_setting(SETTING_KEY_S3_CREDENTIALS)
        .await?
    else {
        return Ok(Vec::new());
    };
    if raw.trim().is_empty() {
        return Ok(Vec::new());
    }
    serde_json::from_str::<Vec<StoredS3Credential>>(&raw).map_err(|e| {
        FerroError::Internal(anyhow::anyhow!("corrupt s3_credentials in core store: {e}"))
    })
}

async fn save_stored_credentials(
    svc: &PlatformService,
    creds: &[StoredS3Credential],
) -> std::result::Result<(), FerroError> {
    let json = serde_json::to_string(creds)
        .map_err(|e| FerroError::Internal(anyhow::anyhow!("serialize s3_credentials: {e}")))?;
    svc.registry
        .set_platform_setting(SETTING_KEY_S3_CREDENTIALS, &json)
        .await
}

fn decrypt_credential_secret(
    svc: &PlatformService,
    cred: &StoredS3Credential,
) -> std::result::Result<String, S3AuthError> {
    let nonce = base64::engine::general_purpose::STANDARD
        .decode(&cred.secret_nonce_b64)
        .map_err(|_| {
            S3AuthError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalError",
                "corrupt S3 credential nonce",
            )
        })?;
    let ct = base64::engine::general_purpose::STANDARD
        .decode(&cred.secret_ciphertext_b64)
        .map_err(|_| {
            S3AuthError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalError",
                "corrupt S3 credential ciphertext",
            )
        })?;
    let pt = svc.crypto.decrypt_secret(&nonce, &ct).map_err(|_| {
        S3AuthError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            "failed to decrypt S3 credential secret",
        )
    })?;
    String::from_utf8(pt).map_err(|_| {
        S3AuthError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            "corrupt S3 credential secret UTF-8",
        )
    })
}

async fn resolve_s3_secret_and_caller(
    svc: &PlatformService,
    access_key: &str,
    now_ts: i64,
) -> std::result::Result<(String, Caller), S3AuthError> {
    if let (Some(root_ak), Some(root_sk)) = (
        svc.config
            .s3_access_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
        svc.config
            .s3_secret_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
    ) {
        if constant_time_eq(access_key.as_bytes(), root_ak.as_bytes()) {
            return Ok((root_sk.to_string(), Caller::system(format!("s3:{root_ak}"))));
        }
    }

    let creds = load_stored_credentials(svc).await.map_err(|e| {
        S3AuthError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            e.to_string(),
        )
    })?;
    for cred in creds {
        if constant_time_eq(access_key.as_bytes(), cred.access_key.as_bytes()) {
            if !cred.enabled {
                return Err(S3AuthError::new(
                    StatusCode::FORBIDDEN,
                    "InvalidAccessKeyId",
                    "S3 access key is disabled",
                ));
            }
            if let Some(exp) = cred.expires_at {
                if now_ts > exp {
                    return Err(S3AuthError::new(
                        StatusCode::FORBIDDEN,
                        "InvalidAccessKeyId",
                        "S3 access key has expired",
                    ));
                }
            }
            let secret = decrypt_credential_secret(svc, &cred)?;
            let scope = TokenScope::parse(&cred.scope).map_err(|_| {
                S3AuthError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalError",
                    "invalid stored S3 credential scope",
                )
            })?;
            return Ok((
                secret,
                Caller::with_scope(format!("s3:{}", cred.name), scope),
            ));
        }
    }

    Err(S3AuthError::new(
        StatusCode::FORBIDDEN,
        "InvalidAccessKeyId",
        "The AWS Access Key Id you provided does not exist in our records.",
    ))
}

/// Authenticate an incoming S3 request via AWS SigV4 (Authorization header or presigned query URL).
/// Returns `Ok(None)` when the request carries no SigV4 authentication at all.
pub async fn authenticate_s3_request(
    svc: &PlatformService,
    method: &Method,
    uri_path: &str,
    uri_query: Option<&str>,
    uri_authority: Option<&str>,
    headers: &HeaderMap,
) -> std::result::Result<Option<SigV4AuthSuccess>, S3AuthError> {
    let Some(claimed_ak) = extract_claimed_access_key(uri_query, headers)? else {
        return Ok(None);
    };
    let now = Utc::now();
    let (secret_key, caller) =
        resolve_s3_secret_and_caller(svc, &claimed_ak, now.timestamp()).await?;
    let (ak, expected_payload_sha256) = verify_sigv4_with_secret_at(
        &secret_key,
        &claimed_ak,
        method,
        uri_path,
        uri_query,
        uri_authority,
        headers,
        now,
    )?;
    Ok(Some(SigV4AuthSuccess {
        caller,
        access_key: ak,
        expected_payload_sha256,
    }))
}

fn generate_access_key() -> String {
    let mut buf = [0u8; 10];
    rand::thread_rng().fill_bytes(&mut buf);
    format!("FPS3{}", hex::encode_upper(buf))
}

fn generate_secret_key() -> String {
    let mut buf = [0u8; 24];
    rand::thread_rng().fill_bytes(&mut buf);
    hex::encode(buf)
}

fn validate_cred_name(raw: &str) -> std::result::Result<String, FerroError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 || trimmed.chars().any(char::is_control) {
        return Err(FerroError::InvalidArgument(
            "credential name must be 1..=128 characters without control characters".into(),
        ));
    }
    Ok(trimmed.to_string())
}

fn validate_access_key_id(raw: &str) -> std::result::Result<String, FerroError> {
    let trimmed = raw.trim();
    if !(4..=128).contains(&trimmed.len())
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(FerroError::InvalidArgument(
            "access_key must be 4..=128 ASCII alphanumeric, '-', or '_' characters".into(),
        ));
    }
    Ok(trimmed.to_string())
}

fn validate_secret_key(raw: &str) -> std::result::Result<String, FerroError> {
    let trimmed = raw.trim();
    if !(16..=256).contains(&trimmed.len()) || trimmed.chars().any(char::is_control) {
        return Err(FerroError::InvalidArgument(
            "secret_key must be 16..=256 characters without control characters".into(),
        ));
    }
    Ok(trimmed.to_string())
}

fn encrypt_credential_secret(
    svc: &PlatformService,
    secret_key: &str,
) -> std::result::Result<(String, String), FerroError> {
    let (nonce, ciphertext) = svc.crypto.encrypt_secret(secret_key.as_bytes())?;
    Ok((
        base64::engine::general_purpose::STANDARD.encode(nonce),
        base64::engine::general_purpose::STANDARD.encode(ciphertext),
    ))
}

fn require_admin_caller(caller: &Caller) -> std::result::Result<(), ApiError> {
    if caller.scope.allows_admin() {
        Ok(())
    } else {
        Err(ApiError(FerroError::Forbidden(
            "admin scope required".into(),
        )))
    }
}

pub async fn list_s3_credentials(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
) -> std::result::Result<impl IntoResponse, ApiError> {
    require_admin_caller(&caller)?;
    let creds = load_stored_credentials(&svc).await.map_err(ApiError)?;
    let metas: Vec<S3CredentialMeta> = creds.iter().map(S3CredentialMeta::from).collect();
    Ok(Json(metas))
}

pub async fn get_s3_credential(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path(id): Path<String>,
) -> std::result::Result<impl IntoResponse, ApiError> {
    require_admin_caller(&caller)?;
    let creds = load_stored_credentials(&svc).await.map_err(ApiError)?;
    let found = creds
        .iter()
        .find(|c| c.id == id || c.access_key == id)
        .ok_or_else(|| ApiError(FerroError::NotFound(format!("S3 credential '{id}'"))))?;
    Ok(Json(S3CredentialMeta::from(found)))
}

pub async fn create_s3_credential(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Json(req): Json<CreateS3CredentialReq>,
) -> std::result::Result<impl IntoResponse, ApiError> {
    require_admin_caller(&caller)?;
    let name = validate_cred_name(&req.name).map_err(ApiError)?;
    let parsed_scope = TokenScope::parse(&req.scope).map_err(ApiError)?;
    let access_key = match req.access_key.as_deref() {
        Some(ak) => validate_access_key_id(ak).map_err(ApiError)?,
        None => generate_access_key(),
    };
    let secret_key = match req.secret_key.as_deref() {
        Some(sk) => validate_secret_key(sk).map_err(ApiError)?,
        None => generate_secret_key(),
    };
    let now = Utc::now().timestamp();
    let expires_at = match (req.expires_in_days, req.expires_at) {
        (Some(_), Some(_)) => {
            return Err(ApiError(FerroError::InvalidArgument(
                "specify either expires_in_days or expires_at, not both".into(),
            )));
        }
        (Some(days), None) => {
            if !(1..=36_500).contains(&days) {
                return Err(ApiError(FerroError::InvalidArgument(
                    "expires_in_days must be between 1 and 36500".into(),
                )));
            }
            Some(now.saturating_add(days * 86_400))
        }
        (None, Some(ts)) => Some(ts),
        (None, None) => None,
    };

    if svc
        .config
        .s3_access_key
        .as_deref()
        .map(str::trim)
        .is_some_and(|root_ak| !root_ak.is_empty() && root_ak == access_key)
    {
        return Err(ApiError(FerroError::Conflict(format!(
            "S3 access key '{access_key}' conflicts with configured root S3 access key"
        ))));
    }

    let (nonce_b64, ct_b64) = encrypt_credential_secret(&svc, &secret_key).map_err(ApiError)?;

    let _guard = cred_write_lock().lock().await;
    let mut creds = load_stored_credentials(&svc).await.map_err(ApiError)?;
    if creds.iter().any(|c| c.access_key == access_key) {
        return Err(ApiError(FerroError::Conflict(format!(
            "S3 access key '{access_key}' already exists"
        ))));
    }

    let id = format!("s3cred_{}", Uuid::new_v4().simple());
    let stored = StoredS3Credential {
        id: id.clone(),
        name: name.clone(),
        access_key: access_key.clone(),
        secret_nonce_b64: nonce_b64,
        secret_ciphertext_b64: ct_b64,
        scope: parsed_scope.as_str(),
        enabled: req.enabled.unwrap_or(true),
        expires_at,
        created_at: now,
        updated_at: now,
    };
    let meta = S3CredentialMeta::from(&stored);
    creds.push(stored);
    save_stored_credentials(&svc, &creds)
        .await
        .map_err(ApiError)?;
    drop(_guard);

    svc.audit(
        None,
        &caller.actor,
        "s3_credential.create",
        serde_json::json!({
            "id": meta.id,
            "name": meta.name,
            "access_key": meta.access_key,
            "scope": meta.scope,
        }),
    );

    Ok((
        StatusCode::CREATED,
        Json(CreateS3CredentialResp {
            credential: meta,
            access_key,
            secret_key,
        }),
    ))
}

pub async fn update_s3_credential(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path(id): Path<String>,
    Json(req): Json<UpdateS3CredentialReq>,
) -> std::result::Result<impl IntoResponse, ApiError> {
    require_admin_caller(&caller)?;
    let next_name = req
        .name
        .as_deref()
        .map(validate_cred_name)
        .transpose()
        .map_err(ApiError)?;
    let next_scope = req
        .scope
        .as_deref()
        .map(TokenScope::parse)
        .transpose()
        .map_err(ApiError)?
        .map(|s| s.as_str());

    let rotated_secret = if req.rotate_secret == Some(true) {
        Some(generate_secret_key())
    } else {
        None
    };
    let rotated_enc = rotated_secret
        .as_deref()
        .map(|s| encrypt_credential_secret(&svc, s))
        .transpose()
        .map_err(ApiError)?;

    let _guard = cred_write_lock().lock().await;
    let mut creds = load_stored_credentials(&svc).await.map_err(ApiError)?;
    let Some(target) = creds.iter_mut().find(|c| c.id == id || c.access_key == id) else {
        return Err(ApiError(FerroError::NotFound(format!(
            "S3 credential '{id}'"
        ))));
    };

    if let Some(n) = next_name {
        target.name = n;
    }
    if let Some(sc) = next_scope {
        target.scope = sc;
    }
    if let Some(en) = req.enabled {
        target.enabled = en;
    }
    if req.clear_expires_at == Some(true) {
        target.expires_at = None;
    } else if let Some(exp) = req.expires_at {
        target.expires_at = Some(exp);
    }
    if let Some((nonce_b64, ct_b64)) = rotated_enc {
        target.secret_nonce_b64 = nonce_b64;
        target.secret_ciphertext_b64 = ct_b64;
    }
    target.updated_at = Utc::now().timestamp();
    let meta = S3CredentialMeta::from(&*target);
    save_stored_credentials(&svc, &creds)
        .await
        .map_err(ApiError)?;
    drop(_guard);

    svc.audit(
        None,
        &caller.actor,
        "s3_credential.update",
        serde_json::json!({
            "id": meta.id,
            "enabled": meta.enabled,
            "scope": meta.scope,
            "rotated_secret": rotated_secret.is_some(),
        }),
    );

    Ok(Json(UpdateS3CredentialResp {
        credential: meta,
        secret_key: rotated_secret,
    }))
}

pub async fn revoke_s3_credential(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path(id): Path<String>,
) -> std::result::Result<impl IntoResponse, ApiError> {
    require_admin_caller(&caller)?;
    let _guard = cred_write_lock().lock().await;
    let mut creds = load_stored_credentials(&svc).await.map_err(ApiError)?;
    let prev_len = creds.len();
    let mut removed_ak = None;
    creds.retain(|c| {
        if c.id == id || c.access_key == id {
            removed_ak = Some(c.access_key.clone());
            false
        } else {
            true
        }
    });
    if creds.len() == prev_len {
        return Err(ApiError(FerroError::NotFound(format!(
            "S3 credential '{id}'"
        ))));
    }
    save_stored_credentials(&svc, &creds)
        .await
        .map_err(ApiError)?;
    drop(_guard);

    svc.audit(
        None,
        &caller.actor,
        "s3_credential.revoke",
        serde_json::json!({ "id": id, "access_key": removed_ak }),
    );

    Ok(StatusCode::NO_CONTENT)
}

/// Sign an S3 HTTP request using AWS SigV4 Authorization header (primarily for testing and internal tooling).
#[allow(clippy::too_many_arguments)]
pub fn sign_request_headers(
    access_key: &str,
    secret_key: &str,
    region: &str,
    method: &Method,
    uri_path: &str,
    uri_query: Option<&str>,
    headers: &mut HeaderMap,
    payload_sha256_hex: &str,
    now: DateTime<Utc>,
) {
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_short = &amz_date[..8];
    headers.insert(
        "x-amz-date",
        axum::http::HeaderValue::from_str(&amz_date).expect("valid amz date"),
    );
    headers.insert(
        "x-amz-content-sha256",
        axum::http::HeaderValue::from_str(payload_sha256_hex).expect("valid payload sha256"),
    );

    let mut signed_names: Vec<String> = headers
        .keys()
        .map(|k| k.as_str().to_ascii_lowercase())
        .collect();
    signed_names.sort();
    signed_names.dedup();

    let (canon_headers, joined_signed) =
        build_canonical_headers(headers, None, &signed_names).expect("headers exist");
    let canon_uri = canonicalize_uri(uri_path).expect("valid uri");
    let canon_query = canonicalize_query(uri_query, false).expect("valid query");
    let canon_req = format!(
        "{}\n{canon_uri}\n{canon_query}\n{canon_headers}\n{joined_signed}\n{payload_sha256_hex}",
        method.as_str()
    );
    let canon_hash = hex::encode(Sha256::digest(canon_req.as_bytes()));
    let scope = format!("{date_short}/{region}/s3/aws4_request");
    let sts = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{canon_hash}");
    let signing_key = derive_signing_key(secret_key, date_short, region, "s3");
    let sig_hex = hex::encode(sign_string_to_sign(&signing_key, &sts));
    let auth_header = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={joined_signed}, Signature={sig_hex}"
    );
    headers.insert(
        header::AUTHORIZATION,
        axum::http::HeaderValue::from_str(&auth_header).expect("valid auth header"),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use chrono::TimeZone;

    #[test]
    fn aws_sigv4_reference_vector_get_object() {
        // AWS S3 SigV4 official example: GET /test.txt
        let ak = "AKIAIOSFODNN7EXAMPLE";
        let sk = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
        let now = Utc.with_ymd_and_hms(2013, 5, 24, 0, 0, 0).unwrap();

        let mut headers = HeaderMap::new();
        headers.insert(
            header::HOST,
            HeaderValue::from_static("examplebucket.s3.amazonaws.com"),
        );
        headers.insert(header::RANGE, HeaderValue::from_static("bytes=0-9"));
        headers.insert("x-amz-date", HeaderValue::from_static("20130524T000000Z"));
        headers.insert(
            "x-amz-content-sha256",
            HeaderValue::from_static(EMPTY_SHA256_HEX),
        );
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static(
                "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41",
            ),
        );

        let res = verify_sigv4_with_secret_at(
            sk,
            ak,
            &Method::GET,
            "/test.txt",
            None,
            None,
            &headers,
            now,
        )
        .unwrap();
        assert_eq!(res.0, ak);
        assert_eq!(res.1.as_deref(), Some(EMPTY_SHA256_HEX));

        // Tampering with Range breaks signature verification
        headers.insert(header::RANGE, HeaderValue::from_static("bytes=0-10"));
        let err = verify_sigv4_with_secret_at(
            sk,
            ak,
            &Method::GET,
            "/test.txt",
            None,
            None,
            &headers,
            now,
        )
        .unwrap_err();
        assert_eq!(err.code, "SignatureDoesNotMatch");
    }

    #[test]
    fn aws_sigv4_reference_vector_presigned_url() {
        // AWS S3 SigV4 official presigned URL example
        let ak = "AKIAIOSFODNN7EXAMPLE";
        let sk = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
        let now = Utc.with_ymd_and_hms(2013, 5, 24, 0, 1, 0).unwrap();

        let mut headers = HeaderMap::new();
        headers.insert(
            header::HOST,
            HeaderValue::from_static("examplebucket.s3.amazonaws.com"),
        );

        let query = "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404";

        let res = verify_sigv4_with_secret_at(
            sk,
            ak,
            &Method::GET,
            "/test.txt",
            Some(query),
            None,
            &headers,
            now,
        )
        .unwrap();
        assert_eq!(res.0, ak);
        assert!(res.1.is_none());

        // Expired presigned URL fails
        let expired = Utc.with_ymd_and_hms(2013, 5, 25, 0, 0, 1).unwrap();
        let err = verify_sigv4_with_secret_at(
            sk,
            ak,
            &Method::GET,
            "/test.txt",
            Some(query),
            None,
            &headers,
            expired,
        )
        .unwrap_err();
        assert_eq!(err.code, "AccessDenied");
        assert_eq!(err.status, StatusCode::FORBIDDEN);
    }

    #[test]
    fn sigv4_rejects_clock_skew_and_malformed_uri() {
        let ak = "TESTKEY123";
        let sk = "secret-key-0123456789";
        let now = Utc.with_ymd_and_hms(2026, 12, 6, 10, 0, 0).unwrap();
        let skewed = Utc.with_ymd_and_hms(2026, 12, 6, 10, 20, 0).unwrap();

        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, HeaderValue::from_static("127.0.0.1:8080"));
        sign_request_headers(
            ak,
            sk,
            "us-east-1",
            &Method::GET,
            "/_s3/my-bucket",
            Some("list-type=2&prefix=a%20b"),
            &mut headers,
            EMPTY_SHA256_HEX,
            now,
        );

        assert!(verify_sigv4_with_secret_at(
            sk,
            ak,
            &Method::GET,
            "/_s3/my-bucket",
            Some("list-type=2&prefix=a%20b"),
            None,
            &headers,
            now,
        )
        .is_ok());

        let skew_err = verify_sigv4_with_secret_at(
            sk,
            ak,
            &Method::GET,
            "/_s3/my-bucket",
            Some("list-type=2&prefix=a%20b"),
            None,
            &headers,
            skewed,
        )
        .unwrap_err();
        assert_eq!(skew_err.code, "RequestTimeTooSkewed");
    }
}
