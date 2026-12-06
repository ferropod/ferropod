use std::time::Duration;

use anyhow::anyhow;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use hmac::{Hmac, Mac};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use sha2::{Digest, Sha256};

use crate::config::S3StorageConfig;
use crate::core::model::{ByteRange, ByteStream, FerroError, Result};

type HmacSha256 = Hmac<Sha256>;

pub const EMPTY_PAYLOAD_SHA256: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// Configuration for [`S3Client`].
#[derive(Clone)]
pub struct S3ClientConfig {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub path_style: bool,
    pub connect_timeout_secs: u64,
    pub request_timeout_secs: u64,
}

impl std::fmt::Debug for S3ClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3ClientConfig")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("path_style", &self.path_style)
            .field("connect_timeout_secs", &self.connect_timeout_secs)
            .field("request_timeout_secs", &self.request_timeout_secs)
            .finish()
    }
}

impl S3ClientConfig {
    /// Construct an [`S3ClientConfig`] from [`S3StorageConfig`], validating required fields.
    pub fn from_storage_config(cfg: &S3StorageConfig, label: &str) -> Result<Self> {
        let endpoint = cfg
            .endpoint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                FerroError::InvalidArgument(format!("{label}: S3 endpoint is required"))
            })?
            .to_string();
        let bucket = cfg
            .bucket
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| FerroError::InvalidArgument(format!("{label}: S3 bucket is required")))?
            .to_string();
        let region = cfg.region.trim();
        let region = if region.is_empty() {
            "us-east-1".to_string()
        } else {
            region.to_string()
        };
        let access_key = cfg
            .access_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                FerroError::InvalidArgument(format!("{label}: S3 access key is required"))
            })?
            .to_string();
        let secret_key = cfg
            .secret_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                FerroError::InvalidArgument(format!("{label}: S3 secret key is required"))
            })?
            .to_string();

        Ok(Self {
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            path_style: cfg.path_style,
            connect_timeout_secs: 10,
            request_timeout_secs: 120,
        })
    }
}

/// Metadata returned by `HeadObject`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3HeadResult {
    pub content_length: Option<u64>,
    pub etag: Option<String>,
    pub content_type: Option<String>,
}

/// Streaming response returned by `GetObject`.
pub struct S3ObjectResponse {
    pub stream: ByteStream,
    pub content_length: Option<u64>,
    pub content_range: Option<(u64, u64)>,
    pub etag: Option<String>,
    pub content_type: Option<String>,
}

/// Single object entry returned by `ListObjectsV2`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3ObjectEntry {
    pub key: String,
    pub size: u64,
    pub last_modified: Option<String>,
    pub etag: Option<String>,
}

/// Paginated output from `ListObjectsV2`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListObjectsV2Output {
    pub objects: Vec<S3ObjectEntry>,
    pub is_truncated: bool,
    pub next_continuation_token: Option<String>,
}

/// Minimal pure-Rust S3 HTTP client with AWS Signature Version 4 signing.
/// Supports AWS S3, Cloudflare R2, and MinIO in both path-style and virtual-host modes.
#[derive(Clone)]
pub struct S3Client {
    http: reqwest::Client,
    scheme: String,
    host_port: String,
    base_path: String,
    bucket: String,
    region: String,
    access_key: String,
    secret_key: String,
    path_style: bool,
}

impl std::fmt::Debug for S3Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Client")
            .field("scheme", &self.scheme)
            .field("host_port", &self.host_port)
            .field("base_path", &self.base_path)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("path_style", &self.path_style)
            .finish()
    }
}

impl S3Client {
    /// Create a new [`S3Client`] after validating endpoint URL, bucket, and credentials.
    pub fn new(cfg: S3ClientConfig) -> Result<Self> {
        let parsed = reqwest::Url::parse(cfg.endpoint.trim())
            .map_err(|e| FerroError::InvalidArgument(format!("invalid S3 endpoint URL: {e}")))?;
        let scheme = parsed.scheme().to_ascii_lowercase();
        if scheme != "http" && scheme != "https" {
            return Err(FerroError::InvalidArgument(
                "S3 endpoint URL must use http:// or https://".into(),
            ));
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(FerroError::InvalidArgument(
                "S3 endpoint URL must not contain embedded credentials".into(),
            ));
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err(FerroError::InvalidArgument(
                "S3 endpoint URL must not contain query or fragment".into(),
            ));
        }
        let host = parsed
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| FerroError::InvalidArgument("S3 endpoint URL missing host".into()))?;
        let host_port = match parsed.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_string(),
        };
        let base_path = parsed.path().trim_end_matches('/').to_string();

        let bucket = cfg.bucket.trim().to_string();
        if bucket.is_empty()
            || bucket.contains('/')
            || bucket.contains('\\')
            || bucket.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(FerroError::InvalidArgument(format!(
                "invalid S3 bucket '{bucket}'"
            )));
        }

        let region = cfg.region.trim().to_string();
        if region.is_empty() || region.chars().any(|c| c.is_whitespace() || c.is_control()) {
            return Err(FerroError::InvalidArgument("invalid S3 region".into()));
        }
        if cfg.access_key.trim().is_empty() || cfg.secret_key.trim().is_empty() {
            return Err(FerroError::InvalidArgument(
                "S3 access_key and secret_key must be non-empty".into(),
            ));
        }

        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(cfg.connect_timeout_secs.max(1)))
            .timeout(Duration::from_secs(cfg.request_timeout_secs.max(5)))
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(8)
            .build()
            .map_err(|e| FerroError::Internal(anyhow!("failed to build S3 HTTP client: {e}")))?;

        Ok(Self {
            http,
            scheme,
            host_port,
            base_path,
            bucket,
            region,
            access_key: cfg.access_key,
            secret_key: cfg.secret_key,
            path_style: cfg.path_style,
        })
    }

    pub fn from_storage_config(cfg: &S3StorageConfig, label: &str) -> Result<Self> {
        let client_cfg = S3ClientConfig::from_storage_config(cfg, label)?;
        Self::new(client_cfg)
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    pub fn endpoint(&self) -> String {
        format!("{}://{}{}", self.scheme, self.host_port, self.base_path)
    }

    /// Build the `(host_header, canonical_uri, full_url)` tuple for path-style or virtual-host mode.
    fn build_request_target(
        &self,
        key: Option<&str>,
        query: &[(&str, &str)],
    ) -> (String, String, String) {
        let clean_key = key.unwrap_or("").trim_start_matches('/');
        let encoded_key = uri_encode(clean_key, false);

        let (host_header, canonical_uri) = if self.path_style {
            let encoded_bucket = uri_encode(&self.bucket, true);
            let uri = if encoded_key.is_empty() {
                format!("{}/{}", self.base_path, encoded_bucket)
            } else {
                format!("{}/{}/{}", self.base_path, encoded_bucket, encoded_key)
            };
            (self.host_port.clone(), uri)
        } else {
            let host = format!("{}.{}", self.bucket, self.host_port);
            let uri = if encoded_key.is_empty() {
                if self.base_path.is_empty() {
                    "/".to_string()
                } else {
                    format!("{}/", self.base_path)
                }
            } else {
                format!("{}/{}", self.base_path, encoded_key)
            };
            (host, uri)
        };

        let canonical_query = build_canonical_query(query);
        let full_url = if canonical_query.is_empty() {
            format!("{}://{}{}", self.scheme, host_header, canonical_uri)
        } else {
            format!(
                "{}://{}{}?{}",
                self.scheme, host_header, canonical_uri, canonical_query
            )
        };
        (host_header, canonical_uri, full_url)
    }

    fn sign_headers(
        &self,
        method: &str,
        key: Option<&str>,
        query: &[(&str, &str)],
        extra_headers: &[(&str, &str)],
        payload_sha256: &str,
        now: DateTime<Utc>,
    ) -> Result<(String, HeaderMap)> {
        let (host_header, canonical_uri, full_url) = self.build_request_target(key, query);
        let canonical_query = build_canonical_query(query);
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = &amz_date[..8];

        let mut signed_pairs: Vec<(String, String)> = Vec::with_capacity(3 + extra_headers.len());
        signed_pairs.push(("host".to_string(), host_header));
        signed_pairs.push((
            "x-amz-content-sha256".to_string(),
            payload_sha256.to_string(),
        ));
        signed_pairs.push(("x-amz-date".to_string(), amz_date.clone()));
        for (name, val) in extra_headers {
            let lower = name.trim().to_ascii_lowercase();
            let norm_val = collapse_spaces(val);
            signed_pairs.push((lower, norm_val));
        }
        signed_pairs.sort_by(|a, b| a.0.cmp(&b.0));

        let mut canonical_headers = String::new();
        let mut signed_header_names = Vec::with_capacity(signed_pairs.len());
        for (k, v) in &signed_pairs {
            canonical_headers.push_str(k);
            canonical_headers.push(':');
            canonical_headers.push_str(v);
            canonical_headers.push('\n');
            signed_header_names.push(k.as_str());
        }
        let signed_headers = signed_header_names.join(";");

        let canonical_request = format!(
            "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_sha256}"
        );
        let canonical_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
        let scope = format!("{date_stamp}/{}/s3/aws4_request", self.region);
        let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{canonical_hash}");

        let k_secret = format!("AWS4{}", self.secret_key);
        let k_date = hmac_sha256(k_secret.as_bytes(), date_stamp.as_bytes());
        let k_region = hmac_sha256(&k_date, self.region.as_bytes());
        let k_service = hmac_sha256(&k_region, b"s3");
        let k_signing = hmac_sha256(&k_service, b"aws4_request");
        let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.access_key
        );

        let mut headers = HeaderMap::new();
        for (k, v) in &signed_pairs {
            if k == "host" {
                continue;
            }
            let hname = HeaderName::from_bytes(k.as_bytes())
                .map_err(|e| FerroError::Internal(anyhow!("invalid S3 header name '{k}': {e}")))?;
            let hval = HeaderValue::from_str(v)
                .map_err(|e| FerroError::Internal(anyhow!("invalid S3 header value '{k}': {e}")))?;
            headers.insert(hname, hval);
        }
        let auth_val = HeaderValue::from_str(&authorization)
            .map_err(|e| FerroError::Internal(anyhow!("invalid authorization header: {e}")))?;
        headers.insert(reqwest::header::AUTHORIZATION, auth_val);

        Ok((full_url, headers))
    }

    /// Upload an in-memory object via `PutObject`.
    pub async fn put_object(&self, key: &str, body: Bytes, content_type: &str) -> Result<()> {
        let payload_sha256 = hex::encode(Sha256::digest(&body));
        let len_str = body.len().to_string();
        let (url, headers) = self.sign_headers(
            "PUT",
            Some(key),
            &[],
            &[("content-length", &len_str), ("content-type", content_type)],
            &payload_sha256,
            Utc::now(),
        )?;

        let resp = self
            .http
            .put(&url)
            .headers(headers)
            .body(body)
            .send()
            .await
            .map_err(|e| FerroError::Internal(anyhow!("S3 PutObject '{key}' failed: {e}")))?;

        let status = resp.status();
        if !status.is_success() {
            let body_text = read_error_snippet(resp).await;
            return Err(map_s3_status_error("PutObject", key, status, &body_text));
        }
        Ok(())
    }

    /// Upload a streaming object via `PutObject` with precomputed byte length and SHA-256 hex digest.
    pub async fn put_object_stream(
        &self,
        key: &str,
        stream: ByteStream,
        content_length: u64,
        payload_sha256_hex: &str,
        content_type: &str,
    ) -> Result<()> {
        let len_str = content_length.to_string();
        let (url, headers) = self.sign_headers(
            "PUT",
            Some(key),
            &[],
            &[("content-length", &len_str), ("content-type", content_type)],
            payload_sha256_hex,
            Utc::now(),
        )?;

        let resp = self
            .http
            .put(&url)
            .headers(headers)
            .body(reqwest::Body::wrap_stream(stream))
            .send()
            .await
            .map_err(|e| {
                FerroError::Internal(anyhow!("S3 PutObject stream '{key}' failed: {e}"))
            })?;

        let status = resp.status();
        if !status.is_success() {
            let body_text = read_error_snippet(resp).await;
            return Err(map_s3_status_error("PutObject", key, status, &body_text));
        }
        Ok(())
    }

    /// Fetch an object (optionally a byte range) via `GetObject`. Returns `None` on `404 Not Found`.
    pub async fn get_object(
        &self,
        key: &str,
        range: Option<ByteRange>,
    ) -> Result<Option<S3ObjectResponse>> {
        let range_hdr = range.map(|r| match r.end {
            Some(end) => format!("bytes={}-{end}", r.start),
            None => format!("bytes={}-", r.start),
        });
        let extra: Vec<(&str, &str)> = match range_hdr.as_deref() {
            Some(rh) => vec![("range", rh)],
            None => Vec::new(),
        };
        let (url, headers) = self.sign_headers(
            "GET",
            Some(key),
            &[],
            &extra,
            EMPTY_PAYLOAD_SHA256,
            Utc::now(),
        )?;

        let resp = self
            .http
            .get(&url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| FerroError::Internal(anyhow!("S3 GetObject '{key}' failed: {e}")))?;

        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if status == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
            return Err(FerroError::InvalidArgument(
                "requested range not satisfiable".into(),
            ));
        }
        if !status.is_success() {
            let body_text = read_error_snippet(resp).await;
            return Err(map_s3_status_error("GetObject", key, status, &body_text));
        }

        let content_length = resp
            .headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());
        let content_range = resp
            .headers()
            .get(reqwest::header::CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_content_range);
        let etag = resp
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim_matches('"').to_string());
        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);

        let stream: ByteStream = Box::pin(resp.bytes_stream().map_err(std::io::Error::other));
        Ok(Some(S3ObjectResponse {
            stream,
            content_length,
            content_range,
            etag,
            content_type,
        }))
    }

    /// Convenience helper to fetch a small object into memory via `GetObject`.
    pub async fn get_object_bytes(&self, key: &str) -> Result<Option<Bytes>> {
        use futures_util::StreamExt;
        let Some(mut obj) = self.get_object(key, None).await? else {
            return Ok(None);
        };
        let mut buf = Vec::with_capacity(obj.content_length.unwrap_or(0) as usize);
        while let Some(chunk) = obj.stream.next().await {
            let data =
                chunk.map_err(|e| FerroError::Internal(anyhow!("read S3 stream '{key}': {e}")))?;
            buf.extend_from_slice(&data);
        }
        Ok(Some(Bytes::from(buf)))
    }

    /// Query object existence and headers via `HeadObject`. Returns `None` on `404 Not Found`.
    pub async fn head_object(&self, key: &str) -> Result<Option<S3HeadResult>> {
        let (url, headers) = self.sign_headers(
            "HEAD",
            Some(key),
            &[],
            &[],
            EMPTY_PAYLOAD_SHA256,
            Utc::now(),
        )?;

        let resp = self
            .http
            .head(&url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| FerroError::Internal(anyhow!("S3 HeadObject '{key}' failed: {e}")))?;

        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(map_s3_status_error("HeadObject", key, status, ""));
        }

        let content_length = resp
            .headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());
        let etag = resp
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim_matches('"').to_string());
        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);

        Ok(Some(S3HeadResult {
            content_length,
            etag,
            content_type,
        }))
    }

    /// Delete an object via `DeleteObject`. Returns `false` if the server returned `404 Not Found`.
    pub async fn delete_object(&self, key: &str) -> Result<bool> {
        let (url, headers) = self.sign_headers(
            "DELETE",
            Some(key),
            &[],
            &[],
            EMPTY_PAYLOAD_SHA256,
            Utc::now(),
        )?;

        let resp = self
            .http
            .delete(&url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| FerroError::Internal(anyhow!("S3 DeleteObject '{key}' failed: {e}")))?;

        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(false);
        }
        if !status.is_success() {
            let body_text = read_error_snippet(resp).await;
            return Err(map_s3_status_error("DeleteObject", key, status, &body_text));
        }
        Ok(true)
    }

    /// List objects via `ListObjectsV2` (`?list-type=2`).
    pub async fn list_objects_v2(
        &self,
        prefix: Option<&str>,
        continuation_token: Option<&str>,
        max_keys: Option<usize>,
    ) -> Result<ListObjectsV2Output> {
        let max_keys_str = max_keys.map(|n| n.to_string());
        let mut query: Vec<(&str, &str)> = vec![("list-type", "2")];
        if let Some(p) = prefix.filter(|s| !s.is_empty()) {
            query.push(("prefix", p));
        }
        if let Some(tok) = continuation_token.filter(|s| !s.is_empty()) {
            query.push(("continuation-token", tok));
        }
        if let Some(ref mk) = max_keys_str {
            query.push(("max-keys", mk.as_str()));
        }

        let (url, headers) =
            self.sign_headers("GET", None, &query, &[], EMPTY_PAYLOAD_SHA256, Utc::now())?;

        let resp = self
            .http
            .get(&url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| FerroError::Internal(anyhow!("S3 ListObjectsV2 failed: {e}")))?;

        let status = resp.status();
        if !status.is_success() {
            let body_text = read_error_snippet(resp).await;
            return Err(map_s3_status_error(
                "ListObjectsV2",
                prefix.unwrap_or(""),
                status,
                &body_text,
            ));
        }

        let xml = resp
            .text()
            .await
            .map_err(|e| FerroError::Internal(anyhow!("read S3 ListObjectsV2 XML: {e}")))?;
        parse_list_objects_v2_xml(&xml)
    }

    /// Paginate through all objects matching `prefix` using `ListObjectsV2`.
    pub async fn list_all_objects(&self, prefix: Option<&str>) -> Result<Vec<S3ObjectEntry>> {
        let mut all = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let page = self
                .list_objects_v2(prefix, token.as_deref(), Some(1000))
                .await?;
            all.extend(page.objects);
            if !page.is_truncated {
                break;
            }
            match page.next_continuation_token {
                Some(next) if !next.is_empty() && Some(&next) != token.as_ref() => {
                    token = Some(next);
                }
                _ => break,
            }
        }
        Ok(all)
    }
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = <HmacSha256 as Mac>::new_from_slice(key).expect("HMAC accepts any key size");
    mac.update(data);
    let result = mac.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&result);
    out
}

/// Percent-encode a string following AWS SigV4 URI encoding rules.
pub(crate) fn uri_encode(input: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        let unreserved = b.is_ascii_alphanumeric()
            || matches!(b, b'-' | b'.' | b'_' | b'~')
            || (!encode_slash && b == b'/');
        if unreserved {
            out.push(b as char);
        } else {
            out.push('%');
            let hi = b >> 4;
            let lo = b & 0x0f;
            out.push(hex_upper(hi));
            out.push(hex_upper(lo));
        }
    }
    out
}

fn hex_upper(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        10..=15 => (b'A' + (nibble - 10)) as char,
        _ => unreachable!(),
    }
}

fn build_canonical_query(query: &[(&str, &str)]) -> String {
    if query.is_empty() {
        return String::new();
    }
    let mut encoded: Vec<(String, String)> = query
        .iter()
        .map(|(k, v)| (uri_encode(k, true), uri_encode(v, true)))
        .collect();
    encoded.sort();
    encoded
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn collapse_spaces(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut prev_space = false;
    for ch in raw.trim().chars() {
        if ch.is_ascii_whitespace() {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            out.push(ch);
            prev_space = false;
        }
    }
    out
}

fn parse_content_range(raw: &str) -> Option<(u64, u64)> {
    let trimmed = raw.trim().strip_prefix("bytes ")?;
    let (range_part, _) = trimmed.split_once('/')?;
    let (start_s, end_s) = range_part.split_once('-')?;
    let start = start_s.trim().parse::<u64>().ok()?;
    let end = end_s.trim().parse::<u64>().ok()?;
    Some((start, end))
}

async fn read_error_snippet(resp: reqwest::Response) -> String {
    match resp.text().await {
        Ok(text) => text.chars().take(512).collect(),
        Err(_) => String::new(),
    }
}

fn map_s3_status_error(
    op: &str,
    key: &str,
    status: reqwest::StatusCode,
    body_text: &str,
) -> FerroError {
    if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN {
        FerroError::Unauthorized(format!(
            "S3 {op} '{key}' rejected with {status}: {body_text}"
        ))
    } else {
        FerroError::Internal(anyhow!(
            "S3 {op} '{key}' returned status {status}: {body_text}"
        ))
    }
}

/// Extract the text inside `<tag>...</tag>` (or `<ns:tag>...</ns:tag>`) starting from `xml`.
fn extract_xml_tag<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
    let open_exact = format!("<{tag}>");
    let open_attr = format!("<{tag} ");
    let close_tag = format!("</{tag}>");

    let start_idx = if let Some(pos) = xml.find(&open_exact) {
        pos + open_exact.len()
    } else {
        let pos = xml.find(&open_attr)?;
        let rest = &xml[pos..];
        let gt = rest.find('>')?;
        pos + gt + 1
    };

    let rest = &xml[start_idx..];
    let end_rel = rest.find(&close_tag)?;
    Some(&rest[..end_rel])
}

fn unescape_xml(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        let after = &rest[amp + 1..];
        if let Some(semi) = after.find(';') {
            let entity = &after[..semi];
            let decoded = match entity {
                "amp" => Some('&'),
                "lt" => Some('<'),
                "gt" => Some('>'),
                "quot" => Some('"'),
                "apos" => Some('\''),
                _ if entity.starts_with("#x") || entity.starts_with("#X") => {
                    u32::from_str_radix(&entity[2..], 16)
                        .ok()
                        .and_then(char::from_u32)
                }
                _ if entity.starts_with('#') => {
                    entity[1..].parse::<u32>().ok().and_then(char::from_u32)
                }
                _ => None,
            };
            if let Some(ch) = decoded {
                out.push(ch);
                rest = &after[semi + 1..];
                continue;
            }
        }
        out.push('&');
        rest = after;
    }
    out.push_str(rest);
    out
}

pub(crate) fn parse_list_objects_v2_xml(xml: &str) -> Result<ListObjectsV2Output> {
    let is_truncated = extract_xml_tag(xml, "IsTruncated")
        .map(|s| s.trim().eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let next_continuation_token = extract_xml_tag(xml, "NextContinuationToken")
        .map(|s| unescape_xml(s.trim()))
        .filter(|s| !s.is_empty());

    let mut objects = Vec::new();
    let mut cursor = xml;
    while let Some(start) = cursor.find("<Contents>") {
        let after_start = &cursor[start + "<Contents>".len()..];
        let Some(end) = after_start.find("</Contents>") else {
            return Err(FerroError::Internal(anyhow!(
                "malformed S3 ListObjectsV2 XML: unclosed <Contents>"
            )));
        };
        let block = &after_start[..end];
        let key = extract_xml_tag(block, "Key")
            .map(|s| unescape_xml(s.trim()))
            .ok_or_else(|| {
                FerroError::Internal(anyhow!("malformed S3 <Contents>: missing <Key>"))
            })?;
        let size = extract_xml_tag(block, "Size")
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0);
        let last_modified = extract_xml_tag(block, "LastModified").map(|s| s.trim().to_string());
        let etag = extract_xml_tag(block, "ETag")
            .map(|s| unescape_xml(s.trim()).trim_matches('"').to_string())
            .filter(|s| !s.is_empty());

        objects.push(S3ObjectEntry {
            key,
            size,
            last_modified,
            etag,
        });
        cursor = &after_start[end + "</Contents>".len()..];
    }

    Ok(ListObjectsV2Output {
        objects,
        is_truncated,
        next_continuation_token,
    })
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn sigv4_signing_and_host_modes() {
        let client_path = S3Client::new(S3ClientConfig {
            endpoint: "http://127.0.0.1:9000".into(),
            bucket: "ferro-bucket".into(),
            region: "us-east-1".into(),
            access_key: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            path_style: true,
            connect_timeout_secs: 5,
            request_timeout_secs: 30,
        })
        .unwrap();

        let now = Utc.with_ymd_and_hms(2026, 12, 6, 9, 30, 0).unwrap();
        let (url, headers) = client_path
            .sign_headers(
                "GET",
                Some("folder/hello world.txt"),
                &[("prefix", "a/b"), ("list-type", "2")],
                &[],
                EMPTY_PAYLOAD_SHA256,
                now,
            )
            .unwrap();
        assert_eq!(
            url,
            "http://127.0.0.1:9000/ferro-bucket/folder/hello%20world.txt?list-type=2&prefix=a%2Fb"
        );
        let auth = headers
            .get(reqwest::header::AUTHORIZATION)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(auth.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20261206/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature="
        ));

        let client_vhost = S3Client::new(S3ClientConfig {
            endpoint: "https://s3.us-west-2.amazonaws.com".into(),
            bucket: "my-vhost-bucket".into(),
            region: "us-west-2".into(),
            access_key: "test-key".into(),
            secret_key: "test-secret".into(),
            path_style: false,
            connect_timeout_secs: 5,
            request_timeout_secs: 30,
        })
        .unwrap();
        let (vhost_url, _) = client_vhost
            .sign_headers(
                "PUT",
                Some("blobs/ab/cd/abcd"),
                &[],
                &[("content-type", "application/octet-stream")],
                EMPTY_PAYLOAD_SHA256,
                now,
            )
            .unwrap();
        assert_eq!(
            vhost_url,
            "https://my-vhost-bucket.s3.us-west-2.amazonaws.com/blobs/ab/cd/abcd"
        );
    }

    #[test]
    fn list_objects_v2_xml_parses_entries_and_entities() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>bucket</Name>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>tok&amp;1</NextContinuationToken>
  <Contents>
    <Key>blobs/ab/cd/a&amp;b.bin</Key>
    <LastModified>2026-12-06T09:00:00.000Z</LastModified>
    <ETag>&quot;deadbeef&quot;</ETag>
    <Size>42</Size>
  </Contents>
</ListBucketResult>"#;

        let parsed = parse_list_objects_v2_xml(xml).unwrap();
        assert!(parsed.is_truncated);
        assert_eq!(parsed.next_continuation_token.as_deref(), Some("tok&1"));
        assert_eq!(parsed.objects.len(), 1);
        assert_eq!(parsed.objects[0].key, "blobs/ab/cd/a&b.bin");
        assert_eq!(parsed.objects[0].size, 42);
        assert_eq!(parsed.objects[0].etag.as_deref(), Some("deadbeef"));
    }
}
