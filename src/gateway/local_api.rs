use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use axum::{
    body::Body,
    http::{
        header, uri::Authority, HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode,
        Uri, Version,
    },
    response::{IntoResponse, Response},
};
use http_body_util::{LengthLimitError, Limited};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};

use crate::config::LocalApiConfig;
use crate::core::service::{normalize_host, PlatformService};
use crate::gateway::guard::canonical_ip;

#[derive(Clone)]
pub(super) struct LocalApiProxy {
    host: String,
    prefix: String,
    upstream: Authority,
    max_body_bytes: usize,
    client: Client<HttpConnector, Body>,
}

pub(crate) fn has_unsafe_path_segments(path: &str) -> bool {
    if !path.starts_with('/') || path.contains('\\') || path.contains('\0') || path.contains(';') {
        return true;
    }
    let bytes = path.as_bytes();
    for window in bytes.windows(3) {
        if matches!(
            window,
            b"%2e" | b"%2E" | b"%2f" | b"%2F" | b"%5c" | b"%5C" | b"%00" | b"%25" | b"%3b" | b"%3B"
        ) {
            return true;
        }
    }
    path.split('/').any(|seg| seg == "." || seg == "..")
}

impl LocalApiProxy {
    pub(super) fn new(config: &LocalApiConfig, max_body_bytes: usize) -> Self {
        let mut connector = HttpConnector::new();
        connector.set_connect_timeout(Some(Duration::from_secs(5)));
        Self {
            host: normalize_host(&config.host),
            prefix: config.prefix.clone(),
            upstream: config
                .upstream
                .to_string()
                .parse()
                .expect("valid socket address"),
            max_body_bytes,
            client: Client::builder(TokioExecutor::new()).build(connector),
        }
    }

    pub(super) fn matches(&self, host: &str, path: &str) -> bool {
        normalize_host(host) == self.host
            && !has_unsafe_path_segments(path)
            && path
                .strip_prefix(&self.prefix)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    }

    pub(super) async fn forward(&self, mut req: Request<Body>) -> Response {
        if req.method() == Method::CONNECT || req.headers().contains_key(header::UPGRADE) {
            return (
                StatusCode::METHOD_NOT_ALLOWED,
                "HTTP tunnels are unsupported",
            )
                .into_response();
        }
        if has_unsafe_path_segments(req.uri().path()) {
            return (StatusCode::BAD_REQUEST, "invalid request path").into_response();
        }
        if let Some(content_length) = req
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
        {
            if content_length > self.max_body_bytes as u64 {
                return (StatusCode::PAYLOAD_TOO_LARGE, "request body too large").into_response();
            }
        }

        let Some(path_and_query) = req.uri().path_and_query().cloned() else {
            return (StatusCode::BAD_REQUEST, "invalid request path").into_response();
        };
        let Ok(uri) = Uri::builder()
            .scheme("http")
            .authority(self.upstream.clone())
            .path_and_query(path_and_query)
            .build()
        else {
            return (StatusCode::BAD_REQUEST, "invalid request path").into_response();
        };

        if let Ok(hv) = HeaderValue::from_str(self.upstream.as_str()) {
            req.headers_mut().insert(header::HOST, hv);
        }

        *req.uri_mut() = uri;
        *req.version_mut() = Version::HTTP_11;
        strip_hop_headers(req.headers_mut());
        for name in [
            "forwarded",
            "x-forwarded-for",
            "x-forwarded-host",
            "x-forwarded-proto",
            "x-forwarded-port",
            "x-real-ip",
        ] {
            req.headers_mut().remove(name);
        }

        let body = std::mem::take(req.body_mut());
        *req.body_mut() = Body::new(Limited::new(body, self.max_body_bytes));

        match tokio::time::timeout(Duration::from_secs(30), self.client.request(req)).await {
            Ok(Ok(mut res)) => {
                strip_hop_headers(res.headers_mut());
                res.map(Body::new)
            }
            Ok(Err(err)) => {
                let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(&err);
                while let Some(source) = cur {
                    if source.is::<LengthLimitError>() {
                        return (StatusCode::PAYLOAD_TOO_LARGE, "request body too large")
                            .into_response();
                    }
                    cur = source.source();
                }
                tracing::debug!(%err, upstream = %self.upstream, "local API request failed");
                (StatusCode::BAD_GATEWAY, "local API unavailable").into_response()
            }
            Err(_) => (StatusCode::GATEWAY_TIMEOUT, "local API request timed out").into_response(),
        }
    }
}

fn is_protected_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "host" | "content-length" | "content-type" | "authorization" | "cookie" | "x-request-id"
    )
}

pub(super) fn strip_hop_headers(headers: &mut HeaderMap) {
    let connection_headers: Vec<_> = headers
        .get_all(header::CONNECTION)
        .iter()
        .flat_map(|value| value.as_bytes().split(|byte| *byte == b','))
        .filter_map(|name| HeaderName::from_bytes(name.trim_ascii()).ok())
        .filter(|name| !is_protected_header(name))
        .collect();
    for name in connection_headers {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-connection",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

fn dynamic_proxy_client() -> &'static reqwest::Client {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .read_timeout(Duration::from_secs(60))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("valid reqwest dynamic proxy client")
    })
}

fn embedded_ipv4(v6: std::net::Ipv6Addr) -> Option<Ipv4Addr> {
    if let Some(mapped) = v6.to_ipv4_mapped() {
        return Some(mapped);
    }
    let segs = v6.segments();
    // NAT64 well-known 64:ff9b::/96 and local-use 64:ff9b:1::/48
    if (segs[0] == 0x0064 && segs[1] == 0xff9b && segs[2..6] == [0, 0, 0, 0])
        || (segs[0] == 0x0064 && segs[1] == 0xff9b && segs[2] == 1)
    {
        return Some(Ipv4Addr::new(
            (segs[6] >> 8) as u8,
            segs[6] as u8,
            (segs[7] >> 8) as u8,
            segs[7] as u8,
        ));
    }
    // 6to4 2002::/16
    if segs[0] == 0x2002 {
        return Some(Ipv4Addr::new(
            (segs[1] >> 8) as u8,
            segs[1] as u8,
            (segs[2] >> 8) as u8,
            segs[2] as u8,
        ));
    }
    // Teredo 2001:0000::/32 (obfuscated client IPv4 in ~segs[6..8])
    if segs[0] == 0x2001 && segs[1] == 0x0000 {
        return Some(Ipv4Addr::new(
            !(segs[6] >> 8) as u8,
            !(segs[6] as u8),
            !(segs[7] >> 8) as u8,
            !(segs[7] as u8),
        ));
    }
    None
}

fn is_cloud_metadata_ip(ip: IpAddr) -> bool {
    match canonical_ip(ip) {
        IpAddr::V4(v4) => v4 == Ipv4Addr::new(169, 254, 169, 254),
        IpAddr::V6(v6) => {
            if let Some(v4) = embedded_ipv4(v6) {
                if v4 == Ipv4Addr::new(169, 254, 169, 254) {
                    return true;
                }
            }
            let segs = v6.segments();
            segs == [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254]
        }
    }
}

fn is_prohibited_private_ip(ip: IpAddr) -> bool {
    match canonical_ip(ip) {
        IpAddr::V4(v4) => {
            let octets = v4.octets();
            let is_cgnat = octets[0] == 100 && (octets[1] & 0b1100_0000) == 64;
            let is_this_net = octets[0] == 0;
            let is_benchmark = octets[0] == 198 && matches!(octets[1], 18 | 19);
            let is_reserved = octets[0] >= 240;
            v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_documentation()
                || v4.is_unspecified()
                || v4.is_multicast()
                || is_cgnat
                || is_this_net
                || is_benchmark
                || is_reserved
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = embedded_ipv4(v6) {
                return is_prohibited_private_ip(IpAddr::V4(v4));
            }
            let segs = v6.segments();
            let is_link_local = (segs[0] & 0xffc0) == 0xfe80;
            let is_unique_local = (segs[0] & 0xfe00) == 0xfc00;
            let is_site_local = (segs[0] & 0xffc0) == 0xfec0;
            let is_documentation = segs[0] == 0x2001 && segs[1] == 0x0db8;
            let is_discard = segs[0] == 0x0100 && segs[1..4] == [0, 0, 0];
            let is_ietf_benchmark = segs[0] == 0x2001 && (segs[1] & 0xfffe) == 0x0002;
            let is_ipv4_compat =
                segs[..6] == [0, 0, 0, 0, 0, 0] && !v6.is_loopback() && !v6.is_unspecified();
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || is_link_local
                || is_unique_local
                || is_site_local
                || is_documentation
                || is_discard
                || is_ietf_benchmark
                || is_ipv4_compat
        }
    }
}

fn is_blocked_dynamic_upstream_addr(
    addr: SocketAddr,
    own_listeners: &[SocketAddr],
    blocked_local_api: Option<SocketAddr>,
    allow_private: bool,
) -> bool {
    let ip = canonical_ip(addr.ip());
    if is_cloud_metadata_ip(ip) {
        return true;
    }
    if let Some(local_up) = blocked_local_api {
        if addr.port() == local_up.port() && ip == canonical_ip(local_up.ip()) {
            return true;
        }
    }
    if own_listeners.iter().any(|listener| {
        listener.port() != 0
            && listener.port() == addr.port()
            && (canonical_ip(listener.ip()) == ip
                || (listener.ip().is_unspecified() && is_prohibited_private_ip(ip)))
    }) {
        return true;
    }
    !allow_private && is_prohibited_private_ip(ip)
}

fn collect_own_listeners(svc: &PlatformService) -> Vec<SocketAddr> {
    let mut listeners = vec![svc.config().bind_addr];
    if let Some(https_bind) = svc.config().tls.https_bind {
        listeners.push(https_bind);
    }
    if let Some(rt_https) = svc
        .tls_runtime_snapshot()
        .https_bind
        .as_deref()
        .and_then(|s| s.parse::<SocketAddr>().ok())
    {
        if !listeners.contains(&rt_https) {
            listeners.push(rt_https);
        }
    }
    listeners
}

/// Forward an HTTP request matching a dynamic per-route reverse proxy (`http://` or `https://`).
pub(super) async fn forward_dynamic_upstream(
    svc: &PlatformService,
    upstream_base: &str,
    max_body_bytes: usize,
    req: Request<Body>,
) -> Response {
    use axum::body::HttpBody as _;

    if req.method() == Method::CONNECT || req.headers().contains_key(header::UPGRADE) {
        return (
            StatusCode::METHOD_NOT_ALLOWED,
            "HTTP tunnels are unsupported",
        )
            .into_response();
    }
    if has_unsafe_path_segments(req.uri().path()) {
        return (StatusCode::BAD_REQUEST, "invalid request path").into_response();
    }
    if let Some(content_length) = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
    {
        if content_length > max_body_bytes as u64 {
            return (StatusCode::PAYLOAD_TOO_LARGE, "request body too large").into_response();
        }
    }

    let Ok(base_uri) = upstream_base.trim().parse::<Uri>() else {
        return (StatusCode::BAD_GATEWAY, "invalid upstream URL").into_response();
    };
    let is_https = match base_uri.scheme_str() {
        Some("https") => true,
        Some("http") => false,
        _ => return (StatusCode::BAD_GATEWAY, "unsupported upstream scheme").into_response(),
    };
    let Some(authority) = base_uri.authority() else {
        return (StatusCode::BAD_GATEWAY, "missing upstream authority").into_response();
    };
    if authority.as_str().contains('@')
        || base_uri
            .path_and_query()
            .is_some_and(|pq| pq.query().is_some())
    {
        return (StatusCode::BAD_GATEWAY, "invalid upstream URL").into_response();
    }

    let port = authority
        .port_u16()
        .unwrap_or(if is_https { 443 } else { 80 });
    let raw_host = authority.host();
    let host = raw_host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(raw_host);

    let allow_private =
        svc.config().wasm_allow_private_outbound || svc.effective_wasm_allow_private_outbound();
    let own_listeners = collect_own_listeners(svc);
    let blocked_local_api = svc.config().local_api.as_ref().map(|c| c.upstream);

    let (resolved_addrs, is_ip_literal) = if let Ok(ip) = host.parse::<IpAddr>() {
        let sock = SocketAddr::new(ip, port);
        if is_blocked_dynamic_upstream_addr(sock, &own_listeners, blocked_local_api, allow_private)
        {
            return (StatusCode::FORBIDDEN, "upstream destination prohibited").into_response();
        }
        (vec![sock], true)
    } else {
        let host_lower = host.trim_end_matches('.').to_ascii_lowercase();
        if !allow_private
            && (host_lower == "localhost"
                || host_lower.ends_with(".localhost")
                || host_lower.ends_with(".internal"))
        {
            return (StatusCode::FORBIDDEN, "upstream destination prohibited").into_response();
        }
        let Ok(Ok(addrs_iter)) = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::net::lookup_host((host, port)),
        )
        .await
        else {
            return (StatusCode::BAD_GATEWAY, "upstream DNS resolution failed").into_response();
        };
        let addrs: Vec<SocketAddr> = addrs_iter.collect();
        if addrs.is_empty() {
            return (StatusCode::BAD_GATEWAY, "upstream DNS resolution failed").into_response();
        }
        if addrs.iter().any(|&sock| {
            is_blocked_dynamic_upstream_addr(sock, &own_listeners, blocked_local_api, allow_private)
        }) {
            return (StatusCode::FORBIDDEN, "upstream destination prohibited").into_response();
        }
        (addrs, false)
    };

    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    let base_path = base_uri.path().trim_end_matches('/');
    let Ok(parsed_method) = reqwest::Method::from_bytes(req.method().as_str().as_bytes()) else {
        return (StatusCode::BAD_REQUEST, "unsupported HTTP method").into_response();
    };

    let (parts, body) = req.into_parts();
    let mut req_headers = parts.headers;
    strip_hop_headers(&mut req_headers);
    for name in [
        "host",
        "content-length",
        "forwarded",
        "x-forwarded-for",
        "x-forwarded-host",
        "x-forwarded-proto",
        "x-forwarded-port",
        "x-real-ip",
    ] {
        req_headers.remove(name);
    }

    let mut builder = if !is_https && !is_ip_literal {
        let pinned = resolved_addrs
            .iter()
            .find(|a| a.is_ipv4())
            .copied()
            .unwrap_or(resolved_addrs[0]);
        let target_url = format!("http://{pinned}{base_path}{path_and_query}");
        let b = dynamic_proxy_client().request(parsed_method, target_url);
        if let Ok(hv) = reqwest::header::HeaderValue::from_str(authority.as_str()) {
            b.header(reqwest::header::HOST, hv)
        } else {
            b
        }
    } else if is_https && !is_ip_literal {
        let Ok(client) = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .read_timeout(Duration::from_secs(60))
            .redirect(reqwest::redirect::Policy::none())
            .resolve_to_addrs(host, &resolved_addrs)
            .build()
        else {
            return (StatusCode::BAD_GATEWAY, "upstream proxy unavailable").into_response();
        };
        let target_url = format!("https://{}{base_path}{path_and_query}", authority.as_str());
        client.request(parsed_method, target_url)
    } else {
        let scheme = if is_https { "https" } else { "http" };
        let target_url = format!(
            "{scheme}://{}{base_path}{path_and_query}",
            authority.as_str()
        );
        dynamic_proxy_client().request(parsed_method, target_url)
    };
    if body.size_hint().exact() != Some(0) {
        let limited_stream = Body::new(Limited::new(body, max_body_bytes)).into_data_stream();
        builder = builder.body(reqwest::Body::wrap_stream(limited_stream));
    }
    for (name, val) in &req_headers {
        if let Ok(v) = reqwest::header::HeaderValue::from_bytes(val.as_bytes()) {
            builder = builder.header(name.as_str(), v);
        }
    }

    match builder.send().await {
        Ok(up_resp) => {
            let status =
                StatusCode::from_u16(up_resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let mut out_headers = HeaderMap::new();
            for (k, v) in up_resp.headers() {
                if let (Ok(hn), Ok(hv)) = (
                    HeaderName::from_bytes(k.as_str().as_bytes()),
                    HeaderValue::from_bytes(v.as_bytes()),
                ) {
                    out_headers.append(hn, hv);
                }
            }
            strip_hop_headers(&mut out_headers);
            out_headers.remove(header::CONTENT_LENGTH);
            let mut resp = Response::builder().status(status);
            if let Some(h) = resp.headers_mut() {
                *h = out_headers;
            }
            resp.body(Body::from_stream(up_resp.bytes_stream()))
                .unwrap_or_else(|_| {
                    (StatusCode::BAD_GATEWAY, "invalid upstream response").into_response()
                })
        }
        Err(err) => {
            let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(&err);
            while let Some(source) = cur {
                if source.is::<LengthLimitError>() {
                    return (StatusCode::PAYLOAD_TOO_LARGE, "request body too large")
                        .into_response();
                }
                cur = source.source();
            }
            if err.is_timeout() {
                (StatusCode::GATEWAY_TIMEOUT, "upstream proxy timed out").into_response()
            } else {
                (StatusCode::BAD_GATEWAY, "upstream proxy unavailable").into_response()
            }
        }
    }
}
