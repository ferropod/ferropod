use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::TryStreamExt;
use http::{header, HeaderValue, Uri};
use http_body_util::{BodyDataStream, BodyExt, StreamBody};
use hyper::body::{Body as _, Frame};
use wasmtime_wasi_http::{RequestOptions, WasiBody, WasiHttpHooks};

const CLOUD_METADATA_IPV4: Ipv4Addr = Ipv4Addr::new(169, 254, 169, 254);
const AWS_ECS_METADATA_IPV4: Ipv4Addr = Ipv4Addr::new(169, 254, 170, 2);
const ALIYUN_METADATA_IPV4: Ipv4Addr = Ipv4Addr::new(100, 100, 100, 200);
const MAX_OUTBOUND_HTTP_TIMEOUT: Duration = Duration::from_secs(30);

fn is_metadata_v4(v4: Ipv4Addr) -> bool {
    v4 == CLOUD_METADATA_IPV4 || v4 == AWS_ECS_METADATA_IPV4 || v4 == ALIYUN_METADATA_IPV4
}

fn v4_from_u16_pair(hi: u16, lo: u16) -> Ipv4Addr {
    Ipv4Addr::new((hi >> 8) as u8, hi as u8, (lo >> 8) as u8, lo as u8)
}

fn canonical_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(v6)),
        v4 @ IpAddr::V4(_) => v4,
    }
}

pub(super) fn is_cloud_metadata_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_metadata_v4(v4),
        IpAddr::V6(v6) => {
            if v6.to_ipv4_mapped().is_some_and(is_metadata_v4) {
                return true;
            }
            let segs = v6.segments();
            // AWS EC2 IMDSv2 IPv6 endpoint (fd00:ec2::254)
            if segs == [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254] {
                return true;
            }
            let trailing_v4 = v4_from_u16_pair(segs[6], segs[7]);
            // IPv4-compatible (::/96), SIIT (::ffff:0:0:0/96), NAT64 well-known (64:ff9b::/96)
            let is_trailing_v4_prefix =
                (segs[..6] == [0, 0, 0, 0, 0, 0] && !v6.is_loopback() && !v6.is_unspecified())
                    || segs[..6] == [0, 0, 0, 0, 0xffff, 0]
                    || segs[..6] == [0x0064, 0xff9b, 0, 0, 0, 0];
            if is_trailing_v4_prefix && is_metadata_v4(trailing_v4) {
                return true;
            }
            // NAT64 local-use prefix (64:ff9b:1::/48, RFC 8215 / RFC 6052 layouts)
            if segs[..3] == [0x0064, 0xff9b, 0x0001] {
                let rfc6052_48 = Ipv4Addr::new(
                    (segs[3] >> 8) as u8,
                    segs[3] as u8,
                    (segs[4] >> 8) as u8,
                    (segs[5] >> 8) as u8,
                );
                if is_metadata_v4(trailing_v4)
                    || is_metadata_v4(v4_from_u16_pair(segs[3], segs[4]))
                    || is_metadata_v4(rfc6052_48)
                {
                    return true;
                }
            }
            // 6to4 (2002::/16) embeds IPv4 in segments 1..=2
            if segs[0] == 0x2002 && is_metadata_v4(v4_from_u16_pair(segs[1], segs[2])) {
                return true;
            }
            // Teredo (2001:0000::/32) embeds obfuscated (~ipv4) or raw IPv4 in segments 6..=7
            if segs[0] == 0x2001
                && segs[1] == 0x0000
                && (is_metadata_v4(v4_from_u16_pair(!segs[6], !segs[7]))
                    || is_metadata_v4(trailing_v4))
            {
                return true;
            }
            false
        }
    }
}

fn is_cloud_metadata_hostname(host_lower: &str) -> bool {
    host_lower == "metadata"
        || host_lower == "metadata.google.internal"
        || host_lower.ends_with(".metadata.google.internal")
        || host_lower == "instance-data"
}

pub(super) fn is_prohibited_outbound_ip(ip: IpAddr) -> bool {
    if is_cloud_metadata_ip(ip) {
        return true;
    }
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
            let segs = v6.segments();
            let is_link_local = (segs[0] & 0xffc0) == 0xfe80;
            let is_site_local = (segs[0] & 0xffc0) == 0xfec0;
            let is_unique_local = (segs[0] & 0xfe00) == 0xfc00;
            let is_documentation = segs[0] == 0x2001 && segs[1] == 0x0db8;
            let is_ipv4_compat =
                segs[..6] == [0, 0, 0, 0, 0, 0] && !v6.is_loopback() && !v6.is_unspecified();
            let is_siit = segs[..6] == [0, 0, 0, 0, 0xffff, 0];
            let is_nat64 =
                segs[..6] == [0x0064, 0xff9b, 0, 0, 0, 0] || segs[..3] == [0x0064, 0xff9b, 0x0001];
            let is_6to4 = segs[0] == 0x2002;
            // Covers 2001::/23 (Teredo 2001::/32, IETF Protocol Assignments, Benchmarking 2001:2::/48)
            let is_ietf_or_teredo_or_benchmark = segs[0] == 0x2001 && (segs[1] & 0xfe00) == 0;
            let is_discard = segs[..4] == [0x0100, 0, 0, 0];
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || is_link_local
                || is_site_local
                || is_unique_local
                || is_documentation
                || is_ipv4_compat
                || is_siit
                || is_nat64
                || is_6to4
                || is_ietf_or_teredo_or_benchmark
                || is_discard
        }
    }
}

pub(super) fn is_blocked_socket_addr(
    addr: SocketAddr,
    blocked_upstream: Option<SocketAddr>,
    allow_private_outbound: bool,
) -> bool {
    if is_cloud_metadata_ip(addr.ip()) {
        return true;
    }
    if let Some(blocked) = blocked_upstream {
        let target_ip = canonical_ip(addr.ip());
        let blocked_ip = canonical_ip(blocked.ip());
        let matches_blocked_ip = target_ip == blocked_ip
            || ((blocked_ip.is_loopback() || blocked_ip.is_unspecified())
                && target_ip.is_loopback());
        if addr.port() == blocked.port() && matches_blocked_ip {
            return true;
        }
    }
    !allow_private_outbound && is_prohibited_outbound_ip(addr.ip())
}

struct OutboundSsrfResolver {
    allow_private: bool,
}

impl reqwest::dns::Resolve for OutboundSsrfResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().trim_end_matches('.').to_string();
        let allow_private = self.allow_private;
        Box::pin(async move {
            let lookup = tokio::time::timeout(
                Duration::from_secs(10),
                tokio::net::lookup_host((host.as_str(), 0)),
            )
            .await
            .map_err(|_| -> Box<dyn std::error::Error + Send + Sync> {
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "DNS resolution timed out",
                ))
            })?
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?;
            let addrs: Vec<SocketAddr> = lookup.collect();
            if addrs.is_empty() {
                let err: Box<dyn std::error::Error + Send + Sync> = Box::new(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "DNS lookup returned no addresses",
                ));
                return Err(err);
            }
            if addrs.iter().any(|sa| {
                is_cloud_metadata_ip(sa.ip())
                    || (!allow_private && is_prohibited_outbound_ip(sa.ip()))
            }) {
                let err: Box<dyn std::error::Error + Send + Sync> = Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "destination IP prohibited",
                ));
                return Err(err);
            }
            let iter: reqwest::dns::Addrs = Box::new(addrs.into_iter());
            Ok(iter)
        })
    }
}

pub(super) fn build_outbound_http_client(
    allow_private: bool,
) -> std::result::Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .http1_only()
        .pool_max_idle_per_host(16)
        .connect_timeout(Duration::from_secs(10))
        .dns_resolver(Arc::new(OutboundSsrfResolver { allow_private }))
        .build()
}

type OutboundIoFuture = Box<
    dyn std::future::Future<Output = std::result::Result<(), wasmtime_wasi_http::Error>> + Send,
>;

async fn send_https_request(
    client: reqwest::Client,
    request: http::Request<WasiBody>,
    options: Option<RequestOptions>,
    max_timeout: Duration,
) -> std::result::Result<(http::Response<WasiBody>, OutboundIoFuture), wasmtime_wasi_http::Error> {
    let first_byte_timeout = options
        .and_then(|o| o.first_byte_timeout)
        .unwrap_or(max_timeout)
        .min(max_timeout);
    let between_bytes_timeout = options
        .and_then(|o| o.between_bytes_timeout)
        .unwrap_or(max_timeout)
        .min(max_timeout);

    let (parts, body) = request.into_parts();
    let url_str = parts.uri.to_string();
    let mut req_builder = client
        .request(parts.method, url_str)
        .headers(parts.headers)
        .timeout(max_timeout);
    if !body.is_end_stream() {
        let data_stream =
            BodyDataStream::new(body).map_err(|e| std::io::Error::other(e.to_string()));
        req_builder = req_builder.body(reqwest::Body::wrap_stream(data_stream));
    }

    let reqwest_res = match tokio::time::timeout(first_byte_timeout, req_builder.send()).await {
        Ok(Ok(res)) => res,
        Ok(Err(err)) => {
            let msg = format!("{err:#}").to_ascii_lowercase();
            let mapped = if err.is_timeout() {
                wasmtime_wasi_http::Error::ConnectionTimeout
            } else if msg.contains("certificate") || msg.contains("unknownissuer") {
                wasmtime_wasi_http::Error::TlsCertificateError
            } else if msg.contains("tls") || msg.contains("ssl") || msg.contains("handshake") {
                wasmtime_wasi_http::Error::TlsProtocolError
            } else if err.is_connect() {
                wasmtime_wasi_http::Error::ConnectionRefused
            } else {
                wasmtime_wasi_http::Error::InternalError(Some(err.to_string()))
            };
            return Err(mapped);
        }
        Err(_) => return Err(wasmtime_wasi_http::Error::ConnectionReadTimeout),
    };

    let status = reqwest_res.status();
    let version = reqwest_res.version();
    let headers = reqwest_res.headers().clone();

    let chunk_stream = futures_util::stream::unfold(
        (Some(reqwest_res), between_bytes_timeout),
        |(resp_opt, timeout_dur)| async move {
            let mut resp = resp_opt?;
            match tokio::time::timeout(timeout_dur, resp.chunk()).await {
                Ok(Ok(Some(bytes))) => Some((Ok(Frame::data(bytes)), (Some(resp), timeout_dur))),
                Ok(Ok(None)) => None,
                Ok(Err(e)) => Some((
                    Err(wasmtime_wasi_http::Error::InternalError(Some(
                        e.to_string(),
                    ))),
                    (None, timeout_dur),
                )),
                Err(_) => Some((
                    Err(wasmtime_wasi_http::Error::ConnectionReadTimeout),
                    (None, timeout_dur),
                )),
            }
        },
    );

    let mut http_res = http::Response::new(StreamBody::new(chunk_stream).boxed_unsync());
    *http_res.status_mut() = status;
    *http_res.version_mut() = version;
    *http_res.headers_mut() = headers;

    let io_done: OutboundIoFuture = Box::new(std::future::ready(Ok(())));
    Ok((http_res, io_done))
}

pub(super) struct FerroHttpHooks {
    pub(super) blocked_upstream: Option<SocketAddr>,
    pub(super) allow_private_outbound: bool,
    pub(super) outbound_http_used: Arc<AtomicU32>,
    pub(super) max_outbound_http: u32,
    pub(super) outbound_client: reqwest::Client,
    pub(super) invocation_deadline: tokio::time::Instant,
}

impl WasiHttpHooks for FerroHttpHooks {
    fn default_scheme(&mut self) -> Option<http::uri::Scheme> {
        Some(http::uri::Scheme::HTTP)
    }

    fn send_request(
        &mut self,
        mut request: http::Request<WasiBody>,
        mut options: Option<RequestOptions>,
        _fut: OutboundIoFuture,
    ) -> Box<
        dyn std::future::Future<
                Output = std::result::Result<
                    (http::Response<WasiBody>, OutboundIoFuture),
                    wasmtime_wasi_http::Error,
                >,
            > + Send,
    > {
        let blocked_upstream = self.blocked_upstream;
        let allow_private_outbound = self.allow_private_outbound;
        let outbound_http_used = self.outbound_http_used.clone();
        let max_outbound_http = self.max_outbound_http;
        let outbound_client = self.outbound_client.clone();
        let invocation_deadline = self.invocation_deadline;
        Box::new(async move {
            let remaining =
                invocation_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(wasmtime_wasi_http::Error::ConnectionTimeout);
            }
            let max_timeout = remaining.min(MAX_OUTBOUND_HTTP_TIMEOUT);
            let opts = options.get_or_insert(RequestOptions {
                connect_timeout: None,
                first_byte_timeout: None,
                between_bytes_timeout: None,
            });
            opts.connect_timeout =
                Some(opts.connect_timeout.unwrap_or(max_timeout).min(max_timeout));
            opts.first_byte_timeout = Some(
                opts.first_byte_timeout
                    .unwrap_or(max_timeout)
                    .min(max_timeout),
            );
            opts.between_bytes_timeout = Some(
                opts.between_bytes_timeout
                    .unwrap_or(max_timeout)
                    .min(max_timeout),
            );

            let used = outbound_http_used.fetch_add(1, Ordering::Relaxed);
            if used >= max_outbound_http {
                return Err(wasmtime_wasi_http::Error::HttpRequestDenied);
            }
            let Some(authority) = request.uri().authority().cloned() else {
                return Err(wasmtime_wasi_http::Error::HttpRequestUriInvalid);
            };
            let is_https = match request.uri().scheme() {
                Some(s) if *s == http::uri::Scheme::HTTPS => true,
                Some(s) if *s == http::uri::Scheme::HTTP => false,
                None => false,
                Some(_) => return Err(wasmtime_wasi_http::Error::HttpRequestUriInvalid),
            };
            let port = authority
                .port_u16()
                .unwrap_or(if is_https { 443 } else { 80 });
            let raw_host = authority.host();
            let host = raw_host
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(raw_host);

            if let Ok(ip) = host.parse::<IpAddr>() {
                if is_blocked_socket_addr(
                    SocketAddr::new(ip, port),
                    blocked_upstream,
                    allow_private_outbound,
                ) {
                    return Err(wasmtime_wasi_http::Error::DestinationIpProhibited);
                }
            } else {
                let host_lower = host.trim_end_matches('.').to_ascii_lowercase();
                if host_lower.is_empty() || is_cloud_metadata_hostname(&host_lower) {
                    return Err(wasmtime_wasi_http::Error::DestinationIpProhibited);
                }
                if !allow_private_outbound
                    && (host_lower == "localhost"
                        || host_lower.ends_with(".localhost")
                        || host_lower.ends_with(".internal")
                        || host_lower.ends_with(".local"))
                {
                    return Err(wasmtime_wasi_http::Error::DestinationIpProhibited);
                }
                let dns_timeout = options
                    .and_then(|o| o.connect_timeout)
                    .unwrap_or(max_timeout)
                    .min(Duration::from_secs(10))
                    .min(max_timeout);
                let lookup =
                    tokio::time::timeout(dns_timeout, tokio::net::lookup_host((host, port)))
                        .await
                        .map_err(|_| wasmtime_wasi_http::Error::DnsTimeout)?
                        .map_err(|_| wasmtime_wasi_http::Error::DestinationNotFound)?;
                let resolved: Vec<SocketAddr> = lookup.collect();
                if resolved.is_empty() {
                    return Err(wasmtime_wasi_http::Error::DestinationNotFound);
                }
                if resolved.iter().any(|addr| {
                    is_blocked_socket_addr(*addr, blocked_upstream, allow_private_outbound)
                }) {
                    return Err(wasmtime_wasi_http::Error::DestinationIpProhibited);
                }

                if is_https {
                    return send_https_request(outbound_client, request, options, max_timeout)
                        .await;
                }

                // For plaintext HTTP, pin the validated resolved address and fail closed if URI
                // rewriting fails so `default_send_request` can never perform a second DNS lookup.
                if !request.headers().contains_key(header::HOST) {
                    let hv = HeaderValue::from_str(authority.as_str())
                        .map_err(|_| wasmtime_wasi_http::Error::HttpRequestUriInvalid)?;
                    request.headers_mut().insert(header::HOST, hv);
                }
                let pinned = resolved
                    .iter()
                    .find(|addr| addr.is_ipv4())
                    .copied()
                    .unwrap_or(resolved[0]);
                let pinned_auth = pinned
                    .to_string()
                    .parse::<http::uri::Authority>()
                    .map_err(|_| wasmtime_wasi_http::Error::HttpRequestUriInvalid)?;
                let mut parts = request.uri().clone().into_parts();
                parts.authority = Some(pinned_auth);
                let pinned_uri = Uri::from_parts(parts)
                    .map_err(|_| wasmtime_wasi_http::Error::HttpRequestUriInvalid)?;
                *request.uri_mut() = pinned_uri;
            }

            let (res, io) = wasmtime_wasi_http::default_send_request(request, options).await?;
            Ok((
                res.map(BodyExt::boxed_unsync),
                Box::new(io) as OutboundIoFuture,
            ))
        })
    }
}
