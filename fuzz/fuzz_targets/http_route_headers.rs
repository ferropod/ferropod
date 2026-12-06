#![no_main]

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use arbitrary::Arbitrary;
use http::{header, HeaderMap, HeaderName, HeaderValue};
use libfuzzer_sys::fuzz_target;

use ferropod::gateway::blob_api::parse_byte_range;
use ferropod::gateway::guard::{
    client_ip_from_headers, extract_bearer_token, sanitize_request_id, verify_basic_auth,
};

#[derive(Arbitrary, Debug)]
struct HeaderInput {
    xff_values: Vec<String>,
    x_real_ip: Option<String>,
    authorization: Option<String>,
    query_token: Option<String>,
    request_id: String,
    range_header: String,
    total_size: u64,
    peer_octets: Option<[u8; 4]>,
    peer_v6_segments: Option<[u16; 8]>,
    trust_proxy: bool,
    extra_headers: Vec<(String, String)>,
    expected_user: String,
    expected_hash: String,
}

fuzz_target!(|input: HeaderInput| {
    let mut headers = HeaderMap::new();

    for val in input.xff_values.iter().take(8) {
        if let Ok(hv) = HeaderValue::from_str(val) {
            headers.append(HeaderName::from_static("x-forwarded-for"), hv);
        }
    }
    if let Some(ref real_ip) = input.x_real_ip {
        if let Ok(hv) = HeaderValue::from_str(real_ip) {
            headers.insert(HeaderName::from_static("x-real-ip"), hv);
        }
    }
    if let Some(ref auth) = input.authorization {
        if let Ok(hv) = HeaderValue::from_str(auth) {
            headers.insert(header::AUTHORIZATION, hv);
        }
    }
    for (k, v) in input.extra_headers.iter().take(8) {
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_bytes(v.as_bytes()),
        ) {
            headers.append(hn, hv);
        }
    }

    let peer_ip = match (input.peer_octets, input.peer_v6_segments) {
        (Some(o), _) => Some(IpAddr::V4(Ipv4Addr::from(o))),
        (None, Some(s)) => Some(IpAddr::V6(Ipv6Addr::from(s))),
        (None, None) => None,
    };

    let resolved_ip = client_ip_from_headers(&headers, peer_ip, input.trust_proxy);
    assert!(!resolved_ip.is_empty());

    let sanitized = sanitize_request_id(&input.request_id);
    assert!(sanitized.len() <= 128);
    assert!(sanitized
        .chars()
        .all(|c| c.is_ascii() && !c.is_ascii_control()));

    if let Some(tok) = extract_bearer_token(&headers, input.query_token.as_deref()) {
        assert!(!tok.trim().is_empty());
    }

    let _ = verify_basic_auth(&headers, &input.expected_user, &input.expected_hash);

    if let Some(range) = parse_byte_range(&input.range_header, input.total_size) {
        assert!(range.start < input.total_size);
        if let Some(end) = range.end {
            assert!(end >= range.start);
            assert!(end < input.total_size);
        }
    }
});
