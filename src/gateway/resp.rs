use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::{Buf, Bytes, BytesMut};
use chrono::Utc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use crate::core::model::{Caller, FerroError};
use crate::core::service::PlatformService;
use crate::gateway::guard::{is_auth_locked_out, record_auth_failure};

pub const DEFAULT_MAX_LINE_BYTES: usize = 64 * 1024;
pub const DEFAULT_MAX_ARRAY_LEN: usize = 4_096;
pub const DEFAULT_MAX_BULK_STRING_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(300);
pub const DEFAULT_MAX_CONNECTIONS: usize = 1_024;
const MAX_SCAN_CURSORS_PER_CONN: usize = 64;
const MAX_KEYS_RESULT: usize = 100_000;
const GRACEFUL_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
const PIPELINE_FLUSH_THRESHOLD: usize = 64 * 1024;

/// Runtime safety limits and timeouts for the Redis RESP2/RESP3 listener.
#[derive(Debug, Clone)]
pub struct RespOptions {
    pub max_line_bytes: usize,
    pub max_array_len: usize,
    pub max_bulk_bytes: usize,
    pub max_frame_bytes: usize,
    pub idle_timeout: Duration,
    pub max_connections: usize,
}

impl Default for RespOptions {
    fn default() -> Self {
        Self {
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
            max_array_len: DEFAULT_MAX_ARRAY_LEN,
            max_bulk_bytes: DEFAULT_MAX_BULK_STRING_BYTES,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            idle_timeout: DEFAULT_IDLE_TIMEOUT,
            max_connections: DEFAULT_MAX_CONNECTIONS,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RespProto {
    Resp2,
    Resp3,
}

#[derive(Debug, Clone)]
enum RespValue {
    SimpleString(String),
    Error(String),
    Integer(i64),
    BulkString(Bytes),
    Null,
    Array(Vec<RespValue>),
    Map(Vec<(RespValue, RespValue)>),
}

fn sanitize_resp_line(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if matches!(c, '\r' | '\n' | '\0') || c.is_control() {
                ' '
            } else {
                c
            }
        })
        .collect()
}

fn encode_resp(val: &RespValue, proto: RespProto, out: &mut BytesMut) {
    match val {
        RespValue::SimpleString(s) => {
            out.extend_from_slice(b"+");
            out.extend_from_slice(sanitize_resp_line(s).as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        RespValue::Error(s) => {
            out.extend_from_slice(b"-");
            out.extend_from_slice(sanitize_resp_line(s).as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        RespValue::Integer(n) => {
            out.extend_from_slice(format!(":{n}\r\n").as_bytes());
        }
        RespValue::BulkString(b) => {
            out.extend_from_slice(format!("${}\r\n", b.len()).as_bytes());
            out.extend_from_slice(b);
            out.extend_from_slice(b"\r\n");
        }
        RespValue::Null => match proto {
            RespProto::Resp2 => out.extend_from_slice(b"$-1\r\n"),
            RespProto::Resp3 => out.extend_from_slice(b"_\r\n"),
        },
        RespValue::Array(items) => {
            out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
            for item in items {
                encode_resp(item, proto, out);
            }
        }
        RespValue::Map(pairs) => match proto {
            RespProto::Resp3 => {
                out.extend_from_slice(format!("%{}\r\n", pairs.len()).as_bytes());
                for (k, v) in pairs {
                    encode_resp(k, proto, out);
                    encode_resp(v, proto, out);
                }
            }
            RespProto::Resp2 => {
                out.extend_from_slice(format!("*{}\r\n", pairs.len() * 2).as_bytes());
                for (k, v) in pairs {
                    encode_resp(k, proto, out);
                    encode_resp(v, proto, out);
                }
            }
        },
    }
}

#[derive(Debug)]
enum ParsedCommand {
    Empty,
    Complete(Vec<Bytes>),
}

fn parse_signed_ascii_i64(slice: &[u8]) -> Option<i64> {
    if slice.is_empty() {
        return None;
    }
    let s = std::str::from_utf8(slice).ok()?;
    if s.starts_with('+') {
        return None;
    }
    s.parse::<i64>().ok()
}

fn parse_unsigned_ascii_usize(slice: &[u8]) -> Option<usize> {
    if slice.is_empty() || !slice.iter().all(|b| b.is_ascii_digit()) {
        return None;
    }
    std::str::from_utf8(slice).ok()?.parse::<usize>().ok()
}

fn parse_inline_args(line: &[u8], max_args: usize) -> std::result::Result<Vec<Bytes>, String> {
    let mut args = Vec::new();
    let mut i = 0usize;
    let len = line.len();

    while i < len {
        while i < len && matches!(line[i], b' ' | b'\t') {
            i += 1;
        }
        if i >= len {
            break;
        }
        if args.len() >= max_args {
            return Err(format!(
                "Protocol error: argument count exceeds max {max_args}"
            ));
        }

        let mut cur = Vec::new();
        if line[i] == b'"' {
            i += 1;
            let mut closed = false;
            while i < len {
                let b = line[i];
                if b == b'"' {
                    i += 1;
                    closed = true;
                    break;
                } else if b == b'\\' && i + 1 < len {
                    i += 1;
                    let esc = match line[i] {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        other => other,
                    };
                    cur.push(esc);
                    i += 1;
                } else {
                    cur.push(b);
                    i += 1;
                }
            }
            if !closed {
                return Err("Protocol error: unbalanced quotes in inline request".into());
            }
            if i < len && !matches!(line[i], b' ' | b'\t') {
                return Err("Protocol error: unexpected character after closing quote".into());
            }
        } else if line[i] == b'\'' {
            i += 1;
            let mut closed = false;
            while i < len {
                let b = line[i];
                if b == b'\'' {
                    i += 1;
                    closed = true;
                    break;
                } else if b == b'\\'
                    && i + 1 < len
                    && (line[i + 1] == b'\'' || line[i + 1] == b'\\')
                {
                    i += 1;
                    cur.push(line[i]);
                    i += 1;
                } else {
                    cur.push(b);
                    i += 1;
                }
            }
            if !closed {
                return Err("Protocol error: unbalanced quotes in inline request".into());
            }
            if i < len && !matches!(line[i], b' ' | b'\t') {
                return Err("Protocol error: unexpected character after closing quote".into());
            }
        } else {
            while i < len && !matches!(line[i], b' ' | b'\t') {
                cur.push(line[i]);
                i += 1;
            }
        }
        args.push(Bytes::from(cur));
    }

    Ok(args)
}

fn try_parse_command(
    buf: &mut BytesMut,
    opts: &RespOptions,
) -> std::result::Result<Option<ParsedCommand>, String> {
    loop {
        if buf.starts_with(b"\r\n") {
            buf.advance(2);
        } else if buf.starts_with(b"\n") {
            buf.advance(1);
        } else {
            break;
        }
    }
    if buf.is_empty() {
        return Ok(None);
    }

    let first = buf[0];
    if first == b'*' {
        let Some(lf_idx) = buf.iter().position(|&b| b == b'\n') else {
            if buf.len() > opts.max_line_bytes {
                return Err("Protocol error: too big multibulk count string".into());
            }
            return Ok(None);
        };
        if lf_idx + 1 > opts.max_line_bytes {
            return Err("Protocol error: too big multibulk count string".into());
        }
        if lf_idx < 1 || buf[lf_idx - 1] != b'\r' {
            return Err("Protocol error: expected CRLF after multibulk length".into());
        }
        let Some(count) = parse_signed_ascii_i64(&buf[1..lf_idx - 1]) else {
            return Err("Protocol error: invalid multibulk length".into());
        };
        if count <= 0 {
            buf.advance(lf_idx + 1);
            return Ok(Some(ParsedCommand::Empty));
        }
        let count_usize = count as usize;
        if count_usize > opts.max_array_len {
            return Err(format!(
                "Protocol error: multibulk length {count_usize} exceeds max {}",
                opts.max_array_len
            ));
        }

        let mut pos = lf_idx + 1;
        let mut ranges = Vec::with_capacity(count_usize.min(opts.max_array_len));
        let mut total_payload = 0usize;

        for _ in 0..count_usize {
            if pos >= buf.len() {
                return Ok(None);
            }
            if buf[pos] != b'$' {
                return Err("Protocol error: expected '$' for bulk string".into());
            }
            let Some(rel_lf) = buf[pos + 1..].iter().position(|&b| b == b'\n') else {
                if buf.len() - pos > opts.max_line_bytes {
                    return Err("Protocol error: too big bulk count string".into());
                }
                return Ok(None);
            };
            let line_end = pos + 1 + rel_lf;
            if line_end - pos + 1 > opts.max_line_bytes {
                return Err("Protocol error: too big bulk count string".into());
            }
            if line_end <= pos + 1 || buf[line_end - 1] != b'\r' {
                return Err("Protocol error: expected CRLF after bulk length".into());
            }
            let Some(bulk_len) = parse_unsigned_ascii_usize(&buf[pos + 1..line_end - 1]) else {
                return Err("Protocol error: invalid bulk length".into());
            };
            if bulk_len > opts.max_bulk_bytes {
                return Err(format!(
                    "Protocol error: bulk length {bulk_len} exceeds max {}",
                    opts.max_bulk_bytes
                ));
            }
            total_payload = total_payload.saturating_add(bulk_len);
            if total_payload > opts.max_frame_bytes {
                return Err(format!(
                    "Protocol error: command frame size exceeds max {}",
                    opts.max_frame_bytes
                ));
            }

            let data_start = line_end + 1;
            let data_end = data_start
                .checked_add(bulk_len)
                .ok_or_else(|| "Protocol error: bulk length overflow".to_string())?;
            let next_pos = data_end
                .checked_add(2)
                .ok_or_else(|| "Protocol error: bulk length overflow".to_string())?;
            if buf.len() < next_pos {
                return Ok(None);
            }
            if buf[data_end] != b'\r' || buf[data_end + 1] != b'\n' {
                return Err("Protocol error: missing CRLF after bulk data".into());
            }
            ranges.push((data_start, data_end));
            pos = next_pos;
        }

        let frame = buf.split_to(pos).freeze();
        let args = ranges
            .into_iter()
            .map(|(start, end)| frame.slice(start..end))
            .collect();
        return Ok(Some(ParsedCommand::Complete(args)));
    }

    if matches!(
        first,
        b'+' | b'-'
            | b':'
            | b'$'
            | b'_'
            | b'#'
            | b','
            | b'('
            | b'!'
            | b'='
            | b'%'
            | b'~'
            | b'>'
            | b'|'
    ) {
        return Err("Protocol error: expected RESP array '*' or inline command".into());
    }

    let Some(lf_idx) = buf.iter().position(|&b| b == b'\n') else {
        if buf.len() > opts.max_line_bytes {
            return Err("Protocol error: too big inline request".into());
        }
        return Ok(None);
    };
    if lf_idx + 1 > opts.max_line_bytes {
        return Err("Protocol error: too big inline request".into());
    }
    let raw_line = buf.split_to(lf_idx + 1);
    let trimmed = if lf_idx >= 1 && raw_line[lf_idx - 1] == b'\r' {
        &raw_line[..lf_idx - 1]
    } else {
        &raw_line[..lf_idx]
    };
    let args = parse_inline_args(trimmed, opts.max_array_len)?;
    if args.is_empty() {
        Ok(Some(ParsedCommand::Empty))
    } else {
        Ok(Some(ParsedCommand::Complete(args)))
    }
}

#[derive(Debug, Clone)]
enum GlobToken {
    Literal(char),
    AnyChar,
    Wildcard,
    Class {
        negated: bool,
        singles: Vec<char>,
        ranges: Vec<(char, char)>,
    },
}

fn compile_glob(pattern: &str) -> Vec<GlobToken> {
    let chars: Vec<char> = pattern.chars().collect();
    let mut tokens = Vec::with_capacity(chars.len());
    let mut i = 0usize;

    while i < chars.len() {
        match chars[i] {
            '*' => {
                if !matches!(tokens.last(), Some(GlobToken::Wildcard)) {
                    tokens.push(GlobToken::Wildcard);
                }
                i += 1;
            }
            '?' => {
                tokens.push(GlobToken::AnyChar);
                i += 1;
            }
            '\\' => {
                if i + 1 < chars.len() {
                    tokens.push(GlobToken::Literal(chars[i + 1]));
                    i += 2;
                } else {
                    tokens.push(GlobToken::Literal('\\'));
                    i += 1;
                }
            }
            '[' => {
                let start = i;
                i += 1;
                let mut negated = false;
                if i < chars.len() && (chars[i] == '^' || chars[i] == '!') {
                    negated = true;
                    i += 1;
                }
                let mut singles = Vec::new();
                let mut ranges = Vec::new();
                let mut closed = false;
                let mut first_in_class = true;

                while i < chars.len() {
                    if chars[i] == ']' && !first_in_class {
                        closed = true;
                        i += 1;
                        break;
                    }
                    first_in_class = false;
                    let c = if chars[i] == '\\' && i + 1 < chars.len() {
                        i += 1;
                        let escaped = chars[i];
                        i += 1;
                        escaped
                    } else {
                        let ch = chars[i];
                        i += 1;
                        ch
                    };

                    if i + 1 < chars.len() && chars[i] == '-' && chars[i + 1] != ']' {
                        i += 1; // skip '-'
                        let end = if chars[i] == '\\' && i + 1 < chars.len() {
                            i += 1;
                            let escaped = chars[i];
                            i += 1;
                            escaped
                        } else {
                            let ch = chars[i];
                            i += 1;
                            ch
                        };
                        if c <= end {
                            ranges.push((c, end));
                        } else {
                            ranges.push((end, c));
                        }
                    } else {
                        singles.push(c);
                    }
                }

                if closed {
                    tokens.push(GlobToken::Class {
                        negated,
                        singles,
                        ranges,
                    });
                } else {
                    tokens.push(GlobToken::Literal('['));
                    i = start + 1;
                }
            }
            ch => {
                tokens.push(GlobToken::Literal(ch));
                i += 1;
            }
        }
    }

    tokens
}

fn token_matches(tok: &GlobToken, ch: char) -> bool {
    match tok {
        GlobToken::Literal(expected) => *expected == ch,
        GlobToken::AnyChar => true,
        GlobToken::Wildcard => true,
        GlobToken::Class {
            negated,
            singles,
            ranges,
        } => {
            let matched =
                singles.contains(&ch) || ranges.iter().any(|(lo, hi)| ch >= *lo && ch <= *hi);
            if *negated {
                !matched
            } else {
                matched
            }
        }
    }
}

fn glob_match_compiled(tokens: &[GlobToken], text: &str) -> bool {
    let chars: Vec<char> = text.chars().collect();
    let mut ti = 0usize;
    let mut ci = 0usize;
    let mut star_ti: Option<usize> = None;
    let mut star_ci = 0usize;

    while ci < chars.len() {
        if ti < tokens.len() {
            match &tokens[ti] {
                GlobToken::Wildcard => {
                    star_ti = Some(ti);
                    star_ci = ci;
                    ti += 1;
                    continue;
                }
                tok if token_matches(tok, chars[ci]) => {
                    ti += 1;
                    ci += 1;
                    continue;
                }
                _ => {}
            }
        }
        if let Some(st) = star_ti {
            ti = st + 1;
            star_ci += 1;
            ci = star_ci;
        } else {
            return false;
        }
    }

    while ti < tokens.len() && matches!(tokens[ti], GlobToken::Wildcard) {
        ti += 1;
    }
    ti == tokens.len()
}

fn glob_literal_prefix(pattern: &str) -> Option<String> {
    let chars: Vec<char> = pattern.chars().collect();
    let mut out = String::new();
    let mut i = 0usize;
    while i < chars.len() {
        match chars[i] {
            '*' | '?' | '[' => break,
            '\\' => {
                if i + 1 < chars.len() {
                    out.push(chars[i + 1]);
                    i += 2;
                } else {
                    out.push('\\');
                    i += 1;
                }
            }
            ch => {
                out.push(ch);
                i += 1;
            }
        }
    }
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
}

#[derive(Default)]
struct RespMetrics {
    next_conn_id: AtomicU64,
    connected_clients: AtomicUsize,
    commands_processed: AtomicU64,
}

struct ConnState {
    id: u64,
    peer_addr: SocketAddr,
    client_ip: String,
    proto: RespProto,
    caller: Option<Caller>,
    namespace: String,
    client_name: Option<String>,
    scan_cursors: VecDeque<(u64, String)>,
    next_scan_cursor: u64,
}

impl ConnState {
    fn new(id: u64, peer_addr: SocketAddr, default_ns: String) -> Self {
        let client_ip = crate::gateway::guard::canonical_ip(peer_addr.ip()).to_string();
        Self {
            id,
            peer_addr,
            client_ip,
            proto: RespProto::Resp2,
            caller: None,
            namespace: default_ns,
            client_name: None,
            scan_cursors: VecDeque::with_capacity(8),
            next_scan_cursor: 1,
        }
    }

    fn alloc_scan_cursor(&mut self, db_cursor: String) -> u64 {
        let id = self.next_scan_cursor.max(1);
        self.next_scan_cursor = id.wrapping_add(1).max(1);
        if self.scan_cursors.len() >= MAX_SCAN_CURSORS_PER_CONN {
            self.scan_cursors.pop_front();
        }
        self.scan_cursors.push_back((id, db_cursor));
        id
    }

    fn take_scan_cursor(&mut self, id: u64) -> Option<String> {
        let pos = self.scan_cursors.iter().position(|(k, _)| *k == id)?;
        Some(self.scan_cursors.remove(pos)?.1)
    }
}

fn validate_namespace(raw: &str) -> std::result::Result<&str, RespValue> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 128
        || trimmed.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(RespValue::Error("ERR invalid namespace".into()));
    }
    Ok(trimmed)
}

fn arg_str(arg: &Bytes) -> std::result::Result<&str, RespValue> {
    std::str::from_utf8(arg).map_err(|_| RespValue::Error("ERR invalid UTF-8 argument".into()))
}

fn arg_i64(arg: &Bytes) -> std::result::Result<i64, RespValue> {
    let s = std::str::from_utf8(arg)
        .map_err(|_| RespValue::Error("ERR value is not an integer or out of range".into()))?;
    s.parse::<i64>()
        .map_err(|_| RespValue::Error("ERR value is not an integer or out of range".into()))
}

fn map_ferro_error(err: FerroError) -> RespValue {
    match err {
        FerroError::Forbidden(msg) => {
            RespValue::Error(format!("NOPERM {}", sanitize_resp_line(&msg)))
        }
        FerroError::Unauthorized(msg) => {
            RespValue::Error(format!("NOAUTH {}", sanitize_resp_line(&msg)))
        }
        FerroError::RateLimited(msg) => {
            RespValue::Error(format!("ERR rate limited: {}", sanitize_resp_line(&msg)))
        }
        FerroError::InvalidArgument(msg)
        | FerroError::NotFound(msg)
        | FerroError::Conflict(msg)
        | FerroError::NotImplemented(msg) => {
            RespValue::Error(format!("ERR {}", sanitize_resp_line(&msg)))
        }
        FerroError::Internal(inner) => {
            let msg = inner.to_string();
            if msg.contains("kv value is not") {
                RespValue::Error("ERR value is not an integer or out of range".into())
            } else {
                RespValue::Error("ERR internal server error".into())
            }
        }
    }
}

async fn authenticate_resp_conn(
    svc: &PlatformService,
    state: &mut ConnState,
    ns: Option<&str>,
    raw_token: &str,
) -> std::result::Result<(), RespValue> {
    if let Some(retry_after) = is_auth_locked_out(svc, &state.client_ip) {
        return Err(RespValue::Error(format!(
            "WRONGPASS too many failed authentication attempts, retry in {retry_after}s"
        )));
    }
    if let Some(ns_raw) = ns {
        validate_namespace(ns_raw)?;
    }
    match svc.authenticate_token(raw_token).await {
        Ok(tok) => {
            if let Some(ns_raw) = ns {
                let valid_ns = validate_namespace(ns_raw)?.to_string();
                if state.namespace != valid_ns {
                    state.scan_cursors.clear();
                    state.namespace = valid_ns;
                }
            }
            state.caller = Some(Caller::from_token(&tok));
            Ok(())
        }
        Err(_) => {
            record_auth_failure(svc, &state.client_ip);
            Err(RespValue::Error(
                "WRONGPASS invalid or expired token".into(),
            ))
        }
    }
}

fn hello_response(state: &ConnState) -> RespValue {
    let proto_num = match state.proto {
        RespProto::Resp2 => 2,
        RespProto::Resp3 => 3,
    };
    RespValue::Map(vec![
        (
            RespValue::BulkString(Bytes::from_static(b"server")),
            RespValue::BulkString(Bytes::from_static(b"ferropod")),
        ),
        (
            RespValue::BulkString(Bytes::from_static(b"version")),
            RespValue::BulkString(Bytes::from_static(env!("CARGO_PKG_VERSION").as_bytes())),
        ),
        (
            RespValue::BulkString(Bytes::from_static(b"proto")),
            RespValue::Integer(proto_num),
        ),
        (
            RespValue::BulkString(Bytes::from_static(b"id")),
            RespValue::Integer(state.id as i64),
        ),
        (
            RespValue::BulkString(Bytes::from_static(b"mode")),
            RespValue::BulkString(Bytes::from_static(b"standalone")),
        ),
        (
            RespValue::BulkString(Bytes::from_static(b"role")),
            RespValue::BulkString(Bytes::from_static(b"master")),
        ),
        (
            RespValue::BulkString(Bytes::from_static(b"modules")),
            RespValue::Array(Vec::new()),
        ),
    ])
}

#[derive(Clone, Copy)]
struct CommandSpec {
    name: &'static str,
    arity: i64,
    flags: &'static [&'static str],
    first_key: i64,
    last_key: i64,
    step: i64,
}

const SUPPORTED_COMMANDS: &[CommandSpec] = &[
    CommandSpec {
        name: "auth",
        arity: -2,
        flags: &["noscript", "loading", "stale", "no_auth", "fast"],
        first_key: 0,
        last_key: 0,
        step: 0,
    },
    CommandSpec {
        name: "hello",
        arity: -1,
        flags: &["noscript", "loading", "stale", "no_auth", "fast"],
        first_key: 0,
        last_key: 0,
        step: 0,
    },
    CommandSpec {
        name: "select",
        arity: 2,
        flags: &["loading", "stale", "fast"],
        first_key: 0,
        last_key: 0,
        step: 0,
    },
    CommandSpec {
        name: "ping",
        arity: -1,
        flags: &["stale", "fast"],
        first_key: 0,
        last_key: 0,
        step: 0,
    },
    CommandSpec {
        name: "echo",
        arity: 2,
        flags: &["fast"],
        first_key: 0,
        last_key: 0,
        step: 0,
    },
    CommandSpec {
        name: "quit",
        arity: 1,
        flags: &["noscript", "loading", "stale", "no_auth", "fast"],
        first_key: 0,
        last_key: 0,
        step: 0,
    },
    CommandSpec {
        name: "client",
        arity: -2,
        flags: &["admin", "noscript", "loading", "stale"],
        first_key: 0,
        last_key: 0,
        step: 0,
    },
    CommandSpec {
        name: "command",
        arity: -1,
        flags: &["loading", "stale"],
        first_key: 0,
        last_key: 0,
        step: 0,
    },
    CommandSpec {
        name: "get",
        arity: 2,
        flags: &["readonly", "fast"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "set",
        arity: -3,
        flags: &["write", "denyoom"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "setex",
        arity: 4,
        flags: &["write", "denyoom"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "psetex",
        arity: 4,
        flags: &["write", "denyoom"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "setnx",
        arity: 3,
        flags: &["write", "denyoom", "fast"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "mget",
        arity: -2,
        flags: &["readonly", "fast"],
        first_key: 1,
        last_key: -1,
        step: 1,
    },
    CommandSpec {
        name: "mset",
        arity: -3,
        flags: &["write", "denyoom"],
        first_key: 1,
        last_key: -1,
        step: 2,
    },
    CommandSpec {
        name: "del",
        arity: -2,
        flags: &["write"],
        first_key: 1,
        last_key: -1,
        step: 1,
    },
    CommandSpec {
        name: "unlink",
        arity: -2,
        flags: &["write", "fast"],
        first_key: 1,
        last_key: -1,
        step: 1,
    },
    CommandSpec {
        name: "exists",
        arity: -2,
        flags: &["readonly", "fast"],
        first_key: 1,
        last_key: -1,
        step: 1,
    },
    CommandSpec {
        name: "incr",
        arity: 2,
        flags: &["write", "denyoom", "fast"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "incrby",
        arity: 3,
        flags: &["write", "denyoom", "fast"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "decr",
        arity: 2,
        flags: &["write", "denyoom", "fast"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "decrby",
        arity: 3,
        flags: &["write", "denyoom", "fast"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "append",
        arity: 3,
        flags: &["write", "denyoom", "fast"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "strlen",
        arity: 2,
        flags: &["readonly", "fast"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "ttl",
        arity: 2,
        flags: &["readonly", "fast"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "pttl",
        arity: 2,
        flags: &["readonly", "fast"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "expire",
        arity: -3,
        flags: &["write", "fast"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "pexpire",
        arity: -3,
        flags: &["write", "fast"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "persist",
        arity: 2,
        flags: &["write", "fast"],
        first_key: 1,
        last_key: 1,
        step: 1,
    },
    CommandSpec {
        name: "scan",
        arity: -2,
        flags: &["readonly"],
        first_key: 0,
        last_key: 0,
        step: 0,
    },
    CommandSpec {
        name: "keys",
        arity: 2,
        flags: &["readonly"],
        first_key: 0,
        last_key: 0,
        step: 0,
    },
    CommandSpec {
        name: "dbsize",
        arity: 1,
        flags: &["readonly", "fast"],
        first_key: 0,
        last_key: 0,
        step: 0,
    },
    CommandSpec {
        name: "info",
        arity: -1,
        flags: &["loading", "stale"],
        first_key: 0,
        last_key: 0,
        step: 0,
    },
];

fn command_spec_to_resp(spec: &CommandSpec) -> RespValue {
    RespValue::Array(vec![
        RespValue::BulkString(Bytes::from_static(spec.name.as_bytes())),
        RespValue::Integer(spec.arity),
        RespValue::Array(
            spec.flags
                .iter()
                .map(|f| RespValue::SimpleString((*f).to_string()))
                .collect(),
        ),
        RespValue::Integer(spec.first_key),
        RespValue::Integer(spec.last_key),
        RespValue::Integer(spec.step),
    ])
}

async fn count_namespace_keys(
    svc: &PlatformService,
    caller: &Caller,
    ns: &str,
) -> Result<usize, FerroError> {
    let mut cursor: Option<String> = None;
    let mut total = 0usize;
    loop {
        let (items, next) = svc
            .kv_list_page(caller, ns, None, cursor.as_deref(), 1000)
            .await?;
        total = total.saturating_add(items.len());
        if next.is_none() {
            break;
        }
        cursor = next;
    }
    Ok(total)
}

#[derive(Debug, Clone, Copy)]
enum SetExpireOpt {
    None,
    Ex(u64),
    Px(u64),
    ExAt(i64),
    PxAt(i64),
    KeepTtl,
}

async fn execute_command(
    svc: &PlatformService,
    metrics: &RespMetrics,
    state: &mut ConnState,
    args: Vec<Bytes>,
) -> (RespValue, bool) {
    if args.is_empty() {
        return (RespValue::Error("ERR empty command".into()), false);
    }

    let cmd_upper = match std::str::from_utf8(&args[0]) {
        Ok(s) => s.to_ascii_uppercase(),
        Err(_) => return (RespValue::Error("ERR invalid command name".into()), false),
    };

    if cmd_upper == "QUIT" {
        if args.len() != 1 {
            return (
                RespValue::Error("ERR wrong number of arguments for 'quit' command".into()),
                false,
            );
        }
        return (RespValue::SimpleString("OK".into()), true);
    }

    if cmd_upper == "AUTH" {
        let res = match args.len() {
            2 => match arg_str(&args[1]) {
                Ok(tok) => authenticate_resp_conn(svc, state, None, tok).await,
                Err(e) => Err(e),
            },
            3 => match (arg_str(&args[1]), arg_str(&args[2])) {
                (Ok(ns), Ok(tok)) => authenticate_resp_conn(svc, state, Some(ns), tok).await,
                (Err(e), _) | (_, Err(e)) => Err(e),
            },
            _ => Err(RespValue::Error(
                "ERR wrong number of arguments for 'auth' command".into(),
            )),
        };
        return match res {
            Ok(()) => (RespValue::SimpleString("OK".into()), false),
            Err(e) => (e, false),
        };
    }

    if cmd_upper == "HELLO" {
        let mut target_proto = state.proto;
        let mut idx = 1usize;
        if idx < args.len() {
            let ver = match arg_str(&args[idx]) {
                Ok(v) => v,
                Err(e) => return (e, false),
            };
            match ver {
                "2" => target_proto = RespProto::Resp2,
                "3" => target_proto = RespProto::Resp3,
                _ => {
                    return (
                        RespValue::Error("NOPROTO unsupported protocol version".into()),
                        false,
                    )
                }
            }
            idx += 1;
        }

        let mut auth_pair: Option<(String, String)> = None;
        let mut setname: Option<String> = None;

        while idx < args.len() {
            let opt = match arg_str(&args[idx]) {
                Ok(s) => s.to_ascii_uppercase(),
                Err(e) => return (e, false),
            };
            match opt.as_str() {
                "AUTH" => {
                    if idx + 2 >= args.len() {
                        return (
                            RespValue::Error("ERR syntax error in HELLO option 'AUTH'".into()),
                            false,
                        );
                    }
                    let u_or_ns = match arg_str(&args[idx + 1]) {
                        Ok(s) => s.to_string(),
                        Err(e) => return (e, false),
                    };
                    let tok = match arg_str(&args[idx + 2]) {
                        Ok(s) => s.to_string(),
                        Err(e) => return (e, false),
                    };
                    auth_pair = Some((u_or_ns, tok));
                    idx += 3;
                }
                "SETNAME" => {
                    if idx + 1 >= args.len() {
                        return (
                            RespValue::Error("ERR syntax error in HELLO option 'SETNAME'".into()),
                            false,
                        );
                    }
                    let name = match arg_str(&args[idx + 1]) {
                        Ok(s) => s,
                        Err(e) => return (e, false),
                    };
                    if name.chars().any(|c| c.is_whitespace() || c.is_control()) {
                        return (
                            RespValue::Error(
                                "ERR Client names cannot contain spaces, newlines or special characters."
                                    .into(),
                            ),
                            false,
                        );
                    }
                    setname = Some(name.to_string());
                    idx += 2;
                }
                _ => {
                    return (
                        RespValue::Error(format!(
                            "ERR Syntax error in HELLO option '{}'",
                            sanitize_resp_line(&opt)
                        )),
                        false,
                    )
                }
            }
        }

        if let Some((ns_or_user, tok)) = auth_pair {
            let ns_opt = if ns_or_user.is_empty() {
                None
            } else {
                Some(ns_or_user.as_str())
            };
            if let Err(err_resp) = authenticate_resp_conn(svc, state, ns_opt, &tok).await {
                return (err_resp, false);
            }
        } else if state.caller.is_none() {
            return (
                RespValue::Error("NOAUTH Authentication required.".into()),
                false,
            );
        }

        state.proto = target_proto;
        if let Some(name) = setname {
            state.client_name = if name.is_empty() { None } else { Some(name) };
        }
        return (hello_response(state), false);
    }

    let Some(caller) = state.caller.clone() else {
        return (
            RespValue::Error("NOAUTH Authentication required.".into()),
            false,
        );
    };

    metrics.commands_processed.fetch_add(1, Ordering::Relaxed);
    let ns = state.namespace.clone();

    let resp = match cmd_upper.as_str() {
        "PING" => match args.len() {
            1 => RespValue::SimpleString("PONG".into()),
            2 => RespValue::BulkString(args[1].clone()),
            _ => RespValue::Error("ERR wrong number of arguments for 'ping' command".into()),
        },
        "ECHO" => {
            if args.len() != 2 {
                RespValue::Error("ERR wrong number of arguments for 'echo' command".into())
            } else {
                RespValue::BulkString(args[1].clone())
            }
        }
        "SELECT" => {
            if args.len() != 2 {
                RespValue::Error("ERR wrong number of arguments for 'select' command".into())
            } else {
                match arg_str(&args[1]).and_then(validate_namespace) {
                    Ok(new_ns) => {
                        if state.namespace != new_ns {
                            state.namespace = new_ns.to_string();
                            state.scan_cursors.clear();
                        }
                        RespValue::SimpleString("OK".into())
                    }
                    Err(e) => e,
                }
            }
        }
        "CLIENT" => handle_client_command(metrics, state, &args),
        "COMMAND" => handle_command_introspection(&args),
        "GET" => {
            if args.len() != 2 {
                RespValue::Error("ERR wrong number of arguments for 'get' command".into())
            } else {
                match arg_str(&args[1]) {
                    Ok(key) => match svc.kv_get(&caller, &ns, key).await {
                        Ok(Some(v)) => RespValue::BulkString(Bytes::from(v.value)),
                        Ok(None) => RespValue::Null,
                        Err(e) => map_ferro_error(e),
                    },
                    Err(e) => e,
                }
            }
        }
        "SET" => handle_set(svc, &caller, &ns, &args).await,
        "SETEX" => handle_setex(svc, &caller, &ns, &args, false).await,
        "PSETEX" => handle_setex(svc, &caller, &ns, &args, true).await,
        "SETNX" => {
            if args.len() != 3 {
                RespValue::Error("ERR wrong number of arguments for 'setnx' command".into())
            } else {
                match arg_str(&args[1]) {
                    Ok(key) => match svc
                        .kv_put_if_absent(&caller, &ns, key, args[2].clone(), None, None)
                        .await
                    {
                        Ok(created) => RespValue::Integer(i64::from(created)),
                        Err(e) => map_ferro_error(e),
                    },
                    Err(e) => e,
                }
            }
        }
        "MGET" => {
            if args.len() < 2 {
                RespValue::Error("ERR wrong number of arguments for 'mget' command".into())
            } else {
                let mut out = Vec::with_capacity(args.len() - 1);
                let mut err_resp = None;
                for arg in &args[1..] {
                    match arg_str(arg) {
                        Ok(key) => match svc.kv_get(&caller, &ns, key).await {
                            Ok(Some(v)) => out.push(RespValue::BulkString(Bytes::from(v.value))),
                            Ok(None) => out.push(RespValue::Null),
                            Err(e) => {
                                err_resp = Some(map_ferro_error(e));
                                break;
                            }
                        },
                        Err(e) => {
                            err_resp = Some(e);
                            break;
                        }
                    }
                }
                err_resp.unwrap_or(RespValue::Array(out))
            }
        }
        "MSET" => {
            if args.len() < 3 || args.len().is_multiple_of(2) {
                RespValue::Error("ERR wrong number of arguments for 'mset' command".into())
            } else {
                let mut pairs = Vec::with_capacity((args.len() - 1) / 2);
                let mut err_resp = None;
                for pair in args[1..].as_chunks::<2>().0 {
                    match arg_str(&pair[0]) {
                        Ok(key) => pairs.push((key, pair[1].clone())),
                        Err(e) => {
                            err_resp = Some(e);
                            break;
                        }
                    }
                }
                if let Some(e) = err_resp {
                    e
                } else {
                    let mut put_err = None;
                    for (key, val) in pairs {
                        if let Err(e) = svc.kv_put(&caller, &ns, key, val, None, None, false).await
                        {
                            put_err = Some(map_ferro_error(e));
                            break;
                        }
                    }
                    put_err.unwrap_or_else(|| RespValue::SimpleString("OK".into()))
                }
            }
        }
        "DEL" | "UNLINK" => {
            if args.len() < 2 {
                RespValue::Error(format!(
                    "ERR wrong number of arguments for '{}' command",
                    cmd_upper.to_ascii_lowercase()
                ))
            } else {
                let mut deleted = 0i64;
                let mut err_resp = None;
                for arg in &args[1..] {
                    let key = match arg_str(arg) {
                        Ok(k) => k,
                        Err(e) => {
                            err_resp = Some(e);
                            break;
                        }
                    };
                    let existed = match svc.kv_get(&caller, &ns, key).await {
                        Ok(opt) => Some(opt.is_some()),
                        Err(FerroError::Forbidden(_)) => None,
                        Err(e) => {
                            err_resp = Some(map_ferro_error(e));
                            break;
                        }
                    };
                    if let Err(e) = svc.kv_delete(&caller, &ns, key).await {
                        err_resp = Some(map_ferro_error(e));
                        break;
                    }
                    if existed.unwrap_or(true) {
                        deleted += 1;
                    }
                }
                err_resp.unwrap_or(RespValue::Integer(deleted))
            }
        }
        "EXISTS" => {
            if args.len() < 2 {
                RespValue::Error("ERR wrong number of arguments for 'exists' command".into())
            } else {
                let mut count = 0i64;
                let mut err_resp = None;
                for arg in &args[1..] {
                    match arg_str(arg) {
                        Ok(key) => match svc.kv_get(&caller, &ns, key).await {
                            Ok(Some(_)) => count += 1,
                            Ok(None) => {}
                            Err(e) => {
                                err_resp = Some(map_ferro_error(e));
                                break;
                            }
                        },
                        Err(e) => {
                            err_resp = Some(e);
                            break;
                        }
                    }
                }
                err_resp.unwrap_or(RespValue::Integer(count))
            }
        }
        "INCR" => handle_incr(svc, &caller, &ns, &args, 1, "incr").await,
        "DECR" => handle_incr(svc, &caller, &ns, &args, -1, "decr").await,
        "INCRBY" => {
            if args.len() != 3 {
                RespValue::Error("ERR wrong number of arguments for 'incrby' command".into())
            } else {
                match arg_i64(&args[2]) {
                    Ok(delta) => handle_incr(svc, &caller, &ns, &args[..2], delta, "incrby").await,
                    Err(e) => e,
                }
            }
        }
        "DECRBY" => {
            if args.len() != 3 {
                RespValue::Error("ERR wrong number of arguments for 'decrby' command".into())
            } else {
                match arg_i64(&args[2]) {
                    Ok(dec) => match dec.checked_neg() {
                        Some(delta) => {
                            handle_incr(svc, &caller, &ns, &args[..2], delta, "decrby").await
                        }
                        None => {
                            RespValue::Error("ERR increment or decrement would overflow".into())
                        }
                    },
                    Err(e) => e,
                }
            }
        }
        "APPEND" => {
            if args.len() != 3 {
                RespValue::Error("ERR wrong number of arguments for 'append' command".into())
            } else {
                match arg_str(&args[1]) {
                    Ok(key) => match svc.kv_get(&caller, &ns, key).await {
                        Ok(Some(existing)) => {
                            let ttl_secs = match existing.expires_at {
                                Some(exp) => {
                                    let now = Utc::now().timestamp();
                                    if exp <= now {
                                        Some(0)
                                    } else {
                                        Some((exp - now).max(1) as u64)
                                    }
                                }
                                None => Some(0),
                            };
                            let mut combined = existing.value;
                            combined.extend_from_slice(&args[2]);
                            let new_len = combined.len() as i64;
                            match svc
                                .kv_put(
                                    &caller,
                                    &ns,
                                    key,
                                    Bytes::from(combined),
                                    existing.metadata,
                                    ttl_secs,
                                    false,
                                )
                                .await
                            {
                                Ok(()) => RespValue::Integer(new_len),
                                Err(e) => map_ferro_error(e),
                            }
                        }
                        Ok(None) => {
                            let new_len = args[2].len() as i64;
                            match svc
                                .kv_put(&caller, &ns, key, args[2].clone(), None, None, false)
                                .await
                            {
                                Ok(()) => RespValue::Integer(new_len),
                                Err(e) => map_ferro_error(e),
                            }
                        }
                        Err(e) => map_ferro_error(e),
                    },
                    Err(e) => e,
                }
            }
        }
        "STRLEN" => {
            if args.len() != 2 {
                RespValue::Error("ERR wrong number of arguments for 'strlen' command".into())
            } else {
                match arg_str(&args[1]) {
                    Ok(key) => match svc.kv_get(&caller, &ns, key).await {
                        Ok(Some(v)) => RespValue::Integer(v.value.len() as i64),
                        Ok(None) => RespValue::Integer(0),
                        Err(e) => map_ferro_error(e),
                    },
                    Err(e) => e,
                }
            }
        }
        "TTL" => handle_ttl(svc, &caller, &ns, &args, false).await,
        "PTTL" => handle_ttl(svc, &caller, &ns, &args, true).await,
        "EXPIRE" => handle_expire(svc, &caller, &ns, &args, false).await,
        "PEXPIRE" => handle_expire(svc, &caller, &ns, &args, true).await,
        "PERSIST" => handle_persist(svc, &caller, &ns, &args).await,
        "SCAN" => handle_scan(svc, &caller, state, &args).await,
        "KEYS" => handle_keys(svc, &caller, &ns, &args).await,
        "DBSIZE" => {
            if args.len() != 1 {
                RespValue::Error("ERR wrong number of arguments for 'dbsize' command".into())
            } else {
                match count_namespace_keys(svc, &caller, &ns).await {
                    Ok(count) => RespValue::Integer(count as i64),
                    Err(e) => map_ferro_error(e),
                }
            }
        }
        "INFO" => handle_info(svc, metrics, state, &caller, &args).await,
        other => RespValue::Error(format!(
            "ERR unknown command '{}'",
            sanitize_resp_line(&other.to_ascii_lowercase())
        )),
    };

    (resp, false)
}

fn handle_client_command(
    metrics: &RespMetrics,
    state: &mut ConnState,
    args: &[Bytes],
) -> RespValue {
    if args.len() < 2 {
        return RespValue::Error("ERR wrong number of arguments for 'client' command".into());
    }
    let sub = match arg_str(&args[1]) {
        Ok(s) => s.to_ascii_uppercase(),
        Err(e) => return e,
    };
    match sub.as_str() {
        "SETNAME" => {
            if args.len() != 3 {
                return RespValue::Error(
                    "ERR wrong number of arguments for 'client|setname' command".into(),
                );
            }
            let name = match arg_str(&args[2]) {
                Ok(s) => s,
                Err(e) => return e,
            };
            if name.chars().any(|c| c.is_whitespace() || c.is_control()) {
                return RespValue::Error(
                    "ERR Client names cannot contain spaces, newlines or special characters."
                        .into(),
                );
            }
            state.client_name = if name.is_empty() {
                None
            } else {
                Some(name.to_string())
            };
            RespValue::SimpleString("OK".into())
        }
        "GETNAME" => {
            if args.len() != 2 {
                return RespValue::Error(
                    "ERR wrong number of arguments for 'client|getname' command".into(),
                );
            }
            match &state.client_name {
                Some(name) => RespValue::BulkString(Bytes::from(name.clone())),
                None => RespValue::Null,
            }
        }
        "ID" => {
            if args.len() != 2 {
                return RespValue::Error(
                    "ERR wrong number of arguments for 'client|id' command".into(),
                );
            }
            RespValue::Integer(state.id as i64)
        }
        "SETINFO" => {
            if args.len() != 4 {
                return RespValue::Error(
                    "ERR wrong number of arguments for 'client|setinfo' command".into(),
                );
            }
            RespValue::SimpleString("OK".into())
        }
        "INFO" | "LIST" => {
            let name = state.client_name.as_deref().unwrap_or("");
            let proto = match state.proto {
                RespProto::Resp2 => 2,
                RespProto::Resp3 => 3,
            };
            let connected = metrics.connected_clients.load(Ordering::Relaxed);
            let line = format!(
                "id={} addr={} name={} db={} resp={} total_clients={}\n",
                state.id, state.peer_addr, name, state.namespace, proto, connected
            );
            RespValue::BulkString(Bytes::from(line))
        }
        other => RespValue::Error(format!(
            "ERR unknown subcommand '{}'. Try CLIENT HELP.",
            sanitize_resp_line(&other.to_ascii_lowercase())
        )),
    }
}

fn handle_command_introspection(args: &[Bytes]) -> RespValue {
    if args.len() == 1 {
        return RespValue::Array(
            SUPPORTED_COMMANDS
                .iter()
                .map(command_spec_to_resp)
                .collect(),
        );
    }
    let sub = match arg_str(&args[1]) {
        Ok(s) => s.to_ascii_uppercase(),
        Err(e) => return e,
    };
    match sub.as_str() {
        "COUNT" => RespValue::Integer(SUPPORTED_COMMANDS.len() as i64),
        "LIST" => RespValue::Array(
            SUPPORTED_COMMANDS
                .iter()
                .map(|c| RespValue::BulkString(Bytes::from_static(c.name.as_bytes())))
                .collect(),
        ),
        "INFO" => {
            let mut items = Vec::with_capacity(args.len().saturating_sub(2));
            for arg in &args[2..] {
                match arg_str(arg) {
                    Ok(name) => {
                        let lower = name.to_ascii_lowercase();
                        if let Some(spec) = SUPPORTED_COMMANDS.iter().find(|c| c.name == lower) {
                            items.push(command_spec_to_resp(spec));
                        } else {
                            items.push(RespValue::Null);
                        }
                    }
                    Err(e) => return e,
                }
            }
            RespValue::Array(items)
        }
        "DOCS" => RespValue::Map(Vec::new()),
        other => RespValue::Error(format!(
            "ERR unknown subcommand '{}'. Try COMMAND HELP.",
            sanitize_resp_line(&other.to_ascii_lowercase())
        )),
    }
}

async fn handle_set(svc: &PlatformService, caller: &Caller, ns: &str, args: &[Bytes]) -> RespValue {
    if args.len() < 3 {
        return RespValue::Error("ERR wrong number of arguments for 'set' command".into());
    }
    let key = match arg_str(&args[1]) {
        Ok(k) => k,
        Err(e) => return e,
    };
    let val = args[2].clone();

    let mut nx = false;
    let mut xx = false;
    let mut want_get = false;
    let mut exp_opt = SetExpireOpt::None;

    let mut idx = 3usize;
    while idx < args.len() {
        let flag = match arg_str(&args[idx]) {
            Ok(s) => s.to_ascii_uppercase(),
            Err(e) => return e,
        };
        match flag.as_str() {
            "NX" => {
                if xx {
                    return RespValue::Error("ERR syntax error".into());
                }
                nx = true;
                idx += 1;
            }
            "XX" => {
                if nx {
                    return RespValue::Error("ERR syntax error".into());
                }
                xx = true;
                idx += 1;
            }
            "GET" => {
                want_get = true;
                idx += 1;
            }
            "KEEPTTL" => {
                if !matches!(exp_opt, SetExpireOpt::None) {
                    return RespValue::Error("ERR syntax error".into());
                }
                exp_opt = SetExpireOpt::KeepTtl;
                idx += 1;
            }
            "EX" | "PX" | "EXAT" | "PXAT" => {
                if !matches!(exp_opt, SetExpireOpt::None) {
                    return RespValue::Error("ERR syntax error".into());
                }
                if idx + 1 >= args.len() {
                    return RespValue::Error("ERR syntax error".into());
                }
                let num = match arg_i64(&args[idx + 1]) {
                    Ok(n) => n,
                    Err(e) => return e,
                };
                if num <= 0 {
                    return RespValue::Error("ERR invalid expire time in 'set' command".into());
                }
                exp_opt = match flag.as_str() {
                    "EX" => SetExpireOpt::Ex(num as u64),
                    "PX" => SetExpireOpt::Px((num as u64).div_ceil(1000).max(1)),
                    "EXAT" => SetExpireOpt::ExAt(num),
                    "PXAT" => SetExpireOpt::PxAt(num),
                    _ => unreachable!(),
                };
                idx += 2;
            }
            _ => return RespValue::Error("ERR syntax error".into()),
        }
    }

    let now_secs = Utc::now().timestamp();
    let now_ms = Utc::now().timestamp_millis();
    let (mut ttl_secs, already_expired) = match exp_opt {
        SetExpireOpt::None => (None, false),
        SetExpireOpt::Ex(s) | SetExpireOpt::Px(s) => (Some(s), false),
        SetExpireOpt::ExAt(ts) => {
            if ts <= now_secs {
                (None, true)
            } else {
                (Some((ts - now_secs) as u64), false)
            }
        }
        SetExpireOpt::PxAt(ts_ms) => {
            if ts_ms <= now_ms {
                (None, true)
            } else {
                (Some(((ts_ms - now_ms) as u64).div_ceil(1000).max(1)), false)
            }
        }
        SetExpireOpt::KeepTtl => (None, false),
    };

    if nx && !want_get && !already_expired {
        return match svc
            .kv_put_if_absent(caller, ns, key, val, None, ttl_secs)
            .await
        {
            Ok(true) => RespValue::SimpleString("OK".into()),
            Ok(false) => RespValue::Null,
            Err(e) => map_ferro_error(e),
        };
    }

    let need_existing = xx
        || want_get
        || matches!(exp_opt, SetExpireOpt::KeepTtl)
        || (nx && (want_get || already_expired));
    let existing = if need_existing {
        match svc.kv_get(caller, ns, key).await {
            Ok(opt) => opt,
            Err(e) => return map_ferro_error(e),
        }
    } else {
        None
    };

    let prev_resp = existing
        .as_ref()
        .map(|v| RespValue::BulkString(Bytes::from(v.value.clone())))
        .unwrap_or(RespValue::Null);

    if nx {
        if existing.is_some() {
            // Ensure write permission is checked even when NX skips writing.
            if let Err(e) = svc
                .kv_put_if_absent(caller, ns, key, val, None, ttl_secs)
                .await
            {
                return map_ferro_error(e);
            }
            return if want_get { prev_resp } else { RespValue::Null };
        }
        if already_expired {
            // Key did not exist and expires immediately; check write permission via no-op delete.
            if let Err(e) = svc.kv_delete(caller, ns, key).await {
                return map_ferro_error(e);
            }
            return if want_get {
                RespValue::Null
            } else {
                RespValue::SimpleString("OK".into())
            };
        }
        return match svc
            .kv_put_if_absent(caller, ns, key, val, None, ttl_secs)
            .await
        {
            Ok(true) => {
                if want_get {
                    RespValue::Null
                } else {
                    RespValue::SimpleString("OK".into())
                }
            }
            Ok(false) => {
                if want_get {
                    match svc.kv_get(caller, ns, key).await {
                        Ok(Some(v)) => RespValue::BulkString(Bytes::from(v.value)),
                        Ok(None) => RespValue::Null,
                        Err(e) => map_ferro_error(e),
                    }
                } else {
                    RespValue::Null
                }
            }
            Err(e) => map_ferro_error(e),
        };
    }

    if xx && existing.is_none() {
        // Ensure write permission is enforced even on a missing key.
        if let Err(e) = svc.kv_delete(caller, ns, key).await {
            return map_ferro_error(e);
        }
        return RespValue::Null;
    }

    if already_expired {
        if let Err(e) = svc.kv_delete(caller, ns, key).await {
            return map_ferro_error(e);
        }
        return if want_get {
            prev_resp
        } else {
            RespValue::SimpleString("OK".into())
        };
    }

    if matches!(exp_opt, SetExpireOpt::KeepTtl) {
        ttl_secs = match existing.as_ref() {
            Some(entry) => match entry.expires_at {
                Some(exp) => {
                    let now = Utc::now().timestamp();
                    if exp <= now {
                        Some(0)
                    } else {
                        Some((exp - now).max(1) as u64)
                    }
                }
                None => Some(0),
            },
            None => None,
        };
    }

    match svc
        .kv_put(caller, ns, key, val, None, ttl_secs, false)
        .await
    {
        Ok(()) => {
            if want_get {
                prev_resp
            } else {
                RespValue::SimpleString("OK".into())
            }
        }
        Err(e) => map_ferro_error(e),
    }
}

async fn handle_setex(
    svc: &PlatformService,
    caller: &Caller,
    ns: &str,
    args: &[Bytes],
    millis: bool,
) -> RespValue {
    let cmd_name = if millis { "psetex" } else { "setex" };
    if args.len() != 4 {
        return RespValue::Error(format!(
            "ERR wrong number of arguments for '{cmd_name}' command"
        ));
    }
    let key = match arg_str(&args[1]) {
        Ok(k) => k,
        Err(e) => return e,
    };
    let amount = match arg_i64(&args[2]) {
        Ok(n) => n,
        Err(e) => return e,
    };
    if amount <= 0 {
        return RespValue::Error(format!("ERR invalid expire time in '{cmd_name}' command"));
    }
    let ttl_secs = if millis {
        (amount as u64).div_ceil(1000).max(1)
    } else {
        amount as u64
    };
    match svc
        .kv_put(
            caller,
            ns,
            key,
            args[3].clone(),
            None,
            Some(ttl_secs),
            false,
        )
        .await
    {
        Ok(()) => RespValue::SimpleString("OK".into()),
        Err(e) => map_ferro_error(e),
    }
}

async fn handle_incr(
    svc: &PlatformService,
    caller: &Caller,
    ns: &str,
    args: &[Bytes],
    delta: i64,
    cmd_name: &str,
) -> RespValue {
    if args.len() != 2 {
        return RespValue::Error(format!(
            "ERR wrong number of arguments for '{cmd_name}' command"
        ));
    }
    let key = match arg_str(&args[1]) {
        Ok(k) => k,
        Err(e) => return e,
    };
    match svc.kv_incr(caller, ns, key, delta, None).await {
        Ok(val) => RespValue::Integer(val),
        Err(e) => map_ferro_error(e),
    }
}

async fn handle_ttl(
    svc: &PlatformService,
    caller: &Caller,
    ns: &str,
    args: &[Bytes],
    millis: bool,
) -> RespValue {
    let cmd_name = if millis { "pttl" } else { "ttl" };
    if args.len() != 2 {
        return RespValue::Error(format!(
            "ERR wrong number of arguments for '{cmd_name}' command"
        ));
    }
    let key = match arg_str(&args[1]) {
        Ok(k) => k,
        Err(e) => return e,
    };
    match svc.kv_get(caller, ns, key).await {
        Ok(None) => RespValue::Integer(-2),
        Ok(Some(v)) => match v.expires_at {
            None => RespValue::Integer(-1),
            Some(exp) => {
                let now = Utc::now().timestamp();
                if exp <= now {
                    RespValue::Integer(-2)
                } else if millis {
                    RespValue::Integer((exp - now).saturating_mul(1000))
                } else {
                    RespValue::Integer(exp - now)
                }
            }
        },
        Err(e) => map_ferro_error(e),
    }
}

async fn handle_expire(
    svc: &PlatformService,
    caller: &Caller,
    ns: &str,
    args: &[Bytes],
    millis: bool,
) -> RespValue {
    let cmd_name = if millis { "pexpire" } else { "expire" };
    if args.len() < 3 || args.len() > 4 {
        return RespValue::Error(format!(
            "ERR wrong number of arguments for '{cmd_name}' command"
        ));
    }
    let key = match arg_str(&args[1]) {
        Ok(k) => k,
        Err(e) => return e,
    };
    let amount = match arg_i64(&args[2]) {
        Ok(n) => n,
        Err(e) => return e,
    };
    let cond = if args.len() == 4 {
        match arg_str(&args[3]) {
            Ok(s) => match s.to_ascii_uppercase().as_str() {
                "NX" => Some("NX"),
                "XX" => Some("XX"),
                "GT" => Some("GT"),
                "LT" => Some("LT"),
                other => {
                    return RespValue::Error(format!(
                        "ERR Unsupported option {}",
                        sanitize_resp_line(other)
                    ))
                }
            },
            Err(e) => return e,
        }
    } else {
        None
    };

    let existing = match svc.kv_get(caller, ns, key).await {
        Ok(opt) => opt,
        Err(e) => return map_ferro_error(e),
    };
    let Some(entry) = existing else {
        if let Err(e) = svc.kv_delete(caller, ns, key).await {
            return map_ferro_error(e);
        }
        return RespValue::Integer(0);
    };

    if amount <= 0 {
        return match svc.kv_delete(caller, ns, key).await {
            Ok(()) => RespValue::Integer(1),
            Err(e) => map_ferro_error(e),
        };
    }

    let ttl_secs = if millis {
        (amount as u64).div_ceil(1000).max(1)
    } else {
        amount as u64
    };
    let now = Utc::now().timestamp();
    let new_exp = now.saturating_add(i64::try_from(ttl_secs).unwrap_or(i64::MAX));

    let cond_ok = match cond {
        None => true,
        Some("NX") => entry.expires_at.is_none(),
        Some("XX") => entry.expires_at.is_some(),
        Some("GT") => entry.expires_at.is_some_and(|cur| new_exp > cur),
        Some("LT") => entry.expires_at.is_none_or(|cur| new_exp < cur),
        _ => true,
    };

    if !cond_ok {
        if let Err(e) = svc
            .kv_put(
                caller,
                ns,
                key,
                Bytes::from(entry.value),
                entry.metadata,
                entry
                    .expires_at
                    .map(|e| (e - now).max(1) as u64)
                    .or(Some(0)),
                false,
            )
            .await
        {
            return map_ferro_error(e);
        }
        return RespValue::Integer(0);
    }

    match svc
        .kv_put(
            caller,
            ns,
            key,
            Bytes::from(entry.value),
            entry.metadata,
            Some(ttl_secs),
            false,
        )
        .await
    {
        Ok(()) => RespValue::Integer(1),
        Err(e) => map_ferro_error(e),
    }
}

async fn handle_persist(
    svc: &PlatformService,
    caller: &Caller,
    ns: &str,
    args: &[Bytes],
) -> RespValue {
    if args.len() != 2 {
        return RespValue::Error("ERR wrong number of arguments for 'persist' command".into());
    }
    let key = match arg_str(&args[1]) {
        Ok(k) => k,
        Err(e) => return e,
    };
    let existing = match svc.kv_get(caller, ns, key).await {
        Ok(opt) => opt,
        Err(e) => return map_ferro_error(e),
    };
    let Some(entry) = existing else {
        if let Err(e) = svc.kv_delete(caller, ns, key).await {
            return map_ferro_error(e);
        }
        return RespValue::Integer(0);
    };
    let had_ttl = entry.expires_at.is_some();
    match svc
        .kv_put(
            caller,
            ns,
            key,
            Bytes::from(entry.value),
            entry.metadata,
            Some(0),
            false,
        )
        .await
    {
        Ok(()) => RespValue::Integer(i64::from(had_ttl)),
        Err(e) => map_ferro_error(e),
    }
}

async fn handle_scan(
    svc: &PlatformService,
    caller: &Caller,
    state: &mut ConnState,
    args: &[Bytes],
) -> RespValue {
    if args.len() < 2 {
        return RespValue::Error("ERR wrong number of arguments for 'scan' command".into());
    }
    let cursor_str = match arg_str(&args[1]) {
        Ok(s) => s,
        Err(e) => return e,
    };
    let Ok(cursor_id) = cursor_str.parse::<u64>() else {
        return RespValue::Error("ERR invalid cursor".into());
    };

    let mut pattern: Option<&str> = None;
    let mut count: usize = 10;
    let mut type_filter: Option<String> = None;

    let mut idx = 2usize;
    while idx < args.len() {
        let opt = match arg_str(&args[idx]) {
            Ok(s) => s.to_ascii_uppercase(),
            Err(e) => return e,
        };
        if idx + 1 >= args.len() {
            return RespValue::Error("ERR syntax error".into());
        }
        match opt.as_str() {
            "MATCH" => {
                pattern = match arg_str(&args[idx + 1]) {
                    Ok(p) => Some(p),
                    Err(e) => return e,
                };
                idx += 2;
            }
            "COUNT" => {
                let c = match arg_i64(&args[idx + 1]) {
                    Ok(n) => n,
                    Err(e) => return e,
                };
                if c <= 0 {
                    return RespValue::Error("ERR syntax error".into());
                }
                count = (c as usize).clamp(1, 1000);
                idx += 2;
            }
            "TYPE" => {
                let t = match arg_str(&args[idx + 1]) {
                    Ok(s) => s.to_ascii_lowercase(),
                    Err(e) => return e,
                };
                type_filter = Some(t);
                idx += 2;
            }
            _ => return RespValue::Error("ERR syntax error".into()),
        }
    }

    let db_cursor = if cursor_id == 0 {
        None
    } else {
        match state.take_scan_cursor(cursor_id) {
            Some(c) => Some(c),
            None => {
                return RespValue::Array(vec![
                    RespValue::BulkString(Bytes::from_static(b"0")),
                    RespValue::Array(Vec::new()),
                ]);
            }
        }
    };

    let literal_prefix = pattern.and_then(glob_literal_prefix);
    let compiled_glob = pattern.map(compile_glob);
    let ns = state.namespace.clone();

    let (items, next_db_cursor) = match svc
        .kv_list_page(
            caller,
            &ns,
            literal_prefix.as_deref(),
            db_cursor.as_deref(),
            count,
        )
        .await
    {
        Ok(res) => res,
        Err(e) => return map_ferro_error(e),
    };

    let type_matches = type_filter.as_deref().is_none_or(|t| t == "string");
    let matched_keys: Vec<RespValue> = if type_matches {
        items
            .into_iter()
            .filter(|m| {
                compiled_glob
                    .as_ref()
                    .is_none_or(|toks| glob_match_compiled(toks, &m.key))
            })
            .map(|m| RespValue::BulkString(Bytes::from(m.key)))
            .collect()
    } else {
        Vec::new()
    };

    let next_cursor_str = match next_db_cursor {
        Some(c) => state.alloc_scan_cursor(c).to_string(),
        None => "0".to_string(),
    };

    RespValue::Array(vec![
        RespValue::BulkString(Bytes::from(next_cursor_str)),
        RespValue::Array(matched_keys),
    ])
}

async fn handle_keys(
    svc: &PlatformService,
    caller: &Caller,
    ns: &str,
    args: &[Bytes],
) -> RespValue {
    if args.len() != 2 {
        return RespValue::Error("ERR wrong number of arguments for 'keys' command".into());
    }
    let pattern = match arg_str(&args[1]) {
        Ok(p) => p,
        Err(e) => return e,
    };
    let literal_prefix = glob_literal_prefix(pattern);
    let compiled = compile_glob(pattern);

    let mut matched = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let (items, next) = match svc
            .kv_list_page(
                caller,
                ns,
                literal_prefix.as_deref(),
                cursor.as_deref(),
                1000,
            )
            .await
        {
            Ok(res) => res,
            Err(e) => return map_ferro_error(e),
        };
        for item in items {
            if glob_match_compiled(&compiled, &item.key) {
                matched.push(RespValue::BulkString(Bytes::from(item.key)));
                if matched.len() >= MAX_KEYS_RESULT {
                    return RespValue::Array(matched);
                }
            }
        }
        if next.is_none() {
            break;
        }
        cursor = next;
    }
    RespValue::Array(matched)
}

async fn handle_info(
    svc: &PlatformService,
    metrics: &RespMetrics,
    state: &ConnState,
    caller: &Caller,
    args: &[Bytes],
) -> RespValue {
    if args.len() > 2 {
        return RespValue::Error("ERR wrong number of arguments for 'info' command".into());
    }
    let section = if args.len() == 2 {
        match arg_str(&args[1]) {
            Ok(s) => s.to_ascii_lowercase(),
            Err(e) => return e,
        }
    } else {
        "default".to_string()
    };

    let want_all = matches!(section.as_str(), "all" | "default" | "everything");
    let mut out = String::new();

    if want_all || section == "server" {
        out.push_str("# Server\r\n");
        out.push_str("redis_version:7.2.0\r\n");
        out.push_str("redis_mode:standalone\r\n");
        out.push_str(&format!(
            "ferropod_version:{}\r\n",
            env!("CARGO_PKG_VERSION")
        ));
        out.push_str(&format!(
            "resp_proto:{}\r\n",
            match state.proto {
                RespProto::Resp2 => 2,
                RespProto::Resp3 => 3,
            }
        ));
    }

    if want_all || section == "clients" {
        if !out.is_empty() {
            out.push_str("\r\n");
        }
        out.push_str("# Clients\r\n");
        out.push_str(&format!(
            "connected_clients:{}\r\n",
            metrics.connected_clients.load(Ordering::Relaxed)
        ));
    }

    if want_all || section == "stats" {
        if !out.is_empty() {
            out.push_str("\r\n");
        }
        out.push_str("# Stats\r\n");
        out.push_str(&format!(
            "total_commands_processed:{}\r\n",
            metrics.commands_processed.load(Ordering::Relaxed)
        ));
    }

    if want_all || section == "keyspace" {
        if let Ok(keys) = count_namespace_keys(svc, caller, &state.namespace).await {
            if !out.is_empty() {
                out.push_str("\r\n");
            }
            out.push_str("# Keyspace\r\n");
            out.push_str(&format!(
                "db0:keys={keys},expires=0,avg_ttl=0,namespace={}\r\n",
                state.namespace
            ));
        }
    }

    RespValue::BulkString(Bytes::from(out))
}

struct ConnectedClientGuard(Arc<RespMetrics>);

impl Drop for ConnectedClientGuard {
    fn drop(&mut self) {
        self.0.connected_clients.fetch_sub(1, Ordering::Relaxed);
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    peer_addr: SocketAddr,
    svc: PlatformService,
    metrics: Arc<RespMetrics>,
    default_ns: String,
    opts: RespOptions,
    mut shutdown: watch::Receiver<bool>,
) {
    let _ = stream.set_nodelay(true);
    let conn_id = metrics.next_conn_id.fetch_add(1, Ordering::Relaxed) + 1;
    metrics.connected_clients.fetch_add(1, Ordering::Relaxed);
    let _conn_guard = ConnectedClientGuard(metrics.clone());

    let mut state = ConnState::new(conn_id, peer_addr, default_ns);
    let mut in_buf = BytesMut::with_capacity(4096);
    let mut out_buf = BytesMut::with_capacity(4096);

    loop {
        if *shutdown.borrow() {
            break;
        }

        let read_res = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => {
                break;
            }
            res = tokio::time::timeout(opts.idle_timeout, stream.read_buf(&mut in_buf)) => {
                match res {
                    Ok(r) => r,
                    Err(_) => {
                        debug!(conn_id, peer = %peer_addr, "closing idle RESP connection");
                        break;
                    }
                }
            }
        };

        match read_res {
            Ok(0) => break,
            Ok(_) => {}
            Err(e) => {
                debug!(conn_id, peer = %peer_addr, error = %e, "RESP read error");
                break;
            }
        }

        let mut close_conn = false;
        loop {
            match try_parse_command(&mut in_buf, &opts) {
                Ok(None) => break,
                Ok(Some(ParsedCommand::Empty)) => continue,
                Ok(Some(ParsedCommand::Complete(args))) => {
                    let (resp, should_close) =
                        execute_command(&svc, &metrics, &mut state, args).await;
                    encode_resp(&resp, state.proto, &mut out_buf);
                    if out_buf.len() >= PIPELINE_FLUSH_THRESHOLD {
                        if stream.write_all(&out_buf).await.is_err() {
                            close_conn = true;
                            break;
                        }
                        out_buf.clear();
                    }
                    if should_close {
                        close_conn = true;
                        break;
                    }
                }
                Err(proto_err) => {
                    encode_resp(&RespValue::Error(proto_err), state.proto, &mut out_buf);
                    close_conn = true;
                    break;
                }
            }
        }

        if !out_buf.is_empty() {
            if stream.write_all(&out_buf).await.is_err() {
                break;
            }
            out_buf.clear();
        }
        if stream.flush().await.is_err() {
            break;
        }
        if close_conn {
            break;
        }
    }

    let _ = stream.shutdown().await;
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    while !*shutdown.borrow() {
        if shutdown.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Bind a TCP listener on `addr` and spawn the Redis RESP2/RESP3 server loop.
///
/// Binding happens eagerly before returning so port-in-use or permission errors
/// fail server startup immediately.
pub async fn bind_and_spawn_resp_server(
    addr: SocketAddr,
    svc: PlatformService,
    default_ns: String,
    shutdown: watch::Receiver<bool>,
) -> Result<tokio::task::JoinHandle<()>> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind Redis RESP listener on {addr}"))?;
    let bound = listener.local_addr().unwrap_or(addr);
    let ns = if default_ns.trim().is_empty() {
        "default".to_string()
    } else {
        default_ns.trim().to_string()
    };
    info!(
        redis_bind = %bound,
        default_ns = %ns,
        "ferropod Redis RESP2/RESP3 server listening"
    );
    Ok(tokio::spawn(async move {
        if let Err(e) = serve_resp(listener, svc, ns, shutdown).await {
            warn!(error = %e, "Redis RESP server exited with error");
        }
    }))
}

/// Serve Redis RESP2/RESP3 connections on a pre-bound `TcpListener` until `shutdown` triggers.
pub async fn serve_resp(
    listener: TcpListener,
    svc: PlatformService,
    default_ns: String,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    serve_resp_with_options(listener, svc, default_ns, shutdown, RespOptions::default()).await
}

/// Serve Redis RESP2/RESP3 connections with explicit [`RespOptions`] (useful for tests).
pub async fn serve_resp_with_options(
    listener: TcpListener,
    svc: PlatformService,
    default_ns: String,
    mut shutdown: watch::Receiver<bool>,
    opts: RespOptions,
) -> Result<()> {
    let norm_ns = if default_ns.trim().is_empty() {
        "default".to_string()
    } else {
        default_ns.trim().to_string()
    };
    let metrics = Arc::new(RespMetrics::default());
    let conn_sem = Arc::new(Semaphore::new(opts.max_connections.max(1)));
    let mut conns = JoinSet::new();

    loop {
        while conns.try_join_next().is_some() {}

        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => {
                break;
            }
            accepted = listener.accept() => {
                let (stream, peer_addr) = match accepted {
                    Ok(pair) => pair,
                    Err(e) => {
                        warn!(error = %e, "RESP accept error");
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        continue;
                    }
                };
                let Ok(permit) = conn_sem.clone().try_acquire_owned() else {
                    let mut stream = stream;
                    let _ = stream.write_all(b"-ERR max number of clients reached\r\n").await;
                    let _ = stream.shutdown().await;
                    continue;
                };
                let svc_c = svc.clone();
                let metrics_c = metrics.clone();
                let ns_c = norm_ns.clone();
                let opts_c = opts.clone();
                let shutdown_c = shutdown.clone();
                conns.spawn(async move {
                    let _permit = permit;
                    handle_connection(stream, peer_addr, svc_c, metrics_c, ns_c, opts_c, shutdown_c).await;
                });
            }
        }
    }

    drop(listener);
    let drain = tokio::time::timeout(GRACEFUL_DRAIN_TIMEOUT, async {
        while conns.join_next().await.is_some() {}
    })
    .await;
    if drain.is_err() {
        conns.abort_all();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_matcher_handles_wildcards_classes_escapes_and_adversarial_inputs() {
        let match_pat = |pat: &str, text: &str| {
            let compiled = compile_glob(pat);
            glob_match_compiled(&compiled, text)
        };

        assert!(match_pat("*", "anything"));
        assert!(match_pat("*", ""));
        assert!(match_pat("user:*", "user:123"));
        assert!(!match_pat("user:*", "post:123"));
        assert!(match_pat("h?llo", "hello"));
        assert!(match_pat("h?llo", "hallo"));
        assert!(!match_pat("h?llo", "hllo"));
        assert!(match_pat("h[ae]llo", "hello"));
        assert!(match_pat("h[ae]llo", "hallo"));
        assert!(!match_pat("h[ae]llo", "hillo"));
        assert!(match_pat("h[^e]llo", "hallo"));
        assert!(!match_pat("h[^e]llo", "hello"));
        assert!(match_pat("k[0-9]", "k7"));
        assert!(!match_pat("k[0-9]", "ka"));
        assert!(match_pat(r"a\*b", "a*b"));
        assert!(!match_pat(r"a\*b", "axb"));

        // Ensure adversarial repeated wildcards finish instantaneously.
        let pat = "a*a*a*a*a*a*a*a*a*a*b";
        let text = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        assert!(!match_pat(pat, text));

        assert_eq!(glob_literal_prefix("user:*"), Some("user:".to_string()));
        assert_eq!(glob_literal_prefix("*foo"), None);
        assert_eq!(
            glob_literal_prefix(r"foo\*bar?*"),
            Some("foo*bar".to_string())
        );
    }

    #[test]
    fn resp_parser_handles_fragmentation_pipelining_and_limits() {
        let opts = RespOptions {
            max_line_bytes: 64,
            max_array_len: 4,
            max_bulk_bytes: 16,
            max_frame_bytes: 32,
            ..Default::default()
        };

        // Partial frame returns Ok(None) without consuming bytes.
        let mut buf = BytesMut::from(&b"*2\r\n$3\r\nGET\r\n$3\r\nfo"[..]);
        assert!(matches!(try_parse_command(&mut buf, &opts), Ok(None)));
        buf.extend_from_slice(b"o\r\n*1\r\n$4\r\nPING\r\n");

        match try_parse_command(&mut buf, &opts).unwrap().unwrap() {
            ParsedCommand::Complete(args) => {
                assert_eq!(args, vec![Bytes::from("GET"), Bytes::from("foo")]);
            }
            ParsedCommand::Empty => panic!("expected command"),
        }
        match try_parse_command(&mut buf, &opts).unwrap().unwrap() {
            ParsedCommand::Complete(args) => {
                assert_eq!(args, vec![Bytes::from("PING")]);
            }
            ParsedCommand::Empty => panic!("expected command"),
        }
        assert!(buf.is_empty());

        // Oversized bulk string rejected immediately on header.
        let mut oversized_bulk = BytesMut::from(&b"*2\r\n$3\r\nGET\r\n$100\r\n"[..]);
        assert!(try_parse_command(&mut oversized_bulk, &opts).is_err());

        // Oversized array rejected immediately on header.
        let mut oversized_arr = BytesMut::from(&b"*10\r\n"[..]);
        assert!(try_parse_command(&mut oversized_arr, &opts).is_err());

        // Inline command with quotes works.
        let mut inline = BytesMut::from(&b"SET mykey \"hello world\"\r\n"[..]);
        match try_parse_command(&mut inline, &opts).unwrap().unwrap() {
            ParsedCommand::Complete(args) => {
                assert_eq!(
                    args,
                    vec![
                        Bytes::from("SET"),
                        Bytes::from("mykey"),
                        Bytes::from("hello world")
                    ]
                );
            }
            ParsedCommand::Empty => panic!("expected inline command"),
        }
    }
}
