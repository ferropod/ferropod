use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use ferropod::config::{Config, Profile};
use ferropod::core::model::TokenScope;
use ferropod::gateway::resp::{serve_resp, serve_resp_with_options, RespOptions};

use crate::common::setup_harness;

#[derive(Debug, Clone, PartialEq, Eq)]
enum RespTestVal {
    Simple(String),
    Error(String),
    Int(i64),
    Bulk(Vec<u8>),
    NullBulk,
    NullResp3,
    Array(Vec<RespTestVal>),
    Map(Vec<(RespTestVal, RespTestVal)>),
}

impl RespTestVal {
    fn as_str(&self) -> &str {
        match self {
            RespTestVal::Simple(s) | RespTestVal::Error(s) => s,
            RespTestVal::Bulk(b) => std::str::from_utf8(b).unwrap(),
            other => panic!("expected string-like RESP value, got {other:?}"),
        }
    }

    fn as_int(&self) -> i64 {
        match self {
            RespTestVal::Int(n) => *n,
            other => panic!("expected integer RESP value, got {other:?}"),
        }
    }

    fn as_array(&self) -> &[RespTestVal] {
        match self {
            RespTestVal::Array(items) => items,
            other => panic!("expected array RESP value, got {other:?}"),
        }
    }
}

struct RespClient {
    reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
    writer: tokio::net::tcp::OwnedWriteHalf,
}

impl RespClient {
    async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.unwrap();
        let (r, w) = stream.into_split();
        Self {
            reader: BufReader::new(r),
            writer: w,
        }
    }

    fn encode_cmd(args: &[&[u8]]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for a in args {
            out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            out.extend_from_slice(a);
            out.extend_from_slice(b"\r\n");
        }
        out
    }

    async fn send_raw(&mut self, bytes: &[u8]) {
        self.writer.write_all(bytes).await.unwrap();
        self.writer.flush().await.unwrap();
    }

    async fn cmd(&mut self, args: &[&str]) -> RespTestVal {
        let byte_args: Vec<&[u8]> = args.iter().map(|s| s.as_bytes()).collect();
        self.cmd_bytes(&byte_args).await
    }

    async fn cmd_bytes(&mut self, args: &[&[u8]]) -> RespTestVal {
        let wire = Self::encode_cmd(args);
        self.send_raw(&wire).await;
        self.read_val().await.expect("unexpected EOF reading RESP")
    }

    async fn read_line(&mut self) -> Option<String> {
        let mut line = String::new();
        let n = self.reader.read_line(&mut line).await.unwrap();
        if n == 0 {
            return None;
        }
        assert!(line.ends_with("\r\n"), "missing CRLF in line: {line:?}");
        line.truncate(line.len() - 2);
        Some(line)
    }

    async fn read_val(&mut self) -> Option<RespTestVal> {
        self.read_val_inner().await
    }

    fn read_val_inner(
        &mut self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<RespTestVal>> + Send + '_>> {
        Box::pin(async move {
            let line = self.read_line().await?;
            let (prefix, rest) = line.split_at(1);
            match prefix {
                "+" => Some(RespTestVal::Simple(rest.to_string())),
                "-" => Some(RespTestVal::Error(rest.to_string())),
                ":" => Some(RespTestVal::Int(rest.parse::<i64>().unwrap())),
                "_" => Some(RespTestVal::NullResp3),
                "$" => {
                    let len = rest.parse::<isize>().unwrap();
                    if len < 0 {
                        return Some(RespTestVal::NullBulk);
                    }
                    let mut buf = vec![0u8; len as usize];
                    self.reader.read_exact(&mut buf).await.unwrap();
                    let mut crlf = [0u8; 2];
                    self.reader.read_exact(&mut crlf).await.unwrap();
                    assert_eq!(&crlf, b"\r\n");
                    Some(RespTestVal::Bulk(buf))
                }
                "*" => {
                    let len = rest.parse::<isize>().unwrap();
                    if len < 0 {
                        return Some(RespTestVal::NullBulk);
                    }
                    let mut items = Vec::with_capacity(len as usize);
                    for _ in 0..len {
                        items.push(self.read_val_inner().await?);
                    }
                    Some(RespTestVal::Array(items))
                }
                "%" => {
                    let len = rest.parse::<usize>().unwrap();
                    let mut pairs = Vec::with_capacity(len);
                    for _ in 0..len {
                        let k = self.read_val_inner().await?;
                        let v = self.read_val_inner().await?;
                        pairs.push((k, v));
                    }
                    Some(RespTestVal::Map(pairs))
                }
                other => panic!("unexpected RESP prefix '{other}' in line '{line}'"),
            }
        })
    }
}

async fn spawn_test_resp(
    svc: ferropod::core::service::PlatformService,
    default_ns: &str,
    opts: Option<RespOptions>,
) -> (SocketAddr, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = watch::channel(false);
    let ns = default_ns.to_string();
    let handle = tokio::spawn(async move {
        if let Some(o) = opts {
            serve_resp_with_options(listener, svc, ns, rx, o)
                .await
                .unwrap();
        } else {
            serve_resp(listener, svc, ns, rx).await.unwrap();
        }
    });
    (addr, tx, handle)
}

#[test]
fn redis_resp_disabled_by_default_zero_overhead() {
    let cfg = Config::for_profile(
        Profile::LowMem,
        "127.0.0.1:8080".parse().unwrap(),
        PathBuf::from("./data"),
        "integration-test-master-key-32bytes".to_string(),
    );
    assert!(cfg.redis_bind.is_none());
    assert_eq!(cfg.redis_default_ns, "default");
}

#[tokio::test]
async fn resp2_resp3_auth_pipelining_and_graceful_shutdown() {
    let h = setup_harness().await;
    let (addr, shutdown_tx, handle) = spawn_test_resp(h.svc.clone(), "default", None).await;

    // 1. Unauthenticated requests must return -NOAUTH Authentication required.
    let mut unauth = RespClient::connect(addr).await;
    assert_eq!(
        unauth.cmd(&["PING"]).await,
        RespTestVal::Error("NOAUTH Authentication required.".into())
    );
    assert_eq!(
        unauth.cmd(&["GET", "any"]).await,
        RespTestVal::Error("NOAUTH Authentication required.".into())
    );
    assert_eq!(
        unauth.cmd(&["HELLO", "3"]).await,
        RespTestVal::Error("NOAUTH Authentication required.".into())
    );
    assert_eq!(
        unauth.cmd(&["SELECT", "other"]).await,
        RespTestVal::Error("NOAUTH Authentication required.".into())
    );
    // QUIT is permitted pre-auth and closes cleanly.
    assert_eq!(
        unauth.cmd(&["QUIT"]).await,
        RespTestVal::Simple("OK".into())
    );
    assert!(unauth.read_val().await.is_none());

    // 2. RESP2 auth, basic commands, inline commands, CLIENT/COMMAND/INFO, binary values.
    let mut cli = RespClient::connect(addr).await;
    assert_eq!(
        cli.cmd(&["AUTH", &h.admin_token]).await,
        RespTestVal::Simple("OK".into())
    );
    assert_eq!(cli.cmd(&["PING"]).await, RespTestVal::Simple("PONG".into()));
    assert_eq!(
        cli.cmd(&["PING", "hello"]).await,
        RespTestVal::Bulk(b"hello".to_vec())
    );
    assert_eq!(
        cli.cmd(&["ECHO", "ferropod"]).await,
        RespTestVal::Bulk(b"ferropod".to_vec())
    );
    assert_eq!(cli.cmd(&["GET", "missing"]).await, RespTestVal::NullBulk);

    // Inline command support.
    cli.send_raw(b"SET inline_k \"hello world\"\r\n").await;
    assert_eq!(
        cli.read_val().await.unwrap(),
        RespTestVal::Simple("OK".into())
    );
    cli.send_raw(b"GET inline_k\r\n").await;
    assert_eq!(
        cli.read_val().await.unwrap(),
        RespTestVal::Bulk(b"hello world".to_vec())
    );

    // Binary-safe SET/GET.
    let bin_val: &[u8] = b"\x00\x01\xff\r\nbinary";
    assert_eq!(
        cli.cmd_bytes(&[b"SET", b"bin_k", bin_val]).await,
        RespTestVal::Simple("OK".into())
    );
    assert_eq!(
        cli.cmd(&["GET", "bin_k"]).await,
        RespTestVal::Bulk(bin_val.to_vec())
    );

    // CLIENT / COMMAND / INFO introspection.
    assert_eq!(
        cli.cmd(&["CLIENT", "SETNAME", "worker-1"]).await,
        RespTestVal::Simple("OK".into())
    );
    assert_eq!(
        cli.cmd(&["CLIENT", "GETNAME"]).await,
        RespTestVal::Bulk(b"worker-1".to_vec())
    );
    assert!(cli.cmd(&["CLIENT", "ID"]).await.as_int() >= 1);
    assert_eq!(
        cli.cmd(&["CLIENT", "SETINFO", "LIB-NAME", "test"]).await,
        RespTestVal::Simple("OK".into())
    );
    assert!(cli.cmd(&["COMMAND", "COUNT"]).await.as_int() >= 25);
    assert!(cli
        .cmd(&["INFO", "server"])
        .await
        .as_str()
        .contains("ferropod_version:"));

    // 3. Pipelining (including fragmented TCP writes).
    let mut pipeline = Vec::new();
    pipeline.extend_from_slice(&RespClient::encode_cmd(&[b"SET", b"p1", b"v1"]));
    pipeline.extend_from_slice(&RespClient::encode_cmd(&[b"SET", b"p2", b"v2"]));
    pipeline.extend_from_slice(&RespClient::encode_cmd(&[b"INCR", b"pcnt"]));
    pipeline.extend_from_slice(&RespClient::encode_cmd(&[b"INCRBY", b"pcnt", b"9"]));
    pipeline.extend_from_slice(&RespClient::encode_cmd(&[
        b"MGET", b"p1", b"missing", b"p2", b"pcnt",
    ]));
    // Split in the middle of the pipeline to exercise streaming partial reads.
    let split_at = pipeline.len() / 2;
    cli.send_raw(&pipeline[..split_at]).await;
    tokio::time::sleep(Duration::from_millis(15)).await;
    cli.send_raw(&pipeline[split_at..]).await;

    assert_eq!(
        cli.read_val().await.unwrap(),
        RespTestVal::Simple("OK".into())
    );
    assert_eq!(
        cli.read_val().await.unwrap(),
        RespTestVal::Simple("OK".into())
    );
    assert_eq!(cli.read_val().await.unwrap(), RespTestVal::Int(1));
    assert_eq!(cli.read_val().await.unwrap(), RespTestVal::Int(10));
    assert_eq!(
        cli.read_val().await.unwrap(),
        RespTestVal::Array(vec![
            RespTestVal::Bulk(b"v1".to_vec()),
            RespTestVal::NullBulk,
            RespTestVal::Bulk(b"v2".to_vec()),
            RespTestVal::Bulk(b"10".to_vec()),
        ])
    );

    // 4. RESP3 upgrade via HELLO 3 + inline HELLO 3 AUTH <ns> <token>.
    let hello3 = cli.cmd(&["HELLO", "3"]).await;
    match hello3 {
        RespTestVal::Map(pairs) => {
            let map: BTreeMap<String, RespTestVal> = pairs
                .into_iter()
                .map(|(k, v)| (k.as_str().to_string(), v))
                .collect();
            assert_eq!(map.get("server").unwrap().as_str(), "ferropod");
            assert_eq!(map.get("proto").unwrap().as_int(), 3);
        }
        other => panic!("expected RESP3 Map from HELLO 3, got {other:?}"),
    }
    // Missing keys in RESP3 must return `_` (NullResp3), not `$-1`.
    assert_eq!(cli.cmd(&["GET", "missing"]).await, RespTestVal::NullResp3);
    assert_eq!(
        cli.cmd(&["MGET", "p1", "missing"]).await,
        RespTestVal::Array(vec![
            RespTestVal::Bulk(b"v1".to_vec()),
            RespTestVal::NullResp3,
        ])
    );

    // Downgrade back to RESP2.
    let hello2 = cli.cmd(&["HELLO", "2"]).await;
    assert!(!matches!(hello2, RespTestVal::Map(_)));
    assert_eq!(cli.cmd(&["GET", "missing"]).await, RespTestVal::NullBulk);

    // Fresh client using HELLO 3 AUTH <ns> <token> + SELECT.
    let mut cli3 = RespClient::connect(addr).await;
    let resp = cli3
        .cmd(&["HELLO", "3", "AUTH", "ns_a", &h.admin_token])
        .await;
    assert!(matches!(resp, RespTestVal::Map(_)));
    assert_eq!(
        cli3.cmd(&["SET", "scoped_key", "in_ns_a"]).await,
        RespTestVal::Simple("OK".into())
    );
    assert_eq!(
        cli3.cmd(&["SELECT", "default"]).await,
        RespTestVal::Simple("OK".into())
    );
    assert_eq!(
        cli3.cmd(&["GET", "scoped_key"]).await,
        RespTestVal::NullResp3
    );
    assert_eq!(
        cli3.cmd(&["SELECT", "ns_a"]).await,
        RespTestVal::Simple("OK".into())
    );
    assert_eq!(
        cli3.cmd(&["GET", "scoped_key"]).await,
        RespTestVal::Bulk(b"in_ns_a".to_vec())
    );

    // 5. Graceful shutdown closes idle clients and exits cleanly.
    shutdown_tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(3), handle)
        .await
        .expect("RESP server did not shut down cleanly within timeout")
        .unwrap();
    // Connection should now see EOF.
    assert!(cli3.read_val().await.is_none());
}

#[tokio::test]
async fn resp_fine_grained_readonly_scope_and_auth_lockout() {
    let h = setup_harness().await;
    let proj = h
        .svc
        .create_project(&h.admin, "resp-proj", None)
        .await
        .unwrap();
    h.svc
        .create_kv_namespace(&h.admin, "ro_ns", Some(&proj.id))
        .await
        .unwrap();
    h.svc
        .create_kv_namespace(&h.admin, "other_ns", Some(&proj.id))
        .await
        .unwrap();
    h.svc
        .kv_put(
            &h.admin,
            "ro_ns",
            "alpha",
            Bytes::from_static(b"10"),
            None,
            Some(120),
            false,
        )
        .await
        .unwrap();

    let ro_scope = TokenScope::parse(&format!("project:{}:kv:ro_ns:read", proj.id)).unwrap();
    let (_meta, ro_token) = h
        .svc
        .create_token(&h.admin, "kv-ro", ro_scope, None)
        .await
        .unwrap();

    let (addr, shutdown_tx, handle) = spawn_test_resp(h.svc.clone(), "default", None).await;
    let mut cli = RespClient::connect(addr).await;

    assert_eq!(
        cli.cmd(&["AUTH", "ro_ns", &ro_token]).await,
        RespTestVal::Simple("OK".into())
    );

    // Read operations on ro_ns succeed.
    assert_eq!(
        cli.cmd(&["GET", "alpha"]).await,
        RespTestVal::Bulk(b"10".to_vec())
    );
    assert_eq!(cli.cmd(&["EXISTS", "alpha"]).await, RespTestVal::Int(1));
    assert_eq!(cli.cmd(&["STRLEN", "alpha"]).await, RespTestVal::Int(2));
    assert!(cli.cmd(&["TTL", "alpha"]).await.as_int() > 0);
    assert_eq!(cli.cmd(&["DBSIZE"]).await, RespTestVal::Int(1));

    // Write operations on ro_ns MUST be rejected with -NOPERM (even for missing keys!).
    for write_cmd in [
        vec!["SET", "alpha", "99"],
        vec!["SET", "missing", "99", "XX"],
        vec!["SETEX", "k", "10", "v"],
        vec!["PSETEX", "k", "1000", "v"],
        vec!["SETNX", "k", "v"],
        vec!["MSET", "k", "v"],
        vec!["DEL", "alpha"],
        vec!["DEL", "missing"],
        vec!["UNLINK", "alpha"],
        vec!["INCR", "alpha"],
        vec!["INCRBY", "alpha", "5"],
        vec!["DECR", "alpha"],
        vec!["DECRBY", "alpha", "2"],
        vec!["APPEND", "alpha", "x"],
        vec!["EXPIRE", "alpha", "10"],
        vec!["EXPIRE", "missing", "10"],
        vec!["PEXPIRE", "alpha", "1000"],
        vec!["PERSIST", "alpha"],
        vec!["PERSIST", "missing"],
    ] {
        let resp = cli.cmd(&write_cmd).await;
        match resp {
            RespTestVal::Error(msg) => assert!(
                msg.starts_with("NOPERM "),
                "expected NOPERM for {write_cmd:?}, got: {msg}"
            ),
            other => panic!("expected NOPERM error for {write_cmd:?}, got: {other:?}"),
        }
    }

    // Read on another namespace outside token scope is also rejected.
    assert_eq!(
        cli.cmd(&["SELECT", "other_ns"]).await,
        RespTestVal::Simple("OK".into())
    );
    match cli.cmd(&["GET", "anything"]).await {
        RespTestVal::Error(msg) => assert!(msg.starts_with("NOPERM ")),
        other => panic!("expected NOPERM for other_ns GET, got {other:?}"),
    }

    // Auth-failure lockout: 30 failed attempts lock out even a valid token from the same IP.
    let mut bad_cli = RespClient::connect(addr).await;
    for _ in 0..ferropod::gateway::guard::AUTH_FAIL_RPM {
        let err = bad_cli.cmd(&["AUTH", "definitely-wrong-token"]).await;
        assert!(matches!(err, RespTestVal::Error(_)));
    }
    let locked = bad_cli.cmd(&["AUTH", &h.admin_token]).await;
    match locked {
        RespTestVal::Error(msg) => assert!(
            msg.contains("too many failed authentication attempts"),
            "expected lockout message, got: {msg}"
        ),
        other => panic!("expected auth lockout error, got: {other:?}"),
    }

    shutdown_tx.send(true).unwrap();
    handle.await.unwrap();
}

#[tokio::test]
async fn resp_kv_commands_set_flags_counters_ttl_mget_and_scan_pagination() {
    let h = setup_harness().await;
    let (addr, shutdown_tx, handle) = spawn_test_resp(h.svc.clone(), "default", None).await;
    let mut cli = RespClient::connect(addr).await;
    assert_eq!(
        cli.cmd(&["AUTH", &h.admin_token]).await,
        RespTestVal::Simple("OK".into())
    );

    // SET NX / XX / EX / PX / EXAT / KEEPTTL + SETEX / PSETEX / SETNX.
    assert_eq!(
        cli.cmd(&["SET", "nx_k", "v1", "NX"]).await,
        RespTestVal::Simple("OK".into())
    );
    assert_eq!(
        cli.cmd(&["SET", "nx_k", "v2", "NX"]).await,
        RespTestVal::NullBulk
    );
    assert_eq!(
        cli.cmd(&["GET", "nx_k"]).await,
        RespTestVal::Bulk(b"v1".to_vec())
    );

    assert_eq!(
        cli.cmd(&["SET", "xx_k", "v1", "XX"]).await,
        RespTestVal::NullBulk
    );
    assert_eq!(
        cli.cmd(&["SET", "xx_k", "v1"]).await,
        RespTestVal::Simple("OK".into())
    );
    assert_eq!(
        cli.cmd(&["SET", "xx_k", "v2", "XX"]).await,
        RespTestVal::Simple("OK".into())
    );
    assert_eq!(
        cli.cmd(&["GET", "xx_k"]).await,
        RespTestVal::Bulk(b"v2".to_vec())
    );

    assert_eq!(
        cli.cmd(&["SET", "ttl_k", "v1", "EX", "60"]).await,
        RespTestVal::Simple("OK".into())
    );
    let ttl = cli.cmd(&["TTL", "ttl_k"]).await.as_int();
    assert!((1..=60).contains(&ttl), "unexpected TTL: {ttl}");

    // KEEPTTL preserves existing expiration on overwrite.
    assert_eq!(
        cli.cmd(&["SET", "ttl_k", "v2", "KEEPTTL"]).await,
        RespTestVal::Simple("OK".into())
    );
    assert_eq!(
        cli.cmd(&["GET", "ttl_k"]).await,
        RespTestVal::Bulk(b"v2".to_vec())
    );
    assert!(cli.cmd(&["TTL", "ttl_k"]).await.as_int() > 0);

    // EXPIRE / PEXPIRE / PTTL / PERSIST.
    assert_eq!(cli.cmd(&["PERSIST", "ttl_k"]).await, RespTestVal::Int(1));
    assert_eq!(cli.cmd(&["TTL", "ttl_k"]).await, RespTestVal::Int(-1));
    assert_eq!(cli.cmd(&["PTTL", "ttl_k"]).await, RespTestVal::Int(-1));
    assert_eq!(cli.cmd(&["PERSIST", "ttl_k"]).await, RespTestVal::Int(0));
    assert_eq!(cli.cmd(&["TTL", "no_such_key"]).await, RespTestVal::Int(-2));

    assert_eq!(
        cli.cmd(&["EXPIRE", "ttl_k", "45"]).await,
        RespTestVal::Int(1)
    );
    assert!(cli.cmd(&["TTL", "ttl_k"]).await.as_int() > 0);
    assert!(cli.cmd(&["PTTL", "ttl_k"]).await.as_int() > 0);
    assert_eq!(
        cli.cmd(&["PEXPIRE", "ttl_k", "5000"]).await,
        RespTestVal::Int(1)
    );
    assert!((1..=5).contains(&cli.cmd(&["TTL", "ttl_k"]).await.as_int()));
    assert_eq!(
        cli.cmd(&["EXPIRE", "ttl_k", "0"]).await,
        RespTestVal::Int(1)
    );
    assert_eq!(cli.cmd(&["GET", "ttl_k"]).await, RespTestVal::NullBulk);

    let future_exat = (Utc::now().timestamp() + 120).to_string();
    assert_eq!(
        cli.cmd(&["SET", "exat_k", "v", "EXAT", &future_exat]).await,
        RespTestVal::Simple("OK".into())
    );
    assert!(cli.cmd(&["TTL", "exat_k"]).await.as_int() > 60);

    assert_eq!(
        cli.cmd(&["SETEX", "setex_k", "30", "val"]).await,
        RespTestVal::Simple("OK".into())
    );
    assert!(cli.cmd(&["TTL", "setex_k"]).await.as_int() > 0);
    assert_eq!(
        cli.cmd(&["PSETEX", "psetex_k", "2500", "val"]).await,
        RespTestVal::Simple("OK".into())
    );
    assert!((1..=3).contains(&cli.cmd(&["TTL", "psetex_k"]).await.as_int()));
    assert_eq!(
        cli.cmd(&["SETNX", "setnx_k", "first"]).await,
        RespTestVal::Int(1)
    );
    assert_eq!(
        cli.cmd(&["SETNX", "setnx_k", "second"]).await,
        RespTestVal::Int(0)
    );
    assert!(matches!(
        cli.cmd(&["SET", "bad", "v", "EX", "0"]).await,
        RespTestVal::Error(_)
    ));

    // INCR / INCRBY / DECR / DECRBY / APPEND / STRLEN.
    assert_eq!(cli.cmd(&["INCR", "cnt"]).await, RespTestVal::Int(1));
    assert_eq!(cli.cmd(&["INCRBY", "cnt", "9"]).await, RespTestVal::Int(10));
    assert_eq!(cli.cmd(&["DECR", "cnt"]).await, RespTestVal::Int(9));
    assert_eq!(cli.cmd(&["DECRBY", "cnt", "4"]).await, RespTestVal::Int(5));
    assert_eq!(
        cli.cmd(&["SET", "notint", "abc"]).await,
        RespTestVal::Simple("OK".into())
    );
    assert!(matches!(
        cli.cmd(&["INCR", "notint"]).await,
        RespTestVal::Error(_)
    ));
    assert_eq!(
        cli.cmd(&["APPEND", "app_k", "hi"]).await,
        RespTestVal::Int(2)
    );
    assert_eq!(
        cli.cmd(&["APPEND", "app_k", "!!"]).await,
        RespTestVal::Int(4)
    );
    assert_eq!(cli.cmd(&["STRLEN", "app_k"]).await, RespTestVal::Int(4));
    assert_eq!(cli.cmd(&["STRLEN", "missing"]).await, RespTestVal::Int(0));

    // MSET / MGET / DEL / UNLINK / EXISTS.
    assert_eq!(
        cli.cmd(&["MSET", "mk1", "mv1", "mk2", "mv2", "mk3", "mv3"])
            .await,
        RespTestVal::Simple("OK".into())
    );
    assert_eq!(
        cli.cmd(&["MGET", "mk1", "nope", "mk2", "mk3"]).await,
        RespTestVal::Array(vec![
            RespTestVal::Bulk(b"mv1".to_vec()),
            RespTestVal::NullBulk,
            RespTestVal::Bulk(b"mv2".to_vec()),
            RespTestVal::Bulk(b"mv3".to_vec()),
        ])
    );
    assert_eq!(
        cli.cmd(&["EXISTS", "mk1", "mk2", "nope"]).await,
        RespTestVal::Int(2)
    );
    assert_eq!(cli.cmd(&["DEL", "mk1", "nope"]).await, RespTestVal::Int(1));
    assert_eq!(
        cli.cmd(&["UNLINK", "mk2", "mk3"]).await,
        RespTestVal::Int(2)
    );
    assert_eq!(
        cli.cmd(&["EXISTS", "mk1", "mk2", "mk3"]).await,
        RespTestVal::Int(0)
    );

    // SCAN glob pagination + KEYS + DBSIZE in a clean namespace.
    assert_eq!(
        cli.cmd(&["SELECT", "scan_ns"]).await,
        RespTestVal::Simple("OK".into())
    );
    let mut expected_users = BTreeSet::new();
    for i in 0..10 {
        let k = format!("user:{i:02}");
        expected_users.insert(k.clone());
        assert_eq!(
            cli.cmd(&["SET", &k, "u"]).await,
            RespTestVal::Simple("OK".into())
        );
    }
    for i in 0..4 {
        let k = format!("post:{i:02}");
        assert_eq!(
            cli.cmd(&["SET", &k, "p"]).await,
            RespTestVal::Simple("OK".into())
        );
    }

    assert_eq!(cli.cmd(&["DBSIZE"]).await, RespTestVal::Int(14));

    let mut seen_users = BTreeSet::new();
    let mut cursor = "0".to_string();
    let mut pages = 0usize;
    loop {
        let res = cli
            .cmd(&["SCAN", &cursor, "MATCH", "user:*", "COUNT", "3"])
            .await;
        let arr = res.as_array();
        assert_eq!(arr.len(), 2);
        cursor = arr[0].as_str().to_string();
        for item in arr[1].as_array() {
            seen_users.insert(item.as_str().to_string());
        }
        pages += 1;
        if cursor == "0" {
            break;
        }
        assert!(pages < 20, "SCAN did not terminate");
    }
    assert!(
        pages >= 4,
        "expected paginated SCAN across >3 pages, got {pages}"
    );
    assert_eq!(seen_users, expected_users);

    let keys_res = cli.cmd(&["KEYS", "user:0[0-4]"]).await;
    let found: BTreeSet<String> = keys_res
        .as_array()
        .iter()
        .map(|v| v.as_str().to_string())
        .collect();
    assert_eq!(
        found,
        ["user:00", "user:01", "user:02", "user:03", "user:04"]
            .into_iter()
            .map(str::to_string)
            .collect()
    );

    shutdown_tx.send(true).unwrap();
    handle.await.unwrap();
}

#[tokio::test]
async fn resp_oversized_frame_rejection_and_idle_timeout() {
    let h = setup_harness().await;
    let custom_opts = RespOptions {
        max_line_bytes: 128,
        max_array_len: 8,
        max_bulk_bytes: 1024,
        max_frame_bytes: 2048,
        idle_timeout: Duration::from_millis(120),
        max_connections: 64,
    };
    let (addr, shutdown_tx, handle) =
        spawn_test_resp(h.svc.clone(), "default", Some(custom_opts)).await;

    // 1. Oversized bulk string header rejected immediately without reading payload.
    let mut c1 = RespClient::connect(addr).await;
    c1.send_raw(b"*2\r\n$3\r\nGET\r\n$999999\r\n").await;
    match c1.read_val().await.unwrap() {
        RespTestVal::Error(msg) => assert!(msg.contains("Protocol error"), "got: {msg}"),
        other => panic!("expected Protocol error, got {other:?}"),
    }
    assert!(
        c1.read_val().await.is_none(),
        "expected connection close after protocol error"
    );

    // 2. Oversized array length rejected immediately.
    let mut c2 = RespClient::connect(addr).await;
    c2.send_raw(b"*99\r\n").await;
    match c2.read_val().await.unwrap() {
        RespTestVal::Error(msg) => assert!(msg.contains("Protocol error"), "got: {msg}"),
        other => panic!("expected Protocol error, got {other:?}"),
    }
    assert!(c2.read_val().await.is_none());

    // 3. Oversized inline line rejected immediately.
    let mut c3 = RespClient::connect(addr).await;
    let big_inline = vec![b'A'; 256];
    c3.send_raw(&big_inline).await;
    match c3.read_val().await.unwrap() {
        RespTestVal::Error(msg) => assert!(msg.contains("Protocol error"), "got: {msg}"),
        other => panic!("expected Protocol error, got {other:?}"),
    }
    assert!(c3.read_val().await.is_none());

    // 4. Idle connection times out and closes cleanly.
    let mut c4 = RespClient::connect(addr).await;
    assert_eq!(
        c4.cmd(&["AUTH", &h.admin_token]).await,
        RespTestVal::Simple("OK".into())
    );
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        c4.read_val().await.is_none(),
        "expected idle connection to be closed by timeout"
    );

    shutdown_tx.send(true).unwrap();
    handle.await.unwrap();
}
