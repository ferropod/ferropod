//! Phase A Item 1: Single-Node Graceful Reload & Unix Listener FD Handoff tests.

use std::net::SocketAddr;
use std::time::Duration;

use axum::{routing::get, Router};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use ferropod::config::{Config, Profile};
use ferropod::gateway::fd_handoff::{
    addr_matches, format_handoff_fds_spec, parse_handoff_fds_spec, parse_systemd_listen_fds,
    HandoffFdSpec, ListenerRole,
};
use ferropod::gateway::tls::serve_http_and_https;

use crate::common::setup_harness;

#[test]
fn handoff_spec_parsing_and_formatting_roundtrip() {
    let http_addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();
    let https_addr: SocketAddr = "[::]:8443".parse().unwrap();
    let formatted = format_handoff_fds_spec(&[
        (ListenerRole::Http, 5, http_addr),
        (ListenerRole::Https, 6, https_addr),
    ]);
    assert_eq!(formatted, "http=5@127.0.0.1:8080,https=6@[::]:8443");

    let parsed = parse_handoff_fds_spec(&formatted).unwrap();
    assert_eq!(
        parsed,
        vec![
            HandoffFdSpec {
                role: Some(ListenerRole::Http),
                fd: 5,
                addr: Some(http_addr),
            },
            HandoffFdSpec {
                role: Some(ListenerRole::Https),
                fd: 6,
                addr: Some(https_addr),
            },
        ]
    );

    // Untagged and role-without-addr forms
    assert_eq!(
        parse_handoff_fds_spec("7,8").unwrap(),
        vec![
            HandoffFdSpec {
                role: None,
                fd: 7,
                addr: None,
            },
            HandoffFdSpec {
                role: None,
                fd: 8,
                addr: None,
            },
        ]
    );
    assert_eq!(
        parse_handoff_fds_spec("http=9;https=10").unwrap(),
        vec![
            HandoffFdSpec {
                role: Some(ListenerRole::Http),
                fd: 9,
                addr: None,
            },
            HandoffFdSpec {
                role: Some(ListenerRole::Https),
                fd: 10,
                addr: None,
            },
        ]
    );

    // Reject invalid/stdio/duplicate FDs and unknown roles
    for bad in [
        "0",
        "1",
        "2",
        "-3",
        "http=5,https=5",
        "grpc=5",
        "http=5@bad",
    ] {
        assert!(
            parse_handoff_fds_spec(bad).is_err(),
            "expected '{bad}' to be rejected"
        );
    }
}

#[test]
fn systemd_listen_fds_respects_pid_and_names() {
    let specs = parse_systemd_listen_fds("2", Some("4242"), Some("http:https"), 4242).unwrap();
    assert_eq!(
        specs,
        vec![
            HandoffFdSpec {
                role: Some(ListenerRole::Http),
                fd: 3,
                addr: None,
            },
            HandoffFdSpec {
                role: Some(ListenerRole::Https),
                fd: 4,
                addr: None,
            },
        ]
    );

    // Mismatched or missing LISTEN_PID must ignore LISTEN_FDS per sd_listen_fds(3)
    assert!(
        parse_systemd_listen_fds("2", Some("9999"), Some("http:https"), 4242)
            .unwrap()
            .is_empty()
    );
    assert!(
        parse_systemd_listen_fds("2", None, Some("http:https"), 4242)
            .unwrap()
            .is_empty()
    );
    assert!(parse_systemd_listen_fds("0", Some("4242"), None, 4242)
        .unwrap()
        .is_empty());
    assert!(parse_systemd_listen_fds("999", Some("4242"), None, 4242).is_err());
}

#[test]
fn addr_matching_supports_exact_and_unspecified_binds() {
    let loop_80: SocketAddr = "127.0.0.1:8080".parse().unwrap();
    let any_80: SocketAddr = "0.0.0.0:8080".parse().unwrap();
    let loop_90: SocketAddr = "127.0.0.1:9090".parse().unwrap();

    assert!(addr_matches(loop_80, loop_80));
    assert!(addr_matches(any_80, loop_80));
    assert!(addr_matches(loop_80, any_80));
    assert!(!addr_matches(loop_80, loop_90));
}

#[tokio::test]
async fn graceful_shutdown_drains_in_flight_http_request() {
    let h = setup_harness().await;
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();

    let mut cfg = Config::for_profile(
        Profile::LowMem,
        format!("127.0.0.1:{port}").parse().unwrap(),
        h._tmp.path().to_path_buf(),
        h.svc.config().master_key.clone(),
    );
    cfg.tls = Default::default();

    let app = Router::new().route(
        "/slow",
        get(|| async {
            tokio::time::sleep(Duration::from_millis(350)).await;
            "drained-ok"
        }),
    );

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let svc = h.svc.clone();
    let server_task = tokio::spawn(async move {
        serve_http_and_https(&cfg, &svc, app, async move {
            let _ = shutdown_rx.await;
        })
        .await
    });

    // Wait until server is accepting connections
    let mut stream = None;
    for _ in 0..40 {
        if let Ok(s) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await {
            stream = Some(s);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let mut stream = stream.expect("server failed to start listening");

    // Start an in-flight request before triggering shutdown
    stream
        .write_all(b"GET /slow HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Signal graceful shutdown while `/slow` is still executing
    let _ = shutdown_tx.send(());

    let mut resp = String::new();
    stream.read_to_string(&mut resp).await.unwrap();
    assert!(
        resp.starts_with("HTTP/1.1 200 OK") && resp.ends_with("drained-ok"),
        "expected drained 200 response, got: {resp}"
    );

    server_task.await.unwrap().unwrap();
}

#[cfg(unix)]
mod unix_handoff_tests {
    use super::*;
    use std::os::unix::io::AsRawFd;
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};

    extern "C" {
        fn dup2(oldfd: std::ffi::c_int, newfd: std::ffi::c_int) -> std::ffi::c_int;
    }

    async fn http_get_healthz(port: u16) -> std::io::Result<String> {
        let mut s = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
        s.write_all(b"GET /_healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await?;
        let mut out = String::new();
        s.read_to_string(&mut out).await?;
        Ok(out)
    }

    fn send_signal(pid: u32, sig: &str) {
        let status = Command::new("kill")
            .args(["-s", sig, &pid.to_string()])
            .status()
            .expect("invoke kill");
        assert!(status.success(), "kill -s {sig} {pid} failed");
    }

    #[tokio::test]
    async fn inherits_listener_via_systemd_listen_fds_without_ebusy() {
        let bin = env!("CARGO_BIN_EXE_ferropod");
        let tmp = tempfile::tempdir().unwrap();

        // Bind socket in parent and keep it open so fresh bind() in child would fail with EADDRINUSE
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = addr.port();
        let listener_fd = listener.as_raw_fd();

        let mut cmd = Command::new("sh");
        cmd.arg("-c")
            .arg("LISTEN_PID=\"$$\" exec \"$0\" \"$@\"")
            .arg(bin)
            .args([
                "serve",
                "--profile",
                "low-mem",
                "--bind",
                &addr.to_string(),
                "--data-dir",
                tmp.path().to_str().unwrap(),
                "--master-key",
                "0123456789abcdef0123456789abcdef",
            ])
            .env("LISTEN_FDS", "1")
            .env("LISTEN_FDNAMES", "http")
            .stdout(Stdio::null())
            .stderr(Stdio::piped());

        // SAFETY: pre_exec runs in child right before exec; dup2(listener_fd, 3) is async-signal-safe
        // and clears FD_CLOEXEC on fd 3.
        unsafe {
            cmd.pre_exec(move || {
                if dup2(listener_fd, 3) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }

        let mut child = cmd.spawn().expect("spawn child via LISTEN_FDS");
        let pid = child.id();

        let mut ok = false;
        for _ in 0..80 {
            if let Ok(resp) = http_get_healthz(port).await {
                if resp.contains("200 OK") && resp.contains("\"ok\"") {
                    ok = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        send_signal(pid, "TERM");
        let status = child.wait().expect("wait child");
        assert!(
            ok,
            "child failed to serve /_healthz on inherited LISTEN_FDS socket"
        );
        assert!(status.success(), "child did not exit cleanly: {status}");
        drop(listener);
    }

    #[tokio::test]
    async fn sigusr2_performs_zero_downtime_exec_reload_with_fd_handoff() {
        let bin = env!("CARGO_BIN_EXE_ferropod");
        let tmp = tempfile::tempdir().unwrap();
        let log_path = tmp.path().join("ferropod.log");

        // Reserve a free port, then release immediately so ferropod can bind initially
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let bind_addr = format!("127.0.0.1:{port}");

        let log_file = std::fs::File::create(&log_path).unwrap();
        let log_err = log_file.try_clone().unwrap();

        let mut child = Command::new(bin)
            .args([
                "serve",
                "--profile",
                "low-mem",
                "--bind",
                &bind_addr,
                "--data-dir",
                tmp.path().to_str().unwrap(),
                "--master-key",
                "0123456789abcdef0123456789abcdef",
            ])
            .env("RUST_LOG", "ferropod=info")
            .stdout(Stdio::from(log_file))
            .stderr(Stdio::from(log_err))
            .spawn()
            .expect("spawn ferropod serve");
        let pid = child.id();

        // Wait for initial server readiness
        let mut ready = false;
        for _ in 0..100 {
            if let Ok(resp) = http_get_healthz(port).await {
                if resp.contains("200 OK") {
                    ready = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(ready, "initial ferropod server failed to become ready");

        // Open an in-flight connection with an incomplete HTTP request so the server stays draining
        // until this request finishes.
        let mut inflight = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("connect in-flight client");
        inflight.write_all(b"GET /_healthz ").await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Trigger SIGUSR2 graceful reload
        send_signal(pid, "USR2");

        // Wait until SIGUSR2 is acknowledged in logs (old process is now draining, not accepting new TCP)
        let mut saw_sigusr2 = false;
        for _ in 0..60 {
            let logs = std::fs::read_to_string(&log_path).unwrap_or_default();
            if logs.contains("received SIGUSR2, initiating graceful reload") {
                saw_sigusr2 = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(saw_sigusr2, "expected SIGUSR2 log entry");

        // Connect a new client WHILE the old process is draining/re-execing.
        // Because the listener FD stays open in the kernel backlog and is handed off via exec,
        // connect() must succeed immediately (no ECONNREFUSED) and be served after exec completes.
        let mut post_reload_conn = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("connection during reload drain must not be refused");
        post_reload_conn
            .write_all(b"GET /_healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();

        // Now complete the in-flight request so the old process finishes draining and executes exec()
        inflight
            .write_all(b"HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();

        let mut inflight_resp = String::new();
        tokio::time::timeout(
            Duration::from_secs(5),
            inflight.read_to_string(&mut inflight_resp),
        )
        .await
        .expect("timed out waiting for in-flight request drain")
        .unwrap();
        assert!(
            inflight_resp.contains("200 OK") && inflight_resp.contains("\"ok\""),
            "in-flight request failed during SIGUSR2 drain: {inflight_resp}"
        );

        let mut post_reload_resp = String::new();
        tokio::time::timeout(
            Duration::from_secs(10),
            post_reload_conn.read_to_string(&mut post_reload_resp),
        )
        .await
        .expect("timed out waiting for queued post-reload request")
        .unwrap();
        assert!(
            post_reload_resp.contains("200 OK") && post_reload_resp.contains("\"ok\""),
            "post-reload queued request failed: {post_reload_resp}"
        );

        // Verify the re-exec'd process (same PID!) logged FD handoff + inheritance
        let mut saw_inherited = false;
        for _ in 0..40 {
            let logs = std::fs::read_to_string(&log_path).unwrap_or_default();
            if logs.contains("prepared listener FD handoff for exec restart")
                && logs.contains("inherited listening socket across graceful reload")
            {
                saw_inherited = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let logs = std::fs::read_to_string(&log_path).unwrap_or_default();
        assert!(
            saw_inherited,
            "expected handoff + inheritance logs after SIGUSR2 exec restart; logs:\n{logs}"
        );

        // Verify subsequent HTTP requests continue working cleanly after reload
        let after_resp = http_get_healthz(port).await.unwrap();
        assert!(after_resp.contains("200 OK") && after_resp.contains("\"ok\""));

        // Shut down cleanly via SIGTERM
        send_signal(pid, "TERM");
        let status = child.wait().expect("wait ferropod exit");
        assert!(
            status.success(),
            "ferropod did not exit cleanly after reload: {status}"
        );
    }
}
