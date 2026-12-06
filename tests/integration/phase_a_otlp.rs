use std::collections::HashMap;
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::{watch, Mutex};
use tracing_subscriber::layer::SubscriberExt;

use ferropod::config::{Config, Profile};
use ferropod::core::service::GatewayMetrics;
use ferropod::telemetry::{build_otlp_config, init_otlp, parse_otlp_headers};

type CapturedRequests = Arc<Mutex<Vec<(HashMap<String, String>, Value)>>>;

#[derive(Clone, Default)]
struct MockCollectorState {
    traces: CapturedRequests,
    metrics: CapturedRequests,
    force_status: Option<StatusCode>,
}

fn headers_to_map(headers: &HeaderMap) -> HashMap<String, String> {
    headers
        .iter()
        .filter_map(|(k, v)| {
            v.to_str()
                .ok()
                .map(|s| (k.as_str().to_ascii_lowercase(), s.to_string()))
        })
        .collect()
}

async fn handle_traces(
    State(state): State<MockCollectorState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> StatusCode {
    if let Some(st) = state.force_status {
        return st;
    }
    state
        .traces
        .lock()
        .await
        .push((headers_to_map(&headers), body));
    StatusCode::OK
}

async fn handle_metrics(
    State(state): State<MockCollectorState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> StatusCode {
    if let Some(st) = state.force_status {
        return st;
    }
    state
        .metrics
        .lock()
        .await
        .push((headers_to_map(&headers), body));
    StatusCode::OK
}

async fn spawn_mock_collector(
    force_status: Option<StatusCode>,
) -> (
    String,
    MockCollectorState,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let state = MockCollectorState {
        force_status,
        ..Default::default()
    };
    let app = Router::new()
        .route("/v1/traces", post(handle_traces))
        .route("/v1/metrics", post(handle_metrics))
        .with_state(state.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let (tx, mut rx) = watch::channel(false);

    let handle = tokio::spawn(async move {
        let server = axum::serve(listener, app).with_graceful_shutdown(async move {
            while !*rx.borrow() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        });
        let _ = server.await;
    });

    (format!("http://{addr}"), state, tx, handle)
}

#[tokio::test]
async fn otlp_disabled_by_default_produces_zero_traffic() {
    let cfg = Config::for_profile(
        Profile::LowMem,
        "127.0.0.1:0".parse().unwrap(),
        std::path::PathBuf::from("./data"),
        "test-master-key-16b".to_string(),
    );
    assert!(!cfg.otlp.is_enabled());
    assert!(cfg.otlp.endpoint.is_none());

    let (layer, exporter) = init_otlp(&cfg.otlp).unwrap();
    assert!(layer.is_none());
    assert!(exporter.is_none());

    let empty_cfg = build_otlp_config(Some("   "), None, Some("ignored")).unwrap();
    assert!(!empty_cfg.is_enabled());
    let (layer2, exporter2) = init_otlp(&empty_cfg).unwrap();
    assert!(layer2.is_none());
    assert!(exporter2.is_none());

    let (_endpoint, state, stop_tx, server_handle) = spawn_mock_collector(None).await;

    let subscriber = tracing_subscriber::registry().with(layer);
    {
        let _guard = tracing::subscriber::set_default(subscriber);
        let span = tracing::info_span!("disabled_span", key = "val");
        let _enter = span.enter();
        tracing::info!("event while disabled");
    }

    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(state.traces.lock().await.is_empty());
    assert!(state.metrics.lock().await.is_empty());

    let _ = stop_tx.send(true);
    let _ = server_handle.await;
}

#[tokio::test]
async fn otlp_enabled_exports_valid_traces_and_metrics_json() {
    let (endpoint, state, stop_tx, server_handle) = spawn_mock_collector(None).await;

    let mut otlp_cfg = build_otlp_config(
        Some(&format!("{endpoint}/")),
        Some("Authorization=Bearer tok=abc123, x-tenant=acme"),
        Some("ferropod-integration"),
    )
    .unwrap();
    otlp_cfg.trace_batch_size = 8;
    otlp_cfg.trace_flush_interval_ms = 30;
    otlp_cfg.metrics_interval_ms = 30;

    let (layer, exporter) = init_otlp(&otlp_cfg).unwrap();
    let layer = layer.expect("layer enabled");
    let exporter = exporter.expect("exporter enabled");
    let stats = exporter.stats().clone();

    let metrics = Arc::new(GatewayMetrics::default());
    metrics.record_http(200, 12);
    metrics.record_http(404, 3);
    metrics.record_http(503, 25);
    metrics.active_http_requests.store(2, Ordering::Relaxed);
    metrics.rate_limited_total.fetch_add(4, Ordering::Relaxed);
    metrics.worker_errors_total.fetch_add(1, Ordering::Relaxed);
    metrics.worker_oom_total.fetch_add(1, Ordering::Relaxed);

    let (exp_stop_tx, exp_stop_rx) = watch::channel(false);
    let exp_handle = exporter.spawn(metrics.clone(), exp_stop_rx);

    let subscriber = tracing_subscriber::registry().with(layer);
    {
        let _guard = tracing::subscriber::set_default(subscriber);
        let parent = tracing::info_span!(
            "http.request",
            http.method = "POST",
            http.status_code = 500i64,
            is_tls = true,
            latency_ms = 12.5f64,
            deferred = tracing::field::Empty
        );
        let _parent_enter = parent.enter();
        parent.record("deferred", "recorded-value");

        let child = tracing::info_span!("worker.invoke", project_id = "prj_123");
        {
            let _child_enter = child.enter();
            tracing::error!("simulated worker trap");
        }
    }

    // Wait for periodic flush of traces and metrics
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let trace_len = state.traces.lock().await.len();
        let metric_len = state.metrics.lock().await.len();
        if trace_len >= 1 && metric_len >= 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for OTLP traces ({trace_len}) and metrics ({metric_len})"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let _ = exp_stop_tx.send(true);
    exp_handle.await.unwrap();
    let _ = stop_tx.send(true);
    let _ = server_handle.await;

    assert_eq!(stats.dropped_spans.load(Ordering::Relaxed), 0);
    assert_eq!(stats.export_errors.load(Ordering::Relaxed), 0);
    assert!(stats.exported_spans.load(Ordering::Relaxed) >= 2);
    assert!(stats.exported_metric_batches.load(Ordering::Relaxed) >= 1);

    // Validate trace payload
    let traces = state.traces.lock().await;
    let (trace_headers, trace_body) = &traces[0];
    assert_eq!(
        trace_headers.get("content-type").map(String::as_str),
        Some("application/json")
    );
    assert_eq!(
        trace_headers.get("authorization").map(String::as_str),
        Some("Bearer tok=abc123")
    );
    assert_eq!(
        trace_headers.get("x-tenant").map(String::as_str),
        Some("acme")
    );

    let rs = &trace_body["resourceSpans"][0];
    let res_attrs = rs["resource"]["attributes"].as_array().unwrap();
    assert!(res_attrs.iter().any(|kv| {
        kv["key"] == "service.name" && kv["value"]["stringValue"] == "ferropod-integration"
    }));

    let spans: Vec<&Value> = traces
        .iter()
        .flat_map(|(_, body)| {
            body["resourceSpans"][0]["scopeSpans"][0]["spans"]
                .as_array()
                .unwrap()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect();

    let parent_span = spans
        .iter()
        .find(|s| s["name"] == "http.request")
        .expect("parent span exported");
    let child_span = spans
        .iter()
        .find(|s| s["name"] == "worker.invoke")
        .expect("child span exported");

    let parent_trace_id = parent_span["traceId"].as_str().unwrap();
    let parent_span_id = parent_span["spanId"].as_str().unwrap();
    let child_trace_id = child_span["traceId"].as_str().unwrap();
    let child_span_id = child_span["spanId"].as_str().unwrap();

    assert_eq!(parent_trace_id.len(), 32);
    assert_eq!(parent_span_id.len(), 16);
    assert_eq!(child_trace_id, parent_trace_id);
    assert_eq!(child_span_id.len(), 16);
    assert_eq!(child_span["parentSpanId"].as_str(), Some(parent_span_id));
    assert!(parent_span.get("parentSpanId").is_none());

    let p_start: u64 = parent_span["startTimeUnixNano"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let p_end: u64 = parent_span["endTimeUnixNano"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(p_end >= p_start);

    let p_attrs = parent_span["attributes"].as_array().unwrap();
    assert!(p_attrs
        .iter()
        .any(|kv| kv["key"] == "http.method" && kv["value"]["stringValue"] == "POST"));
    assert!(p_attrs
        .iter()
        .any(|kv| kv["key"] == "http.status_code" && kv["value"]["intValue"] == "500"));
    assert!(p_attrs
        .iter()
        .any(|kv| kv["key"] == "is_tls" && kv["value"]["boolValue"] == true));
    assert!(p_attrs
        .iter()
        .any(|kv| kv["key"] == "latency_ms" && kv["value"]["doubleValue"] == 12.5));
    assert!(p_attrs
        .iter()
        .any(|kv| kv["key"] == "deferred" && kv["value"]["stringValue"] == "recorded-value"));

    assert_eq!(child_span["status"]["code"], 2);
    assert_eq!(
        child_span["events"][0]["name"].as_str(),
        Some("simulated worker trap")
    );

    // Validate metrics payload
    let metric_reqs = state.metrics.lock().await;
    let (metric_headers, metric_body) = &metric_reqs[0];
    assert_eq!(
        metric_headers.get("authorization").map(String::as_str),
        Some("Bearer tok=abc123")
    );

    let rm = &metric_body["resourceMetrics"][0];
    assert!(rm["resource"]["attributes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|kv| {
            kv["key"] == "service.name" && kv["value"]["stringValue"] == "ferropod-integration"
        }));

    let metric_items = rm["scopeMetrics"][0]["metrics"].as_array().unwrap();
    let find_metric = |name: &str| -> &Value {
        metric_items
            .iter()
            .find(|m| m["name"] == name)
            .unwrap_or_else(|| panic!("missing metric {name}"))
    };

    let http_reqs = find_metric("ferropod.http.requests.total");
    let dps = http_reqs["sum"]["dataPoints"].as_array().unwrap();
    assert_eq!(http_reqs["sum"]["aggregationTemporality"], 2);
    assert_eq!(http_reqs["sum"]["isMonotonic"], true);
    let count_for = |cls: &str| -> &str {
        dps.iter()
            .find(|dp| dp["attributes"][0]["value"]["stringValue"] == cls)
            .unwrap()["asInt"]
            .as_str()
            .unwrap()
    };
    assert_eq!(count_for("2xx"), "1");
    assert_eq!(count_for("3xx"), "0");
    assert_eq!(count_for("4xx"), "1");
    assert_eq!(count_for("5xx"), "1");

    assert_eq!(
        find_metric("ferropod.http.request.duration.ms.sum")["sum"]["dataPoints"][0]["asInt"],
        "40"
    );
    assert_eq!(
        find_metric("ferropod.http.request.duration.ms.count")["sum"]["dataPoints"][0]["asInt"],
        "3"
    );
    assert_eq!(
        find_metric("ferropod.http.active_requests")["gauge"]["dataPoints"][0]["asInt"],
        "2"
    );
    assert_eq!(
        find_metric("ferropod.rate_limited.total")["sum"]["dataPoints"][0]["asInt"],
        "4"
    );
    assert_eq!(
        find_metric("ferropod.worker.errors.total")["sum"]["dataPoints"][0]["asInt"],
        "1"
    );
    assert_eq!(
        find_metric("ferropod.worker.oom.total")["sum"]["dataPoints"][0]["asInt"],
        "1"
    );
    assert!(find_metric("ferropod.uptime.seconds")["sum"]["dataPoints"][0]["asInt"].is_string());
    assert!(
        find_metric("ferropod.process.rss.bytes")["gauge"]["dataPoints"][0]["asInt"].is_string()
    );
}

#[tokio::test]
async fn otlp_bounded_queue_drops_non_blockingly_when_full() {
    let (endpoint, state, stop_tx, server_handle) = spawn_mock_collector(None).await;

    let mut otlp_cfg = build_otlp_config(Some(&endpoint), None, None).unwrap();
    otlp_cfg.trace_queue_capacity = 4;
    otlp_cfg.trace_batch_size = 2;
    otlp_cfg.trace_flush_interval_ms = 20;
    otlp_cfg.metrics_interval_ms = 60_000;

    let (layer, exporter) = init_otlp(&otlp_cfg).unwrap();
    let layer = layer.unwrap();
    let exporter = exporter.unwrap();
    let stats = exporter.stats().clone();

    // Emit 50 spans before exporter starts draining: queue capacity is 4, so 46 must drop
    // immediately without blocking.
    let subscriber = tracing_subscriber::registry().with(layer);
    let started = Instant::now();
    {
        let _guard = tracing::subscriber::set_default(subscriber);
        for i in 0..50 {
            let span = tracing::info_span!("burst.span", idx = i);
            let _enter = span.enter();
        }
    }
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "span emission must never block when queue is full"
    );
    assert_eq!(stats.dropped_spans.load(Ordering::Relaxed), 46);

    let (exp_stop_tx, exp_stop_rx) = watch::channel(false);
    let exp_handle = exporter.spawn(Arc::new(GatewayMetrics::default()), exp_stop_rx);
    let _ = exp_stop_tx.send(true);
    exp_handle.await.unwrap();

    assert_eq!(stats.exported_spans.load(Ordering::Relaxed), 4);
    assert_eq!(stats.dropped_spans.load(Ordering::Relaxed), 46);
    assert!(!state.traces.lock().await.is_empty());

    let _ = stop_tx.send(true);
    let _ = server_handle.await;
}

#[tokio::test]
async fn otlp_collector_errors_do_not_crash_or_block_shutdown() {
    let (endpoint, _state, stop_tx, server_handle) =
        spawn_mock_collector(Some(StatusCode::INTERNAL_SERVER_ERROR)).await;

    let mut otlp_cfg = build_otlp_config(Some(&endpoint), None, None).unwrap();
    otlp_cfg.trace_batch_size = 2;
    otlp_cfg.trace_flush_interval_ms = 20;
    otlp_cfg.metrics_interval_ms = 20;
    otlp_cfg.request_timeout_ms = 500;

    let (layer, exporter) = init_otlp(&otlp_cfg).unwrap();
    let layer = layer.unwrap();
    let exporter = exporter.unwrap();
    let stats = exporter.stats().clone();

    let (exp_stop_tx, exp_stop_rx) = watch::channel(false);
    let exp_handle = exporter.spawn(Arc::new(GatewayMetrics::default()), exp_stop_rx);

    let subscriber = tracing_subscriber::registry().with(layer);
    {
        let _guard = tracing::subscriber::set_default(subscriber);
        let span = tracing::info_span!("failing.collector");
        let _enter = span.enter();
    }

    tokio::time::sleep(Duration::from_millis(80)).await;
    let _ = exp_stop_tx.send(true);
    exp_handle.await.unwrap();

    assert!(stats.export_errors.load(Ordering::Relaxed) >= 1);
    assert_eq!(stats.exported_spans.load(Ordering::Relaxed), 0);

    let _ = stop_tx.send(true);
    let _ = server_handle.await;
}

#[test]
fn otlp_config_parsing_validates_endpoints_and_headers() {
    let parsed = parse_otlp_headers("Authorization=Bearer a=b==, x-env = prod ,").unwrap();
    assert_eq!(
        parsed,
        vec![
            ("Authorization".to_string(), "Bearer a=b==".to_string()),
            ("x-env".to_string(), "prod".to_string()),
        ]
    );

    assert!(parse_otlp_headers("missing-equals").is_err());
    assert!(parse_otlp_headers("=no-key").is_err());
    assert!(parse_otlp_headers("bad header name=val").is_err());

    assert!(build_otlp_config(Some("ftp://collector:4318"), None, None).is_err());
    assert!(build_otlp_config(Some("not-a-url"), None, None).is_err());

    let ok = build_otlp_config(
        Some("https://otel.example.com:4318///"),
        Some("x-api-key=secret"),
        Some("custom-svc"),
    )
    .unwrap();
    assert_eq!(
        ok.endpoint.as_deref(),
        Some("https://otel.example.com:4318")
    );
    assert_eq!(ok.service_name.as_deref(), Some("custom-svc"));
    assert_eq!(
        ok.headers,
        vec![("x-api-key".to_string(), "secret".to_string())]
    );
}

#[tokio::test]
async fn ferropod_serve_cli_exports_otlp_metrics_on_graceful_shutdown() {
    let (collector_endpoint, state, stop_tx, server_handle) = spawn_mock_collector(None).await;

    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bind_addr = probe.local_addr().unwrap();
    drop(probe);

    let tmp = tempfile::tempdir().unwrap();
    let bin = env!("CARGO_BIN_EXE_ferropod");

    let mut child = Command::new(bin)
        .env("FERROPOD_OTLP_ENDPOINT", &collector_endpoint)
        .env("FERROPOD_OTLP_HEADERS", "x-cli-test=yes")
        .env("FERROPOD_OTLP_SERVICE_NAME", "ferropod-cli-e2e")
        .args([
            "serve",
            "--profile",
            "low-mem",
            "--bind",
            &bind_addr.to_string(),
            "--data-dir",
            tmp.path().to_str().unwrap(),
            "--master-key",
            "integration-test-master-key-32bytes",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn ferropod serve");

    let client = reqwest::Client::new();
    let health_url = format!("http://{bind_addr}/_healthz");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(resp) = client.get(&health_url).send().await {
            if resp.status() == StatusCode::OK {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "ferropod serve failed to become healthy"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Trigger graceful SIGTERM so OtlpExporter flushes final metrics snapshot
    let kill_status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .expect("send SIGTERM");
    assert!(kill_status.success());

    let wait_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "ferropod exited with {status}");
            break;
        }
        assert!(
            Instant::now() < wait_deadline,
            "ferropod did not exit after SIGTERM"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let metric_reqs = state.metrics.lock().await;
    assert!(
        !metric_reqs.is_empty(),
        "expected /v1/metrics export on graceful shutdown"
    );
    let (hdrs, body) = &metric_reqs[0];
    assert_eq!(hdrs.get("x-cli-test").map(String::as_str), Some("yes"));
    assert!(body["resourceMetrics"][0]["resource"]["attributes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|kv| {
            kv["key"] == "service.name" && kv["value"]["stringValue"] == "ferropod-cli-e2e"
        }));
    let metric_names: Vec<&str> = body["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["name"].as_str())
        .collect();
    assert!(metric_names.contains(&"ferropod.http.requests.total"));
    assert!(metric_names.contains(&"ferropod.uptime.seconds"));

    let _ = stop_tx.send(true);
    let _ = server_handle.await;
}
