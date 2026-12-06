use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rand::RngCore;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_TYPE};
use serde::Serialize;
use tokio::sync::{mpsc, watch};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::Layer;

use crate::config::OtlpConfig;
use crate::core::service::GatewayMetrics;

const MAX_SPAN_ATTRIBUTES: usize = 64;
const MAX_SPAN_EVENTS: usize = 32;
const MAX_ATTR_VALUE_LEN: usize = 4_096;
const TELEMETRY_TARGET_PREFIX: &str = "ferropod::telemetry";

/// Diagnostic counters for OTLP export behavior and bounded-queue drops.
#[derive(Debug, Default)]
pub struct OtlpStats {
    pub exported_spans: AtomicU64,
    pub dropped_spans: AtomicU64,
    pub exported_trace_batches: AtomicU64,
    pub exported_metric_batches: AtomicU64,
    pub export_errors: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum OtlpAnyValue {
    StringValue(String),
    BoolValue(bool),
    IntValue(String),
    DoubleValue(f64),
}

#[derive(Debug, Clone, Serialize)]
pub struct OtlpKeyValue {
    pub key: String,
    pub value: OtlpAnyValue,
}

#[derive(Debug, Clone, Serialize)]
pub struct OtlpStatus {
    pub code: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OtlpEvent {
    pub time_unix_nano: String,
    pub name: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub attributes: Vec<OtlpKeyValue>,
}

#[derive(Debug, Clone)]
struct CompletedSpan {
    trace_id: [u8; 16],
    span_id: [u8; 8],
    parent_span_id: Option<[u8; 8]>,
    name: String,
    kind: u8,
    start_unix_ns: u64,
    end_unix_ns: u64,
    attributes: Vec<OtlpKeyValue>,
    events: Vec<OtlpEvent>,
    status_code: u8,
    status_message: Option<String>,
}

struct ActiveSpan {
    trace_id: [u8; 16],
    span_id: [u8; 8],
    parent_span_id: Option<[u8; 8]>,
    name: String,
    kind: u8,
    start_unix_ns: u64,
    started: Instant,
    attributes: Vec<OtlpKeyValue>,
    events: Vec<OtlpEvent>,
    status_code: u8,
    status_message: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpResource {
    attributes: Vec<OtlpKeyValue>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpScope {
    name: &'static str,
    version: &'static str,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpSpan {
    trace_id: String,
    span_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_span_id: Option<String>,
    name: String,
    kind: u8,
    start_time_unix_nano: String,
    end_time_unix_nano: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    attributes: Vec<OtlpKeyValue>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    events: Vec<OtlpEvent>,
    status: OtlpStatus,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpScopeSpans {
    scope: OtlpScope,
    spans: Vec<OtlpSpan>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpResourceSpans {
    resource: OtlpResource,
    scope_spans: Vec<OtlpScopeSpans>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ExportTraceServiceRequest {
    resource_spans: Vec<OtlpResourceSpans>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpNumberDataPoint {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    attributes: Vec<OtlpKeyValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    start_time_unix_nano: Option<String>,
    time_unix_nano: String,
    as_int: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpSum {
    data_points: Vec<OtlpNumberDataPoint>,
    aggregation_temporality: u8,
    is_monotonic: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpGauge {
    data_points: Vec<OtlpNumberDataPoint>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpMetric {
    name: &'static str,
    description: &'static str,
    unit: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    sum: Option<OtlpSum>,
    #[serde(skip_serializing_if = "Option::is_none")]
    gauge: Option<OtlpGauge>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpScopeMetrics {
    scope: OtlpScope,
    metrics: Vec<OtlpMetric>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OtlpResourceMetrics {
    resource: OtlpResource,
    scope_metrics: Vec<OtlpScopeMetrics>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ExportMetricsServiceRequest {
    resource_metrics: Vec<OtlpResourceMetrics>,
}

/// Non-blocking `tracing_subscriber::Layer` that captures completed spans into a bounded queue.
#[derive(Clone)]
pub struct OtlpLayer {
    span_tx: mpsc::Sender<CompletedSpan>,
    stats: Arc<OtlpStats>,
}

impl OtlpLayer {
    pub fn stats(&self) -> &Arc<OtlpStats> {
        &self.stats
    }
}

/// Background OTLP/HTTP JSON exporter pushing batched spans (`/v1/traces`) and periodic runtime
/// metrics (`/v1/metrics`).
pub struct OtlpExporter {
    cfg: OtlpConfig,
    traces_url: String,
    metrics_url: String,
    service_name: String,
    headers: HeaderMap,
    client: reqwest::Client,
    span_rx: mpsc::Receiver<CompletedSpan>,
    stats: Arc<OtlpStats>,
    start_time_unix_ns: u64,
    process_start: Instant,
}

impl OtlpExporter {
    pub fn stats(&self) -> &Arc<OtlpStats> {
        &self.stats
    }

    /// Spawn the background OTLP exporter loop on the current Tokio runtime.
    pub fn spawn(
        self,
        metrics: Arc<GatewayMetrics>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(self.run(metrics, shutdown_rx))
    }

    /// Run the OTLP batch trace & periodic metrics export loop until shutdown or channel close.
    pub async fn run(
        mut self,
        metrics: Arc<GatewayMetrics>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let flush_dur = Duration::from_millis(self.cfg.trace_flush_interval_ms.max(10));
        let metrics_dur = Duration::from_millis(self.cfg.metrics_interval_ms.max(10));
        let max_batch = self.cfg.trace_batch_size.max(1);

        let mut trace_tick = tokio::time::interval(flush_dur);
        trace_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        trace_tick.tick().await;

        let mut metrics_tick = tokio::time::interval(metrics_dur);
        metrics_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        metrics_tick.tick().await;

        let mut batch: Vec<CompletedSpan> = Vec::with_capacity(max_batch);

        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            tokio::select! {
                maybe_span = self.span_rx.recv() => {
                    match maybe_span {
                        Some(span) => {
                            batch.push(span);
                            while batch.len() < max_batch {
                                match self.span_rx.try_recv() {
                                    Ok(next) => batch.push(next),
                                    Err(_) => break,
                                }
                            }
                            if batch.len() >= max_batch {
                                self.flush_span_batch(&mut batch).await;
                            }
                        }
                        None => break,
                    }
                }
                _ = trace_tick.tick() => {
                    if !batch.is_empty() {
                        self.flush_span_batch(&mut batch).await;
                    }
                }
                _ = metrics_tick.tick() => {
                    self.export_metrics(&metrics).await;
                }
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }

        // Flush any buffered spans and send a final metrics snapshot on graceful shutdown.
        while let Ok(span) = self.span_rx.try_recv() {
            batch.push(span);
            if batch.len() >= max_batch {
                self.flush_span_batch(&mut batch).await;
            }
        }
        if !batch.is_empty() {
            self.flush_span_batch(&mut batch).await;
        }
        self.export_metrics(&metrics).await;
    }

    async fn flush_span_batch(&self, batch: &mut Vec<CompletedSpan>) {
        if batch.is_empty() {
            return;
        }
        let spans: Vec<OtlpSpan> = batch.drain(..).map(completed_to_otlp_span).collect();
        let span_count = spans.len() as u64;
        let payload = ExportTraceServiceRequest {
            resource_spans: vec![OtlpResourceSpans {
                resource: self.build_resource(),
                scope_spans: vec![OtlpScopeSpans {
                    scope: OtlpScope {
                        name: "ferropod",
                        version: env!("CARGO_PKG_VERSION"),
                    },
                    spans,
                }],
            }],
        };

        if self.post_json(&self.traces_url, &payload).await {
            self.stats
                .exported_spans
                .fetch_add(span_count, Ordering::Relaxed);
            self.stats
                .exported_trace_batches
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    async fn export_metrics(&self, gm: &GatewayMetrics) {
        let now_ns = unix_time_nanos().to_string();
        let start_ns = self.start_time_unix_ns.to_string();

        let uptime_secs = self.process_start.elapsed().as_secs();
        let rss_bytes = read_proc_rss_bytes();
        let open_fds = read_proc_open_fds();

        let r2xx = gm.http_requests_2xx.load(Ordering::Relaxed);
        let r3xx = gm.http_requests_3xx.load(Ordering::Relaxed);
        let r4xx = gm.http_requests_4xx.load(Ordering::Relaxed);
        let r5xx = gm.http_requests_5xx.load(Ordering::Relaxed);
        let dur_sum = gm.http_duration_ms_sum.load(Ordering::Relaxed);
        let dur_cnt = gm.http_duration_ms_count.load(Ordering::Relaxed);
        let active = gm.active_http_requests.load(Ordering::Relaxed);
        let rate_limited = gm.rate_limited_total.load(Ordering::Relaxed);
        let worker_errs = gm.worker_errors_total.load(Ordering::Relaxed);
        let worker_oom = gm.worker_oom_total.load(Ordering::Relaxed);
        let dropped_spans = self.stats.dropped_spans.load(Ordering::Relaxed);

        let sum_metric = |name, description, unit, value: u64| OtlpMetric {
            name,
            description,
            unit,
            sum: Some(OtlpSum {
                data_points: vec![OtlpNumberDataPoint {
                    attributes: Vec::new(),
                    start_time_unix_nano: Some(start_ns.clone()),
                    time_unix_nano: now_ns.clone(),
                    as_int: clamp_otlp_int(value),
                }],
                aggregation_temporality: 2,
                is_monotonic: true,
            }),
            gauge: None,
        };

        let gauge_metric = |name, description, unit, value: u64| OtlpMetric {
            name,
            description,
            unit,
            sum: None,
            gauge: Some(OtlpGauge {
                data_points: vec![OtlpNumberDataPoint {
                    attributes: Vec::new(),
                    start_time_unix_nano: None,
                    time_unix_nano: now_ns.clone(),
                    as_int: clamp_otlp_int(value),
                }],
            }),
        };

        let http_req_points = [("2xx", r2xx), ("3xx", r3xx), ("4xx", r4xx), ("5xx", r5xx)]
            .into_iter()
            .map(|(class, count)| OtlpNumberDataPoint {
                attributes: vec![OtlpKeyValue {
                    key: "status_class".to_string(),
                    value: OtlpAnyValue::StringValue(class.to_string()),
                }],
                start_time_unix_nano: Some(start_ns.clone()),
                time_unix_nano: now_ns.clone(),
                as_int: clamp_otlp_int(count),
            })
            .collect();

        let metrics_list = vec![
            sum_metric(
                "ferropod.uptime.seconds",
                "Process uptime in seconds",
                "s",
                uptime_secs,
            ),
            gauge_metric(
                "ferropod.process.rss.bytes",
                "Resident set size in bytes",
                "By",
                rss_bytes,
            ),
            gauge_metric(
                "ferropod.process.open_fds",
                "Number of open file descriptors",
                "1",
                open_fds,
            ),
            OtlpMetric {
                name: "ferropod.http.requests.total",
                description: "Total HTTP requests handled by status class",
                unit: "1",
                sum: Some(OtlpSum {
                    data_points: http_req_points,
                    aggregation_temporality: 2,
                    is_monotonic: true,
                }),
                gauge: None,
            },
            sum_metric(
                "ferropod.http.request.duration.ms.sum",
                "Total accumulated HTTP request duration in milliseconds",
                "ms",
                dur_sum,
            ),
            sum_metric(
                "ferropod.http.request.duration.ms.count",
                "Total count of timed HTTP requests",
                "1",
                dur_cnt,
            ),
            gauge_metric(
                "ferropod.http.active_requests",
                "Currently in-flight HTTP requests",
                "1",
                active,
            ),
            sum_metric(
                "ferropod.rate_limited.total",
                "Total requests rejected by concurrency or route rate limiting",
                "1",
                rate_limited,
            ),
            sum_metric(
                "ferropod.worker.errors.total",
                "Total Wasm Worker runtime invocation errors",
                "1",
                worker_errs,
            ),
            sum_metric(
                "ferropod.worker.oom.total",
                "Total Wasm Worker OOM traps",
                "1",
                worker_oom,
            ),
            sum_metric(
                "ferropod.telemetry.dropped_spans",
                "Total tracing spans dropped due to bounded OTLP queue saturation",
                "1",
                dropped_spans,
            ),
        ];

        let payload = ExportMetricsServiceRequest {
            resource_metrics: vec![OtlpResourceMetrics {
                resource: self.build_resource(),
                scope_metrics: vec![OtlpScopeMetrics {
                    scope: OtlpScope {
                        name: "ferropod",
                        version: env!("CARGO_PKG_VERSION"),
                    },
                    metrics: metrics_list,
                }],
            }],
        };

        if self.post_json(&self.metrics_url, &payload).await {
            self.stats
                .exported_metric_batches
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn build_resource(&self) -> OtlpResource {
        OtlpResource {
            attributes: vec![
                OtlpKeyValue {
                    key: "service.name".to_string(),
                    value: OtlpAnyValue::StringValue(self.service_name.clone()),
                },
                OtlpKeyValue {
                    key: "service.version".to_string(),
                    value: OtlpAnyValue::StringValue(env!("CARGO_PKG_VERSION").to_string()),
                },
            ],
        }
    }

    async fn post_json<T: Serialize>(&self, url: &str, payload: &T) -> bool {
        let timeout = Duration::from_millis(self.cfg.request_timeout_ms.max(100));
        let res = self
            .client
            .post(url)
            .headers(self.headers.clone())
            .header(CONTENT_TYPE, "application/json")
            .timeout(timeout)
            .json(payload)
            .send()
            .await;

        match res {
            Ok(resp) if resp.status().is_success() => true,
            Ok(resp) => {
                let status = resp.status();
                let errs = self.stats.export_errors.fetch_add(1, Ordering::Relaxed) + 1;
                if errs <= 5 || errs.is_power_of_two() {
                    tracing::warn!(
                        target: TELEMETRY_TARGET_PREFIX,
                        endpoint = %url,
                        %status,
                        error_count = errs,
                        "OTLP HTTP export returned non-success status"
                    );
                }
                false
            }
            Err(err) => {
                let errs = self.stats.export_errors.fetch_add(1, Ordering::Relaxed) + 1;
                if errs <= 5 || errs.is_power_of_two() {
                    tracing::warn!(
                        target: TELEMETRY_TARGET_PREFIX,
                        endpoint = %url,
                        error = %err,
                        error_count = errs,
                        "OTLP HTTP export failed"
                    );
                }
                false
            }
        }
    }
}

/// Parse comma-separated `key=value` OTLP headers (e.g. `Authorization=Bearer tok,x-org=acme`).
pub fn parse_otlp_headers(raw: &str) -> anyhow::Result<Vec<(String, String)>> {
    let mut out = Vec::new();
    for segment in raw.split(',') {
        let trimmed = segment.trim();
        if trimmed.is_empty() {
            continue;
        }
        let (k, v) = trimmed.split_once('=').ok_or_else(|| {
            anyhow::anyhow!("invalid OTLP header entry '{trimmed}': expected key=value")
        })?;
        let key = k.trim();
        let val = v.trim();
        anyhow::ensure!(!key.is_empty(), "OTLP header key cannot be empty");
        HeaderName::from_bytes(key.as_bytes())
            .map_err(|e| anyhow::anyhow!("invalid OTLP header name '{key}': {e}"))?;
        HeaderValue::from_str(val)
            .map_err(|e| anyhow::anyhow!("invalid OTLP header value for '{key}': {e}"))?;
        out.push((key.to_string(), val.to_string()));
    }
    Ok(out)
}

/// Build and validate an [`OtlpConfig`] from CLI / environment values.
pub fn build_otlp_config(
    endpoint: Option<&str>,
    headers: Option<&str>,
    service_name: Option<&str>,
) -> anyhow::Result<OtlpConfig> {
    let parsed_headers = match headers.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => parse_otlp_headers(raw)?,
        None => Vec::new(),
    };

    let normalized_endpoint = match endpoint.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => Some(validate_and_normalize_endpoint(raw)?),
        None => None,
    };

    let normalized_service = service_name
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    Ok(OtlpConfig {
        endpoint: normalized_endpoint,
        headers: parsed_headers,
        service_name: normalized_service,
        ..OtlpConfig::default()
    })
}

/// Initialize the optional OTLP tracing layer and background exporter.
///
/// Returns `(None, None)` with zero allocations or background tasks when `cfg.is_enabled()` is `false`.
pub fn init_otlp(cfg: &OtlpConfig) -> anyhow::Result<(Option<OtlpLayer>, Option<OtlpExporter>)> {
    if !cfg.is_enabled() {
        return Ok((None, None));
    }

    let raw_endpoint = cfg
        .endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .expect("checked by is_enabled");
    let base = validate_and_normalize_endpoint(raw_endpoint)?;

    let mut header_map = HeaderMap::new();
    for (k, v) in &cfg.headers {
        let name = HeaderName::from_bytes(k.trim().as_bytes())
            .map_err(|e| anyhow::anyhow!("invalid OTLP header name '{k}': {e}"))?;
        let val = HeaderValue::from_str(v.trim())
            .map_err(|e| anyhow::anyhow!("invalid OTLP header value for '{k}': {e}"))?;
        header_map.insert(name, val);
    }

    let timeout_ms = cfg.request_timeout_ms.max(100);
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_millis(timeout_ms.min(5_000)))
        .timeout(Duration::from_millis(timeout_ms))
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(4)
        .build()
        .map_err(|e| anyhow::anyhow!("failed to build OTLP HTTP client: {e}"))?;

    let traces_url = format!("{base}/v1/traces");
    let metrics_url = format!("{base}/v1/metrics");
    let service_name = cfg
        .service_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("ferropod")
        .to_string();

    let (span_tx, span_rx) = mpsc::channel(cfg.trace_queue_capacity.max(1));
    let stats = Arc::new(OtlpStats::default());

    let layer = OtlpLayer {
        span_tx,
        stats: stats.clone(),
    };
    let exporter = OtlpExporter {
        cfg: cfg.clone(),
        traces_url,
        metrics_url,
        service_name,
        headers: header_map,
        client,
        span_rx,
        stats,
        start_time_unix_ns: unix_time_nanos(),
        process_start: Instant::now(),
    };

    Ok((Some(layer), Some(exporter)))
}

fn validate_and_normalize_endpoint(raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim();
    let parsed = reqwest::Url::parse(trimmed)
        .map_err(|e| anyhow::anyhow!("invalid OTLP endpoint URL '{trimmed}': {e}"))?;
    anyhow::ensure!(
        matches!(parsed.scheme(), "http" | "https") && parsed.host_str().is_some(),
        "OTLP endpoint URL '{trimmed}' must use http:// or https:// with a valid host"
    );
    Ok(trimmed.trim_end_matches('/').to_string())
}

impl<S> Layer<S> for OtlpLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        if should_ignore_target(attrs.metadata().target()) {
            return;
        }
        let Some(span) = ctx.span(id) else {
            return;
        };

        let (trace_id, parent_span_id) = if let Some(parent) = span.parent() {
            if let Some(parent_data) = parent.extensions().get::<ActiveSpan>() {
                (parent_data.trace_id, Some(parent_data.span_id))
            } else {
                (random_trace_id(), None)
            }
        } else {
            (random_trace_id(), None)
        };

        let mut active = ActiveSpan {
            trace_id,
            span_id: random_span_id(),
            parent_span_id,
            name: attrs.metadata().name().to_string(),
            kind: 1, // SPAN_KIND_INTERNAL
            start_unix_ns: unix_time_nanos(),
            started: Instant::now(),
            attributes: Vec::new(),
            events: Vec::new(),
            status_code: 0, // STATUS_CODE_UNSET
            status_message: None,
        };

        push_or_update_attr(
            &mut active.attributes,
            "code.namespace",
            OtlpAnyValue::StringValue(attrs.metadata().target().to_string()),
        );
        attrs.record(&mut SpanFieldVisitor {
            active: &mut active,
        });

        span.extensions_mut().insert(active);
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        let mut exts = span.extensions_mut();
        if let Some(active) = exts.get_mut::<ActiveSpan>() {
            values.record(&mut SpanFieldVisitor { active });
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        if should_ignore_target(event.metadata().target()) {
            return;
        }
        let Some(span) = ctx.event_span(event) else {
            return;
        };
        let mut exts = span.extensions_mut();
        let Some(active) = exts.get_mut::<ActiveSpan>() else {
            return;
        };

        let mut visitor = EventFieldVisitor {
            message: None,
            attributes: Vec::new(),
        };
        event.record(&mut visitor);

        if *event.metadata().level() == Level::ERROR && active.status_code == 0 {
            active.status_code = 2; // STATUS_CODE_ERROR
            if active.status_message.is_none() {
                active.status_message = visitor.message.clone();
            }
        }

        if active.events.len() < MAX_SPAN_EVENTS {
            let name = visitor
                .message
                .unwrap_or_else(|| event.metadata().name().to_string());
            active.events.push(OtlpEvent {
                time_unix_nano: unix_time_nanos().to_string(),
                name,
                attributes: visitor.attributes,
            });
        }
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(&id) else {
            return;
        };
        let active = span.extensions_mut().remove::<ActiveSpan>();
        let Some(active) = active else {
            return;
        };

        let elapsed_ns = active.started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        let end_unix_ns = active.start_unix_ns.saturating_add(elapsed_ns);

        let completed = CompletedSpan {
            trace_id: active.trace_id,
            span_id: active.span_id,
            parent_span_id: active.parent_span_id,
            name: active.name,
            kind: active.kind,
            start_unix_ns: active.start_unix_ns,
            end_unix_ns,
            attributes: active.attributes,
            events: active.events,
            status_code: active.status_code,
            status_message: active.status_message,
        };

        if let Err(mpsc::error::TrySendError::Full(_)) = self.span_tx.try_send(completed) {
            self.stats.dropped_spans.fetch_add(1, Ordering::Relaxed);
        }
    }
}

struct SpanFieldVisitor<'a> {
    active: &'a mut ActiveSpan,
}

impl SpanFieldVisitor<'_> {
    fn record_value(&mut self, field: &Field, value: OtlpAnyValue) {
        let name = field.name();
        if name == "otel.name" {
            if let OtlpAnyValue::StringValue(ref s) = value {
                if !s.is_empty() {
                    self.active.name = s.clone();
                }
            }
            return;
        }
        if name == "otel.kind" {
            if let OtlpAnyValue::StringValue(ref s) = value {
                self.active.kind = match s.to_ascii_lowercase().as_str() {
                    "server" => 2,
                    "client" => 3,
                    "producer" => 4,
                    "consumer" => 5,
                    _ => 1,
                };
            }
            return;
        }
        if name == "otel.status_code" {
            if let OtlpAnyValue::StringValue(ref s) = value {
                self.active.status_code = match s.to_ascii_uppercase().as_str() {
                    "OK" => 1,
                    "ERROR" => 2,
                    _ => 0,
                };
            }
            return;
        }
        if name == "otel.status_description" {
            if let OtlpAnyValue::StringValue(ref s) = value {
                self.active.status_message = Some(s.clone());
            }
            return;
        }
        push_or_update_attr(&mut self.active.attributes, name, value);
    }
}

impl Visit for SpanFieldVisitor<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_value(
            field,
            OtlpAnyValue::StringValue(truncate_attr(value.to_string())),
        );
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.record_value(field, OtlpAnyValue::BoolValue(value));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.record_value(field, OtlpAnyValue::IntValue(value.to_string()));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        let val = if value <= i64::MAX as u64 {
            OtlpAnyValue::IntValue(value.to_string())
        } else {
            OtlpAnyValue::StringValue(value.to_string())
        };
        self.record_value(field, val);
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        if value.is_finite() {
            self.record_value(field, OtlpAnyValue::DoubleValue(value));
        } else {
            self.record_value(field, OtlpAnyValue::StringValue(value.to_string()));
        }
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        let msg = truncate_attr(value.to_string());
        if self.active.status_code == 0 {
            self.active.status_code = 2;
            self.active.status_message = Some(msg.clone());
        }
        self.record_value(field, OtlpAnyValue::StringValue(msg));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.record_value(
            field,
            OtlpAnyValue::StringValue(truncate_attr(format!("{value:?}"))),
        );
    }
}

struct EventFieldVisitor {
    message: Option<String>,
    attributes: Vec<OtlpKeyValue>,
}

impl Visit for EventFieldVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        let s = truncate_attr(value.to_string());
        if field.name() == "message" {
            self.message = Some(s);
        } else {
            push_or_update_attr(
                &mut self.attributes,
                field.name(),
                OtlpAnyValue::StringValue(s),
            );
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        push_or_update_attr(
            &mut self.attributes,
            field.name(),
            OtlpAnyValue::BoolValue(value),
        );
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        push_or_update_attr(
            &mut self.attributes,
            field.name(),
            OtlpAnyValue::IntValue(value.to_string()),
        );
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        let val = if value <= i64::MAX as u64 {
            OtlpAnyValue::IntValue(value.to_string())
        } else {
            OtlpAnyValue::StringValue(value.to_string())
        };
        push_or_update_attr(&mut self.attributes, field.name(), val);
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        let val = if value.is_finite() {
            OtlpAnyValue::DoubleValue(value)
        } else {
            OtlpAnyValue::StringValue(value.to_string())
        };
        push_or_update_attr(&mut self.attributes, field.name(), val);
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        push_or_update_attr(
            &mut self.attributes,
            field.name(),
            OtlpAnyValue::StringValue(truncate_attr(value.to_string())),
        );
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let formatted = truncate_attr(format!("{value:?}"));
        if field.name() == "message" {
            self.message = Some(formatted);
        } else {
            push_or_update_attr(
                &mut self.attributes,
                field.name(),
                OtlpAnyValue::StringValue(formatted),
            );
        }
    }
}

fn should_ignore_target(target: &str) -> bool {
    target.starts_with(TELEMETRY_TARGET_PREFIX)
        || target.starts_with("reqwest")
        || target.starts_with("hyper")
        || target.starts_with("rustls")
        || target.starts_with("h2")
}

fn push_or_update_attr(attrs: &mut Vec<OtlpKeyValue>, key: &str, value: OtlpAnyValue) {
    if let Some(existing) = attrs.iter_mut().find(|kv| kv.key == key) {
        existing.value = value;
        return;
    }
    if attrs.len() < MAX_SPAN_ATTRIBUTES {
        attrs.push(OtlpKeyValue {
            key: key.to_string(),
            value,
        });
    }
}

fn truncate_attr(mut s: String) -> String {
    if s.len() > MAX_ATTR_VALUE_LEN {
        let mut idx = MAX_ATTR_VALUE_LEN;
        while !s.is_char_boundary(idx) {
            idx -= 1;
        }
        s.truncate(idx);
    }
    s
}

fn completed_to_otlp_span(span: CompletedSpan) -> OtlpSpan {
    OtlpSpan {
        trace_id: hex::encode(span.trace_id),
        span_id: hex::encode(span.span_id),
        parent_span_id: span.parent_span_id.map(hex::encode),
        name: span.name,
        kind: span.kind,
        start_time_unix_nano: span.start_unix_ns.to_string(),
        end_time_unix_nano: span.end_unix_ns.to_string(),
        attributes: span.attributes,
        events: span.events,
        status: OtlpStatus {
            code: span.status_code,
            message: span.status_message,
        },
    }
}

fn random_trace_id() -> [u8; 16] {
    let mut id = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut id);
    if id.iter().all(|&b| b == 0) {
        id[0] = 1;
    }
    id
}

fn random_span_id() -> [u8; 8] {
    let mut id = [0u8; 8];
    rand::thread_rng().fill_bytes(&mut id);
    if id.iter().all(|&b| b == 0) {
        id[0] = 1;
    }
    id
}

fn unix_time_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

fn clamp_otlp_int(v: u64) -> String {
    v.min(i64::MAX as u64).to_string()
}

fn read_proc_rss_bytes() -> u64 {
    let Ok(content) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            if let Some(kb_str) = rest.split_whitespace().next() {
                if let Ok(kb) = kb_str.parse::<u64>() {
                    return kb.saturating_mul(1024);
                }
            }
        }
    }
    0
}

fn read_proc_open_fds() -> u64 {
    std::fs::read_dir("/proc/self/fd")
        .map(|rd| rd.count() as u64)
        .unwrap_or(0)
}
