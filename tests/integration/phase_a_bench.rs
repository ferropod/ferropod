//! Opt-in (`#[ignore]`) Phase A standardized benchmark harness covering:
//! - HTTP Worker QPS & P50/P99 latency (over real TCP/Axum + Wasmtime)
//! - Wasm cold-start, warm-start latency, and per-instance memory footprint
//! - KV store scale (write/read throughput, P50/P99, disk footprint, RSS up to 100k–10M keys)
//! - Turso SQL concurrency & contention (`mvcc` vs `wal`)
//! - Queue enqueue, claim/ack, and Wasm consumer dispatch throughput
//! - Tantivy search scale (indexing throughput, query P50/P99, concurrent QPS, RSS curve)
//! - Process RSS telemetry across profiles & workloads

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use axum::http::header;
use bytes::Bytes;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::Barrier;

use ferropod::config::{Config, Profile};
use ferropod::core::model::{
    Bindings, Caller, EnqueueOpts, ProjectOpts, QueueConfig, RequestCtx, RouteOpts,
    SearchQueryInput, SqlValue, TargetEnv, UserDbOpts, WorkerHttpRequest,
};
use ferropod::core::service::{CreateDeploymentInput, PlatformDeps, PlatformService};
use ferropod::core::traits::{KvStore, QueueStore, SearchStore};
use ferropod::gateway::router::build_router;
use ferropod::storage::{
    blob_fs::FsBlobStore, core_store::TursoCoreStore, kv_store::TursoKvStore,
    log_store::DailyLogStore, queue_store::TursoQueueStore, search_store::TursoSearchStore,
    user_db::TursoUserDbManager,
};

static BENCH_WORKER_WASM: OnceLock<Vec<u8>> = OnceLock::new();

fn test_worker_wasm_bytes() -> Bytes {
    let bytes = BENCH_WORKER_WASM.get_or_init(|| {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let worker_manifest = manifest_dir.join("tests/fixtures/test_worker/Cargo.toml");
        let target_dir = manifest_dir.join("target/test-worker");
        let wasm_path = target_dir.join("wasm32-wasip2/release/test_worker.wasm");
        if !wasm_path.exists() {
            let status = Command::new("cargo")
                .args([
                    "build",
                    "--manifest-path",
                    worker_manifest.to_str().unwrap(),
                    "--target",
                    "wasm32-wasip2",
                    "--release",
                    "--target-dir",
                    target_dir.to_str().unwrap(),
                ])
                .status()
                .expect("failed to invoke cargo build for test_worker");
            assert!(status.success(), "building test_worker failed");
        }
        std::fs::read(&wasm_path).expect("failed to read compiled test_worker.wasm")
    });
    Bytes::from(bytes.clone())
}

fn env_usize(
    key: &str,
    quick_default: usize,
    standard_default: usize,
    full_default: usize,
) -> usize {
    if let Ok(val) = std::env::var(key) {
        if let Ok(parsed) = val.trim().parse::<usize>() {
            return parsed.max(1);
        }
    }
    match std::env::var("FERROPOD_BENCH_SCALE")
        .unwrap_or_else(|_| "standard".to_string())
        .to_ascii_lowercase()
        .as_str()
    {
        "quick" => quick_default,
        "full" => full_default,
        _ => standard_default,
    }
}

fn bench_profile() -> Profile {
    match std::env::var("FERROPOD_BENCH_PROFILE")
        .unwrap_or_else(|_| "high-perf".to_string())
        .to_ascii_lowercase()
        .as_str()
    {
        "low-mem" => Profile::LowMem,
        "standard" => Profile::Standard,
        "auto" => Profile::Auto,
        _ => Profile::HighPerf,
    }
}

fn read_rss_kib() -> u64 {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            if let Some(kb) = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse::<u64>().ok())
            {
                return kb;
            }
        }
    }
    0
}

fn read_hwm_kib() -> u64 {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            if let Some(kb) = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse::<u64>().ok())
            {
                return kb;
            }
        }
    }
    0
}

fn dir_size_bytes(path: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(rd) = std::fs::read_dir(path) else {
        return 0;
    };
    for entry in rd.flatten() {
        let p = entry.path();
        if let Ok(meta) = std::fs::symlink_metadata(&p) {
            if meta.is_file() {
                total = total.saturating_add(meta.len());
            } else if meta.is_dir() {
                total = total.saturating_add(dir_size_bytes(&p));
            }
        }
    }
    total
}

#[derive(Debug, Clone)]
struct LatencyStats {
    count: usize,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    max_ms: f64,
    mean_ms: f64,
}

fn summarize_latencies(samples_us: &mut [u64]) -> LatencyStats {
    if samples_us.is_empty() {
        return LatencyStats {
            count: 0,
            p50_ms: 0.0,
            p95_ms: 0.0,
            p99_ms: 0.0,
            max_ms: 0.0,
            mean_ms: 0.0,
        };
    }
    samples_us.sort_unstable();
    let n = samples_us.len();
    let pct = |p: f64| -> f64 {
        let idx = ((n - 1) as f64 * p).round() as usize;
        samples_us[idx.min(n - 1)] as f64 / 1000.0
    };
    let sum_us: u128 = samples_us.iter().map(|&v| v as u128).sum();
    LatencyStats {
        count: n,
        p50_ms: pct(0.50),
        p95_ms: pct(0.95),
        p99_ms: pct(0.99),
        max_ms: *samples_us.last().unwrap_or(&0) as f64 / 1000.0,
        mean_ms: (sum_us as f64 / n as f64) / 1000.0,
    }
}

impl LatencyStats {
    fn to_json(&self) -> serde_json::Value {
        json!({
            "count": self.count,
            "mean_ms": (self.mean_ms * 1000.0).round() / 1000.0,
            "p50_ms": (self.p50_ms * 1000.0).round() / 1000.0,
            "p95_ms": (self.p95_ms * 1000.0).round() / 1000.0,
            "p99_ms": (self.p99_ms * 1000.0).round() / 1000.0,
            "max_ms": (self.max_ms * 1000.0).round() / 1000.0,
        })
    }
}

fn emit_bench_result(name: &str, payload: serde_json::Value) {
    let wrapped = json!({
        "benchmark": name,
        "rss_kib": read_rss_kib(),
        "hwm_kib": read_hwm_kib(),
        "metrics": payload,
    });
    println!("BENCH_JSON:{name}:{wrapped}");
    if let Ok(dir) = std::env::var("FERROPOD_BENCH_JSON_DIR") {
        let out_dir = PathBuf::from(dir);
        let _ = std::fs::create_dir_all(&out_dir);
        let path = out_dir.join(format!("{name}.json"));
        let _ = std::fs::write(path, serde_json::to_string_pretty(&wrapped).unwrap());
    }
}

async fn setup_bench_service(
    profile: Profile,
) -> (
    tempfile::TempDir,
    PlatformService,
    Arc<TursoQueueStore>,
    Caller,
) {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = Config::for_profile(
        profile,
        "127.0.0.1:0".parse().unwrap(),
        tmp.path().to_path_buf(),
        "bench-master-key-32bytes-minimum!!".to_string(),
    );
    cfg.blob_gc_grace_secs = 0;
    cfg.wasm_cache_max_compiled = cfg.wasm_cache_max_compiled.max(64);
    tokio::fs::create_dir_all(cfg.artifacts_dir())
        .await
        .unwrap();

    let core = Arc::new(TursoCoreStore::open(&cfg.core_db_path()).await.unwrap());
    let kv = Arc::new(
        TursoKvStore::open(&cfg.kv_db_path(), cfg.max_ephemeral_kv_entries)
            .await
            .unwrap(),
    );
    let queue = Arc::new(TursoQueueStore::open(&cfg.queue_db_path()).await.unwrap());
    let user_dbs = Arc::new(
        TursoUserDbManager::with_limits(
            cfg.user_dbs_dir(),
            cfg.max_open_user_dbs,
            cfg.db_cache_size_kb,
            cfg.db_max_query_result_bytes,
        )
        .unwrap(),
    );
    let blobs =
        Arc::new(FsBlobStore::new(cfg.blobs_dir(), core.clone(), cfg.blob_gc_grace_secs).unwrap());
    let logs = Arc::new(
        DailyLogStore::open(cfg.logs_dir(), cfg.log_channel_capacity)
            .await
            .unwrap(),
    );

    let svc = PlatformService::new(
        cfg,
        PlatformDeps {
            projects: core.clone(),
            secrets: core.clone(),
            tokens: core.clone(),
            registry: core.clone(),
            kv,
            queue: queue.clone(),
            objects: blobs,
            db: user_dbs,
            logs,
        },
    )
    .await
    .unwrap();
    let admin = Caller::system("bench");
    (tmp, svc, queue, admin)
}

#[tokio::test]
#[ignore = "opt-in benchmark suite (run via scripts/run-benchmarks.sh)"]
async fn bench_http_worker_qps_and_latency() {
    let (_tmp, svc, _queue, admin) = setup_bench_service(bench_profile()).await;
    let wasm = test_worker_wasm_bytes();

    let proj = svc
        .create_project_with_opts(
            &admin,
            "bench-http-worker",
            ProjectOpts {
                max_concurrency: Some(256),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    svc.create_kv_namespace(&admin, "bench-kv", Some(&proj.id))
        .await
        .unwrap();
    let db_id = svc
        .create_user_db(&admin, "bench-db", Some(&proj.id))
        .await
        .unwrap();
    svc.queue_create(
        &admin,
        QueueConfig {
            group: None,
            name: "bench-q".into(),
            project_id: Some(proj.id.clone()),
            consumer_project_id: None,
            description: None,
            max_concurrency: 4,
            rate_limit_per_sec: None,
            batch_size: 10,
            lease_secs: 30,
            max_attempts: 3,
            retry_backoff_secs: 5,
            dlq_retention_secs: None,
            ephemeral: false,
            max_pending_jobs: None,
            created_at: 0,
        },
    )
    .await
    .unwrap();
    svc.create_bucket(&admin, "bench-bucket", Some(&proj.id), false)
        .await
        .unwrap();

    let (artifact_path, _, _) = svc
        .upload_project_artifact(&admin, &proj.id, "worker.wasm", wasm)
        .await
        .unwrap();

    let mut bindings = Bindings::default();
    bindings.kv.insert("KV".into(), "bench-kv".into());
    bindings.db.insert("DB".into(), db_id);
    bindings.queue.insert("QUEUE".into(), "bench-q".into());
    bindings
        .bucket
        .insert("BUCKET".into(), "bench-bucket".into());

    svc.create_deployment(
        &admin,
        &proj.id,
        CreateDeploymentInput {
            artifact_path: Some(artifact_path),
            artifact_bytes: None,
            assets_bucket: None,
            assets_prefix: None,
            spa_fallback: false,
            bindings,
            crons: vec![],
            target_env: Some(TargetEnv::Prod),
        },
    )
    .await
    .unwrap();

    svc.upsert_route_with_opts(
        &admin,
        "bench.local",
        &proj.id,
        TargetEnv::Prod,
        RouteOpts {
            rate_limit_rpm: Some(10_000_000),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    svc.update_platform_settings(
        &admin,
        ferropod::core::model::PlatformSettingsPatch {
            trust_proxy_headers: Some(Some(true)),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = build_router(svc.clone());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(128)
        .build()
        .unwrap();
    let url_fast = format!("http://{addr}/api/data");
    let url_bindings = format!("http://{addr}/bindings");

    // Warmup
    for _ in 0..20 {
        let resp = client
            .get(&url_fast)
            .header(header::HOST, "bench.local")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
    }

    let reqs_per_tier = env_usize("FERROPOD_BENCH_HTTP_REQS", 400, 1_500, 5_000);
    let mut tiers = Vec::new();
    for (tier_idx, concurrency) in [1usize, 8, 32, 64].into_iter().enumerate() {
        let per_task = (reqs_per_tier / concurrency).max(10);
        let total_reqs = per_task * concurrency;
        let rss_before = read_rss_kib();
        let start = Instant::now();
        let mut handles = Vec::with_capacity(concurrency);
        for task_idx in 0..concurrency {
            let c = client.clone();
            let u = url_fast.clone();
            handles.push(tokio::spawn(async move {
                let mut lats = Vec::with_capacity(per_task);
                let mut ok = 0usize;
                let mut err = 0usize;
                for req_idx in 0..per_task {
                    let ip_idx = (tier_idx + 1) * 1_000 + (task_idx * per_task + req_idx) / 100;
                    let fwd_ip =
                        format!("198.51.{}.{}", (ip_idx / 200) % 250 + 1, (ip_idx % 200) + 1);
                    let t0 = Instant::now();
                    match c
                        .get(&u)
                        .header(header::HOST, "bench.local")
                        .header("x-forwarded-for", fwd_ip)
                        .send()
                        .await
                    {
                        Ok(r) if r.status().is_success() => {
                            let _ = r.bytes().await;
                            ok += 1;
                            lats.push(t0.elapsed().as_micros() as u64);
                        }
                        _ => err += 1,
                    }
                }
                (ok, err, lats)
            }));
        }
        let mut all_lats = Vec::with_capacity(total_reqs);
        let mut ok_total = 0usize;
        let mut err_total = 0usize;
        for h in handles {
            let (ok, err, lats) = h.await.unwrap();
            ok_total += ok;
            err_total += err;
            all_lats.extend(lats);
        }
        assert_eq!(err_total, 0, "unexpected HTTP errors at c={concurrency}");
        let elapsed = start.elapsed().as_secs_f64();
        let qps = ok_total as f64 / elapsed.max(1e-6);
        let stats = summarize_latencies(&mut all_lats);
        tiers.push(json!({
            "endpoint": "/api/data",
            "concurrency": concurrency,
            "requests": ok_total,
            "errors": err_total,
            "elapsed_secs": (elapsed * 1000.0).round() / 1000.0,
            "qps": (qps * 10.0).round() / 10.0,
            "latency": stats.to_json(),
            "rss_before_kib": rss_before,
            "rss_after_kib": read_rss_kib(),
        }));
    }

    // WIT hostcalls heavy endpoint (/bindings) at concurrency=8
    let bindings_reqs = (reqs_per_tier / 4).max(40);
    let per_task = (bindings_reqs / 8).max(5);
    let start = Instant::now();
    let mut handles = Vec::with_capacity(8);
    for task_idx in 0..8 {
        let c = client.clone();
        let u = url_bindings.clone();
        handles.push(tokio::spawn(async move {
            let mut lats = Vec::with_capacity(per_task);
            let mut ok = 0usize;
            for req_idx in 0..per_task {
                let ip_idx = 10_000 + (task_idx * per_task + req_idx) / 100;
                let fwd_ip = format!("198.51.{}.{}", (ip_idx / 200) % 250 + 1, (ip_idx % 200) + 1);
                let t0 = Instant::now();
                if let Ok(r) = c
                    .get(&u)
                    .header(header::HOST, "bench.local")
                    .header("x-forwarded-for", fwd_ip)
                    .send()
                    .await
                {
                    if r.status().is_success() {
                        let _ = r.bytes().await;
                        ok += 1;
                        lats.push(t0.elapsed().as_micros() as u64);
                    }
                }
            }
            (ok, lats)
        }));
    }
    let mut b_lats = Vec::new();
    let mut b_ok = 0usize;
    for h in handles {
        let (ok, lats) = h.await.unwrap();
        b_ok += ok;
        b_lats.extend(lats);
    }
    let b_elapsed = start.elapsed().as_secs_f64();
    let b_stats = summarize_latencies(&mut b_lats);
    tiers.push(json!({
        "endpoint": "/bindings",
        "concurrency": 8,
        "requests": b_ok,
        "elapsed_secs": (b_elapsed * 1000.0).round() / 1000.0,
        "qps": ((b_ok as f64 / b_elapsed.max(1e-6)) * 10.0).round() / 10.0,
        "latency": b_stats.to_json(),
    }));

    server.abort();
    emit_bench_result("http_worker", json!({ "tiers": tiers }));
}

#[tokio::test]
#[ignore = "opt-in benchmark suite (run via scripts/run-benchmarks.sh)"]
async fn bench_wasm_cold_warm_start_and_memory() {
    let wasm = test_worker_wasm_bytes();
    let cold_iters = env_usize("FERROPOD_BENCH_WASM_COLD_ITERS", 6, 15, 30);
    let warm_iters = env_usize("FERROPOD_BENCH_WASM_WARM_ITERS", 200, 1_000, 3_000);
    let instance_count = env_usize("FERROPOD_BENCH_WASM_INSTANCES", 8, 24, 48);

    // 1. Measure .wasm -> .cwasm AOT compile latency via bound PlatformService + WasmtimeRuntime
    let (_tmp, svc, _queue, admin) = setup_bench_service(bench_profile()).await;
    let proj = svc
        .create_project(&admin, "bench-wasm", None)
        .await
        .unwrap();

    let t0 = Instant::now();
    let (cwasm_rel, precompiled, _) = svc
        .upload_project_artifact(&admin, &proj.id, "worker.wasm", wasm.clone())
        .await
        .unwrap();
    let aot_compile_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert!(!precompiled);
    let cwasm_size_bytes = std::fs::metadata(svc.config().artifacts_dir().join(&cwasm_rel))
        .unwrap()
        .len();

    // 2. Cold start latency (uncached deployment mmap + ProxyPre + first HTTP call)
    let mut cold_lats = Vec::with_capacity(cold_iters);
    let mut sample_dep = None;
    for i in 0..cold_iters {
        let dep = svc
            .create_deployment(
                &admin,
                &proj.id,
                CreateDeploymentInput {
                    artifact_path: Some(cwasm_rel.clone()),
                    artifact_bytes: None,
                    assets_bucket: None,
                    assets_prefix: None,
                    spa_fallback: false,
                    bindings: Bindings::default(),
                    crons: vec![],
                    target_env: Some(TargetEnv::Prod),
                },
            )
            .await
            .unwrap();
        let ctx = RequestCtx::new(proj.id.clone(), format!("req_c_{i}"), dep.clone());
        let req = WorkerHttpRequest {
            method: "GET".into(),
            uri: "/api/data".into(),
            headers: vec![],
            body: Box::pin(futures_util::stream::empty()),
        };
        let s = Instant::now();
        let resp = svc.runtime().handle_http(ctx, req).await.unwrap();
        assert_eq!(resp.status, 200);
        cold_lats.push(s.elapsed().as_micros() as u64);
        sample_dep = Some(dep);
    }
    let cold_stats = summarize_latencies(&mut cold_lats);

    // 3. Warm start latency (cached deployment)
    let warm_dep = sample_dep.unwrap();
    let mut warm_lats = Vec::with_capacity(warm_iters);
    for i in 0..warm_iters {
        let ctx = RequestCtx::new(proj.id.clone(), format!("req_w_{i}"), warm_dep.clone());
        let req = WorkerHttpRequest {
            method: "GET".into(),
            uri: "/api/data".into(),
            headers: vec![],
            body: Box::pin(futures_util::stream::empty()),
        };
        let s = Instant::now();
        let resp = svc.runtime().handle_http(ctx, req).await.unwrap();
        assert_eq!(resp.status, 200);
        warm_lats.push(s.elapsed().as_micros() as u64);
    }
    let warm_stats = summarize_latencies(&mut warm_lats);

    // 4. Per-instance cached memory footprint across N distinct compiled deployments
    let (_tmp_mem, svc_mem, _q_mem, admin_mem) = setup_bench_service(bench_profile()).await;
    let rss_baseline_kib = read_rss_kib();
    for i in 0..instance_count {
        let p = svc_mem
            .create_project(&admin_mem, &format!("bench-wasm-mem-{i}"), None)
            .await
            .unwrap();
        let (stored_rel, _, _) = svc_mem
            .upload_project_artifact(&admin_mem, &p.id, "worker.wasm", wasm.clone())
            .await
            .unwrap();
        let dep = svc_mem
            .create_deployment(
                &admin_mem,
                &p.id,
                CreateDeploymentInput {
                    artifact_path: Some(stored_rel),
                    artifact_bytes: None,
                    assets_bucket: None,
                    assets_prefix: None,
                    spa_fallback: false,
                    bindings: Bindings::default(),
                    crons: vec![],
                    target_env: Some(TargetEnv::Prod),
                },
            )
            .await
            .unwrap();
        let ctx = RequestCtx::new(p.id.clone(), format!("req_m_{i}"), dep);
        let req = WorkerHttpRequest {
            method: "GET".into(),
            uri: "/api/data".into(),
            headers: vec![],
            body: Box::pin(futures_util::stream::empty()),
        };
        let resp = svc_mem.runtime().handle_http(ctx, req).await.unwrap();
        assert_eq!(resp.status, 200);
    }
    let rss_after_instances_kib = read_rss_kib();
    let delta_kib = rss_after_instances_kib.saturating_sub(rss_baseline_kib);
    let per_instance_kib = delta_kib as f64 / instance_count as f64;

    emit_bench_result(
        "wasm_runtime",
        json!({
            "raw_wasm_bytes": wasm.len(),
            "aot_cwasm_bytes": cwasm_size_bytes,
            "aot_compile_ms": (aot_compile_ms * 100.0).round() / 100.0,
            "cold_start": cold_stats.to_json(),
            "warm_invocation": warm_stats.to_json(),
            "instance_count": instance_count,
            "rss_before_instances_kib": rss_baseline_kib,
            "rss_after_instances_kib": rss_after_instances_kib,
            "avg_rss_delta_per_instance_kib": (per_instance_kib * 10.0).round() / 10.0,
        }),
    );
}

#[tokio::test]
#[ignore = "opt-in benchmark suite (run via scripts/run-benchmarks.sh)"]
async fn bench_kv_scale() {
    let target_keys = env_usize("FERROPOD_BENCH_KV_KEYS", 10_000, 100_000, 1_000_000);
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("kv.db");
    let kv = Arc::new(TursoKvStore::open(&db_path, 32_768).await.unwrap());
    let ns = "bench_kv";
    let payload = Bytes::from(vec![b'k'; 128]);

    // 1. Sequential KvStore::put sample
    let seq_writes = 500usize;
    let mut seq_w_lats = Vec::with_capacity(seq_writes);
    let t_seq = Instant::now();
    for i in 0..seq_writes {
        let t0 = Instant::now();
        kv.put(
            ns,
            &format!("seq:{i:08}"),
            payload.clone(),
            None,
            None,
            false,
        )
        .await
        .unwrap();
        seq_w_lats.push(t0.elapsed().as_micros() as u64);
    }
    let seq_w_ops = seq_writes as f64 / t_seq.elapsed().as_secs_f64().max(1e-6);

    // 2. Concurrent KvStore::put (16 tasks)
    let conc_writers = 16usize;
    let per_writer = 125usize;
    let t_conc = Instant::now();
    let mut wh = Vec::with_capacity(conc_writers);
    for w in 0..conc_writers {
        let kv_c = kv.clone();
        let p = payload.clone();
        wh.push(tokio::spawn(async move {
            let mut lats = Vec::with_capacity(per_writer);
            for i in 0..per_writer {
                let t0 = Instant::now();
                kv_c.put(
                    ns,
                    &format!("conc:{w:02}:{i:06}"),
                    p.clone(),
                    None,
                    None,
                    false,
                )
                .await
                .unwrap();
                lats.push(t0.elapsed().as_micros() as u64);
            }
            lats
        }));
    }
    let mut conc_w_lats = Vec::with_capacity(conc_writers * per_writer);
    for h in wh {
        conc_w_lats.extend(h.await.unwrap());
    }
    let conc_w_ops = (conc_writers * per_writer) as f64 / t_conc.elapsed().as_secs_f64().max(1e-6);

    // 3. Bulk-populate kv.db up to target_keys using batched SQL transactions
    let rss_before_load = read_rss_kib();
    let bulk_start = Instant::now();
    {
        let raw_db = turso::Builder::new_local(db_path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let mut conn = raw_db.connect().unwrap();
        let batch_size = 2_000usize;
        let val_blob = vec![b'v'; 128];
        let mut inserted = 0usize;
        while inserted < target_keys {
            let end = (inserted + batch_size).min(target_keys);
            let tx = conn.transaction().await.unwrap();
            for i in inserted..end {
                tx.execute(
                    "INSERT OR REPLACE INTO kv_entries (namespace, key, value, metadata, expires_at, updated_at)
                     VALUES (?1, ?2, ?3, NULL, NULL, 1700000000)",
                    (ns, format!("scale:{i:09}"), val_blob.clone()),
                )
                .await
                .unwrap();
            }
            tx.commit().await.unwrap();
            inserted = end;
        }
    }
    let bulk_load_secs = bulk_start.elapsed().as_secs_f64();
    let bulk_keys_per_sec = target_keys as f64 / bulk_load_secs.max(1e-6);
    let rss_after_load = read_rss_kib();

    // 4. Point reads at target_keys scale (sequential + 16-task concurrent)
    let read_samples = 2_000usize;
    let mut seq_r_lats = Vec::with_capacity(read_samples);
    let t_r_seq = Instant::now();
    for i in 0..read_samples {
        let key_idx = (i * 97) % target_keys;
        let k = format!("scale:{key_idx:09}");
        let t0 = Instant::now();
        let got = kv.get(ns, &k).await.unwrap();
        assert!(got.is_some());
        seq_r_lats.push(t0.elapsed().as_micros() as u64);
    }
    let seq_r_ops = read_samples as f64 / t_r_seq.elapsed().as_secs_f64().max(1e-6);

    let r_tasks = 16usize;
    let r_per_task = 500usize;
    let t_r_conc = Instant::now();
    let mut rh = Vec::with_capacity(r_tasks);
    for t in 0..r_tasks {
        let kv_c = kv.clone();
        rh.push(tokio::spawn(async move {
            let mut lats = Vec::with_capacity(r_per_task);
            for i in 0..r_per_task {
                let key_idx = ((t * 7919) + (i * 101)) % target_keys;
                let k = format!("scale:{key_idx:09}");
                let t0 = Instant::now();
                let got = kv_c.get(ns, &k).await.unwrap();
                assert!(got.is_some());
                lats.push(t0.elapsed().as_micros() as u64);
            }
            lats
        }));
    }
    let mut conc_r_lats = Vec::with_capacity(r_tasks * r_per_task);
    for h in rh {
        conc_r_lats.extend(h.await.unwrap());
    }
    let conc_r_ops = (r_tasks * r_per_task) as f64 / t_r_conc.elapsed().as_secs_f64().max(1e-6);

    // 5. Prefix list_page scan at scale
    let t_list = Instant::now();
    let (page, cursor) = kv
        .list_page(ns, Some("scale:0000"), None, 100)
        .await
        .unwrap();
    let list_ms = t_list.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(page.len(), 100);
    assert!(cursor.is_some());

    // 6. Ephemeral KV comparison
    let eph_ops = 5_000usize;
    let t_eph_w = Instant::now();
    for i in 0..eph_ops {
        kv.put(
            "eph_ns",
            &format!("e:{i}"),
            payload.clone(),
            None,
            None,
            true,
        )
        .await
        .unwrap();
    }
    let eph_w_ops = eph_ops as f64 / t_eph_w.elapsed().as_secs_f64().max(1e-6);
    let t_eph_r = Instant::now();
    for i in 0..eph_ops {
        assert!(kv.get("eph_ns", &format!("e:{i}")).await.unwrap().is_some());
    }
    let eph_r_ops = eph_ops as f64 / t_eph_r.elapsed().as_secs_f64().max(1e-6);

    let disk_bytes = dir_size_bytes(tmp.path());
    emit_bench_result(
        "kv_scale",
        json!({
            "target_keys": target_keys,
            "seq_put_ops_per_sec": (seq_w_ops * 10.0).round() / 10.0,
            "seq_put_latency": summarize_latencies(&mut seq_w_lats).to_json(),
            "conc_16_put_ops_per_sec": (conc_w_ops * 10.0).round() / 10.0,
            "conc_16_put_latency": summarize_latencies(&mut conc_w_lats).to_json(),
            "bulk_load_secs": (bulk_load_secs * 100.0).round() / 100.0,
            "bulk_load_keys_per_sec": (bulk_keys_per_sec * 10.0).round() / 10.0,
            "seq_get_ops_per_sec": (seq_r_ops * 10.0).round() / 10.0,
            "seq_get_latency": summarize_latencies(&mut seq_r_lats).to_json(),
            "conc_16_get_ops_per_sec": (conc_r_ops * 10.0).round() / 10.0,
            "conc_16_get_latency": summarize_latencies(&mut conc_r_lats).to_json(),
            "list_page_100_ms": (list_ms * 100.0).round() / 100.0,
            "ephemeral_put_ops_per_sec": (eph_w_ops * 10.0).round() / 10.0,
            "ephemeral_get_ops_per_sec": (eph_r_ops * 10.0).round() / 10.0,
            "disk_bytes": disk_bytes,
            "rss_before_load_kib": rss_before_load,
            "rss_after_load_kib": rss_after_load,
        }),
    );
}

#[tokio::test]
#[ignore = "opt-in benchmark suite (run via scripts/run-benchmarks.sh)"]
async fn bench_turso_sql_concurrency_and_contention() {
    let (_tmp, svc, _queue, admin) = setup_bench_service(bench_profile()).await;
    let ops_per_task = env_usize("FERROPOD_BENCH_SQL_OPS", 50, 150, 400);

    let mut mode_results = Vec::new();
    for mode in ["mvcc", "wal"] {
        let db = svc
            .create_user_db_with_opts(
                &admin,
                &format!("bench_sql_{mode}"),
                UserDbOpts {
                    journal_mode: Some(mode.into()),
                    cache_size_kb: Some(16_384),
                    rate_limit_rpm: Some(10_000_000),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        // Initialize schema + 500 seed rows via PlatformService
        svc.execute_user_db_batch(
            &admin,
            &db.id,
            vec![
                (
                    "CREATE TABLE bench_rows (id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, counter INTEGER NOT NULL, payload TEXT NOT NULL)".into(),
                    vec![],
                ),
                (
                    "CREATE INDEX idx_bench_bucket ON bench_rows (bucket)".into(),
                    vec![],
                ),
            ],
        )
        .await
        .unwrap();
        let mut seed_stmts = Vec::with_capacity(500);
        for i in 1..=500i64 {
            seed_stmts.push((
                "INSERT INTO bench_rows (id, bucket, counter, payload) VALUES (?1, ?2, 0, ?3)"
                    .into(),
                vec![
                    SqlValue::Integer(i),
                    SqlValue::Integer(i % 16),
                    SqlValue::Text("seed-payload".into()),
                ],
            ));
        }
        svc.execute_user_db_batch(&admin, &db.id, seed_stmts)
            .await
            .unwrap();

        // A. Disjoint writes (16 writers updating distinct rows)
        let mut disjoint_handles = Vec::new();
        let barrier = Arc::new(Barrier::new(16));
        let t0 = Instant::now();
        for w in 0..16i64 {
            let s = svc.clone();
            let adm = admin.clone();
            let id = db.id.clone();
            let b = barrier.clone();
            disjoint_handles.push(tokio::spawn(async move {
                b.wait().await;
                let mut lats = Vec::with_capacity(ops_per_task);
                let mut ok = 0usize;
                let mut errs = 0usize;
                for i in 0..ops_per_task {
                    let row_id = (w * 10 + (i as i64 % 10)) + 1;
                    let ts = Instant::now();
                    match s
                        .execute_user_db_batch(
                            &adm,
                            &id,
                            vec![(
                                "UPDATE bench_rows SET counter = counter + 1 WHERE id = ?1".into(),
                                vec![SqlValue::Integer(row_id)],
                            )],
                        )
                        .await
                    {
                        Ok(_) => {
                            ok += 1;
                            lats.push(ts.elapsed().as_micros() as u64);
                        }
                        Err(_) => errs += 1,
                    }
                }
                (ok, errs, lats)
            }));
        }
        let mut disjoint_lats = Vec::new();
        let (mut d_ok, mut d_err) = (0usize, 0usize);
        for h in disjoint_handles {
            let (ok, err, lats) = h.await.unwrap();
            d_ok += ok;
            d_err += err;
            disjoint_lats.extend(lats);
        }
        let disjoint_secs = t0.elapsed().as_secs_f64();

        // B. Hot-row contention (8 writers updating row id=1 simultaneously)
        let mut hot_handles = Vec::new();
        let hot_ops = (ops_per_task / 2).max(20);
        let h_barrier = Arc::new(Barrier::new(8));
        let t1 = Instant::now();
        for _ in 0..8 {
            let s = svc.clone();
            let adm = admin.clone();
            let id = db.id.clone();
            let b = h_barrier.clone();
            hot_handles.push(tokio::spawn(async move {
                b.wait().await;
                let mut lats = Vec::with_capacity(hot_ops);
                let mut ok = 0usize;
                let mut errs = 0usize;
                for _ in 0..hot_ops {
                    let ts = Instant::now();
                    match s
                        .execute_user_db_batch(
                            &adm,
                            &id,
                            vec![(
                                "UPDATE bench_rows SET counter = counter + 1 WHERE id = 1".into(),
                                vec![],
                            )],
                        )
                        .await
                    {
                        Ok(_) => {
                            ok += 1;
                            lats.push(ts.elapsed().as_micros() as u64);
                        }
                        Err(_) => errs += 1,
                    }
                }
                (ok, errs, lats)
            }));
        }
        let mut hot_lats = Vec::new();
        let (mut h_ok, mut h_err) = (0usize, 0usize);
        for h in hot_handles {
            let (ok, err, lats) = h.await.unwrap();
            h_ok += ok;
            h_err += err;
            hot_lats.extend(lats);
        }
        let hot_secs = t1.elapsed().as_secs_f64();

        // C. Concurrent point/range reads (32 readers)
        let mut read_handles = Vec::new();
        let r_barrier = Arc::new(Barrier::new(32));
        let t2 = Instant::now();
        for r in 0..32i64 {
            let s = svc.clone();
            let adm = admin.clone();
            let id = db.id.clone();
            let b = r_barrier.clone();
            read_handles.push(tokio::spawn(async move {
                b.wait().await;
                let mut lats = Vec::with_capacity(ops_per_task);
                let mut ok = 0usize;
                for i in 0..ops_per_task {
                    let bucket = (r + i as i64) % 16;
                    let ts = Instant::now();
                    if s.query_user_db(
                        &adm,
                        &id,
                        "SELECT id, counter FROM bench_rows WHERE bucket = ?1 LIMIT 20",
                        vec![SqlValue::Integer(bucket)],
                    )
                    .await
                    .is_ok()
                    {
                        ok += 1;
                        lats.push(ts.elapsed().as_micros() as u64);
                    }
                }
                (ok, lats)
            }));
        }
        let mut read_lats = Vec::new();
        let mut r_ok = 0usize;
        for h in read_handles {
            let (ok, lats) = h.await.unwrap();
            r_ok += ok;
            read_lats.extend(lats);
        }
        let read_secs = t2.elapsed().as_secs_f64();

        mode_results.push(json!({
            "journal_mode": mode,
            "disjoint_16_writers": {
                "ok": d_ok,
                "errors": d_err,
                "ops_per_sec": ((d_ok as f64 / disjoint_secs.max(1e-6)) * 10.0).round() / 10.0,
                "latency": summarize_latencies(&mut disjoint_lats).to_json(),
            },
            "hot_row_8_writers": {
                "ok": h_ok,
                "errors": h_err,
                "ops_per_sec": ((h_ok as f64 / hot_secs.max(1e-6)) * 10.0).round() / 10.0,
                "latency": summarize_latencies(&mut hot_lats).to_json(),
            },
            "concurrent_32_readers": {
                "ok": r_ok,
                "ops_per_sec": ((r_ok as f64 / read_secs.max(1e-6)) * 10.0).round() / 10.0,
                "latency": summarize_latencies(&mut read_lats).to_json(),
            }
        }));
    }

    emit_bench_result("turso_sql", json!({ "modes": mode_results }));
}

#[tokio::test]
#[ignore = "opt-in benchmark suite (run via scripts/run-benchmarks.sh)"]
async fn bench_queue_throughput() {
    let (tmp, svc, queue, admin) = setup_bench_service(bench_profile()).await;
    let total_jobs = env_usize("FERROPOD_BENCH_QUEUE_JOBS", 500, 2_000, 10_000);
    let wasm = test_worker_wasm_bytes();

    // 1. Durable queue enqueue + claim_batch/ack_batch_fenced
    let durable_q = "bench_durable_q";
    svc.queue_create(
        &admin,
        QueueConfig {
            group: None,
            name: durable_q.into(),
            project_id: None,
            consumer_project_id: None,
            description: None,
            max_concurrency: 8,
            rate_limit_per_sec: None,
            batch_size: 50,
            lease_secs: 30,
            max_attempts: 3,
            retry_backoff_secs: 5,
            dlq_retention_secs: None,
            ephemeral: false,
            max_pending_jobs: None,
            created_at: 0,
        },
    )
    .await
    .unwrap();

    let payload = Bytes::from_static(b"{\"task\":\"bench\"}");
    let conc = 8usize;
    let per_task = (total_jobs / conc).max(20);
    let actual_total = conc * per_task;

    let t_enq = Instant::now();
    let mut enq_handles = Vec::with_capacity(conc);
    for _ in 0..conc {
        let q = queue.clone();
        let p = payload.clone();
        enq_handles.push(tokio::spawn(async move {
            let mut lats = Vec::with_capacity(per_task);
            for _ in 0..per_task {
                let t0 = Instant::now();
                q.enqueue(durable_q, p.clone(), EnqueueOpts::default())
                    .await
                    .unwrap();
                lats.push(t0.elapsed().as_micros() as u64);
            }
            lats
        }));
    }
    let mut enq_lats = Vec::with_capacity(actual_total);
    for h in enq_handles {
        enq_lats.extend(h.await.unwrap());
    }
    let enq_secs = t_enq.elapsed().as_secs_f64();

    // Claim + ACK in batches of 50
    let mut acked = 0usize;
    let t_claim = Instant::now();
    while acked < actual_total {
        let batch = queue.claim_batch(durable_q, 50, 30).await.unwrap();
        if batch.is_empty() {
            break;
        }
        let fenced: Vec<(i64, i32)> = batch.iter().map(|j| (j.id, j.attempts)).collect();
        acked += fenced.len();
        queue.ack_batch_fenced(&fenced).await.unwrap();
    }
    let claim_ack_secs = t_claim.elapsed().as_secs_f64();
    assert_eq!(acked, actual_total);

    // 2. End-to-end Wasm consumer queue dispatch throughput
    let proj = svc
        .create_project(&admin, "bench-q-consumer", None)
        .await
        .unwrap();
    svc.create_kv_namespace(&admin, "bench-q-kv", Some(&proj.id))
        .await
        .unwrap();
    let (art, _, _) = svc
        .upload_project_artifact(&admin, &proj.id, "worker.wasm", wasm)
        .await
        .unwrap();
    let mut bindings = Bindings::default();
    bindings.kv.insert("KV".into(), "bench-q-kv".into());
    svc.create_deployment(
        &admin,
        &proj.id,
        CreateDeploymentInput {
            artifact_path: Some(art),
            artifact_bytes: None,
            assets_bucket: None,
            assets_prefix: None,
            spa_fallback: false,
            bindings,
            crons: vec![],
            target_env: Some(TargetEnv::Prod),
        },
    )
    .await
    .unwrap();

    let wasm_q = "bench_wasm_q";
    let wasm_jobs = (total_jobs / 4).clamp(100, 1_000);
    svc.queue_create(
        &admin,
        QueueConfig {
            group: None,
            name: wasm_q.into(),
            project_id: Some(proj.id.clone()),
            consumer_project_id: Some(proj.id.clone()),
            description: None,
            max_concurrency: 8,
            rate_limit_per_sec: None,
            batch_size: 50,
            lease_secs: 30,
            max_attempts: 3,
            retry_backoff_secs: 5,
            dlq_retention_secs: None,
            ephemeral: false,
            max_pending_jobs: None,
            created_at: 0,
        },
    )
    .await
    .unwrap();
    for _ in 0..wasm_jobs {
        queue
            .enqueue(wasm_q, Bytes::from_static(b"ack"), EnqueueOpts::default())
            .await
            .unwrap();
    }
    let t_wasm_disp = Instant::now();
    let mut dispatched_total = 0usize;
    loop {
        let n = svc.run_queue_dispatch_once().await.unwrap();
        if n == 0 {
            break;
        }
        dispatched_total += n;
    }
    let wasm_disp_secs = t_wasm_disp.elapsed().as_secs_f64();
    assert_eq!(dispatched_total, wasm_jobs);

    // 3. Ephemeral queue comparison
    let eph_q = "bench_ephemeral_q";
    let eph_jobs = total_jobs.min(5_000);
    svc.queue_create(
        &admin,
        QueueConfig {
            group: None,
            name: eph_q.into(),
            project_id: None,
            consumer_project_id: None,
            description: None,
            max_concurrency: 8,
            rate_limit_per_sec: None,
            batch_size: 50,
            lease_secs: 30,
            max_attempts: 3,
            retry_backoff_secs: 5,
            dlq_retention_secs: None,
            ephemeral: true,
            max_pending_jobs: None,
            created_at: 0,
        },
    )
    .await
    .unwrap();
    let t_eph_enq = Instant::now();
    for _ in 0..eph_jobs {
        queue
            .enqueue(eph_q, payload.clone(), EnqueueOpts::default())
            .await
            .unwrap();
    }
    let eph_enq_secs = t_eph_enq.elapsed().as_secs_f64();
    let t_eph_drain = Instant::now();
    let mut eph_acked = 0usize;
    while eph_acked < eph_jobs {
        let batch = queue.claim_batch(eph_q, 50, 30).await.unwrap();
        if batch.is_empty() {
            break;
        }
        let fenced: Vec<(i64, i32)> = batch.iter().map(|j| (j.id, j.attempts)).collect();
        eph_acked += fenced.len();
        queue.ack_batch_fenced(&fenced).await.unwrap();
    }
    let eph_drain_secs = t_eph_drain.elapsed().as_secs_f64();

    emit_bench_result(
        "queue_throughput",
        json!({
            "durable_jobs": actual_total,
            "durable_enqueue_8_tasks_jobs_per_sec": ((actual_total as f64 / enq_secs.max(1e-6)) * 10.0).round() / 10.0,
            "durable_enqueue_latency": summarize_latencies(&mut enq_lats).to_json(),
            "durable_claim_ack_batch50_jobs_per_sec": ((actual_total as f64 / claim_ack_secs.max(1e-6)) * 10.0).round() / 10.0,
            "wasm_consumer_jobs": wasm_jobs,
            "wasm_consumer_dispatch_jobs_per_sec": ((wasm_jobs as f64 / wasm_disp_secs.max(1e-6)) * 10.0).round() / 10.0,
            "ephemeral_jobs": eph_jobs,
            "ephemeral_enqueue_jobs_per_sec": ((eph_jobs as f64 / eph_enq_secs.max(1e-6)) * 10.0).round() / 10.0,
            "ephemeral_claim_ack_jobs_per_sec": ((eph_jobs as f64 / eph_drain_secs.max(1e-6)) * 10.0).round() / 10.0,
            "queue_db_disk_bytes": dir_size_bytes(tmp.path()),
        }),
    );
}

#[tokio::test]
#[ignore = "opt-in benchmark suite (run via scripts/run-benchmarks.sh)"]
async fn bench_search_scale_and_rss() {
    let total_docs = env_usize("FERROPOD_BENCH_SEARCH_DOCS", 10_000, 100_000, 1_000_000);
    let batch_size = 2_000usize;
    let tmp = tempfile::tempdir().unwrap();
    let search_db = tmp.path().join("search.db");
    let indexes_dir = tmp.path().join("search");
    let writer_threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2)
        .clamp(1, 4);
    let store = Arc::new(
        TursoSearchStore::open_with_config(&search_db, indexes_dir.clone(), 4, 64, writer_threads)
            .await
            .unwrap(),
    );

    let meta = store
        .create_index_with_opts(
            "bench_search_idx",
            ferropod::core::model::SearchIndexOpts {
                engine: Some("tantivy".into()),
                tokenizer: Some("multilingual".into()),
                writer_budget_mb: Some(64),
                facet_fields: Some(vec!["category".into()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let categories = ["linux", "rust", "wasm", "database", "video", "audio"];
    let rss_initial_kib = read_rss_kib();
    let mut rss_curve = vec![json!({ "docs": 0, "rss_kib": rss_initial_kib })];
    let t_index = Instant::now();
    let mut indexed = 0usize;
    let mut next_checkpoint = (total_docs / 4).max(1);

    while indexed < total_docs {
        let count = (total_docs - indexed).min(batch_size);
        let mut docs = Vec::with_capacity(count);
        for j in 0..count {
            let id_num = indexed + j;
            let cat = categories[id_num % categories.len()];
            let zh = if id_num.is_multiple_of(10) {
                "开源分布式搜索引擎"
            } else {
                "高性能纯Rust服务"
            };
            let v0 = ((id_num % 100) as f32) / 100.0;
            let v1 = 1.0 - v0;
            docs.push(json!({
                "id": format!("doc_{id_num:08}"),
                "title": format!("FerroPod Benchmark Document #{id_num} {cat} server"),
                "body": format!("Self-hosted Wasmtime Turso Tantivy benchmark record {id_num} {zh}"),
                "category": cat,
                "size": (id_num % 50_000) as i64 + 100,
                "heat": (id_num % 1_000) as i64,
                "embedding": [v0, v1, 0.25, 0.5],
            }));
        }
        store.upsert_docs_batch(&meta.id, docs).await.unwrap();
        indexed += count;
        if indexed >= next_checkpoint || indexed == total_docs {
            rss_curve.push(json!({ "docs": indexed, "rss_kib": read_rss_kib() }));
            next_checkpoint = next_checkpoint.saturating_add((total_docs / 4).max(1));
        }
    }
    let index_secs = t_index.elapsed().as_secs_f64();
    let committed = store.commit_index(&meta.id).await.unwrap();

    let query_iters = 200usize;
    let mut bm25_lats = Vec::with_capacity(query_iters);
    for _ in 0..query_iters {
        let t0 = Instant::now();
        let res = store
            .search(
                &meta.id,
                SearchQueryInput {
                    query: "wasmtime server".into(),
                    limit: Some(20),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(res.total > 0);
        bm25_lats.push(t0.elapsed().as_micros() as u64);
    }

    let mut cjk_lats = Vec::with_capacity(query_iters);
    for _ in 0..query_iters {
        let t0 = Instant::now();
        let res = store
            .search(
                &meta.id,
                SearchQueryInput {
                    query: "搜索引擎".into(),
                    limit: Some(20),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(res.total > 0);
        cjk_lats.push(t0.elapsed().as_micros() as u64);
    }

    let mut filter_sort_lats = Vec::with_capacity(query_iters);
    let mut facets = HashMap::new();
    facets.insert("category".into(), "rust".into());
    let mut range_filters = HashMap::new();
    range_filters.insert(
        "size".into(),
        ferropod::core::model::SearchRangeFilter {
            gte: Some(1_000.0),
            lte: Some(20_000.0),
        },
    );
    for _ in 0..query_iters {
        let t0 = Instant::now();
        let res = store
            .search(
                &meta.id,
                SearchQueryInput {
                    query: "benchmark".into(),
                    facets: facets.clone(),
                    range_filters: range_filters.clone(),
                    sort: Some("heat:desc".into()),
                    limit: Some(20),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(res.total > 0);
        filter_sort_lats.push(t0.elapsed().as_micros() as u64);
    }

    let mut hybrid_lats = Vec::with_capacity(50);
    for _ in 0..50 {
        let t0 = Instant::now();
        let res = store
            .search(
                &meta.id,
                SearchQueryInput {
                    query: "benchmark".into(),
                    vector: Some(vec![0.8, 0.2, 0.25, 0.5]),
                    alpha: Some(0.5),
                    limit: Some(20),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(!res.hits.is_empty());
        hybrid_lats.push(t0.elapsed().as_micros() as u64);
    }

    // Concurrent search QPS (16 readers)
    let c_readers = 16usize;
    let c_per_reader = 100usize;
    let t_conc_q = Instant::now();
    let mut qh = Vec::with_capacity(c_readers);
    for _ in 0..c_readers {
        let st = store.clone();
        let idx_id = meta.id.clone();
        qh.push(tokio::spawn(async move {
            let mut lats = Vec::with_capacity(c_per_reader);
            for _ in 0..c_per_reader {
                let t0 = Instant::now();
                let res = st
                    .search(
                        &idx_id,
                        SearchQueryInput {
                            query: "wasmtime server".into(),
                            limit: Some(10),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                assert!(res.total > 0);
                lats.push(t0.elapsed().as_micros() as u64);
            }
            lats
        }));
    }
    let mut conc_q_lats = Vec::with_capacity(c_readers * c_per_reader);
    for h in qh {
        conc_q_lats.extend(h.await.unwrap());
    }
    let conc_q_secs = t_conc_q.elapsed().as_secs_f64();
    let rss_after_queries_kib = read_rss_kib();

    emit_bench_result(
        "search_scale",
        json!({
            "total_docs": total_docs,
            "committed_doc_count": committed.doc_count,
            "segments": committed.segments,
            "disk_bytes": committed.disk_bytes,
            "index_secs": (index_secs * 100.0).round() / 100.0,
            "index_docs_per_sec": ((total_docs as f64 / index_secs.max(1e-6)) * 10.0).round() / 10.0,
            "bm25_query": summarize_latencies(&mut bm25_lats).to_json(),
            "cjk_query": summarize_latencies(&mut cjk_lats).to_json(),
            "facet_range_sort_query": summarize_latencies(&mut filter_sort_lats).to_json(),
            "hybrid_vector_query": summarize_latencies(&mut hybrid_lats).to_json(),
            "concurrent_16_readers_qps": (((c_readers * c_per_reader) as f64 / conc_q_secs.max(1e-6)) * 10.0).round() / 10.0,
            "concurrent_16_readers_latency": summarize_latencies(&mut conc_q_lats).to_json(),
            "rss_curve": rss_curve,
            "rss_after_queries_kib": rss_after_queries_kib,
        }),
    );
}

#[tokio::test]
#[ignore = "opt-in benchmark suite (run via scripts/run-benchmarks.sh)"]
async fn bench_rss_telemetry_curve() {
    let mut samples = Vec::new();
    samples.push(
        json!({ "phase": "test_start", "rss_kib": read_rss_kib(), "hwm_kib": read_hwm_kib() }),
    );

    let (_tmp, svc, _queue, admin) = setup_bench_service(Profile::LowMem).await;
    samples.push(json!({ "phase": "low_mem_service_ready", "rss_kib": read_rss_kib(), "hwm_kib": read_hwm_kib() }));

    // Open multiple user DBs up to LRU cap
    for i in 0..8 {
        let db = svc
            .create_user_db(&admin, &format!("rss_db_{i}"), None)
            .await
            .unwrap();
        svc.execute_user_db_batch(
            &admin,
            &db,
            vec![
                (
                    "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)".into(),
                    vec![],
                ),
                ("INSERT INTO t (id, v) VALUES (1, 'hello')".into(), vec![]),
            ],
        )
        .await
        .unwrap();
    }
    samples.push(json!({ "phase": "after_8_user_dbs", "rss_kib": read_rss_kib(), "hwm_kib": read_hwm_kib() }));

    // Deploy and invoke a Wasm worker
    let wasm = test_worker_wasm_bytes();
    let proj = svc.create_project(&admin, "rss-proj", None).await.unwrap();
    let (art, _, _) = svc
        .upload_project_artifact(&admin, &proj.id, "worker.wasm", wasm)
        .await
        .unwrap();
    let dep = svc
        .create_deployment(
            &admin,
            &proj.id,
            CreateDeploymentInput {
                artifact_path: Some(art),
                artifact_bytes: None,
                assets_bucket: None,
                assets_prefix: None,
                spa_fallback: false,
                bindings: Bindings::default(),
                crons: vec![],
                target_env: Some(TargetEnv::Prod),
            },
        )
        .await
        .unwrap();
    let ctx = RequestCtx::new(proj.id.clone(), "rss_req", dep);
    let req = WorkerHttpRequest {
        method: "GET".into(),
        uri: "/api/data".into(),
        headers: vec![],
        body: Box::pin(futures_util::stream::empty()),
    };
    let resp = svc.runtime().handle_http(ctx, req).await.unwrap();
    assert_eq!(resp.status, 200);
    samples.push(json!({ "phase": "after_wasm_aot_and_invoke", "rss_kib": read_rss_kib(), "hwm_kib": read_hwm_kib() }));

    // Checkpoint all stores
    svc.flush_and_checkpoint().await.unwrap();
    samples.push(json!({ "phase": "after_flush_checkpoint", "rss_kib": read_rss_kib(), "hwm_kib": read_hwm_kib() }));

    emit_bench_result("rss_telemetry", json!({ "samples": samples }));
}
