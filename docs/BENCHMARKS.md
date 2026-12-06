# FerroPod Standardized Benchmark Suite & Baseline Report

> **Related Documents**: [ROADMAP.md](ROADMAP.md) | [ARCHITECTURE.md](ARCHITECTURE.md)

This document describes the reproducible Phase A benchmark methodology and initial measured baseline results for FerroPod across HTTP Worker execution, Wasmtime cold/warm start and memory footprint, KV scale, Turso SQL concurrency/contention, Queue throughput, Tantivy full-text/vector search scale, and process RSS telemetry.

---

## 1. Reproducible Runner & Methodology

All benchmarks live in the opt-in (`#[ignore]`) integration suite [phase_a_bench.rs](../tests/integration/phase_a_bench.rs) and are executed in `--release` mode with single-threaded test isolation (`--test-threads=1`) via [run-benchmarks.sh](../scripts/run-benchmarks.sh):

```bash
# Standard baseline suite (100k KV keys, 100k search docs, HighPerf profile)
./scripts/run-benchmarks.sh --scale standard --profile high-perf

# Quick smoke run
./scripts/run-benchmarks.sh --scale quick

# Full-scale run (1M KV keys, 1M search docs, or override up to 10M via env)
FERROPOD_BENCH_KV_KEYS=10000000 FERROPOD_BENCH_SEARCH_DOCS=1000000 \
  ./scripts/run-benchmarks.sh --scale full --profile high-perf
```

### Runner Options & Scale Controls

| Option / Env Var | Default (`standard`) | Description |
|---|---|---|
| `--scale <quick\|standard\|full>` | `standard` | Preset workload scale (`quick`, `standard`, `full`) |
| `--profile <low-mem\|standard\|high-perf\|auto>` | `high-perf` | FerroPod `Config::for_profile(...)` preset |
| `--filter <substring>` | `phase_a_bench::` | Filter to a single benchmark test |
| `--out-dir <path>` | `target/bench-results/<utc>` | Output directory for `host.json`, `raw.log`, and per-benchmark JSON files |
| `FERROPOD_BENCH_HTTP_REQS` | `1500` (`400` quick / `5000` full) | HTTP requests per concurrency tier |
| `FERROPOD_BENCH_KV_KEYS` | `100000` (`10000` quick / `1000000` full) | Populated `kv.db` key count (supports up to `10_000_000`) |
| `FERROPOD_BENCH_SQL_OPS` | `150` (`50` quick / `400` full) | SQL statements per concurrent worker task |
| `FERROPOD_BENCH_QUEUE_JOBS` | `2000` (`500` quick / `10000` full) | Durable queue jobs for enqueue/claim/ack throughput |
| `FERROPOD_BENCH_SEARCH_DOCS` | `100000` (`10000` quick / `1000000` full) | Tantivy corpus document count (supports `1M–10M` via env) |

### Measurement Notes

- **HTTP Worker (`bench_http_worker_qps_and_latency`)**: Runs a real `tokio::net::TcpListener` + `axum::serve` router (`build_router`) over loopback HTTP/1.1 keep-alive connections (`reqwest::Client`) against `test_worker.wasm` precompiled to `.cwasm`. `trust_proxy_headers` is enabled with rotating `X-Forwarded-For` client IPs (`<= 100` reqs/IP) and high route RPM so the benchmark measures gateway + Wasmtime execution throughput rather than hitting the single-IP `DEFAULT_INGRESS_IP_RPM` (`2,400`) rate limiter.
- **KV Scale (`bench_kv_scale`)**: Measures individual `TursoKvStore::put` latency/throughput, bulk-populates `kv.db` to `target_keys` via batched SQL transactions (`2,000` rows/tx), and then benchmarks sequential/concurrent `TursoKvStore::get`, `list_page`, disk usage, and ephemeral in-memory KV.
- **RSS Telemetry**: Sampled directly from `/proc/self/status` (`VmRSS` and `VmHWM`).

---

## 2. Baseline Host Environment

Measured run executed on `2026-12-06T06:18:35Z` (suite finished in `53.15s`, `7/7` passed):

- **CPU**: AMD EPYC 9645 (`4` logical vCPUs allocated to VM)
- **Memory**: `7,596,532 KiB` (~`7.24 GiB` RAM)
- **OS / Kernel**: `Linux 7.0.0-43-generic x86_64 GNU/Linux`
- **Rust Toolchain**: `rustc 1.100.0 (0ef1bc386 2026-11-09)` (`--release` profile)
- **Profile**: `high-perf` (`standard` scale)

---

## 3. Measured Baseline Results

### 3.1 HTTP Worker QPS & Latency (`bench_http_worker_qps_and_latency`)

| Endpoint | Concurrency | Requests | Errors | QPS | Mean (ms) | P50 (ms) | P95 (ms) | P99 (ms) | Max (ms) | RSS After (KiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `/api/data` | 1 | 1,500 | 0 | 1,047.2 | 0.954 | 0.679 | 1.097 | 1.874 | 172.267 | 72,676 |
| `/api/data` | 8 | 1,496 | 0 | 1,224.4 | 6.531 | 3.486 | 5.277 | 165.743 | 383.647 | 79,800 |
| `/api/data` | 32 | 1,472 | 0 | 796.8 | 40.087 | 14.059 | 120.820 | 658.726 | 664.723 | 101,368 |
| `/api/data` | 64 | 1,472 | 0 | 456.8 | 140.051 | 28.056 | 1,140.717 | 1,282.974 | 1,284.750 | 139,200 |
| `/bindings` (WIT hostcalls) | 8 | 197 | 0 | 33.8 | 180.876 | 176.675 | 254.936 | 293.768 | 313.419 | — |

> `/bindings` performs multiple synchronous persistent WIT hostcalls per request (3 KV puts, `put_if_absent`, `incr`, `get_entry`, 2 paginated `list` calls, SQL `CREATE TABLE` + `INSERT` + `SELECT`, `queue::enqueue`, 3 Blob puts + `get` + 2 `list` + `presign_url`, `env::get`, `env::secret`, and `log::emit`).

---

### 3.2 Wasmtime Cold/Warm Start & Memory (`bench_wasm_cold_warm_start_and_memory`)

- **Raw `.wasm` size**: `219,038` bytes (`213.9 KiB`)
- **AOT `.cwasm` size**: `648,496` bytes (`633.3 KiB`)
- **AOT compile latency (`.wasm` -> `.cwasm`)**: `121.85 ms`

| Metric | Iterations / Count | Mean (ms) | P50 (ms) | P95 (ms) | P99 (ms) | Max (ms) |
|---|---:|---:|---:|---:|---:|---:|
| Cold start (`mmap` `.cwasm` + `ProxyPre` + HTTP invoke) | 15 | 0.283 | 0.240 | 0.433 | 0.530 | 0.530 |
| Warm invocation (cached deployment) | 1,000 | 0.066 | 0.059 | 0.106 | 0.163 | 0.259 |

- **Per-instance memory footprint across 24 distinct compiled deployments**:
  - RSS before loading 24 instances: `124,744 KiB`
  - RSS after invoking 24 distinct instances: `172,808 KiB`
  - **Average RSS delta per cached deployment**: `2,002.7 KiB` (~`1.96 MiB`)

---

### 3.3 KV Store Scale at `100,000` Keys (`bench_kv_scale`)

- **Target populated key count**: `100,000` (`128 B` values)
- **Bulk load rate (`2,000` rows/tx)**: `19,299.9 keys/s` (`5.18 s` total)
- **On-disk size (`kv.db` + sidecars)**: `22,436,984` bytes (`21.4 MiB`)
- **RSS before load -> after load**: `122,504 KiB` -> `159,240 KiB` (`+36.7 MiB` during load; settled to `100,012 KiB` after drop/GC)

| Operation | Throughput (ops/s) | P50 (ms) | P95 (ms) | P99 (ms) | Max (ms) |
|---|---:|---:|---:|---:|---:|
| Sequential persistent `put` (`500` ops) | 17,238.1 | 0.042 | 0.099 | 0.189 | 1.250 |
| Concurrent 16-task persistent `put` (`2,000` ops) | 16,093.5 | 0.959 | 1.501 | 1.757 | 1.976 |
| Sequential `get` at `100k` keys (`2,000` ops) | 17,848.7 | 0.045 | 0.092 | 0.180 | 1.314 |
| Concurrent 16-task `get` at `100k` keys (`8,000` ops) | 12,493.6 | 0.073 | 0.146 | 0.237 | 180.039 |
| Prefix `list_page` (`limit = 100`) | — | 3.560 | — | — | — |
| Ephemeral in-memory `put` (`5,000` ops) | 25,169.6 | — | — | — | — |
| Ephemeral in-memory `get` (`5,000` ops) | 1,611,269.6 | — | — | — | — |

---

### 3.4 Turso SQL Concurrency & Contention (`bench_turso_sql_concurrency_and_contention`)

Comparing Turso `mvcc` (default) vs `wal` journal mode (`16,384 KiB` cache) across disjoint writes (16 writers), single hot-row contention (`UPDATE ... WHERE id = 1` across 8 concurrent writers using `with_retry`), and 32 concurrent readers:

| Journal Mode | Workload | Ops | Errors | Throughput (ops/s) | P50 (ms) | P95 (ms) | P99 (ms) | Max (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `mvcc` | Disjoint writes (16 writers) | 2,400 | 0 | 1,571.3 | 9.681 | 12.719 | 13.967 | 29.880 |
| `mvcc` | Hot-row contention (8 writers) | 600 | 0 | 1,661.6 | 3.784 | 6.378 | 6.771 | 28.096 |
| `mvcc` | Concurrent readers (32 readers) | 4,800 | 0 | 11,687.5 | 2.583 | 3.628 | 4.184 | 4.517 |
| `wal` | Disjoint writes (16 writers) | 2,400 | 0 | 767.8 | 18.469 | 32.047 | 37.946 | 46.136 |
| `wal` | Hot-row contention (8 writers) | 600 | 0 | 811.2 | 7.476 | 16.191 | 21.740 | 60.935 |
| `wal` | Concurrent readers (32 readers) | 4,800 | 0 | 18,770.4 | 1.594 | 2.484 | 2.908 | 3.135 |

> Note: `mvcc` delivers ~`2.0x` higher concurrent write throughput under both disjoint and contended workloads with zero write errors, while `wal` provides ~`1.6x` higher read-only concurrency.

---

### 3.5 Queue Throughput (`bench_queue_throughput`)

| Benchmark | Jobs | Throughput (jobs/s) | P50 (ms) | P95 (ms) | P99 (ms) | Max (ms) |
|---|---:|---:|---:|---:|---:|---:|
| Durable enqueue (8 concurrent producers) | 2,000 | 430.4 | 17.969 | 24.937 | 27.227 | 32.907 |
| Durable `claim_batch` + `ack_batch_fenced` (`batch=50`) | 2,000 | 2,586.1 | — | — | — | — |
| End-to-end Wasm consumer dispatch (`test_worker` `"ack"`) | 500 | 2,134.8 | — | — | — | — |
| Ephemeral in-memory enqueue | 2,000 | 180,138.6 | — | — | — | — |
| Ephemeral in-memory `claim_batch` + `ack_batch_fenced` | 2,000 | 1,329,386.8 | — | — | — | — |

- **`queue.db` disk footprint after 2,000 durable jobs**: `2,379,663` bytes (`2.27 MiB`).

---

### 3.6 Tantivy Search Scale at `100,000` Documents (`bench_search_scale_and_rss`)

- **Corpus size**: `100,000` documents (`multilingual` tokenizer, `writer_budget_mb = 64`, facet + numeric fields + 4-dim embedding)
- **Batch indexing throughput (`2,000` docs/batch)**: `20,586.2 docs/s` (`4.86 s` total)
- **Committed index stats**: `100,000` docs, `200` segments, `23,417,465` bytes (`22.3 MiB`) on disk

| Query Workload | Queries | QPS | Mean (ms) | P50 (ms) | P95 (ms) | P99 (ms) | Max (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| BM25 English (`"wasmtime server"`) | 200 | — | 5.564 | 4.348 | 12.336 | 23.324 | 35.202 |
| CJK multilingual (`"搜索引擎"`) | 200 | — | 2.499 | 2.078 | 6.012 | 9.961 | 13.591 |
| Facet + numeric range + sort (`heat:desc`) | 200 | — | 2.801 | 2.875 | 4.295 | 5.083 | 5.475 |
| Hybrid BM25 + Cosine Vector (`alpha=0.5`) | 50 | — | 3.058 | 3.005 | 4.083 | 4.836 | 4.836 |
| Concurrent 16-reader BM25 (`1,600` total) | 1,600 | 720.7 | 21.728 | 21.422 | 34.213 | 40.710 | 52.114 |

#### Search Indexing & Query RSS Curve (`100,000` Docs)

| Phase / Indexed Docs | `VmRSS` (KiB) | `VmRSS` (MiB) |
|---|---:|---:|
| Pre-index baseline (`0` docs) | 117,204 | 114.5 |
| `26,000` docs | 250,108 | 244.2 |
| `50,000` docs | 276,308 | 269.8 |
| `76,000` docs | 325,520 | 317.9 |
| `100,000` docs (post-indexing peak) | 351,116 | 342.9 |
| Post-commit & 16-reader query phase | 141,516 | 138.2 |

---

### 3.7 Process RSS Telemetry (`LowMem` Lifecycle, `bench_rss_telemetry_curve`)

| Lifecycle Phase | `VmRSS` (KiB) | `VmRSS` (MiB) | Delta vs Start (MiB) |
|---|---:|---:|---:|
| Test start (prior tests in process) | 102,900 | 100.5 | — |
| `Profile::LowMem` service ready | 103,380 | 101.0 | +0.5 |
| After opening & writing 8 user DBs | 103,944 | 101.5 | +1.0 |
| After Wasm AOT compile + HTTP invoke | 115,912 | 113.2 | +12.7 |
| After `flush_and_checkpoint()` | 116,284 | 113.6 | +13.1 |

---

## 4. Crash-Recovery & Chaos Testing (Phase A Item 5)

Automated crash-recovery tests in [phase_a_chaos_recovery.rs](../tests/integration/phase_a_chaos_recovery.rs) spawn the real `ferropod` binary and inject `SIGKILL` during active concurrent workloads:

```bash
cargo test --test integration phase_a_chaos_recovery
```

### Verified Invariants

1. **Concurrent multi-store `SIGKILL` recovery (`chaos_sigkill_concurrent_writes_wal_recovery_lease_reclamation_and_clean_temp`)**:
   - Drives concurrent writes across Turso DBs (both `mvcc` and `wal` modes), KV, durable Queues, Blobs, and Tantivy Search while a `chaos_worker.wasm` consumer holds an active queue job lease (`lease_secs = 5`).
   - Injects `SIGKILL` mid-load, waits for lease expiration, restarts `ferropod` against the same `data_dir`, and asserts:
     - 100% durability of all acknowledged DB (`mvcc` & `wal`), KV, Blob (SHA-256 verified), Queue, and Search writes.
     - Crashed in-flight queue job lease is automatically reclaimed by `run_maintenance_once()` (`reap_expired`) and re-executed to `Ack` on `attempts >= 2`.
     - Zero orphaned temp files (`*.tmp`, `*.tmp.*`, `blobs/_tmp/*`, `.pending_restore`, `.ferropod-update-*`) in `data_dir`.
     - `PRAGMA integrity_check` returns `"ok"` across `core.db`, `kv.db`, `queue.db`, `search.db`, and all `dbs/*.db`.
2. **Repeated `SIGKILL` cycles (`chaos_repeated_sigkill_cycles_preserve_monotonic_state`)**:
   - Executes 3 consecutive `SIGKILL` + restart cycles against the same `data_dir` with interleaved WAL DB, KV, and Search writes, asserting zero lost acknowledged generations, zero orphaned temp files, and `PRAGMA integrity_check == "ok"`.
