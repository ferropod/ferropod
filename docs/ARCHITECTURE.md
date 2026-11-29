# ferropod Architecture Specification

> **Positioning**: AI-Native lightweight self-hosted PaaS in Pure Rust.  
> **Form Factor**: Single Rust binary (`ferropod`) + single `/data` directory. Zero external DB/MQ/S3/ELK/Node.js dependencies. Runs steadily on **512 MiB RAM** VPS hosts while scaling automatically on larger machines.

---

## 1. Design Goals & Constraints

| Dimension | Design Principle |
| --- | --- |
| **Deployment** | One binary (`ferropod`: `serve`, `dev`, `init`, `deploy`, `mcp`, `token`, `snapshot`, `settings`, `update`, `install-systemd`, `install-openrc`) + one `/data` directory. |
| **Memory Budget & Profiles** | Idle RSS ~30–60 MiB. `Profile::Auto` (the default) inspects `/proc/meminfo` and Linux cgroup v1/v2 limits (`<= 1 GiB` → `low-mem`, `< 8 GiB` → `standard`, `>= 8 GiB` → `high-perf`) plus logical CPU cores to size worker threads, concurrency permits, user DB LRU caches, Wasm memory/hostcall limits, search reader/writer budgets, and upload caps. |
| **Disk-First Storage** | Disk (`turso` MVCC/WAL databases + embedded pure-Rust **Tantivy 0.26** `mmap`/LZ4 indexes + content-addressed `/data/blobs`) is the source of truth; memory holds only bounded buffers, hot route/metadata caches, optional ephemeral KV/Queue caches, and OS page cache. |
| **1 Core Service + 3 Thin Adapters** | All domain logic, RBAC scope enforcement, resource limits, and audit logging live once in `PlatformService`, exposed via HTTP (`/_api/v1/*`, `/_panel`, `/_ai/v1/*`, `/_realtime/*`, `/_blob/*`), MCP (`/_mcp`, `/mcp`, `ferropod mcp` stdio), and WIT Host Bindings (`ferropod:platform@0.2.0`). |
| **Evolvability** | Every subsystem sits behind `core::traits` (`ProjectStore`, `SecretStore`, `TokenStore`, `RegistryStore`, `KvStore`, `QueueStore`, `ObjectStore`, `DbManager`, `LogStore`, `SearchStore`, `WorkerRuntime`) so single-node engines can later swap to distributed backends without breaking Workers or APIs. |

---

## 2. System Layers

```text
  Browsers / Apps          Blob Clients / Uploads      Admin / CLI / CI / AI / SSE     MCP Agents
  *.app.domain             /_blob/* (HMAC / Bearer)    /_api/v1/* /_ai/v1/* /_realtime /_mcp /mcp / stdio
         │                           │                            │                        │
         └───────────────────────────┼────────────────────────────┼────────────────────────┘
                                     ▼
                   ┌───────────────────────────────────────────┐
                   │  Native Rust TLS (rustls / rustls-acme)   │
                   │  HTTP :80 (+308 redirect) & HTTPS :443    │
                   │  Live ACME domain reload via Settings     │
                   └─────────────────────┬─────────────────────┘
                                         ▼
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│                             ferropod (Single Pure Rust Binary)                                  │
│                                                                                                 │
│  Gateway (axum + tower):                                                                        │
│   • Bulkhead concurrency (control-plane vs data-plane), sliding-window IP/route rate limits,    │
│     auth-failure lockout, pre-auth body guards, panel domain restriction (loopback ConnectInfo) │
│   • Host router: per-route reverse proxy, Basic Auth, deterministic canary split, static        │
│     streaming (ETag/Range/SPA fallback), 5-endpoint Blob API (CORS Origin + cursor paging)      │
│                                        │                                                        │
│             ┌──────────────────────────┼──────────────────────────┐                             │
│             ▼                          ▼                          ▼                             │
│   Web / REST / AI / SSE / UI     MCP Server (JSON-RPC)     Dispatcher & Maintenance             │
│   /_api/v1/*, /_ai/v1/*,         POST /_mcp & /mcp,        Queue micro-batch ingest & workers,  │
│   /_realtime/{ch}/sse,           ferropod mcp (stdio)      Cron (with timezone), auto-backups,  │
│   OpenAPI 3.1 & llms.txt,        11 high-semantic tools    TTL/DLQ/Blob/Log cleanup, alerts     │
│   6-locale zero-build /_panel                                                                   │
│             │                          │                          │                             │
│             └──────────────────────────┼──────────────────────────┘                             │
│                                        ▼                                                        │
│                         PlatformService (Arc-wrapped Orchestrator)                              │
│                                        │                                                        │
│             Wasmtime Component Runtime (AOT .cwasm, ProxyPre cache, WIT v0.2.0)                 │
│                                        │                                                        │
│   core::traits (Project | Secret | Token | Registry | Kv | Queue | Object | Db | Log | Search)  │
│                                        │                                                        │
│  Storage Engine (Turso MVCC/WAL + Tantivy 0.26 + Local Streaming FS):                           │
│   • core.db (MVCC)    : apps, deployments, routes, secrets (AES-GCM), tokens, settings, AI,     │
│                         alert webhooks, backups config, KV/DB/Bucket/Cron/Queue registries      │
│   • kv.db (MVCC)      : isolated user KV entries (permanent + TTL + ephemeral in-memory mode)   │
│   • queue.db (MVCC)   : queues & jobs (4-layer peak shaving + optional ephemeral memory mode)   │
│   • search/ + search.db : pure-Rust Tantivy 0.26 (mmap/LZ4, BM25+vector; metadata in search.db) │
│   • dbs/<id>.db       : per-project DBs (MVCC/WAL, cache_size_kb, LRU, FK, FTS, batch WIT)     │
│   • logs/logs_YYYY_MM_DD.db : daily rotating log DBs (expired files dropped via fs::remove_file)│
│   • blobs/<h0>/<h1>/<sha256>: streaming content-addressed files (64 KiB chunks, Range, GC)      │
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 3. Single-Crate Modular Structure

```text
ferropod/
├── Cargo.toml
├── Dockerfile / Dockerfile.alpine / docker-compose.yml
├── wit/platform.wit
├── docs/ARCHITECTURE.md
└── src/
    ├── lib.rs / main.rs       # CLI entry, fail-closed master key, .pending_restore, bootstrap
    ├── config.rs              # Profile::Auto / low-mem / standard / high-perf, cgroup detection, TLS
    ├── deploy_cli.rs          # Declarative ferropod.toml (`ferropod init` / `ferropod deploy`)
    ├── update.rs              # Fail-closed SHA-256 self-updater & graceful exec restart
    ├── core/
    │   ├── crypto.rs          # Domain-separated AES-256-GCM, Blob HMAC-SHA256, token SHA-256
    │   ├── traits.rs          # Storage & runtime trait boundaries
    │   ├── model/             # project, storage, runtime, features, settings models
    │   └── service/           # PlatformService (projects, kv, queue, blob, db, search, ai,
    │                          #   realtime, cron, alerts, logs, secrets, tokens, settings, limits)
    ├── runtime/wasmtime/      # AOT .cwasm compiler/cache, ProxyPre, host_bindings, invoke,
    │                          #   DNS-pinned SSRF-safe outbound HTTP (wasi:http)
    ├── storage/               # Turso tx retry, core_store/*, kv_store, queue_store,
    │                          #   search_store + tantivy_search, user_db, log_store, blob_fs
    ├── dispatcher/            # Background maintenance, cron/queue loops, auto-backups, shutdown
    ├── gateway/               # Axum router, static hosting, Blob API, local/dynamic proxy,
    │                          #   rate-limit/auth/panel guards, native TLS/ACME + live reload
    └── web/
        ├── api/               # /_api/v1/* REST, /_ai/v1/*, /_realtime/*, Prometheus metrics
        ├── mcp.rs             # 11-tool JSON-RPC 2.0 MCP server (HTTP /_mcp, /mcp & stdio)
        ├── openapi.rs         # OpenAPI 3.1 spec (/_api/v1/openapi.json) & /_api/v1/llms.txt
        └── assets/            # Zero-build 6-locale /_panel Admin UI (HTML/CSS/JS)
```

---

## 4. Storage Isolation, Backups & Retention Policies

| Store | Contents | Concurrency Strategy | Retention & Cleanup |
| --- | --- | --- | --- |
| `core.db` | Apps, deployments, routes, AES-256-GCM secrets, hashed tokens, platform settings, AI providers & usage, alert webhooks, resource registries, cron jobs (with `timezone`) | Turso MVCC (`BEGIN CONCURRENT` + backoff retry); hot routing table & metadata cached in memory | Retained permanently; consistent backups via `ferropod snapshot` or scheduled `/_api/v1/backups` |
| `kv.db` | User KV entries (`kv_entries`) | Turso MVCC isolated from `core.db` + bounded in-memory ephemeral cache | Supports both permanent keys (no TTL / `ttl_secs: 0`) and TTL keys (filtered on read + deleted in `LIMIT 500` batches) |
| `queue.db` | Queues & jobs | Bounded `mpsc(4096)` micro-batch ingestion (`10ms` or `200` items/tx) + `Notify` wakeup + ordered per-queue `claim_batch` + optional in-memory ephemeral queue mode | ACK deletes immediately; pending retention (`7d`); lease reaper (`60s`); DLQ retained (`7d` low-mem / `14d` standard) then batch deleted |
| `search/<id>/` + `search.db` | Search inverted indexes (Tantivy 0.26) & index metadata (`search_indexes` in `search.db`) | Exclusively pure-Rust **Tantivy 0.26** (`MmapDirectory`, LZ4 compression, cached `IndexReader`s, `MultilingualTokenizer` CJK+Latin, batch ingest, profile-scaled concurrency & `writer_budget_mb`) | BM25 + vector cosine hybrid search, fuzzy, numeric `range_filters`, facets, sorting; `exclude_from_snapshot` option for rebuildable large indexes; automatic startup migration from legacy `search_docs` if present |
| `dbs/<id>.db` | Per-project isolated Turso databases + native FTS indexes (`/_api/v1/dbs/{id}/fts`) | MVCC or WAL (`journal_mode`), configurable `PRAGMA cache_size`, per-DB `RwLock` DDL lock, `PRAGMA foreign_keys`, WIT `execute-batch`, LRU open-DB cap (`10` `low-mem` / `64` `standard` / `256` `high-perf`; `auto` scales `10`–`512`), profile-scaled query result limits | Retained permanently; consistent snapshots include all user DBs unless `exclude_from_snapshot` is set |
| `logs/logs_YYYY_MM_DD.db` | Access, runtime, queue, cron, audit, system logs | Non-blocking `try_send` (drops `debug` under backpressure) + 500ms/200-entry batch commit + live SSE broadcast | Default `7` days (configurable in Settings); expired day files deleted directly via `fs::remove_file` |
| `/data/blobs/` | Static assets & Blob object payloads | Streaming 64 KiB chunks; atomic temp-file write + rename; cursor pagination (`x-next-cursor`), folder browsing, prefix deletion, CORS `Origin` matching | Unreferenced `sha256` entries queued to `blob_gc` and deleted asynchronously after grace period (`30s` default) |

**Automated Backups & Staged Restore**:
- Scheduled or on-demand backups (`/_api/v1/backups`, `ferropod snapshot`) flush checkpoints and capture consistent copies of `core.db`, `kv.db`, `queue.db`, `search.db`, `<data_dir>/search/<id>/` Tantivy index directories, and `dbs/<id>.db` files (skipping DBs or search indexes marked `exclude_from_snapshot`).
- Restoring a backup stages it at `<data_dir>/.pending_restore` and triggers a clean restart; on startup, `apply_pending_restore` validates regular non-symlink files, replaces active databases (clearing stale `-wal`/`-log`/`-shm` sidecars), and removes the staging marker before opening stores.

---

## 5. Resilience, Peak Shaving & Traffic Control

1. **Four-Layer Queue Peak Shaving**:
   - *Micro-Batch Ingestion + Backpressure*: Bounded `mpsc(4096)` flushes up to `200` items or every `10ms` in one transaction, returning `429` if saturated.
   - *Disk Reservoir*: Durable pending jobs wait in `queue.db` (or bounded `max_pending_jobs` in ephemeral mode), keeping RAM flat.
   - *Controlled Dispatch*: `Notify` wakes per-queue consumers; semaphores cap concurrent Wasmtime executions.
   - *Foreground Priority*: High foreground load pauses background pulling while ingestion stays durable.
2. **Bulkheads & Rate Limiting**:
   - Separate concurrency permit pools isolate control-plane traffic (`/_healthz`, `/_panel`, `/_api/v1/*`, `/_mcp`, `/mcp`) from data-plane app traffic.
   - Sharded O(1)-memory 60-second sliding-window rate limiters enforce global ingress RPM, API/MCP IP RPM, per-route RPM (evaluated before Basic Auth), per-bucket RPM, per-service RPM, and per-AI-provider RPM.
3. **Canary Splits, Health-Check Promotion & Auto-Rollback**:
   - Routes support deterministic smooth-interleaved canary traffic splitting (`0–100%`) with `x-ferropod-deployment` and `x-ferropod-canary` response headers.
   - Promoting a deployment probes the app's configured `health_check_path` before switching traffic.
   - Both promoted and direct production deploys enter a rolling 5xx health window (`auto_rollback_window_secs`, `auto_rollback_min_requests`, `auto_rollback_error_rate_pct`). Exceeding the error threshold automatically restores the previous production deployment, logs an audit entry, and fires an `auto_rollback` alert.
4. **Observability & Alert Webhooks**:
   - Lightweight atomic counters export runtime telemetry as JSON (`/_api/v1/metrics`) and Prometheus text format (`/_api/v1/metrics/prometheus`).
   - Outbound webhook alerts (`auto_rollback`, `cron_failure`, `worker_oom`) sign payloads with `HMAC-SHA256` (`x-ferropod-signature: sha256=...`) and enforce a 60-second cooldown to prevent alert storms.

---

## 6. Security, Sandboxing & Access Control

### Cryptographic & Key Management
- **Fail-Closed Master Key (`FERROPOD_MASTER_KEY`)**: `ferropod serve` rejects weak placeholder strings and keys `< 16` bytes. On a brand-new `data_dir` (no `core.db` and no `.pending_restore`) with no explicit key, Ferropod generates 32 random bytes (`OsRng`, 64 hex chars) and writes `<data_dir>/master.key` atomically with mode `0600`. If an existing database is present without a key — or if `master.key` is a symlink — startup fails closed.
- **Domain-Separated Subkeys**: `Crypto::from_master_key` derives independent 32-byte SHA-256 subkeys for `AES-256-GCM` secret encryption (`ferropod:aes-gcm:v1:`, with read-only decryption fallback to legacy `ferropod:master-key:v1:`) and stateless Blob `HMAC-SHA256` presigned URLs (`ferropod:blob-hmac:v1:`). Secrets use random 96-bit nonces; presigned URLs verify `op:bucket:key:exp` in constant time.

### Perimeter, Authentication & RBAC
- **Token Scoping**: API & MCP bearer tokens (`fp_<hex>`) are stored only as `SHA-256` hashes in `core.db` with scopes `admin`, `project:<id>`, or `readonly`. `readonly` tokens cannot mutate resources or invoke Workers (`invoke_project_http` requires write access).
- **Pre-Auth & Body Guards**: Middleware authenticates `/_api/v1/*` (except public `/openapi.json` and `/llms.txt`), `/_mcp`, `/mcp`, `/_ai/*`, and `/_realtime/*` **before** request body extractors run, preventing unauthenticated memory exhaustion. Request bodies are strictly bounded (`2 MiB` on MCP/AI/Realtime, up to `max_blob_upload_bytes` on Blob, `32 MiB` on Worker HTTP requests).
- **Brute-Force Lockout**: Failed authentication attempts (`401` on control-plane/AI/Realtime/credentialed Blob routes, or invalid route Basic Auth) are tracked per client IP (`30` failures/min triggers `429` lockout). Route Basic Auth uses constant-time digest comparison to prevent timing leaks.
- **Proxy Header Trust & Panel Isolation**: `trust_proxy_headers` defaults to `false`. When enabled behind a trusted reverse proxy, client IP extraction walks `X-Forwarded-For` right-to-left (`rsplit(',')`) with strict `IpAddr` validation before falling back to `X-Real-IP` or the TCP peer IP. When `restrict_panel_to_domain` is enabled, `/_panel`, `/_api/v1/*`, `/_mcp`, and `/mcp` respond only on `panel_domain` plus direct, unproxied loopback TCP sockets (verified via `ConnectInfo<SocketAddr>` and absence of forwarding headers).
- **Native TLS / ACME**: Built-in `rustls` / `rustls-acme` (TLS-ALPN-01) serves HTTPS directly on configurable ports, caches certificates under `/data/certs`, merges configured `--acme-domain` entries with active project route domains and `extra_tls_domains`, and supports live ACME reload when domains change in Platform Settings.

### Wasmtime Component Sandbox & Outbound SSRF Protection
- **Compilation & Caching**: Accepts standard Wasm components (`.wasm` or `.wat` up to `1 MiB`; precompiled `.cwasm` uploads are rejected) and compiles them server-side via Cranelift (concurrency-limited semaphore) into AOT `.cwasm` files loaded via `mmap`. Non-regular/symlinked artifacts are rejected. Compiled components and pre-linked `ProxyPre` instances are cached in an LRU map.
- **Resource & Timeout Enforcement**: Each invocation runs in an isolated `Store` enforcing `StoreLimits` (linear memory cap, table elements, max `1` memory / `16` instances / `32` tables), `epoch_interruption` (`100ms` tick), `AbortOnDrop` task cancellation on timeouts, a profile-scaled WIT hostcall cap (`500` `low-mem` / `1,000` `standard` / `2,000` `high-perf`), and a `50` outbound HTTP request cap.
- **DNS-Pinned Outbound HTTP (`wasi:http`)**: Outbound requests resolve DNS once and validate every returned address before connecting:
  - HTTPS uses a `PinnedDnsResolver` in `reqwest` (no redirects, no proxy) so TLS SNI/WebPKI validation uses the original hostname without a second DNS lookup (eliminating DNS rebinding / TOCTOU). Plaintext HTTP pins the resolved IP directly with a preserved `Host` header.
  - Blocks cloud metadata IPs/hostnames (including `169.254.169.254`, AWS IMDSv2 `fd00:ec2::254`, `metadata.google.internal`, IPv4-mapped, NAT64 `64:ff9b::/96` & `64:ff9b:1::/48`, SIIT, 6to4, and Teredo encodings) and `--local-api-upstream` unconditionally; blocks RFC1918/loopback/CGNAT/link-local/ULA ranges unless `wasm_allow_private_outbound` is explicitly enabled.

### Supply-Chain & CLI Security
- **Fail-Closed Self-Updates (`ferropod update`)**: Refuses to install if `SHA256SUMS.txt` is missing or mismatched, caps archive/checksum download sizes, stages binaries with `0700` permissions, and atomically swaps before graceful restart.
- **HTTPS Deploy Enforcement (`ferropod deploy`)**: Refuses to transmit Bearer tokens over plaintext `http://` to non-loopback hosts unless `FERROPOD_ALLOW_INSECURE_HTTP=1` is explicitly set.

---

## 7. Milestone Delivery & Future Evolution

- **M1 (Shipped)**: Storage engine (`turso` MVCC + content-addressed Blob FS), 5-endpoint Blob API, static hosting + SPA fallback, daily rotating logs, maintenance & graceful shutdown, zero-build `/_panel`, `/_api/v1/*`, CLI.
- **M2 (Shipped)**: Wasmtime AOT `.cwasm` runtime, pre-linked `ProxyPre` cache, strongly typed WIT host bindings (`ferropod:platform@0.2.0` in `wit/platform.wit`), DNS-pinned `wasi:http/outgoing-handler`, Queue/Cron worker dispatch (`queue-consumer` / `scheduled`), and HTTP API forwarding.
- **M3 (Shipped)**: OpenAPI 3.1 (`/_api/v1/openapi.json`), `/_api/v1/llms.txt`, and native 11-tool JSON-RPC 2.0 MCP server at `/_mcp` & `/mcp` plus `ferropod mcp` stdio mode.
- **M4 (Shipped)**: Built-in AI Gateway (`/_ai/v1/*` + WIT `ai`), pure-Rust Tantivy 0.26 BM25 + vector Hybrid Search (`<data_dir>/search/` + `search.db` metadata) & User DB FTS, Realtime SSE (`/_realtime/{ch}/sse`), dynamic per-route reverse proxy / canary / Basic Auth / rate limiting, health-check promotion & automatic 5xx rollback, HMAC-signed webhook alerts with cooldowns, automated backups + staged `.pending_restore`, Prometheus `/_api/v1/metrics/prometheus`, declarative `ferropod init` / `ferropod deploy` (`ferropod.toml` + SQL migrations), `ferropod settings show|reset`, `--profile high-perf` & Turso large-DB tuning, Alpine musl / OpenRC packaging, and 6-locale `/_panel` Admin UI with Object Storage folder browser.
- **Future (v2)**: Optional multi-node / distributed implementations behind `core::traits` (Turso Embedded Replicas, NATS/Valkey, S3-compatible object storage).
