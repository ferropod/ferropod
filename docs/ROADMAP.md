# FerroPod Product & Engineering Roadmap

> **Related Documents**: [ARCHITECTURE.md](ARCHITECTURE.md) | [PRODUCT_DEV_DOC.md](PRODUCT_DEV_DOC.md) | **WIT Contract**: [../wit/platform.wit](../wit/platform.wit)

---

## 1. Positioning & Architectural Guardrails

- **Positioning**: A lightweight, self-hosted, AI-native Serverless infrastructure platform built in **Pure Rust** around **Pure WIT (Wasm Component Model)**—designed for low memory consumption (steady-state operation on `512 MiB` RAM VPS hosts), stateful real-time compute (Stateful Actors + WebSockets), standard protocol interoperability, and zero-dependency single-node operation.
- **Core Architectural Guardrails**:
  - **Zero External Dependencies by Default**: Preserve the single-binary (`ferropod`) + single `/data` directory form factor with no mandatory external databases, message brokers, or Kubernetes.
  - **Opt-In Extensions with Zero Idle Overhead**: External storage adapters (such as S3), distributed cluster components, and optional protocol listeners (such as Redis RESP and OpenTelemetry OTLP) are strictly opt-in and incur zero runtime overhead when disabled.
  - **Budget & Contract Discipline**: Every new capability must respect low-memory resource profiles (`low-mem` / `auto`) and maintain strict backward compatibility across WIT interface versions.
- **v0.1.0 Baseline (Avoid Duplicating Existing Capabilities)**:
  - Core queue reliability primitives are already implemented in [src/storage/queue_store.rs](../src/storage/queue_store.rs) and exposed in [wit/platform.wit](../wit/platform.wit): **delayed messages** (`delay_secs` / `run_at`), **priority scheduling** (`priority`), and **idempotent deduplication keys** (`dedup_key` unique index).
  - Subsystem trait boundaries are already abstracted in [src/core/traits.rs](../src/core/traits.rs) to support swappable storage and runtime backends.

---

## 2. v0.2 Roadmap (26 Items Across 4 Progressive Phases)

### Phase A — Core Reliability, Security & Zero-Downtime Ops

1. **Single-Node Graceful Reload / FD Handoff Zero-Downtime Upgrades**
   - Support listener file descriptor (FD) handoff and graceful connection draining on single-node deployments, pairing with `ferropod update` for seamless restarts without dropping in-flight traffic.
2. **Fine-Grained Token Permissions & Multi-Version WIT Backward Compatibility**
   - Expand the current three-tier token scopes (`admin` / `readonly` / `project:<id>`) into fine-grained per-resource, read/write scopes (e.g., deploy-only, single-bucket read-only, single-queue enqueue).
   - Establish a multi-version WIT coexistence and backward-compatibility policy so existing Workers compiled against `ferropod:platform@0.2.0` continue running unmodified.
3. **Optional OpenTelemetry / OTLP Exporter**
   - Complement existing JSON and Prometheus metrics (`/_api/v1/metrics/prometheus`) with an opt-in OTLP Traces/Metrics exporter, disabled by default for zero overhead.
4. **Standardized Benchmark Suite & Public Performance Report**
   - Build a reproducible benchmarking harness and publish verified numbers covering:
     - HTTP Worker QPS and P50 / P99 latency
     - Wasm cold-start, warm-start latency, and per-instance memory footprint
     - KV store read/write performance from 100k to 10M keys
     - Turso SQL concurrent read/write throughput and transaction contention
     - Queue enqueue, dispatch, and durable persistence throughput
     - Search performance at 1M–10M documents and high-concurrency RSS curves
5. **Crash-Recovery & Chaos Testing (Release Gate)**
   - Add automated chaos tests that inject `SIGKILL`, cgroup OOM limits, and simulated power loss during heavy concurrent writes to DB, KV, Queue, Blob, and Search—verifying zero data corruption, automatic WAL recovery, queue lease reclamation, and zero orphaned temp files.
6. **Security Hardening & Supply-Chain Integrity**
   - Add `cargo-fuzz` targets for core protocol and input parsers (S3, RESP, HTTP, WIT).
   - Enforce `cargo-audit` / `cargo-deny` vulnerability and license gates in CI.
   - Publish signed release artifacts (Sigstore / Cosign) alongside SBOM manifests.

---

### Phase B — Standard Protocol Interoperability & Offsite Disaster Recovery

7. **S3-Compatible Object Storage Server API**
   - Expose a standard S3 API layer alongside `/_blob/*` (SigV4 authentication, `PutObject`, `GetObject`, `HeadObject`, `DeleteObject`, `ListObjectsV2`, Multipart uploads) so external Go, Python, and Rust services can use standard S3 SDKs directly.
8. **External S3 Backend Adapter for `ObjectStore`**
   - Add an opt-in external S3 / R2 / MinIO implementation of `ObjectStore` for large-scale capacity expansion while keeping local streaming Blob FS as the default.
9. **Offsite Incremental Backups**
   - Automatically encrypt and sync consistent snapshots and incremental changes to external S3 / R2 storage, with support for direct remote restore.
10. **Database Point-in-Time Recovery (PITR)** *(Progressive v0.2 / v0.3)*
    - Continuously archive WAL frames to enable second-level rollback to arbitrary historical timestamps, protecting against accidental drops or bad writes.
11. **Redis RESP Protocol Core Subset for KV**
    - Expose an optional dedicated TCP listener implementing a core RESP2 / RESP3 command subset (`GET`, `SET`, `DEL`, `INCR`, `EXPIRE`, `SCAN`, `AUTH`, etc.), disabled by default and enabled explicitly via configuration.

---

### Phase C — Stateful Compute, Native Real-Time & Queue Semantics

12. **Stateful Actors (Durable Objects-Style Execution)**
    - Expose a WIT-native Stateful Actor model with strict per-ID serial request execution, enabling strongly consistent stateful workloads such as game rooms, order state machines, inventory reservations, and live sessions.
13. **Actor In-Memory State & Idle Hibernation / Wake-Up**
    - Keep active Actors resident in memory for low-latency execution; automatically evict idle Wasm instances to reclaim RAM and transparently rehydrate state from durable storage on the next request or alarm.
14. **Per-Actor Atomic KV Transactions & Durable Alarms / Timers**
    - Provide each Actor with isolated, transactional persistent KV storage and durable `Alarm` timers to schedule future wake-ups.
15. **Native WebSocket Workers & Bidirectional Messaging**
    - Support native WebSocket upgrades in the Axum gateway and route connection lifecycle and bidirectional message frames to Wasm Workers or Stateful Actors via WIT callbacks.
16. **Host-Managed WebSocket Room / Tag Grouping & Fan-Out Broadcast**
    - Maintain lightweight WebSocket connection registries and Room/Tag indexes in the Rust host, allowing a single WIT hostcall to broadcast efficiently across groups.
17. **WebSocket Hibernation**
    - Keep idle TCP/WebSocket connections parked in the lightweight Rust host while releasing associated Wasm Worker/Actor instances, waking them on incoming frames or heartbeat events; reserve a cross-node `PubSub` trait boundary for future multi-node fan-out.
18. **Platform-Managed Transactional Outbox**
    - Provide an atomic Outbox helper linking project SQL DB transactions with Queue delivery to eliminate dual-write inconsistencies.
19. **Queue Consumer Groups**
    - Support multiple independent subscriber groups per queue/topic, each maintaining its own delivery state/offset without interfering with other groups.
20. **Queue Partition Ordering (`ordering_key`)**
    - Guarantee strict per-key FIFO ordering when `ordering_key` is specified (blocking subsequent messages for the same key until the active one is ACKed) while executing distinct keys concurrently.

---

### Phase D — Vector / Hybrid Search & AI-Native Evolution

21. **Pure-Rust HNSW / ANN Approximate Nearest Neighbor Index** *(Progressive v0.2 / v0.3)*
    - Address the current limitation in [src/storage/tantivy_search.rs](../src/storage/tantivy_search.rs) where vector queries rerank only the top `200..2000` Tantivy candidates, enabling accurate, scalable pure-vector and hybrid search across hundreds of thousands to millions of documents.
22. **Vector Quantization & `mmap` Disk-Backed Vector Index**
    - Support Int8 / Binary quantization and `mmap`-backed disk vector storage so large vector collections fit comfortably within low-memory VPS footprints.
23. **Filter-Aware Metadata Pre-Filtering for HNSW**
    - Integrate Tantivy inverted indexes / bitmaps directly into HNSW graph traversal to preserve recall and latency under multi-tenant or structured metadata filters.
24. **Auto-Embedding via Built-In AI Gateway**
    - Allow search indexes to bind an AI Gateway embedding model and source fields so embeddings are automatically generated on document upsert and text query.
25. **Reranker Support**
    - Provide built-in zero-cost Reciprocal Rank Fusion (RRF) alongside optional external Rerank API integration (via AI Gateway) for top-N cross-encoder reranking.
26. **Continued AI Gateway & MCP Server Expansion**
    - Continue advancing the OpenAI-compatible AI Gateway and native MCP Server alongside retrieval integrations such as auto-embedding and reranking.

---

## 3. v0.3+ Roadmap (Distributed + Data Scaling + BaaS)

- **Distributed Cluster & High Availability**
  - Multi-node Worker scheduling and load balancing
  - Independent control-plane and compute-node deployment modes (while retaining single-node All-in-One mode)
  - Automatic node registration and heartbeat health checks
  - Distributed Cron scheduling (lease/leader election to prevent duplicate execution)
  - Automatic node failover (traffic, queue leases, and scheduler takeover)
  - Cluster-wide rolling upgrades
  - Cross-node WebSocket message synchronization (built on the v0.2 `PubSub` trait)
- **Data & Protocol Scaling**
  - External PostgreSQL backend adapter for SQL databases
  - Database primary-replica replication and automatic failover
  - Optional Meilisearch-compatible search API adapter
- **BaaS Layer**
  - End-user authentication service (sign-up/sign-in, OAuth2 / OIDC, JWT)
  - Database Row-Level Security (RLS)
  - Auto-generated CRUD REST API for project databases
  - Real-time database change subscriptions (DB CDC)
  - Multi-platform client SDKs (Web / Flutter / React Native)

---

## 4. Explicit Non-Goals (Out of Scope)

To preserve architectural focus and keep the core platform lean, the following areas are explicitly out of scope:

- **JavaScript / TypeScript Ecosystem Compatibility**: No Cloudflare Workers Bindings shim (`env.KV` / `env.DB` / `env.R2`), no Hono / H3 / Nitro / Nuxt / Next.js adapters, no npm dependency bundling, no Web Standard API polyfills, and no JS hot-reload debugger—FerroPod is committed strictly to **Pure WIT contracts + standard Wasm Components**.
- **External NATS JetStream Queue Backend**: Focus remains on hardening and extending the embedded queue engine rather than introducing a NATS dependency.
- **gRPC Protocol Support**: Protocol surface remains focused on HTTP / REST / WebSocket / SSE / S3 / RESP / WIT.
