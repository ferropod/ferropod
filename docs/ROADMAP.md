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
    - Pure vector and hybrid queries can retrieve candidates from [per-segment HNSW graphs](../src/storage/vector_search.rs). Hybrid queries also retrieve BM25 candidates and apply the existing text, facet, and range constraints.
    - Graphs build lazily from committed Tantivy segments within a shared memory estimate derived from the search writer budget. Deeper pages within the existing 2,000-result window and selective matches can use exact scoring.
    - Recall, latency, and RSS at the target scale of hundreds of thousands to millions of documents still need benchmarking.
22. **Vector Quantization & `mmap` Disk-Backed Vector Index**
    - Segment vectors are cached on disk and mapped on demand. Set `ferropod serve --search-vector-quantization` or `FERROPOD_SEARCH_VECTOR_QUANTIZATION` to `int8` (default), `binary`, or `float32`. Binary stores one sign bit per dimension and trades recall for the smallest payload. Final scores use the source vectors.
    - The cache is derived from Tantivy, reused across restarts, and rebuilt after a codec change or detected damage. Backups keep the authoritative Tantivy files. Segments that exceed the HNSW memory budget stream mapped vectors with a bounded candidate heap.
    - Low-memory RSS, throughput, and recall at the target dataset sizes still need benchmarking.
23. **Filter-Aware Metadata Pre-Filtering for HNSW**
    - Materialize the Tantivy text, facet, and numeric range intersection as a segment-local bitmap of live documents. HNSW checks eligibility during traversal and can use rejected nodes as routing links without admitting them into the result beam. Mapped flat scans apply the same bitmap before distance calculations.
    - Score matching Tantivy documents exactly for narrow filters. Small segments, and graphs that underfill their candidate window, scan the eligible mapped vectors before exact reranking. Hybrid ranking and the existing pagination window keep the same response contract.
    - Measure recall and latency under representative tenant sizes and filter selectivities.
24. **Auto-Embedding via Built-In AI Gateway**
    - Configure `retrieval.embedding` on a search index with a provider name or ID, model, and ordered top-level text fields. Upserts fill missing vectors in bounded batches. Explicit vectors take precedence, and text queries can generate a query vector. To regenerate stored vectors after a model change, remove the old `embedding` values before re-upserting the documents.
25. **Reranker Support**
    - Use `ranking: "rrf"` to fuse independent BM25 and vector candidates locally. Both lanes apply metadata filters. Automatically embedded text queries use RRF by default unless a blend weight or ranking is supplied. RRF reports the size of the fused candidate pool, with up to 200 candidates from each lane.
    - Configure `retrieval.reranker` with a provider, model, source fields, and bounded `top_n` candidate window. A configured Cohere-compatible reranker is used by default for unsorted text queries unless a ranking is supplied or `alpha` is zero. Clients can request it explicitly with `ranking: "rerank"`. Pages and totals for reranking are scoped to that candidate window.
26. **Continued AI Gateway & MCP Server Expansion**
    - Expose `POST /_ai/v1/rerank` through the same provider, cache, limits, and authorization path as embeddings. MCP can configure index retrieval, run ranked and filtered queries, upsert batches, and call Gateway embeddings or reranking directly.
    - Existing WIT search bindings inherit index-level retrieval configuration through the shared search service. Configure outbound fields and providers explicitly. Gateway calls require AI invoke permission. For a local keyword-only query, set `ranking: "weighted"` and `auto_embed: false`.

Example index configuration for `POST /_api/v1/search` or `PATCH /_api/v1/search/{id}`:

```json
{
  "retrieval": {
    "embedding": {
      "provider": "embedding-provider",
      "model": "embedding-model",
      "fields": ["title", "body"]
    },
    "reranker": {
      "provider": "rerank-provider",
      "model": "rerank-model",
      "fields": ["title", "body"],
      "top_n": 50
    }
  }
}
```

For creation, also provide `name`. On update, the `retrieval` object replaces the current retrieval configuration. Use `{"retrieval": {}}` to clear both bindings. Only configured source text is sent in document requests. Source fields support text and arrays of text. An explicit `sort` disables automatic embedding and reranking.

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
