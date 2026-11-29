<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/banner-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="assets/banner-light.svg" />
    <img alt="ferropod — AI-Native PaaS in Pure Rust" src="assets/banner-dark.svg" width="100%" />
  </picture>
</p>

# ferropod

[![CI](https://github.com/ferropod/ferropod/actions/workflows/ci.yml/badge.svg)](https://github.com/ferropod/ferropod/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/ferropod/ferropod?include_prereleases&label=Release)](https://github.com/ferropod/ferropod/releases)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-orange.svg)](LICENSE)
[![Homepage](https://img.shields.io/badge/Homepage-ferropod.github.io-1f2937.svg)](https://ferropod.github.io)

**AI-Native lightweight self-hosted PaaS in Pure Rust.**  
Single binary + single `/data` directory. Designed to run comfortably even on a **512 MiB RAM** VPS, with automatic cgroup/RAM-aware resource sizing (`--profile auto`).

- **Apps, Wasm Workers & Smart Gateway**: Deploy Wasm Component Workers on Wasmtime (AOT `.cwasm` + pre-linked `ProxyPre` cache), serve static assets with SPA fallback, or combine both in one app. Routes support dynamic per-route reverse proxying, deterministic canary traffic splitting, HTTP Basic Auth, per-route rate limiting, health-check promotion, and automatic 5xx rollback.
- **Turso Databases (MVCC/WAL) & Pure-Rust Tantivy Search**: Isolated Turso databases (`core.db`, `kv.db`, `queue.db`, per-project `dbs/<id>.db` with configurable `journal_mode`, `cache_size_kb`, `PRAGMA foreign_keys`, native FTS, and WIT `db.execute-batch`, plus daily `logs/*.db`) paired with embedded **Tantivy 0.26** (`mmap` + LZ4, multilingual CJK+Latin tokenizer, BM25 + vector cosine hybrid search under `/data/search/` with metadata in `search.db`).
- **Native Streaming Object Storage**: 5-endpoint HTTP Blob API (`PUT`/`GET`/`HEAD`/`DELETE`/`LIST`) with `HMAC-SHA256` presigned URLs, folder browsing, prefix deletion, cursor pagination, CORS `Origin` matching, content-addressed storage in `/data/blobs`, and async GC.
- **Persistent & Ephemeral KV, Queue, Cron & Realtime**: KV supports both permanent keys (no TTL) and TTL keys plus ephemeral in-memory mode; Queues provide durable micro-batch ingestion, backpressure (`429`), lease recovery, DLQ replay, and ephemeral mode; Cron supports `timezone`; Realtime delivers SSE pub/sub channels at `/_realtime/{channel}/sse`.
- **Built-in AI Gateway & Native MCP Server**: OpenAI-compatible AI Gateway (`/_ai/v1/*`) with upstream failover, caching, rate limits, and monthly token budgets; OpenAPI 3.1 (`/_api/v1/openapi.json`), `/_api/v1/llms.txt`, and an 11-tool JSON-RPC 2.0 MCP server at `/_mcp` & `/mcp` plus `ferropod mcp` stdio mode.
- **Zero-Build 6-Locale Admin UI & Ops**: Manage apps, deployments, routes, Object Storage folders, databases, AI providers, alerts, automated backups, and live SSE logs at `/_panel` (`en`, `zh-CN`, `zh-TW`, `ja`, `ko`, `es`), with JSON & Prometheus metrics (`/_api/v1/metrics` and `/_api/v1/metrics/prometheus`) and signed webhook alerts with cooldowns.

## One-Click Install & Update

Prebuilt binaries for Linux glibc (`x86_64`, `aarch64`), Linux musl / Alpine Linux (`x86_64`, `aarch64`), and macOS (`arm64`, `x86_64`) are published on [GitHub Releases](https://github.com/ferropod/ferropod/releases). The installer is pure POSIX `sh`, auto-detects `musl` vs `glibc` as well as `systemd` vs `OpenRC`, and self-updates are **fail-closed** against `SHA256SUMS.txt` verification.

```bash
# One-click install (Linux systemd / Alpine OpenRC + auto master key + initial admin token, or macOS binary)
curl -fsSL https://raw.githubusercontent.com/ferropod/ferropod/main/scripts/install.sh | sudo sh

# Alpine Linux (as root, works with built-in BusyBox wget + ash)
wget -qO- https://raw.githubusercontent.com/ferropod/ferropod/main/scripts/install.sh | sh

# Install with built-in Let's Encrypt HTTPS on 80/443
curl -fsSL https://raw.githubusercontent.com/ferropod/ferropod/main/scripts/install.sh | sudo sh -s -- \
  --bind 0.0.0.0:80 \
  --https-bind 0.0.0.0:443 \
  --domain panel.example.com \
  --email ops@example.com \
  --redirect-https

# One-click update via script
curl -fsSL https://raw.githubusercontent.com/ferropod/ferropod/main/scripts/install.sh | sudo sh -s -- --update

# Or self-update directly via CLI (supports --check, --version vX.Y.Z, --force, --no-restart)
ferropod update --check
sudo ferropod update

# Uninstall (keeps /var/lib/ferropod unless --purge is passed)
curl -fsSL https://raw.githubusercontent.com/ferropod/ferropod/main/scripts/install.sh | sudo sh -s -- --uninstall
```

You can also check for updates, browse GitHub Releases, and trigger **one-click self-update & graceful restart** directly from the Admin Console at `/_panel` → **Updates** (`/_panel#/updates`).

## Quickstart (Build from Source)

```bash
# Build
cargo build --release

# Start server (default --profile auto detects cgroup/host RAM: <=1 GiB -> low-mem, <8 GiB -> standard, >=8 GiB -> high-perf)
ferropod serve --data-dir ./data --bind 127.0.0.1:8080

# Explicitly force low-mem, standard, or high-perf profile
ferropod serve --profile low-mem --data-dir ./data --bind 127.0.0.1:8080

# Start on 80/443 with automatic Let's Encrypt HTTPS (no Caddy/Nginx required)
ferropod serve \
  --bind 0.0.0.0:80 \
  --https-bind 0.0.0.0:443 \
  --acme-domain panel.example.com \
  --acme-domain app.example.com \
  --acme-email ops@example.com \
  --http-redirect-https \
  --data-dir ./data

# Or use custom ports + manual PEM certificate/key
ferropod serve \
  --bind 0.0.0.0:8080 \
  --https-bind 0.0.0.0:8443 \
  --tls-cert /etc/ssl/fullchain.pem \
  --tls-key /etc/ssl/privkey.pem \
  --http-redirect-https \
  --data-dir ./data

# Local dev environment (./.ferropod-dev; auto-creates a dev admin token and allows private outbound)
ferropod dev

# Mint an API / MCP token (scopes: admin, project:<id>, readonly)
ferropod token create --name admin --scope admin

# Scaffold and declaratively deploy a project from ferropod.toml (templates: static, rust, ts)
ferropod init --dir ./my-app --name my-app --template static
ferropod deploy --config ./my-app/ferropod.toml --url https://panel.example.com --token "$FERROPOD_TOKEN"

# Start an MCP JSON-RPC 2.0 server over stdio
ferropod mcp --data-dir ./data --scope admin

# Inspect or reset persisted platform settings in core.db
ferropod settings show --data-dir ./data
ferropod settings reset --section runtime --data-dir ./data

# Export a consistent database snapshot for off-site backup (rclone/restic)
ferropod snapshot --out ./data/backups/manual

# Print a systemd unit file (automatically adds CAP_NET_BIND_SERVICE for ports < 1024)
ferropod install-systemd --data-dir /var/lib/ferropod --bind 0.0.0.0:80 --https-bind 0.0.0.0:443 --acme-domain panel.example.com --http-redirect-https

# Print an OpenRC init script for Alpine Linux (/etc/init.d/ferropod)
ferropod install-openrc --data-dir /var/lib/ferropod --bind 0.0.0.0:80 --https-bind 0.0.0.0:443 --acme-domain panel.example.com --http-redirect-https
```

## Deploy an App

### Option A: Declarative Deploy with `ferropod.toml`

Run `ferropod init --name my-app --template static` (or `rust` / `ts`) to scaffold `ferropod.toml`, static assets, and SQL migrations, then run:

```bash
ferropod deploy --config ferropod.toml --url https://panel.example.com --token "$FERROPOD_TOKEN" --env prod
```

`ferropod deploy` idempotently provisions bindings (KV, DB, Bucket, Queue, Search, Secrets, AI Providers), runs ordered SQL migrations, syncs changed static assets, uploads content-versioned Wasm Workers, binds routes (including proxy, Basic Auth, rate limits, and canary weights), syncs crons, and supports `--dry-run`. Remote non-loopback targets require `https://` by default (override only for trusted internal testing with `FERROPOD_ALLOW_INSECURE_HTTP=1`).

### Option B: Zero-Build Admin Console (`/_panel`)

1. Open `/_panel` and sign in with an admin token. Choose **Apps → New App**.
2. Open the app and choose **New Deployment**. For a static site, upload files into a bucket using the **Object Storage** folder browser and select it under **Assets Bucket** (with optional **Assets Prefix** such as `dist/`). For a Worker, upload a Wasm component (`.wasm` up to `max_blob_upload_bytes` — 64 MiB on `low-mem`, 256 MiB on `standard`, 1 GiB on `high-perf`; `.wat` text source capped at 1 MiB). A deployment can include both.
3. Deploy directly to **Production** or **Preview** (and promote with health-check verification). Both promoted and direct production deploys are monitored by the rolling 5xx health window for automatic rollback. Under **Routes → Add Route**, bind a hostname to the app and optionally configure reverse proxy forwarding, canary split, HTTP Basic Auth, or per-route RPM limits.

### Forward API Paths to an HTTP Backend

You can forward a path prefix on a routed site to an HTTP backend in two ways:

1. **Dynamic per-route reverse proxy (recommended)**: Set `proxy_prefix` and `proxy_upstream` directly on a route in `/_panel` → **Routes**, via `PATCH /_api/v1/routes/{host}`, or in `ferropod.toml`.
2. **Process-level local API proxy**: Configure one boot-time forwarding rule with startup flags or environment variables:

```bash
ferropod serve --bind 127.0.0.1:8080 \
  --local-api-host 127.0.0.1 \
  --local-api-prefix /backend \
  --local-api-upstream 127.0.0.1:3000
```

| Flag | Environment variable | Value |
| --- | --- | --- |
| `--local-api-host` | `FERROPOD_LOCAL_API_HOST` | Hostname from **Routes**, without a port |
| `--local-api-prefix` | `FERROPOD_LOCAL_API_PREFIX` | Path prefix, defaults to `/api` (cannot shadow reserved `/_*` or `/mcp` routes) |
| `--local-api-upstream` | `FERROPOD_LOCAL_API_UPSTREAM` | HTTP backend IP address and port |

The gateway forwards matching prefixes before SPA fallback, preserving the full path and query string. For Worker isolation, outbound `wasi:http` requests from Wasm Workers block private/loopback/local-network IPs, cloud metadata endpoints (including IPv6 NAT64/IMDSv2), and `--local-api-upstream` by default; pass `--wasm-allow-private-outbound` (or `FERROPOD_WASM_ALLOW_PRIVATE_OUTBOUND=true`) if Workers intentionally call private-network hosts.

## AI Gateway, Hybrid Search, Realtime & MCP

- **AI Gateway (`/_ai/v1/*`)**: OpenAI-compatible `/_ai/v1/models`, `/_ai/v1/chat/completions`, and `/_ai/v1/embeddings` (also exposed to Workers via WIT `ferropod:platform/ai`) with encrypted upstream API keys, automatic fallback providers, response caching, per-provider rate limiting, and monthly token budgets.
- **Pure-Rust Tantivy Search & User DB FTS**: Dedicated search indexes powered exclusively by embedded **Tantivy 0.26** (`<data_dir>/search/<id>/` `mmap` + LZ4 inverted indexes, with index registry metadata in `search.db`), supporting multilingual CJK+Latin tokenization, BM25 + vector cosine hybrid search, fuzzy matching, numeric `range_filters`, facets, field sorting, `offset`, batch upserts (`POST /_api/v1/search/{id}/docs/batch`), per-index `writer_budget_mb`, and `exclude_from_snapshot` via `/_api/v1/search/*` and WIT `ferropod:platform/search` — alongside native User DB FTS (`/_api/v1/dbs/{id}/fts`), configurable `journal_mode` (`mvcc` / `wal`), `cache_size_kb`, `exclude_from_snapshot`, and WIT `db.execute-batch` on per-project Turso databases.
- **Realtime SSE (`/_realtime/{channel}/sse`)**: Authenticated Server-Sent Events pub/sub streams and publish endpoints (`POST /_realtime/{channel}/publish`) with bounded subscriber/channel limits.
- **Agent & MCP Native**: Machine-readable OpenAPI 3.1 schema at `/_api/v1/openapi.json`, concise agent guide at `/_api/v1/llms.txt`, and an 11-tool JSON-RPC 2.0 MCP server at `POST /_mcp` & `POST /mcp` (or local `ferropod mcp` stdio) covering `platform_overview`, `deploy_stack`, `promote_or_rollback`, `invoke_worker`, `inspect_schema`, `query_db`, `diagnose_logs`, `manage_kv`, `manage_queue`, `search_query`, and `manage_ai`.

## Security Model & Defaults

- **Fail-Closed Master Key**: `ferropod serve` rejects weak placeholders or keys shorter than 16 bytes. On a fresh data directory with `FERROPOD_MASTER_KEY` unset, Ferropod auto-generates a 256-bit random key at `<data_dir>/master.key` (`0600`). If `core.db` or `.pending_restore` already exists without a key (or `master.key` is a symlink), startup fails closed.
- **Domain-Separated Subkeys**: Derives separate 32-byte keys from `FERROPOD_MASTER_KEY` for `AES-256-GCM` secret encryption (with read-only legacy decryption fallback) and Blob `HMAC-SHA256` presigned URLs.
- **Strict RBAC & Pre-Auth Guards**: Tokens are stored only as `SHA-256` hashes with `admin`, `project:<id>`, or `readonly` scopes (`readonly` cannot invoke Workers or mutate state). Pre-auth middleware rejects unauthenticated requests (`401`) before body extractors run, paired with request body limits, control-plane/data-plane concurrency bulkheads, sliding-window rate limits, and auth-failure lockout (`30` failures/min/IP).
- **Proxy & Panel Isolation**: `trust_proxy_headers` defaults to `false` (enable only behind trusted reverse proxies; `X-Forwarded-For` is walked right-to-left with strict IP validation). Enabling `restrict_panel_to_domain` restricts `/_panel`, `/_api/v1/*`, `/_mcp`, and `/mcp` to `panel_domain`, allowing local recovery only over direct unproxied loopback TCP connections (`ConnectInfo`).
- **Hardened Wasmtime Sandbox**: Server-side AOT `.cwasm` compilation (precompiled uploads rejected), `1 MiB` `.wat` cap, `StoreLimits`, `epoch_interruption`, `AbortOnDrop` timeout cancellation, profile-scaled hostcall (`500`/`1,000`/`2,000`) and outbound HTTP (`50`) budgets, and DNS-pinned HTTPS/HTTP outbound requests that block private ranges, cloud metadata, and IPv6 NAT64/SIIT/6to4/Teredo bypasses.
- **Safe Backups & Updates**: Staged snapshot restores (`.pending_restore`) reject symlinks and are applied atomically on startup; `ferropod update` fails closed on missing or mismatched `SHA256SUMS.txt`.

## Docker Deployment

Single-container deployment with native HTTP/HTTPS ports:

```bash
# Optional: set an explicit master key (otherwise a 0600 /data/master.key is auto-generated on first boot)
export FERROPOD_MASTER_KEY="$(openssl rand -hex 32)"
docker compose up -d --build
```

- **Dockerfile**: Creates a dedicated `ferropod` user/group (`uid/gid 10001`) owning `/data` (run with `--user ferropod` on unprivileged ports, or keep the default user when binding ports `80`/`443`), sets `ENV` defaults (`FERROPOD_DOCKER=1`, `FERROPOD_PROFILE=auto`, `FERROPOD_BIND=0.0.0.0:8080`, `FERROPOD_DATA_DIR=/data`), uses `ENTRYPOINT ["ferropod"]` + `CMD ["serve"]`, and defines a built-in `HEALTHCHECK` against `/_healthz`. An Alpine Linux musl image is also provided in [Dockerfile.alpine](Dockerfile.alpine) (published as `:alpine` / `:<version>-alpine` on GHCR).
- **Docker Compose**: Hardened with `security_opt: [no-new-privileges:true]`, passes `FERROPOD_MASTER_KEY: ${FERROPOD_MASTER_KEY:-}`, exposes HTTP (`80`, configurable via `FERROPOD_HTTP_PORT` / `FERROPOD_BIND`) and HTTPS (`443`, configurable via `FERROPOD_HTTPS_PORT` / `FERROPOD_HTTPS_BIND`), and persists all state in `./data:/data`.
- **Built-in HTTPS**: Configure `FERROPOD_ACME_DOMAINS` + `FERROPOD_ACME_EMAIL` for automatic Let's Encrypt (TLS-ALPN-01, cached under `/data/certs`, automatically including active project route domains), or set `FERROPOD_TLS_CERT` + `FERROPOD_TLS_KEY` for manual PEM certificates. You can also place `ferropod` behind Cloudflare Tunnel / Proxy or an existing reverse proxy (enable `trust_proxy_headers` in Platform Settings only when behind a trusted proxy).
- Note: Docker's default seccomp profile blocks `io_uring` syscalls on some hosts; Turso automatically falls back to standard async file I/O when `io_uring` is restricted.

## Documentation & Contracts

- Homepage & Full Documentation: [ferropod.github.io](https://ferropod.github.io)
- Architecture Specification: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- WIT Host Binding Contract (`ferropod:platform@0.2.0`): [wit/platform.wit](wit/platform.wit)

## Roadmap

- **M1 (Shipped)**: Storage foundation (`turso` MVCC + Blob FS), native 5-endpoint Blob API, static site routing + SPA fallback, daily logs, maintenance & graceful shutdown, zero-build `/_panel`, REST API (`/_api/v1`), CLI.
- **M2 (Shipped)**: Wasmtime AOT `.cwasm` runtime, server-side Wasm compilation, pre-linked `ProxyPre` cache, strongly typed WIT host bindings (`ferropod:platform@0.2.0`), DNS-pinned `wasi:http/outgoing-handler`, Queue/Cron worker dispatch, and HTTP API forwarding.
- **M3 (Shipped)**: OpenAPI 3.1 (`/_api/v1/openapi.json`), `/_api/v1/llms.txt`, and 11-tool JSON-RPC 2.0 MCP server at `/_mcp` & `/mcp` + `ferropod mcp` stdio mode.
- **M4 (Shipped)**: Built-in AI Gateway (`/_ai/v1/*`), pure-Rust Tantivy 0.26 BM25 + vector Hybrid Search & User DB FTS, Realtime SSE (`/_realtime/{ch}/sse`), dynamic per-route proxy / canary / Basic Auth / rate limiting, health-check promotion & automatic 5xx rollback, webhook alerts with cooldowns, automated backups + staged `.pending_restore`, Prometheus metrics (`/_api/v1/metrics/prometheus`), declarative `ferropod init` / `ferropod deploy` (`ferropod.toml` + SQL migrations), `ferropod settings show|reset`, `--profile high-perf` & Turso large-DB tuning, Alpine musl / OpenRC packaging, and 6-locale `/_panel` Admin UI with Object Storage folder browser.
- **Next (v2 Exploration)**: Optional multi-node / distributed backend implementations behind `core::traits` (e.g., Turso Embedded Replicas, distributed queue/KV, S3-compatible object store).

## Deploy from a Git CI Pipeline

For full-stack declarative CI/CD (assets, SQL migrations, worker, routes, crons, bindings), run `ferropod deploy --config ferropod.toml` with `FERROPOD_URL` and `FERROPOD_TOKEN`.

For lightweight Worker-only pipelines that don't install the `ferropod` CLI, you can use `scripts/deploy-wasm.py` (Python 3 + `FERROPOD_TOKEN`). It uploads a built `.wasm` or `.wat` component (`.wat` up to 1 MiB) with a unique name and creates a deployment while retaining the app's current bindings, environment, static assets, and cron declarations. It deploys to preview by default; pass `--target prod` to activate in production or `--target ready` to stage a release.

Create a token scoped to the app (`project:<id>`) in `/_panel` and store it as a masked CI secret. Remote Ferropod URLs must use HTTPS (plaintext HTTP is accepted only for localhost testing).

```yaml
name: Build and deploy
on:
  push:
    branches: [main]
  workflow_dispatch:
permissions:
  contents: read
concurrency:
  group: ferropod-preview
  cancel-in-progress: false
jobs:
  deploy:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
        with:
          targets: wasm32-wasip2
      - run: cargo build --release --target wasm32-wasip2
      - name: Deploy preview
        env:
          FERROPOD_TOKEN: ${{ secrets.FERROPOD_TOKEN }}
        run: >-
          python3 scripts/deploy-wasm.py
          --url '${{ vars.FERROPOD_URL }}'
          --app '${{ vars.FERROPOD_APP }}'
          --file target/wasm32-wasip2/release/worker.wasm
          --target preview
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
