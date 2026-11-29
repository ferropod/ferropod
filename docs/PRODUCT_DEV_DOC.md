# ferropod 产品与开发文档

> **产品定位**：AI-Native 轻量级自托管 PaaS（Pure Rust 单二进制 + 单 `/data` 目录，零外部中间件依赖，支持 **512 MiB RAM** VPS 稳定运行并在大规格机器上自动扩展）。  
> **配套架构文档**：[ARCHITECTURE.md](ARCHITECTURE.md) ｜ **WIT 契约**：[../wit/platform.wit](../wit/platform.wit)

---

## 1. 产品概览与设计约束

| 维度 | 核心指标 / 约束 |
| :--- | :--- |
| **交付形态** | 单 Rust 二进制（`ferropod`）+ 单 `/data` 数据目录，内嵌零构建 6 语言 Web 面板 `/_panel`，支持 Linux glibc / Alpine musl（`systemd` & `OpenRC`）与 macOS |
| **内存预算与档位** | 空载 RSS ~30–60 MiB；默认 `--profile auto` 自动探测宿主机与 Linux cgroup v1/v2 内存及 CPU 核数（`<= 1 GiB` → `low-mem`，`< 8 GiB` → `standard`，`>= 8 GiB` → `high-perf`），动态缩放并发、用户库 LRU、Wasm 内存/宿主调用配额与搜索写入预算 |
| **存储原则** | 磁盘优先（Turso MVCC/WAL + 嵌入式纯 Rust **Tantivy 0.26** `mmap`/LZ4 + 内容寻址本地 Blob FS），内存仅保留有界队列、热路由表、可选内存临时缓存与 OS Page Cache |
| **架构模式** | **1 Core Service + 3 Thin Adapters**：所有业务逻辑、RBAC 鉴权、限流与审计收敛于 `PlatformService`，统一向 HTTP（`/_api/v1/*`、`/_panel`、`/_ai/v1/*`、`/_realtime/*`、`/_blob/*`）、MCP（`/_mcp`、`/mcp`、`ferropod mcp` stdio）与 WIT Host Bindings（`ferropod:platform@0.2.0`）暴露 |
| **演进能力** | 存储与运行时全部面向 `src/core/traits.rs` 抽象，单机引擎未来可无痛扩展为多节点 / 分布式后端 |

---

## 2. 系统分层与代码目录

```mermaid
flowchart TD
  Client["Browsers / APIs / Admin UI / AI Agents / MCP"] --> GW["Gateway (axum + tower-http + Native TLS/ACME + Bulkheads)"]
  GW --> Web["REST / Admin / AI / Realtime (/_api/v1, /_panel, /_ai/v1, /_realtime)"]
  GW --> Mcp["MCP Server (/_mcp, /mcp, stdio · 11 Tools)"]
  GW --> Blob["Native Blob API (/_blob)"]
  GW --> Static["Host Router (Proxy / Canary / Basic Auth / Static / Wasm Worker)"]
  Web --> Svc["PlatformService (Domain + RBAC + Audit + Rate Limits)"]
  Mcp --> Svc
  Blob --> Svc
  Static --> Svc
  Svc --> CoreDB["core.db (Turso MVCC 控制面元数据)"]
  Svc --> KvDB["kv.db (Turso MVCC 独立 KV 存储)"]
  Svc --> QueueDB["queue.db (Turso MVCC + Micro-Batch)"]
  Svc --> SearchFS["search/<id>/ + search.db (纯 Rust Tantivy 0.26 + 索引元数据)"]
  Svc --> UserDB["dbs/<id>.db (Per-Project Turso MVCC/WAL + FTS)"]
  Svc --> LogDB["logs/logs_YYYY_MM_DD.db (Daily Rotating)"]
  Svc --> BlobFS["blobs/<h0>/<h1>/<sha256> (64KiB Stream)"]
```

### 代码结构映射

| 路径 | 职责 |
| :--- | :--- |
| `src/main.rs` / `src/lib.rs` | CLI 入口（`serve` / `dev` / `init` / `deploy` / `mcp` / `token` / `snapshot` / `settings` / `update` / `install-systemd` / `install-openrc`）、Fail-Closed 主密钥引导与 `.pending_restore` 启动恢复 |
| `src/config.rs` | 配置与资源档位预设（`Auto` / `LowMem` / `Standard` / `HighPerf`）、cgroup 探测与 TLS 设置 |
| `src/deploy_cli.rs` | 声明式 `ferropod.toml` 脚手架（`ferropod init`）与全栈部署（`ferropod deploy`，含 SQL 迁移、HTTPS 强校验） |
| `src/core/` | 领域模型 `model/*`、抽象接口 `traits.rs`、域分离加解密/签名 `crypto.rs`、核心业务服务 `service/*` |
| `src/runtime/wasmtime/` | Wasmtime Component AOT `.cwasm` 编译/缓存、`ProxyPre` 预链接缓存、WIT v0.2 Host Bindings、DNS 固定出站 HTTP（SSRF/IMDS 防护）、Epoch 超时与资源限制 |
| `src/storage/` | Turso 事务重试 `tx.rs`、`core_store/*`、`kv_store.rs`、`queue_store.rs`、`search_store.rs`（`search.db` 索引元数据与启动迁移）+ `tantivy_search.rs`（纯 Rust Tantivy 0.26 引擎）、`user_db.rs`、`log_store.rs`、`blob_fs.rs` |
| `src/gateway/` | Axum 路由与 Gzip `router.rs`、静态站点/动态代理/灰度分流/Basic Auth、Blob API `blob_api.rs`、鉴权/限流/舱壁/面板域名守卫 `guard.rs`、原生 TLS/ACME 热重载 `tls.rs` |
| `src/dispatcher/` | 后台维护循环（KV TTL、Blob GC、队列消费与租约回收、Cron 调度、自动备份、日志过期清理）与优雅停机 |
| `src/update.rs` | 版本检查、Release 查询、Fail-Closed `SHA256SUMS.txt` 校验与优雅自更新重启 |
| `src/web/` | REST/AI/Realtime/Prometheus API `api/*`、11 工具 JSON-RPC 2.0 MCP `mcp.rs`、OpenAPI 3.1 与 `llms.txt` `openapi.rs`、零构建 6 语言前端 `assets/` |

---

## 3. 功能模块矩阵与实现状态

> 状态说明：**✅ 全栈可用**

| 模块 | 后台路由 | 后端状态 | 前端状态 | 项目隔离 | 说明 |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **概览与实时性能监控** | `#/overview` | ✅ | ✅ | ✅ | 真实 `/proc` 指标（RSS / 宿主机内存 / Load / FD / Uptime）、5s SVG 实时折线与 Prometheus `/_api/v1/metrics/prometheus` |
| **应用与路由 (Apps & Routes)** | `#/apps` (`#/runtime`) | ✅ | ✅ | ✅ | Wasmtime AOT `.cwasm` + `ProxyPre`、静态站点 + SPA 回退、动态路由反向代理、灰度分流、Basic Auth、单路由限流、健康检查发布与 5xx 自动回滚 |
| **Secrets 密钥** | 应用详情内 | ✅ | ✅ | ✅ | 域分离 `AES-256-GCM` 静态加密，按 `project_id` 强隔离 |
| **KV 存储** | `#/kv` | ✅ | ✅ | ✅ | 命名空间 CRUD + 永久键（无 TTL）与 TTL 键 + 内存临时模式 + 原子自增 |
| **消息队列** | `#/queues` | ✅ | ✅ | ✅ | 磁盘持久微批入队 + 内存临时队列模式 + 统计/巡检/DLQ 重放/清空 |
| **对象存储 (Blob)** | `#/blobs` | ✅ | ✅ | ✅ | 5 端点流式存储、文件夹浏览、前缀批量删除、游标分页、CORS `Origin` 匹配、`HMAC-SHA256` 预签名与非空桶删除 |
| **用户数据库 (Turso)** | `#/dbs` | ✅ | ✅ | ✅ | 独立物理文件、MVCC/WAL `journal_mode`、`cache_size_kb`、`PRAGMA foreign_keys`、SQL 控制台、WIT `db.execute-batch`、原生 DB FTS（`/_api/v1/dbs/{id}/fts`）与 `exclude_from_snapshot` |
| **全文与混合搜索 (Tantivy)** | `#/search` | ✅ | ✅ | ✅ | 独家基于纯 Rust **Tantivy 0.26**（`/data/search/<id>/` `mmap` + LZ4，`search.db` 仅存索引元数据），支持多语言 CJK+Latin 分词、BM25 + 向量余弦混合检索、模糊匹配、数值范围过滤、分面统计、排序、批量写入（`POST /_api/v1/search/{id}/docs/batch`）与 `exclude_from_snapshot` |
| **AI Gateway** | `#/ai` | ✅ | ✅ | ✅ | OpenAI 兼容 `/_ai/v1/*` + WIT `ferropod:platform/ai`，支持上游故障转移、响应缓存、限流与月度 Token 预算 |
| **Realtime SSE** | `#/ops` | ✅ | ✅ | ✅ | `/_realtime/{channel}/sse` 实时订阅与 `/_realtime/{channel}/publish` 推送 |
| **MCP 与 Agent 原生** | `/_mcp`, `/mcp` | ✅ | — | ✅ | OpenAPI 3.1（`/_api/v1/openapi.json`）、`/_api/v1/llms.txt` 与 11 工具 JSON-RPC 2.0 MCP（HTTP + `ferropod mcp` stdio） |
| **访问令牌 (Tokens)** | `#/tokens` | ✅ | ✅ | ✅ | 仅 `admin` 可管理；SHA-256 哈希存储，支持 `admin` / `readonly` / `project:<id>` |
| **日志中心** | `#/logs` | ✅ | ✅ | ✅ | 按天分库历史查询 + 实时 SSE 流式跟踪 |
| **运维（备份/Cron/告警）** | `#/ops` | ✅ | ✅ | ✅ | 手动/定时一致性快照备份、`.pending_restore` 安全恢复、支持 `timezone` 的 Cron 调度、HMAC 签名告警 Webhook（含 60s 冷却） |
| **平台设置与系统更新** | `#/settings`, `#/updates` | ✅ | ✅ | ✅ (`admin`) | 持久化平台配置（含 ACME 域名热重载、面板域名隔离、代理头信任）、Release 检查与 Fail-Closed SHA-256 自更新 |

---

## 4. 安全与多项目隔离 (RBAC)

- **三级 Token 作用域**：
  - `admin`：全平台读写权限，可管理全局资源、令牌、AI 提供商、告警 Webhook、平台设置、快照备份与系统更新。
  - `readonly`：全局只读权限，写操作与 Worker 在线调用（`invoke_project_http`）均被后端 Service 与前端 UI 禁止。
  - `project:<id>`：严格隔离在指定应用内——Apps、Routes、Secrets、KV、Queues、Buckets、Databases、Search、Logs（含 SSE 实时流）均按 `project_id` 过滤与鉴权。
- **主密钥与加密基元**：
  - `ferropod serve` 强制 Fail-Closed：拒绝弱占位密钥与 `< 16` 字节密钥；全新数据目录未配置 `FERROPOD_MASTER_KEY` 时自动生成 `0600` 权限的 256 位 `<data_dir>/master.key`；若已有 `core.db` 但缺失密钥（或为符号链接）则拒绝启动。
  - 基于 `FERROPOD_MASTER_KEY` 派生域分离的 `AES-256-GCM` 密钥（保留旧版只读解密回退）与 Blob `HMAC-SHA256` 预签名密钥。
  - API Token 仅存 `SHA-256` 摘要；控制面/AI/Realtime 路由在解析请求体前完成 Pre-Auth 鉴权，并叠加 IP/路由限流与认证失败锁定（30 次/分钟）。
- **网络与沙箱防护**：
  - `trust_proxy_headers` 默认 `false`（启用后自右向左校验 `X-Forwarded-For`）；`restrict_panel_to_domain` 启用后仅允许 `panel_domain` 与直连无代理头回环 `ConnectInfo` 访问控制面。
  - Wasmtime 拒绝直接上传预编译 `.cwasm`，`.wat` 限制 `1 MiB`，出站 `wasi:http` 采用 DNS 固定解析（防 DNS Rebinding / TOCTOU），默认阻断内网段、云元数据（含 IPv6 NAT64/IMDSv2/SIIT/6to4/Teredo）与 `--local-api-upstream`。

---

## 5. 前端架构规范（零构建 + 原生 HTML 组件化）

管理后台位于 `src/web/assets/`，通过 Rust `include_str!` 直接编译进二进制，**无需 Node.js / Vite / Webpack**，支持 6 种语言（`en`、`zh-CN`、`zh-TW`、`ja`、`ko`、`es`）。

- **原生 Web Components**：核心模块采用 **ES Modules + Custom Elements v1 + Shadow DOM + Constructable Stylesheets**（`perf_component.js`、`runtime_component.js`、`search_components.js`、`ai_component.js`、`ops_component.js`、`settings_component.js`、`update_component.js` 等按路由动态 `import()` 懒加载）。
- **视图拆分**：对象存储文件夹浏览器、数据库、KV、队列、搜索已拆分为独立视图模块（`view_blobs.js`、`view_dbs.js`、`view_kv.js`、`view_queues.js`、`view_search.js`）。
- **传输优化**：`CompressionLayer` 自动 Gzip 压缩 + 启动期计算静态资源 SHA-256 `ETag` 命中 `304 Not Modified`。

---

## 6. 核心 REST API 速查

| 分类 | 端点 | 说明 |
| :--- | :--- | :--- |
| **元信息与监控** | `GET /_healthz`、`GET /_api/v1/openapi.json`、`GET /_api/v1/llms.txt`、`GET /_api/v1/status`、`GET /_api/v1/metrics`、`GET /_api/v1/metrics/prometheus` | 健康检查、OpenAPI 3.1、`llms.txt`、状态、JSON 与 Prometheus 指标 |
| **系统与设置** | `GET/PATCH /_api/v1/settings`、`POST /_api/v1/settings/reset`、`GET /_api/v1/system/*`、`POST /_api/v1/system/update/apply` | 平台设置管理、DNS 诊断与 Fail-Closed 自更新 |
| **备份与告警** | `GET/POST /_api/v1/backups`、`GET/PATCH /_api/v1/backups/schedule`、`POST /_api/v1/backups/{name}/restore`、`GET/POST /_api/v1/alerts/webhooks` | 手动/定时快照备份、`.pending_restore` 恢复与告警 Webhook |
| **应用与路由** | `GET/POST /_api/v1/apps`（兼容 `/projects`、`/runtimes`）、`PUT .../artifacts/{*path}`、`POST .../invoke`、`POST .../promote` / `rollback`、`GET/POST/PATCH/DELETE /_api/v1/routes` | 应用部署、AOT 编译、Worker 调用、健康发布/回滚与动态路由 |
| **Secrets & Tokens** | `GET/POST/DELETE /_api/v1/apps/{id}/secrets`、`GET/POST/DELETE /_api/v1/tokens` | 加密密钥与 RBAC 令牌管理 |
| **KV & Queue & Cron** | `/_api/v1/kv/*`、`/_api/v1/queues/*`、`/_api/v1/crons/*` | KV 永久/TTL/临时读写、持久化与临时队列、支持时区的 Cron |
| **对象存储** | `/_api/v1/buckets/*`（含 `/browse`、`/prefix`、`/presign`）、`/_blob/{bucket}/{*key}` | 存储桶管理、文件夹浏览、前缀删除与 5 端点流式读写 |
| **用户数据库** | `/_api/v1/dbs/*`（含 `/schema`、`/query`、`/execute`、`/fts/*`） | 项目隔离 Turso SQL、大库调优参数与原生 FTS 索引 |
| **全文与混合搜索** | `GET/POST /_api/v1/search`、`PATCH/DELETE /_api/v1/search/{id}`、`POST .../commit`、`GET/POST .../docs`、`POST .../docs/batch`、`DELETE .../docs/{doc_id}`、`POST .../query` | 纯 Rust Tantivy 0.26 索引管理、单条/批量写入与 BM25+向量混合检索 |
| **AI & Realtime & MCP** | `/_api/v1/ai/*`、`/_ai/v1/*`、`/_realtime/{channel}/sse` & `/publish`、`POST /_mcp` & `/mcp` | AI Gateway、SSE 实时频道与 11 工具 MCP Server |
| **日志中心** | `GET /_api/v1/logs`、`GET /_api/v1/logs/stream` | 按天历史查询与 SSE 实时日志流 |

---

## 7. 全文搜索后端实现（纯 Rust Tantivy 0.26）

平台 Search 服务已移除历史 `turso` 表扫描搜索引擎，**统一由嵌入式纯 Rust Tantivy 0.26（`mmap` + LZ4 压缩）提供**：

1. **物理布局与元数据分离**：
   - `search.db` 仅保留索引注册元数据表（`search_indexes`），默认且唯一支持的 `engine` 为 `"tantivy"`（显式传入 `"turso"` 或其他值返回 `400 Bad Request`）。
   - 倒排索引与文档落盘至 `<data_dir>/search/<index_id>/`（`MmapDirectory`），启动时若检测到旧版 `search_docs` 表将自动迁移至 Tantivy 并清理旧表。
2. **检索能力**：
   - 内置 `MultilingualTokenizer`（CJK 单字+双字切分 + 拉丁词元/可选词干），无需外部词典文件。
   - 支持 BM25 全文检索、余弦向量混合排序（`vector` + `alpha`）、Levenshtein 模糊匹配、数值范围过滤（`range_filters`）、分面统计（`facets`）、字段/时间排序、分页（`offset`/`limit`）与批量写入（`POST /_api/v1/search/{id}/docs/batch`）。
3. **资源控制与大机扩展**：
   - `IndexWriter` 写入预算按档位默认配置（`low-mem` `15 MiB`、`standard` `32 MiB`、`high-perf` `128 MiB`，并支持按索引自定义 `writer_budget_mb`），并发信号量按档位动态缩放。
   - 支持 `exclude_from_snapshot` 跳过可重建的大型索引目录，避免快照膨胀。
   - 用户数据库仍独立支持 Turso 原生 FTS（`/_api/v1/dbs/{id}/fts`），两者各司其职。

---

## 8. 开发、测试与运行指南

```bash
# 1. 本地开发模式（自动初始化 .ferropod-dev 与 master.key 并打印管理员令牌）
cargo run -- dev --bind 0.0.0.0:18080

# 2. 运行全部单元测试与集成测试
cargo test --all-targets

# 3. 生产构建（默认 --profile auto 按 cgroup/宿主机内存自动选择 low-mem / standard / high-perf）
cargo build --release
./target/release/ferropod serve --data-dir /var/lib/ferropod --bind 0.0.0.0:8080

# 4. 签发令牌、声明式部署与一致性快照
./target/release/ferropod token create --name admin --scope admin
./target/release/ferropod deploy --config ./ferropod.toml --url https://panel.example.com --token "$FERROPOD_TOKEN"
./target/release/ferropod snapshot --out /var/lib/ferropod/backups/manual
```

---

## 9. 里程碑演进状态

- [x] **M1（已完成）**：Turso MVCC + Blob FS 存储底座、5 端点 Blob API、静态站点与 SPA 回退、按天日志、维护循环与优雅停机、零构建 `/_panel`、REST API、CLI。
- [x] **M2（已完成）**：Wasmtime AOT `.cwasm` + `ProxyPre` 运行时、服务端编译、`ferropod:platform@0.2.0` WIT 强类型 Host Bindings、DNS 固定 `wasi:http/outgoing-handler`、队列消费与 Cron 定时调度。
- [x] **M3（已完成）**：OpenAPI 3.1（`/_api/v1/openapi.json`）、`/_api/v1/llms.txt` 与 11 工具 JSON-RPC 2.0 MCP Server（`/_mcp`、`/mcp` 及 `ferropod mcp` stdio）。
- [x] **M4（已完成）**：AI Gateway（`/_ai/v1/*`）、纯 Rust Tantivy 0.26 混合检索 & 用户库 FTS、Realtime SSE、动态路由代理/灰度/Basic Auth/限流、健康发布与 5xx 自动回滚、HMAC 告警 Webhook、定时备份与 `.pending_restore`、Prometheus 指标、声明式 `ferropod.toml`（`init`/`deploy`）、`ferropod settings`、`--profile high-perf` & Turso 大库调优、Alpine musl / OpenRC 交付与 6 语言 `/_panel`。
- [ ] **v2 探索（未来）**：基于 `core::traits` 的可选多节点 / 分布式后端（Turso Embedded Replicas、分布式队列/KV、S3 兼容对象存储）。
