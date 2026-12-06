# FerroPod Multi-Version WIT Backward Compatibility Policy

> **Contract Source**: [`wit/platform.wit`](../wit/platform.wit) | **Enforcement Registry**: [`src/runtime/wasmtime/wit_compat.rs`](../src/runtime/wasmtime/wit_compat.rs)

---

## 1. Compatibility Guarantee

FerroPod is built around **Pure WIT contracts + standard Wasm Components**. Workers compiled against `ferropod:platform@0.2.0` are guaranteed to continue loading and executing unmodified across all `v0.2.x` host releases.

Specifically, the host guarantees:

1. **Zero Silent Breaking Changes on `0.2.x`**: No existing `ferropod:platform@0.2.0` interface, record, variant, enum, function signature, or world (`host-imports`, `queue-worker`, `scheduled-worker`, `worker`) will be removed or altered in a backward-incompatible way within the `0.2.x` release line.
2. **Additive Evolution via Multi-Version Coexistence**: New capabilities (e.g., Phase C Stateful Actors, WebSockets, Transactional Outbox) are introduced either as new interfaces or as new minor/major package versions (`ferropod:platform@0.2.1` or `@0.3.0`) coexisting alongside `0.2.0` in the Wasmtime `Linker` and `WitCompatibilityRegistry`.
3. **Fail-Fast Artifact Validation**: Every uploaded or loaded `.wasm` / `.wat` component is inspected against `WitCompatibilityRegistry` at compile/load time (`WasmtimeRuntime::compile_and_write_cwasm` and `WasmtimeRuntime::get_or_load_component`) before prelinking or caching. Incompatible or unversioned `ferropod:*` interfaces fail immediately with an explicit diagnostic listing supported versions.

---

## 2. Registered Baseline Interfaces (`ferropod:platform@0.2.0`)

### Host Imports (`world host-imports`)

| Interface | Version | Status | Canonical Functions |
| :--- | :--- | :--- | :--- |
| `ferropod:platform/log` | `0.2.0` | Active | `emit` |
| `ferropod:platform/kv` | `0.2.0` | Active | `get`, `get-entry`, `put`, `put-if-absent`, `incr`, `delete`, `list` |
| `ferropod:platform/db` | `0.2.0` | Active | `query`, `execute`, `execute-batch` |
| `ferropod:platform/queue` | `0.2.0` | Active | `enqueue` |
| `ferropod:platform/bucket` | `0.2.0` | Active | `get`, `get-object`, `head`, `put`, `delete`, `list`, `presign-url` |
| `ferropod:platform/env` | `0.2.0` | Active | `get`, `secret` |
| `ferropod:platform/search` | `0.2.0` | Active | `query`, `vector-query`, `upsert`, `delete` |
| `ferropod:platform/ai` | `0.2.0` | Active | `chat-completions`, `embeddings` |

### Guest Exports (`world queue-worker`, `world scheduled-worker`, `world worker`)

| Interface | Version | Status | Canonical Functions |
| :--- | :--- | :--- | :--- |
| `ferropod:platform/queue-consumer` | `0.2.0` | Active | `handle-batch` |
| `ferropod:platform/scheduled` | `0.2.0` | Active | `handle-cron` |

---

## 3. WASI Preview 2 (`wasi:*@0.2.x`) Compatibility

Workers targeting `wasm32-wasip2` may depend on WASI 0.2 interfaces in the `0.2.0` through `0.2.12` range (`wit/deps/*.wit`):

- `wasi:http/{types,outgoing-handler,incoming-handler}` (`0.2.0..=0.2.12`)
- `wasi:cli/{environment,exit,run,stdin,stdout,stderr,terminal-input,terminal-output,terminal-stdin,terminal-stdout,terminal-stderr}` (`0.2.0..=0.2.12`)
- `wasi:clocks/{monotonic-clock,wall-clock,timezone}` (`0.2.0..=0.2.12`)
- `wasi:filesystem/{types,preopens}` (`0.2.0..=0.2.12`)
- `wasi:io/{error,poll,streams}` (`0.2.0..=0.2.12`)
- `wasi:random/{random,insecure,insecure-seed}` (`0.2.0..=0.2.12`)
- `wasi:sockets/{network,instance-network,tcp,tcp-create-socket,udp,udp-create-socket,ip-name-lookup}` (`0.2.0..=0.2.12`)

---

## 4. Multi-Version Coexistence & Deprecation Lifecycle

1. **Coexistence Registration**: When a new WIT version (e.g., `0.2.1` or `0.3.0`) is added, both versions are registered simultaneously in `WitCompatibilityRegistry` and linked into `WasmtimeRuntime`'s `Linker<HostState>`. Existing `0.2.0` adapters remain active and translate into the shared `PlatformService` domain layer.
2. **Lifecycle States (`WitSupportStatus`)**:
   - `Active`: Fully supported, zero warnings.
   - `Deprecated { replacement, sunset_notice }`: Functional and backward-compatible; emits a structured host warning (`wit_warning`) during component validation and records the notice in `WitCompatibilityReport.warnings`.
   - `Unsupported { reason }`: Rejected at upload/load time with `FerroError::InvalidArgument` and an explicit list of supported versions.
3. **Deprecation Window**: Any `Active` `ferropod:platform` interface must remain `Active` or `Deprecated` across at least one full minor release cycle before transitioning to `Unsupported`.
4. **Startup & CI Contract Verification**: `WasmtimeRuntime::new` runs `WitCompatibilityRegistry::verify_wit_contract(EMBEDDED_PLATFORM_WIT)` to verify that `wit/platform.wit` retains all `ferropod:platform@0.2.0` interfaces, required functions, and world declarations.
