# FerroPod Security Policy & Supply-Chain Integrity

## 1. Security Posture

FerroPod is built in Pure Rust with defense-in-depth across network ingress, authentication, cryptography, and WebAssembly sandboxing:

- **Pure-Rust TLS Stack**: HTTPS termination and outbound HTTP/TLS use `rustls` with `ring` (`Cargo.toml`). Native OpenSSL (`openssl`, `openssl-sys`, `native-tls`) is explicitly banned in [`deny.toml`](../deny.toml).
- **Cryptographic Isolation ([`src/core/crypto.rs`](../src/core/crypto.rs))**:
  - Distinct SHA-256 domain-separated subkeys are derived from `FERROPOD_MASTER_KEY` for AES-256-GCM secret envelope encryption (`ferropod:aes-gcm:v1:`) and Blob presign HMAC-SHA256 (`ferropod:blob-hmac:v1:`).
  - API bearer tokens (`fp_<hex>`) are stored strictly as SHA-256 hex digests, never in plaintext.
  - Presigned Blob URLs are verified in constant time with explicit expiry enforcement.
  - Route HTTP Basic Auth passwords use salted, iterated HMAC-SHA256 (`v2:`) with constant-time username/digest comparison ([`src/gateway/guard.rs`](../src/gateway/guard.rs)).
- **Gateway Hardening ([`src/gateway/`](../src/gateway/))**:
  - Path traversal (`..`, `.`, encoded `%2e`/`%2f`/`%5c`/`%00`/`%3b`), internal route prefixes (`/_internal/*`), and HTTP tunnel methods (`CONNECT` / `Upgrade`) are rejected before dispatch.
  - Sharded sliding-window rate limiters protect ingress routes, Blob buckets, API endpoints, and authentication failure lockouts.
  - `X-Forwarded-For` / `X-Real-IP` headers are ignored unless `trust_proxy_headers` is explicitly enabled, and walked right-to-left with bounded tail inspection.
  - Blob downloads apply a strict `sandbox` Content-Security-Policy header (`BLOB_CSP_HEADER`).
  - Control-plane routes (`/_panel`, `/_api/v1`, `/_mcp`) can be restricted to a dedicated `panel_domain`.
- **WebAssembly Component Sandbox ([`src/runtime/wasmtime/`](../src/runtime/wasmtime/))**:
  - Workers run inside Wasmtime Component Model instances with configurable memory limits (`wasm_max_memory_mb`), epoch-based CPU timeouts, and bounded per-invocation hostcall budgets.
  - Outbound HTTP from Workers enforces DNS/IP SSRF blocking against cloud metadata endpoints (`169.254.169.254`, `fd00:ec2::254`, NAT64/6to4/Teredo/IPv4-mapped encodings) and private/loopback ranges unless `allow_private_outbound` is explicitly enabled per project.

---

## 2. Dependency Auditing & License Gates

CI runs `cargo-audit` and `cargo-deny` in the `security-audit` job of [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) using [`deny.toml`](../deny.toml):

- **Advisories**: Checked against the RustSec Advisory DB (`version = 2`, yanked crates warned).
- **Licenses**: Strictly limited to permissive/approved SPDX licenses (`MIT`, `Apache-2.0`, `Apache-2.0 WITH LLVM-exception`, `BSD-2-Clause`, `BSD-3-Clause`, `ISC`, `Zlib`, `Unicode-3.0`, `CDLA-Permissive-2.0`, `BSL-1.0`, `MPL-2.0`, `Unlicense`, `0BSD`).
- **Bans**: Wildcard (`*`) dependency versions and OpenSSL/native-tls crates are denied.
- **Sources**: Crates may only be resolved from `https://github.com/rust-lang/crates.io-index` (unknown registries and arbitrary git dependencies are denied).

Run locally:

```sh
cargo audit
cargo deny check advisories licenses bans sources
```

---

## 3. Fuzzing & Regression Testing

FerroPod maintains a standalone `cargo-fuzz` workspace in [`fuzz/`](../fuzz/) (isolated from the root `Cargo.toml` build) covering four critical parser and boundary surfaces:

| Target | Location | Coverage |
| --- | --- | --- |
| `http_route_headers` | [`fuzz/fuzz_targets/http_route_headers.rs`](../fuzz/fuzz_targets/http_route_headers.rs) | `X-Forwarded-For` / `X-Real-IP` parsing, `sanitize_request_id`, Bearer/Basic auth headers, HTTP `Range` parsing |
| `token_scope_parse` | [`fuzz/fuzz_targets/token_scope_parse.rs`](../fuzz/fuzz_targets/token_scope_parse.rs) | `TokenScope::parse` roundtrips, authorization invariants, `TargetEnv::parse` |
| `blob_presign_sig` | [`fuzz/fuzz_targets/blob_presign_sig.rs`](../fuzz/fuzz_targets/blob_presign_sig.rs) | HMAC-SHA256 presign signing/verification, expiry & tamper rejection, AES-256-GCM decrypt boundaries |
| `wit_json_boundaries` | [`fuzz/fuzz_targets/wit_json_boundaries.rs`](../fuzz/fuzz_targets/wit_json_boundaries.rs) | JSON/WIT boundary structs (`Bindings`, `SqlValue`, `SearchQueryInput`, `EnqueueOpts`, `JobOutcome`, `PlatformSettingsPatch`, etc.) |

### Running `cargo-fuzz` (Nightly)

```sh
cargo install cargo-fuzz
cargo +nightly fuzz run http_route_headers -- -max_total_time=60
cargo +nightly fuzz run token_scope_parse -- -max_total_time=60
cargo +nightly fuzz run blob_presign_sig -- -max_total_time=60
cargo +nightly fuzz run wit_json_boundaries -- -max_total_time=60
```

### Deterministic Regression Suite

Deterministic edge-case and fixed-seed property tests for all four fuzz targets run automatically in standard `cargo test` via [`tests/integration/phase_a_fuzz_regressions.rs`](../tests/integration/phase_a_fuzz_regressions.rs):

```sh
cargo test --test integration phase_a_fuzz_regressions
```

---

## 4. Verifying Signed Releases & SBOMs

Tagged releases built by [`.github/workflows/release.yml`](../.github/workflows/release.yml) publish:

- Target release tarballs (`ferropod-<tag>-<target>.tar.gz`)
- Combined checksum manifest (`SHA256SUMS.txt`)
- Installer script (`install.sh`)
- Software Bill of Materials manifests in both SPDX (`ferropod-<tag>.spdx.json`) and CycloneDX (`ferropod-<tag>.cdx.json`) JSON formats
- Sigstore Cosign keyless signature bundles (`*.sigstore.json`) signed via GitHub Actions OIDC (`id-token: write`) and recorded in the Rekor transparency log

### Step 1: Verify Cosign Signatures

Install [Cosign](https://docs.sigstore.dev/cosign/system_config/installation/) (`v2+`) and verify `SHA256SUMS.txt` and your target tarball (replace `v0.2.0` and `<target>` as appropriate):

```sh
TAG="v0.2.0"
TARGET="x86_64-unknown-linux-gnu"
IDENTITY_REGEX="^https://github\.com/ferropod/ferropod/\.github/workflows/release\.yml@refs/tags/${TAG}$"
OIDC_ISSUER="https://token.actions.githubusercontent.com"

cosign verify-blob \
  --bundle "SHA256SUMS.txt.sigstore.json" \
  --certificate-oidc-issuer "${OIDC_ISSUER}" \
  --certificate-identity-regexp "${IDENTITY_REGEX}" \
  SHA256SUMS.txt

cosign verify-blob \
  --bundle "ferropod-${TAG}-${TARGET}.tar.gz.sigstore.json" \
  --certificate-oidc-issuer "${OIDC_ISSUER}" \
  --certificate-identity-regexp "${IDENTITY_REGEX}" \
  "ferropod-${TAG}-${TARGET}.tar.gz"
```

You can verify `install.sh`, `ferropod-${TAG}.spdx.json`, and `ferropod-${TAG}.cdx.json` using their corresponding `.sigstore.json` bundles with the same command.

### Step 2: Verify SHA-256 Checksums

```sh
sha256sum -c SHA256SUMS.txt --ignore-missing
```

---

## 5. Vulnerability Disclosure

If you discover a security vulnerability in FerroPod, please report it responsibly **without** opening a public GitHub issue or disclosing exploit details publicly before a fix is available:

1. **Preferred Channel**: Open a private report via **GitHub Security Advisories** (`Security` -> `Advisories` -> `Report a vulnerability` on `https://github.com/ferropod/ferropod`).
2. **What to Include**:
   - Affected FerroPod version/commit and target platform
   - Component involved (Gateway, Auth/Scopes, Blob/Presign, Wasmtime Sandbox, Storage, Installer/CI)
   - Minimal reproduction steps, proof-of-concept, or fuzz input
   - Potential impact assessment
3. **Response Targets**:
   - **Acknowledgment**: Within 48 hours
   - **Triage & Severity Assessment**: Within 5 business days
   - **Remediation & Coordinated Disclosure**: Critical and high-severity fixes are prioritized for the next patch release alongside a regression test in `tests/integration/phase_a_fuzz_regressions.rs`.
4. **Supported Versions**: Security fixes are provided for the latest `v0.2.x` release line and `main`.
