#!/usr/bin/env bash
set -euo pipefail

# Reproducible FerroPod Phase A Benchmark Runner
# Runs the opt-in Rust benchmark suite (`tests/integration/phase_a_bench.rs`)
# in release mode with single-threaded test isolation so CPU and RSS telemetry
# are uncontended and reproducible.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

SCALE="${FERROPOD_BENCH_SCALE:-standard}"
PROFILE="${FERROPOD_BENCH_PROFILE:-high-perf}"
FILTER="${FERROPOD_BENCH_FILTER:-phase_a_bench::}"
OUT_DIR="${FERROPOD_BENCH_JSON_DIR:-$ROOT_DIR/target/bench-results/$(date -u +%Y%m%dT%H%M%SZ)}"

usage() {
    cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Options:
  --scale <quick|standard|full>       Workload scale preset (default: standard)
  --profile <low-mem|standard|high-perf|auto>
                                      FerroPod resource profile (default: high-perf)
  --filter <test_substring>           Cargo test filter (default: phase_a_bench::)
  --out-dir <path>                    Directory to store JSON benchmark artifacts
  -h, --help                          Show this help message

Environment overrides:
  FERROPOD_BENCH_HTTP_REQS            HTTP worker requests per concurrency tier
  FERROPOD_BENCH_WASM_COLD_ITERS      Wasm cold-start iterations
  FERROPOD_BENCH_WASM_WARM_ITERS      Wasm warm-start iterations
  FERROPOD_BENCH_WASM_INSTANCES       Wasm distinct cached instances for RSS measurement
  FERROPOD_BENCH_KV_KEYS              Target KV key count (100k..10M)
  FERROPOD_BENCH_SQL_OPS              SQL operations per concurrent task
  FERROPOD_BENCH_QUEUE_JOBS           Total durable queue jobs
  FERROPOD_BENCH_SEARCH_DOCS          Target Tantivy document count (10k..10M)
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --scale)
            SCALE="$2"
            shift 2
            ;;
        --profile)
            PROFILE="$2"
            shift 2
            ;;
        --filter)
            FILTER="$2"
            shift 2
            ;;
        --out-dir)
            OUT_DIR="$2"
            shift 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            usage >&2
            exit 1
            ;;
    esac
done

mkdir -p "$OUT_DIR"

export FERROPOD_BENCH_SCALE="$SCALE"
export FERROPOD_BENCH_PROFILE="$PROFILE"
export FERROPOD_BENCH_JSON_DIR="$OUT_DIR"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"

echo "==> Building test_worker (wasm32-wasip2 release)"
cargo build \
    --manifest-path "$ROOT_DIR/tests/fixtures/test_worker/Cargo.toml" \
    --target wasm32-wasip2 \
    --release \
    --target-dir "$ROOT_DIR/target/test-worker"

echo "==> Collecting host metadata -> $OUT_DIR/host.json"
HOST_OS="$(uname -srmo)"
CPU_MODEL="$(awk -F: '/model name/ {gsub(/^[ \t]+/, "", $2); print $2; exit}' /proc/cpuinfo 2>/dev/null || echo unknown)"
CPU_CORES="$(nproc 2>/dev/null || echo 1)"
MEM_TOTAL_KIB="$(awk '/MemTotal:/ {print $2}' /proc/meminfo 2>/dev/null || echo 0)"
RUSTC_VER="$(rustc --version)"
GIT_REV="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"

cat > "$OUT_DIR/host.json" <<EOF
{
  "timestamp_utc": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "git_rev": "$GIT_REV",
  "rustc": "$RUSTC_VER",
  "os": "$HOST_OS",
  "cpu_model": "$CPU_MODEL",
  "cpu_cores": $CPU_CORES,
  "mem_total_kib": $MEM_TOTAL_KIB,
  "scale": "$SCALE",
  "profile": "$PROFILE"
}
EOF

echo "==> Running benchmarks (scale=$SCALE, profile=$PROFILE, filter=$FILTER)"
cargo test --release --test integration "$FILTER" -- --ignored --nocapture --test-threads=1 \
    | tee "$OUT_DIR/raw.log"

echo ""
echo "==> Benchmark JSON artifacts written to: $OUT_DIR"
ls -lh "$OUT_DIR"
