FROM rust:1-slim-bookworm AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY Cargo.toml Cargo.lock* ./
COPY wit ./wit
RUN mkdir -p src \
    && printf 'pub fn _dep_cache() {}\n' > src/lib.rs \
    && printf 'fn main() {}\n' > src/main.rs \
    && cargo build --release \
    && rm -rf src

COPY src ./src
RUN touch src/lib.rs src/main.rs \
    && cargo build --release \
    && strip target/release/ferropod

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 ferropod \
    && useradd --system --uid 10001 --gid ferropod --home-dir /data --no-create-home --shell /usr/sbin/nologin ferropod \
    && mkdir -p /data \
    && chown -R ferropod:ferropod /data

COPY --from=builder /app/target/release/ferropod /usr/local/bin/ferropod

ENV FERROPOD_DOCKER=1 \
    FERROPOD_PROFILE=low-mem \
    FERROPOD_BIND=0.0.0.0:8080 \
    FERROPOD_DATA_DIR=/data

WORKDIR /data
EXPOSE 80 443 8080
VOLUME ["/data"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD sh -c 'port="${FERROPOD_BIND##*:}"; curl -fsS "http://127.0.0.1:${port:-8080}/_healthz" >/dev/null || exit 1'

ENTRYPOINT ["ferropod"]
CMD ["serve"]
