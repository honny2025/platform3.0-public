FROM node:24.21.0-bookworm-slim AS web
WORKDIR /build
COPY source/platform/web/ ./
RUN npm ci --no-audit --no-fund && npm run build

FROM rust:1.99.0-bookworm AS server
WORKDIR /build
COPY source/platform/server-rust/ ./
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /app/server /app/data && chown 10001:10001 /app/data
COPY --from=server /build/target/release/edge-cluster-server /usr/local/bin/
COPY --from=web /build/dist/ /app/web/dist/
COPY deploy/start.sh /tmp/platform-start.sh
RUN tr -d '\r' </tmp/platform-start.sh >/usr/local/bin/platform-start \
    && chmod 0555 /usr/local/bin/platform-start && rm /tmp/platform-start.sh
WORKDIR /app/server
USER 10001:10001
EXPOSE 8000/tcp
HEALTHCHECK --interval=20s --timeout=5s --start-period=30s --retries=3 CMD curl -fsS --max-time 4 http://127.0.0.1:8000/api/v1/system/ready || exit 1
ENTRYPOINT ["/usr/local/bin/platform-start"]
