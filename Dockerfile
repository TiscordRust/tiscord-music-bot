# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder

WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY admin ./admin
COPY migrations ./migrations
COPY src ./src

RUN cargo build --release --locked

FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -m -u 10001 bot

WORKDIR /app
COPY --from=builder /app/target/release/tiscord-music-bot /usr/local/bin/tiscord-music-bot
COPY admin ./admin

RUN mkdir -p /data && chown -R bot:bot /data /app
USER bot

ENV MUSIC_BOT_DATA_DIR=/data
ENV MUSIC_BOT_ADMIN_ADDR=0.0.0.0:8095
EXPOSE 8095

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8095/healthz || exit 1

ENTRYPOINT ["/usr/local/bin/tiscord-music-bot"]
