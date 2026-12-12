# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake pkg-config clang \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY . .

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/app/target \
    cargo build --release \
    && cp target/release/fragment-simple-api /usr/local/bin/fragment-simple-api \
    && strip /usr/local/bin/fragment-simple-api

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --create-home --home-dir /data --uid 10001 fragment

COPY --from=builder /usr/local/bin/fragment-simple-api /usr/local/bin/fragment-simple-api
COPY config.example.toml /etc/fragment-simple-api/config.example.toml

USER fragment
WORKDIR /data

ENV CONFIG_PATH=/data/config.toml
ENV RUST_LOG=info

EXPOSE 8080
VOLUME ["/data"]

ENTRYPOINT ["/usr/local/bin/fragment-simple-api"]
