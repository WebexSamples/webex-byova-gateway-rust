# syntax=docker/dockerfile:1
FROM rust:1.94.1-bookworm@sha256:6ae102bdbf528294bc79ad6e1fae682f6f7c2a6e6621506ba959f9685b308a55 AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY proto/ proto/
COPY src/ src/
ARG CARGO_BUILD_JOBS=4
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && install -m 0555 target/release/webex-byova-gateway /gateway

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /gateway /usr/local/bin/webex-byova-gateway
COPY audio/ audio/
COPY LICENSE ./
USER 10001:10001
EXPOSE 50051 8765
HEALTHCHECK --interval=15s --timeout=3s --start-period=30s \
    CMD ["webex-byova-gateway", "--health-check", "127.0.0.1:8080"]
ENTRYPOINT ["webex-byova-gateway"]
CMD ["/etc/byova/gateway.yaml"]
