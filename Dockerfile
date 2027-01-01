# syntax=docker/dockerfile:1
# VS Echo Caption — native Rust server in a container.
# The browser (Chrome/Edge on the host) still does tab-audio capture and subtitle rendering;
# the container only runs the ASR + translation server, so no audio device is needed inside.

FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config libssl-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY native/Cargo.toml native/Cargo.lock ./
COPY native/src ./src
COPY native/vendor ./vendor
RUN cargo build --release --locked --bin vs-echo-caption-server

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 ffmpeg \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 -m app
WORKDIR /app
COPY --from=build /src/target/release/vs-echo-caption-server /usr/local/bin/vs-echo-caption-server
COPY public /app/public
RUN mkdir -p /app/data && chown -R app:app /app/public /app/data
ENV HOST=0.0.0.0 PORT=8787
EXPOSE 8787
USER app
ENTRYPOINT ["vs-echo-caption-server"]
CMD ["--public", "/app/public"]
