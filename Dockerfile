# bloom-server image: the server (which also mints access tokens: bloom-server token), built from this repository.
#   docker build -t bloom-server .
FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler && rm -rf /var/lib/apt/lists/*
WORKDIR /src
# the toolchain pinned by server/rust-toolchain.toml, in its own layer
COPY server/rust-toolchain.toml server/
RUN cd server && (rustup toolchain install || rustup show)
COPY proto proto
COPY server server
RUN cd server && cargo build --release --locked --bin bloom-server \
    && mkdir -p /out && cp target/release/bloom-server /out/

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --home-dir /var/lib/bloom --create-home bloom
COPY --from=build /out/bloom-server /usr/local/bin/
USER bloom
WORKDIR /var/lib/bloom
EXPOSE 8443 9090
ENTRYPOINT ["bloom-server"]
