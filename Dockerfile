# Vendor stage — bundle DuckDB-WASM and Vega-Lite in parallel with the Rust build.
FROM node:22-bookworm-slim@sha256:bb1bfa8eeb0ecbb463fc52f1b689d147b73f53cc57ab6cf0d22eb27504e27070 AS vendor
WORKDIR /vendor
COPY crates/sitegen/vendor/download.sh crates/sitegen/vendor/package*.json ./
RUN bash download.sh

# Build against the same glibc ABI as the runtime. An unqualified rust tag can
# move to a newer Debian release and produce a binary that Bookworm cannot load.
FROM rust:1.99-bookworm@sha256:e6f2cff35d0f309acf8433b4f05878ed77092602c5065cc81801177da0bb3a9c AS builder
WORKDIR /app

# Copy source
COPY . .

# Version baked into the binary so `pond --version` matches the deb version,
# image tag, and GitHub release. Defaults to the Cargo.toml version when the
# build arg is not supplied.
ARG WATERTOWN_VERSION=""
ENV WATERTOWN_VERSION=${WATERTOWN_VERSION}

# Build the pond binary
RUN cargo build --locked --release --bin pond --features sprintr

# Runtime stage
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS runtime

ARG WATERTOWN_VERSION=""
ARG WATERTOWN_SOURCE_REVISION=""
LABEL org.opencontainers.image.version=${WATERTOWN_VERSION}
LABEL org.opencontainers.image.revision=${WATERTOWN_SOURCE_REVISION}

RUN apt-get update && \
    apt-get install -y --no-install-recommends libssl3 ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /app/target/release/pond /usr/local/bin/pond
COPY --from=vendor /vendor/dist/ /usr/local/share/watertown/vendor/

ENTRYPOINT ["/usr/local/bin/pond"]
