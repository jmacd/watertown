# Watertown Experiment Container
# 
# A sandbox environment for testing pond CLI operations safely.
# Built with the pre-compiled pond binary for fast iteration.
#
# Supports:
# - Multi-pond setups (POND1, POND2, etc.)
# - Cron scheduling for periodic tasks
# - Local S3 via MinIO for replication testing
# - Systemd-like supervision (using supervisord)

# Vendor stage — download JS/WASM dependencies for sitegen.
# Same mechanism as the production Dockerfile.
FROM node:22-slim@sha256:bb1bfa8eeb0ecbb463fc52f1b689d147b73f53cc57ab6cf0d22eb27504e27070 AS vendor
WORKDIR /vendor
COPY --from=sitegen-vendor /download.sh /package.json /package-lock.json ./
RUN bash download.sh

FROM golang:1.24.8-bookworm@sha256:4ed690d6649d63c312b99a6120025ec79ce3b542968a37da53d6236c7c61a848 AS minio-builder
ARG MINIO_COMMIT=9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a
ARG MINIO_SOURCE_SHA256=45521908307306e925c98d629e1c17d78c8b72b6ee242b1bfb1409f7d8ee5841
ARG MINIO_RELEASE=RELEASE.2025-10-15T17-29-55Z
WORKDIR /src
RUN curl -fsSL --retry 5 \
        "https://github.com/minio/minio/archive/${MINIO_COMMIT}.tar.gz" \
        -o /tmp/minio.tar.gz && \
    echo "${MINIO_SOURCE_SHA256}  /tmp/minio.tar.gz" | sha256sum -c - && \
    tar -xzf /tmp/minio.tar.gz --strip-components=1 && \
    rm /tmp/minio.tar.gz
RUN CGO_ENABLED=0 go build -tags kqueue -trimpath \
    -ldflags "-s -w \
        -X github.com/minio/minio/cmd.Version=2025-10-15T17:29:55Z \
        -X github.com/minio/minio/cmd.CopyrightYear=2025 \
        -X github.com/minio/minio/cmd.ReleaseTag=${MINIO_RELEASE} \
        -X github.com/minio/minio/cmd.CommitID=${MINIO_COMMIT} \
        -X github.com/minio/minio/cmd.ShortCommitID=9e49d5e7a648" \
    -o /usr/local/bin/minio .

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS minio-server
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl && \
    rm -rf /var/lib/apt/lists/*
COPY --from=minio-builder /usr/local/bin/minio /usr/local/bin/minio
VOLUME ["/data"]
ENTRYPOINT ["/usr/local/bin/minio"]
CMD ["server", "/data"]

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS watertown-test

# Install runtime dependencies and useful debugging tools
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        libssl3 \
        ca-certificates \
        # Debugging tools
        less \
        tree \
        jq \
        file \
        xxd \
        b3sum \
        # Text processing
        grep \
        sed \
        gawk \
        # Documentation pilot build/check prerequisites (not a publisher)
        make \
        python3 \
        # For generating test data
        uuid-runtime \
        # Process supervision (systemd-like)
        supervisor \
        # Cron for scheduled tasks
        cron \
        # Network tools
        curl \
        wget \
        netcat-openbsd \
        # For log generation testing
        rsyslog \
        # Process tools (pgrep, ps, etc)
        procps \
        # For extracting archives
        unzip \
        # Git for git-ingest factory testing
        git \
        # Sandbox for the exec factory (requires --privileged, see
        # testsuite/run-test.sh's '# REQUIRES: privileged' handling)
        bubblewrap \
        # Plaintext-accounting tool exercised by the exec factory's
        # series_outputs (append-only Ledger-format journal), see
        # docs/planning/0104-exec-factory/exec-factory-design.md
        hledger \
        hledger-ui \
    && rm -rf /var/lib/apt/lists/*

# Install the last open-source MinIO client release from its immutable GitHub
# release asset. MinIO's former public container image is no longer pullable.
ARG MC_RELEASE=RELEASE.2025-08-13T08-35-41Z
RUN ARCH=$(dpkg --print-architecture) && \
    case "$ARCH" in \
        amd64) MC_ARCH="amd64"; MC_SHA256="01f866e9c5f9b87c2b09116fa5d7c06695b106242d829a8bb32990c00312e891" ;; \
        arm64) MC_ARCH="arm64"; MC_SHA256="14c8c9616cfce4636add161304353244e8de383b2e2752c0e9dad01d4c27c12c" ;; \
        *) echo "Unsupported architecture for MinIO client: $ARCH" >&2; exit 1 ;; \
    esac && \
    MC_BINARY="mc.linux-${MC_ARCH}.${MC_RELEASE}" && \
    curl -fsSL --retry 5 \
        "https://github.com/minio/mc/releases/download/${MC_RELEASE}/${MC_BINARY}" \
        -o /usr/local/bin/mc && \
    echo "${MC_SHA256}  /usr/local/bin/mc" | sha256sum -c - && \
    chmod +x /usr/local/bin/mc

# Install DuckDB for backup verification and emergency recovery
# Detect architecture and download appropriate version
RUN ARCH=$(dpkg --print-architecture) && \
    if [ "$ARCH" = "arm64" ] || [ "$ARCH" = "aarch64" ]; then \
        DUCKDB_ARCH="arm64"; \
    else \
        DUCKDB_ARCH="amd64"; \
    fi && \
    curl -fsSL "https://github.com/duckdb/duckdb/releases/download/v1.4.4/duckdb_cli-linux-${DUCKDB_ARCH}.zip" -o /tmp/duckdb.zip && \
    unzip -o /tmp/duckdb.zip -d /usr/local/bin/ && \
    chmod +x /usr/local/bin/duckdb && \
    rm /tmp/duckdb.zip

# Set up multi-pond environment
# POND is the default, POND1/POND2 for multi-pond experiments
ENV POND=/pond
ENV POND1=/pond1
ENV POND2=/pond2

# Create all pond directories
RUN mkdir -p /pond /pond1 /pond2

# Create log directories for testing
RUN mkdir -p /var/log/watertown /var/log/experiment

# The test driver registers the hook; pond remains the production CLI.
COPY --chmod=755 pond pre-commit-fixture /usr/local/bin/

# Copy vendor assets (DuckDB-WASM and Vega-Lite) for sitegen
COPY --from=vendor /vendor/dist/ /usr/local/share/watertown/vendor/

# Create experiment workspace
RUN mkdir -p /experiment /results /etc/supervisor/conf.d

# Supervisor configuration for multi-service experiments
COPY supervisord.conf /etc/supervisor/supervisord.conf

# Default crontab template (empty, experiments add entries)
RUN touch /etc/cron.d/experiment && chmod 0644 /etc/cron.d/experiment

# Helper scripts
COPY helpers/ /usr/local/bin/
RUN chmod +x /usr/local/bin/*

# Default to bash for interactive experiments
WORKDIR /experiment
ENTRYPOINT ["/bin/bash"]
