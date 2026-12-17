# Stage 1: Chef — dependency caching layer
FROM rust:1-alpine AS chef
# `linux-headers` : `protobuf-src` (build-dependency arrivée avec tonic 0.14) compile
# abseil, qui inclut `linux/futex.h`. Alpine ne le fournit pas par défaut — sans lui,
# `cargo chef cook` meurt sur « fatal error: linux/futex.h: No such file or directory ».
RUN apk add --no-cache musl-dev cmake g++ make pkgconf openssl-dev openssl-libs-static perl \
      linux-headers
RUN cargo install cargo-chef
# `cargo auditable` embeds the dependency tree (crate names + versions) in the binary, in a
# `.dep-v0` section that survives `strip`. Without it the image SBOM lists only the Alpine
# packages: syft cannot see the crates inside a static Rust binary, so a scanner reading the SBOM
# would never see a RUSTSEC advisory. With it, syft and `cargo audit bin` read the real tree.
RUN cargo install cargo-auditable --version 0.7.8 --locked
WORKDIR /app

# Stage 2: Planner — compute recipe from lock file
FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

# Stage 3: Builder — build dependencies first (cached), then source
#
# `FEATURES` selects what the binary contains:
#   (default)            everything — the `ecphoria:full` image
#   --no-default-features  memory only — no agent runtime, no LLM proxy (`ecphoria:memory`)
# Anything else is passed through verbatim, e.g.
#   --build-arg FEATURES="--no-default-features --features llm-proxy"
FROM chef AS builder
ARG FEATURES=""
COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release ${FEATURES} --recipe-path recipe.json
COPY . .
# Only the final crate is relinked by `cargo auditable`; the dependencies cooked above are reused.
RUN cargo auditable build --release ${FEATURES} --bin ecphoria-server && \
    strip target/release/ecphoria-server

# Stage 4: Runtime — minimal scratch-like image
FROM alpine:3.21 AS runtime
# /data belongs to the server's user in the image, so the volume Docker creates for `VOLUME` (or a
# named volume, on first use) is writable. Without it the directory was root's: every store failed
# to open and, before a store that cannot be opened stopped the start, the server ran in memory
# without saying so. A bind mount or a Kubernetes volume keeps its own owner (fsGroup).
# `apk upgrade` first: the base tag is rebuilt only from time to time, and its packages (busybox
# among them) can lag behind security fixes already published in the Alpine repository.
RUN apk upgrade --no-cache && \
    apk add --no-cache ca-certificates curl && \
    adduser -D -u 1000 ecphoria && \
    mkdir -p /data && chown ecphoria:ecphoria /data
COPY --from=builder /app/target/release/ecphoria-server /usr/local/bin/ecphoria-server

USER ecphoria
EXPOSE 5432 8432 9432 9433
VOLUME ["/data"]

ENV ECPHORIA_STORAGE__DATA_DIR=/data
ENV ECPHORIA_MEMORY__EPISODIC__DB_PATH=/data/episodic.duckdb
ENV ECPHORIA_MEMORY__STATE__DB_PATH=/data/state.db
ENV ECPHORIA_MEMORY__SEMANTIC__INDEX_DIR=/data/vectors
# Cognition store (memories, and the lexical index beside it as memories.duckdb.fts.sqlite) and the
# Raft log: named explicitly. Their defaults are relative (`./data/...`) and only land on the volume
# because this image sets no WORKDIR; the day one is added they would resolve against a read-only root.
ENV ECPHORIA_MEMORY__COGNITION__DB_PATH=/data/memories.duckdb
ENV ECPHORIA_CLUSTER__DATA_DIR=/data/raft
ENV ECPHORIA_RUNTIME__DB_PATH=/data/runs.db

# Which build this is, readable from `docker inspect` — the two images are otherwise identical in
# shape and differ only in what the binary can do.
ARG FEATURES=""
LABEL org.opencontainers.image.source="https://github.com/graalsystems/ecphoria"
LABEL dev.ecphoria.build.features="${FEATURES}"

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s \
    CMD curl -f http://localhost:8432/health || exit 1

ENTRYPOINT ["ecphoria-server"]
