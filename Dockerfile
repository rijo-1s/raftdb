# syntax=docker/dockerfile:1.7
# ---- build stage -----------------------------------------------------------
FROM rust:1-bookworm AS build
ARG RAFTDB_PKG=raftdb
RUN apt-get update \
 && apt-get install -y --no-install-recommends protobuf-compiler \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
# Cache mounts keep the cargo registry and target dir between builds.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p ${RAFTDB_PKG} \
 && cp target/release/raftdb /raftdb

# ---- runtime stage ---------------------------------------------------------
FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --uid 10001 --user-group --no-create-home --shell /usr/sbin/nologin raftdb \
 && mkdir /data && chown 10001:10001 /data
COPY --from=build /raftdb /usr/local/bin/raftdb
COPY --chmod=0755 deploy/docker/entrypoint.sh /usr/local/bin/entrypoint.sh
USER 10001:10001
VOLUME /data
EXPOSE 6001 9100
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
