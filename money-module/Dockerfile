# syntax=docker/dockerfile:1
# Build from the repo root: docker build -f money-module/Dockerfile -t money-module .

# ---- build stage: full Go toolchain (not shipped) ----
FROM golang:1.26-bookworm AS build

WORKDIR /app

# Copy local protos module first (required by `replace ../protos` in go.mod)
COPY protos/ ./protos/
COPY money-module/go.mod money-module/go.sum ./money-module/

WORKDIR /app/money-module
RUN go mod download

COPY money-module/ .
# CGO is required by the TigerBeetle client. -s -w strip the symbol table and
# DWARF debug info; -trimpath removes local build paths. This shrinks the
# binary and keeps no toolchain in the final image.
RUN CGO_ENABLED=1 go build -ldflags="-s -w" -trimpath -o /app/bin/money-module .

# ---- runtime stage: minimal glibc base ----
# debian:bookworm-slim matches the build image's Debian 12 glibc ABI (the CGO
# binary links libc/libm/libpthread, so a glibc base is required; scratch and
# Alpine/musl would not run this binary). It is on Docker Hub, the same
# registry as the golang and postgres images, so the mandatory build stays
# self-contained.
FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Run as a non-root user. This container holds no persistent data (Postgres and
# TigerBeetle own the volumes), so there are no file ownership concerns.
RUN useradd --uid 10001 --system --no-create-home --shell /usr/sbin/nologin moneymodule

COPY --from=build /app/bin/money-module /usr/local/bin/money-module

# Soft memory limit for the Go runtime. As the heap approaches this, the GC
# works harder to stay under it instead of the process being OOM-killed on the
# shared 4 GiB VM (TigerBeetle ~2.3 GiB, Postgres, OS). It is a soft limit, so
# set it with headroom; override per-deploy in Compose if the VM changes.
ENV GOMEMLIMIT=600MiB

USER moneymodule
EXPOSE 6767
ENTRYPOINT ["/usr/local/bin/money-module"]
