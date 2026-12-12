# syntax=docker/dockerfile:1
#
# Multi-stage build for labmanagerd — the embedded TFTP server serves iPXE
# bootloaders from go:embed assets, so the binary is fully self-contained.
#
# Volumes:
#   - /var/lib/labmanager/db    → local SQLite WAL (host bind-mount)
#   - /var/lib/labmanager/images → NFS / SMB mount (host bind-mount)
# Network:
#   - network_mode: host (UDP/69 for TFTP must be accessible to PXE clients)

ARG TARGETARCH
ARG BUILDARCH=linux

FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS builder

RUN apk add --no-cache git make

WORKDIR /build/labmanager
COPY . .

RUN CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build \
    -trimpath \
    -ldflags='-s -w' \
    -o /out/labmanagerd \
    ./cmd/labmanagerd && \
    CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build \
    -trimpath \
    -ldflags='-s -w' \
    -o /out/labmanagerctl \
    ./cmd/labmanagerctl

# --- runtime stage ---
FROM alpine:3.21 AS runtime

RUN apk add --no-cache \
      busybox \
      efibootmgr \
      ipmitool \
      iputils \
      jq \
      parted \
      zstd

# zstd is a hard runtime dependency: internal/delta shells out to the zstd
# CLI for image decompression (fail-closed LookPath). The embedded TFTP
# server needs no external binaries — iPXE bootloaders are baked into the
# binary via go:embed.

# Runs as root deliberately: the container bind-mounts privileged host
# storage (SQLite WAL + the NFS/SMB images export) and listens on UDP/69,
# a privileged port that requires root (or CAP_NET_BIND_SERVICE) under
# host networking.

COPY --from=builder /out/labmanagerd /usr/local/bin/labmanagerd
COPY --from=builder /out/labmanagerctl /usr/local/bin/labmanagerctl

# Create volume mount points.
RUN mkdir -p /var/lib/labmanager/{db,images}

ENTRYPOINT ["/usr/local/bin/labmanagerd"]
CMD ["--addr", ":8080", "--tftp", ":69"]
