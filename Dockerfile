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

FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS builder

RUN apk add --no-cache git make

WORKDIR /build/labmanager
COPY . .

ARG TARGETARCH
RUN go build -trimpath -o /out/labmanagerd ./cmd/labmanagerd

# --- runtime stage ---
FROM alpine:3.21 AS runtime

RUN apk add --no-cache \
      busybox \
      ipmitool \
      iputils \
      iptables \
      jq \
      nftables \
      socat \
      zstd \
      efibootmgr \
      parted \
      dosfstools \
      e2fsprogs

# The embedded TFTP server needs no external binaries — iPXE bootloaders
# are baked into the binary via go:embed.

RUN addgroup -g 1000 labmanager && \
    adduser -G labmanager -S -h /var/lib/labmanager labmanager

# Create volume directories.
RUN mkdir -p /var/lib/labmanager/{db,images} && \
    chown -R labmanager:labmanager /var/lib/labmanager

USER labmanager
VOLUME ["/var/lib/labmanager/db", "/var/lib/labmanager/images"]

ENTRYPOINT ["/labmanagerd"]
CMD ["--addr", ":8080", "--tftp", ":69"]
