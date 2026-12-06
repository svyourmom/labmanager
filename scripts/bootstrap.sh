#!/bin/sh
# labmanager toolchain bootstrap — Alpine-first, best effort.
#
# Run once per machine. Contributors on other distros should install the
# equivalents listed in the fallback message below.
set -eu

have() { command -v "$1" >/dev/null 2>&1; }

if ! have apk; then
	echo "apk not found. Install manually, then run: make build && make check" >&2
	echo "  go (>=1.25), make, qemu-system-x86_64, OVMF firmware (edk2-ovmf)," >&2
	echo "  partclone, e2fsprogs, dosfstools, zstd, shellcheck, jq" >&2
	exit 1
fi

echo "==> Installing core toolchain (apk)"
apk add --no-cache go make qemu-system-x86_64 e2fsprogs dosfstools zstd shellcheck jq partclone

echo "==> Checking OVMF firmware (needed for UEFI e2e tests)"
if apk add --no-cache ovmf 2>/dev/null || apk add --no-cache edk2-ovmf 2>/dev/null; then
	echo "OVMF firmware installed from repos"
else
	echo "warning: no OVMF package in Alpine repos (edk2 pkg is Python bindings)." >&2
	echo "  Legacy PXE e2e tests can use bundled SeaBIOS; UEFI tests need OVMF.fd —" >&2
	echo "  obtain from an edk2 build or the Debian 'ovmf' package and place it at" >&2
	echo "  tests/e2e/firmware/OVMF.fd" >&2
fi

if ! have golangci-lint; then
	echo "==> Installing golangci-lint (milestone gate)"
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest 2>/dev/null || \
		echo "warning: golangci-lint install failed; 'make lint' will be unavailable" >&2
	echo "note: ensure \$(go env GOPATH)/bin is on PATH for 'make lint'"
fi

echo "==> Toolchain ready. Next: make build && make check"