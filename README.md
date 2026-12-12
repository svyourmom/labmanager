# labmanager

[![CI](https://github.com/svyourmom/labmanager/actions/workflows/ci.yml/badge.svg)](https://github.com/svyourmom/labmanager/actions/workflows/ci.yml)

> ⚠️ **Pre-alpha — this project is NOT usable yet.** labmanager is being built
> in the open, one user story at a time, against a public backlog. Most of
> the feature list below is still aspirational. Current progress:
> **11 / 12 stories complete** (the internal state store, the fail-closed
> iPXE boot endpoint, the one-shot lease verify/complete API, the
> revision storage engine with manifest checksums, the ephemeral
> BusyBox initramfs worker, the `labmanagerctl` operator CLI, atomic
> WoL-backed lab switching, the UEFI NVRAM + Windows dirty-bit
> capture/deploy guardrails, offline image injection, 4 MiB
> fixed-chunk delta sync, and the embedded TFTP server — nodes still cannot
> PXE-boot end-to-end because the kernel/initrd HTTP serving
> (`/boot/kernel/<arch>/vmlinuz`, `/boot/initrd/<arch>/worker.cpio.gz`) and
> the production initramfs tool bundle are still deferred; US-012 Web UI is
> the last story). Track
> progress via the
> [story issues](https://github.com/svyourmom/labmanager/issues?q=label%3Astory).

Bare-metal lab state manager: snapshot and restore per-node disk images across a
rack of physical machines over PXE — with a fail-closed boot policy, one-shot
task leases, and no golden images.

labmanager lets you pivot an entire desk of nodes between mutually exclusive
configurations (e.g. a three-node Kubernetes staging cluster ↔ a Windows
workstation environment) without virtualization layers, node-level daemons, or
manual flash-drive provisioning.

## Feature status

| Feature | Story | Status |
| --- | --- | --- |
| SQLite state store (labs, nodes, revisions, one-shot leases) | US-001 | ✅ ready *(internal foundation only — not user-facing)* |
| Fail-closed dynamic iPXE endpoint (`GET /boot/ipxe`) | US-002 | ✅ ready |
| One-shot lease verify & task-complete API | US-003 | ✅ ready |
| Revision storage engine + manifest checksums | US-004 | ✅ ready |
| Ephemeral BusyBox initramfs worker (capture/deploy) | US-005 | ✅ ready *(fixture-verified; real-tool bundling deferred — see US-011 journal)* |
| `labmanagerctl` CLI (register, capture, deploy, rollback, status) | US-006 | ✅ ready *(admin API + CLI; local-run, no delegation)* |
| Wake-on-LAN lab group switching | US-007 | ✅ ready *(atomic switch + WoL broadcast)* |
| UEFI NVRAM + Windows dirty-bit guardrails | US-008 | ✅ ready *(NTFS dirty-bit capture guard + efibootmgr NVRAM restore; fixture-verified)* |
| Offline image injection (`labmanagerctl inject`) | US-009 | ✅ ready *(clone → mount → patch → new revision; loop mounts on hardware, fixture-verified pipeline)* |
| 4 MiB fixed-chunk delta sync (`zstd --patch-from`) | US-010 | ✅ ready *(chunk-indexed manifests; `delta-patch` / `delta-rebuild`; zstd CLI required)* |
| Embedded TFTP server + single-container packaging | US-011 | ✅ ready *(TFTP merged; Docker packaging deferred — no container runtime in this env)* |
| Embedded Web UI (dashboard, arming, inject upload) | US-012 | 📋 planned |

Statuses: ✅ **ready** = merged, gated, tested · 🚧 **wip** = actively being
implemented · 📋 **planned** = not started. The table is updated as stories
land; `PRD.json` is the machine-readable source of truth.

## Core invariants (stop-ship rules)

1. **No golden image.** Every node's disk image is strictly 1:1 with its
   registered MAC under `/var/lib/labmanager/images/labs/<lab_id>/<mac>/rev_<seq>/`.
2. **No default image.** There is no fallback image for unregistered or idle nodes.
3. **Fail-closed iPXE.** Unknown MACs or IDLE/ERROR_HALT nodes receive exactly
   `#!ipxe` + `exit` — zero disk writes, fall through to local boot.
4. **Ephemeral RAM-only worker.** Target nodes boot a BusyBox initramfs worker,
   stream blocks, report status, and `reboot -f`. Nothing persistent.
5. **One-shot leases.** Task tokens are single-use UUIDs consumed on first
   check-in; reboot loops can never re-trigger destructive writes.
6. **Split storage safety.** SQLite WAL on local storage only
   (`/var/lib/labmanager/db/`); image blobs may live on NFS/SMB
   (`/var/lib/labmanager/images/`).

## Quick start

```sh
./scripts/bootstrap.sh   # install toolchain (Alpine-first; see script for other distros)
make build               # bin/labmanagerd + bin/labmanagerctl
make check               # per-story gates: vet + test + shellcheck
```

Note: the server and CLI are functional. The embedded TFTP server
(`labmanagerd --tftp :69`) serves the iPXE bootloaders — real ipxe.efi and
undionly.kpxe binaries embedded at compile time. A single
`docker-compose.yml` (split-volume layout) is provided; Docker packaging
was deferred due to the absence of a container runtime in this environment.
End-to-end PXE boot is still blocked by the deferred kernel/initrd HTTP
serving (`/boot/kernel/<arch>/vmlinuz`, `/boot/initrd/<arch>/worker.cpio.gz`)
and the production initramfs tool bundle — US-012 is the last story.

## Repository layout (planned)

```
cmd/labmanagerd/       control-plane daemon (HTTP API + dynamic iPXE + TFTP + Web UI)
cmd/labmanagerctl/     operator CLI
internal/store/        SQLite WAL state store + migrations
internal/ipxe/         fail-closed dynamic iPXE script builder
internal/imaging/      revision storage, manifests, streaming
internal/tftp/         embedded TFTP (ipxe.efi / undionly.kpxe)
internal/delta/        4 MiB chunk hashing + zstd delta sync
worker/                BusyBox initramfs worker (rootfs + Makefile)
tests/e2e/             headless QEMU + OVMF PXE suite
web/                   embedded Web UI (go:embed)
PRD.json               machine-readable backlog (12 user stories)
PROMPT.md              autonomous agent execution contract (Ralph loop)
progress.txt           append-only execution journal
```

## How work happens

The backlog lives in `PRD.json` — 12 user stories with acceptance criteria,
mirrored as GitHub issues. Each story is implemented, verified against the
per-story gates, committed as `feat(US-XXX): <title>`, and flipped to
`"passes": true` only when every gate exits 0. See `CONTRIBUTING.md` for
humans and `PROMPT.md` for agents.

Status: **Phase 1 in progress** — see [Feature status](#feature-status) above.

License: GPL-3.0 — see [LICENSE](LICENSE).