# labmanager

Bare-metal lab state manager: snapshot and restore per-node disk images across a
rack of physical machines over PXE — with a fail-closed boot policy, one-shot
task leases, and no golden images.

labmanager lets you pivot an entire desk of nodes between mutually exclusive
configurations (e.g. a three-node Kubernetes staging cluster ↔ a Windows
workstation environment) without virtualization layers, node-level daemons, or
manual flash-drive provisioning.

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

## Repository layout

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

Status: **Phase 0 scaffold.** No stories completed yet.

License: GPL-3.0 — see [LICENSE](LICENSE).