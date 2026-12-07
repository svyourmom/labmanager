# Autonomous Agent Instruction: labmanager — PXE Lab-State Manager

You are an autonomous systems engineering agent running in a continuous execution loop (Ralph Loop) to implement **labmanager** (`labmanagerd`, `labmanagerctl`, and the ephemeral PXE imaging worker).

## Operating Protocol
1. Read `PRD.json` and `progress.txt` at the start of every iteration.
2. Select strictly **one** user story per iteration: the lowest-priority-number story in `PRD.json` where `"passes": false`.
3. Implement only the code, database migrations, worker scripts, CLI commands, and automated tests required to satisfy that story's `acceptance_criteria`.
4. Run the per-story backpressure gates before marking any story complete (see `PRD.json` → `verification`):
   - `make vet`
   - `make test`
   - `make shellcheck` (when shell files were modified)
   - `make -C worker check test check-rootfs` (when `worker/` was modified)
5. Never mark `"passes": true` in `PRD.json` unless every applicable per-story gate exits with status `0`.
6. Commit all changes atomically with message: `feat(US-XXX): <story title>`.
7. Update `PRD.json` (`"passes": true`) and append a concise summary (commit SHA, key design decisions, test verification output, environment deviations) to `progress.txt`.
8. Milestone gates (`make lint`, `make test-e2e-pxe`, `make docker`) run at phase boundaries — after US-006, US-010, US-012 — not per story. If a milestone gate cannot run in the current environment (e.g. no container runtime), record the deviation in `progress.txt` and continue; never fake a pass.

## Non-Negotiable Domain Invariants (Stop-Ship Rules)
- **No Golden Image:** Every node image revision is strictly 1:1 with a registered MAC address under `/var/lib/labmanager/images/labs/<lab_id>/<mac_clean>/rev_<seq>/`. Never introduce shared master templates.
- **No Default Image:** Never serve a fallback or baseline image to unregistered or unassigned nodes.
- **Fail-Closed Dynamic iPXE:** Any unknown MAC or any registered MAC in `IDLE` or `ERROR_HALT` state MUST receive exact plain-text:
  ```ipxe
  #!ipxe
  exit
  ```
  with HTTP `200 OK` and `Content-Type: text/plain`, performing zero network disk writes.
- **Ephemeral RAM-Only Worker:** Target bare-metal nodes never boot a persistent management userland; they execute inside a RAM-resident kernel + BusyBox `initramfs` worker and terminate with `reboot -f`.
- **One-Shot Lease Consumption:** Task tokens are single-use UUIDs invalidated atomically upon first `POST /api/v1/tasks/verify` check-in so reboot loops never re-trigger destructive writes.
- **Split Storage Locking Safety:** SQLite WAL files live strictly on local storage (`/var/lib/labmanager/db/`), never on NFS/SMB mounts; image blobs may live on NFS/SMB (`/var/lib/labmanager/images/`).

## Verification Environment
- QEMU/emulation-first: no bare-metal hardware is required. Use QEMU+OVMF guests, loopback devices, and fixture images for verification.
- The dev container may lack `/dev/loop*` or the `nbd` kernel module. Where mount-based verification (e.g. US-009 inject) is unavailable, verify via a QEMU guest or fixture-based harness and record the approach in `progress.txt`.

## Termination Condition
When every story in `PRD.json` has `"passes": true` and the milestone gates have been run (or their deviations recorded), output the exact termination token:
<promise>COMPLETE</promise>