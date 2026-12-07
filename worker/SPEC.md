# US-005 Contract — Ephemeral BusyBox Initramfs Worker (`worker/rootfs/init`)

This file is the **authoritative contract** for the worker init script. The
test harness in `worker/test/` and the stub tools in `worker/test/stubs/`
implement this contract mechanically. **Neither this file nor `worker/test/**`
may be edited by the implementing agent** — if something here looks wrong or
unimplementable, stop and report it (commit message / progress.txt); the
orchestrator will reconcile.

Everything not explicitly marked *worker-implemented* is already present in
`worker/rootfs/init` (orchestrator-owned plumbing) and must not be modified.

## 1. Runtime environment

- The script runs as PID 1 inside a RAM-only initramfs: BusyBox v1.3x userland,
  kernel-provided `/proc`, `/sys`, `/dev`. It is **not** a normal shell script
  environment: no persistent state, no networking daemon, no second chance.
- Shell dialect: **POSIX sh only**. Shebang must stay `#!/bin/sh`. No bash
  arrays, no `[[ ]]`, no `local` (use uniquely-named globals), no process
  substitution, no `pipefail` (busybox ash does not support it).
- Available real tools (bundled in the initramfs): `busybox` applets incl.
  `sha256sum`, `zstd`, `curl`, `sfdisk`, `blkid`, `partclone.<fstype>`,
  `udhcpc`, `reboot`. Packaging notes for these live in `progress.txt`.
- The script **always ends in `reboot -f`** (invariant: ephemeral worker).
  Task functions must `return` a status, never `exit`.

## 2. Inputs (kernel command line)

iPXE boots the worker with exactly:

```
kernel /boot/kernel/<arch>/vmlinuz labmanager.server=<base-url> labmanager.token=<uuid> labmanager.mac=<MAC> console=ttyS0
```

| Arg | Meaning |
|---|---|
| `labmanager.server` | Base URL of labmanagerd, e.g. `http://10.0.0.5:8080` (no trailing slash) |
| `labmanager.token` | One-shot lease UUID |
| `labmanager.mac` | The node's MAC (informational; the server already knows it) |

Parsing rule (already implemented in the plumbing, `get_arg`): split the
cmdline file on spaces/tabs, take the first `key=value` token per key.
Missing any of the three → **abort silently** (reboot, no API calls).

## 3. CONFIG block (harness overrides)

`worker/rootfs/init` reads these environment variables with production
defaults. The fixture harness sets them to case-local paths. Do not change
the names or the defaults:

```sh
LABM_CMDLINE_FILE=/proc/cmdline        # kernel cmdline source
LABM_BY_ID_DIR=/dev/disk/by-id         # udev by-id directory
LABM_SYSFS_NET=/sys/class/net          # sysfs net directory
LABM_SCRATCH_DIR=/run/labmanager-worker  # RAM scratch (tmpfs in production)
LABM_IFACE=                            # optional: force interface (harness)
LABM_EFI_DIR=/sys/firmware/efi         # UEFI firmware sysfs; presence = UEFI node
```

`LABM_EFI_DIR` (US-008) gates the DEPLOY NVRAM boot-entry guardrail (§8 step
7): when the directory exists the node booted via UEFI and the guardrail runs;
otherwise (BIOS) it is skipped.

## 4. Global flow (implemented in plumbing `main`)

1. Fresh scratch dir (`rm -rf` + `mkdir -p`).
2. Parse kernel args → `LABM_SERVER`, `LABM_TOKEN`, `LABM_MAC`. Missing → abort silent.
3. Interface selection: `LABM_IFACE` if set, else first entry in
   `$LABM_SYSFS_NET` whose `carrier` file reads `1`. None → abort silent.
4. DHCP: write a no-op lease script into scratch, then
   `udhcpc -q -n -t 5 -T 5 -i <iface> -s <scratch>/udhcpc.sh`. Failure → abort silent.
5. Verify lease: `POST /api/v1/tasks/verify` (§5.1). Network error or non-2xx
   (incl. 403) → **abort silent** (the lease is invalid or consumed; calling
   complete would also fail and the one-shot invariant forbids retries).
6. Parse response into `TASK_MODE`, `TARGET_DEV_ID`, `MANIFEST_URL`.
7. Target disk check: `$LABM_BY_ID_DIR/$TARGET_DEV_ID` must exist, else
   **abort reported** (complete(false) + reboot) — PRD AC2.
8. Dispatch: `TASK_MODE=CAPTURE` → `task_capture`; `DEPLOY` → `task_deploy`;
   anything else → abort reported.
9. Task returns 0 → `complete(true)`; returns non-zero → `task` failure path
   already logged, plumbing calls complete(false). Either way → `reboot -f`.

`complete` is best-effort: if the call itself fails, log a warning and still
reboot (server-side lease expiry is the backstop).

## 5. API contract (frozen at US-004 merge)

All calls use `curl -sf` (silent, fail on HTTP ≥ 400 → exit 22). Success is
determined **solely by curl's exit status**; response bodies are parsed only
where noted.

### 5.1 Verify — `POST $LABM_SERVER/api/v1/tasks/verify`

```sh
curl -sf -X POST -H 'Content-Type: application/json' \
  -d "{\"token\":\"$LABM_TOKEN\"}" \
  "$LABM_SERVER/api/v1/tasks/verify"
```

200 body (compact JSON, single line):

```json
{"mode":"CAPTURE|DEPLOY","target_dev_id":"ata-WDC_X1","revision_id":"...","artifacts":{"manifest":"/api/v1/images/<lab>/<mac>/<rev>/manifest.json"}}
```

- `mode`: `CAPTURE` or `DEPLOY`.
- `target_dev_id`: basename to look up under `$LABM_BY_ID_DIR`.
- `revision_id`: present for DEPLOY (omitted for CAPTURE).
- `artifacts.manifest`: **server-absolute path** (no host); resolve against
  `$LABM_SERVER`. Present only for DEPLOY. CAPTURE gets `"artifacts":{}`.

403 body `{"error":"forbidden"}` → abort silent (see §4.5).

### 5.2 Stream one blob — `POST $LABM_SERVER/api/v1/images/stream`

Implemented by plumbing helper `stream_blob <name> <file>`; the worker calls
it, never hand-rolls the request:

```sh
stream_blob disk_geometry.sfdisk "$LABM_SCRATCH_DIR/disk_geometry.sfdisk"
```

It computes `X-SHA256` (`sha256sum | cut -d' ' -f1`) and `X-Size`
(`wc -c < file`) **from the exact bytes it streams**, then:

```sh
curl -sf -X POST \
  -H "X-Lease-Token: $LABM_TOKEN" \
  -H "X-Partition-Name: <name>" \
  -H "X-SHA256: <hex>" -H "X-Size: <bytes>" \
  --data-binary "@<file>" \
  "$LABM_SERVER/api/v1/images/stream"
```

The server streams-hashes the body and rejects mismatches (400). A stream
failure is fatal for the task: abort immediately (complete(false) + reboot).
Do **not** retry (one-shot lease).

### 5.3 Complete — `POST $LABM_SERVER/api/v1/tasks/complete`

Plumbing: `complete_task true|false`. Body `{"token":"...","success":true|false}`.
Only called after a successful verify (§4.5/§4.9).

### 5.4 Fetch artifact — `GET <server><path>`

```sh
curl -sf -o "$LABM_SCRATCH_DIR/<outfile>" "$LABM_SERVER<path>"
```

Unauthenticated, LAN-local. Used for the DEPLOY manifest and blobs.

## 6. Artifact naming & manifest rules

A revision is a set of blobs under one prefix. Names are **self-describing**:

| Blob | Name | Notes |
|---|---|---|
| Disk geometry | `disk_geometry.sfdisk` | Raw `sfdisk -d` dump, streamed as plain bytes |
| Partition blob | `<kpart>.<fstype>.img.zst` | e.g. `vda1.ext4.img.zst`; `<kpart>` = kernel name (basename of the resolved by-id target, e.g. `vda1`), `<fstype>` = `blkid` TYPE (ext4, ext2, fat32, ntfs, …) |

`manifest.json` (server-generated, US-004) has the shape:

```json
{"revision_id":"...","node_mac":"...","seq":1,
 "files":[{"name":"vda1.ext4.img.zst","sha256":"<hex>","size":123},
          {"name":"disk_geometry.sfdisk","sha256":"<hex>","size":45}]}
```

DEPLOY classification rule: a file named exactly `disk_geometry.sfdisk` is
the geometry; every `*.img.zst` entry is a partition blob whose fstype is the
component after the **last** `.` of the name with the `.img.zst` suffix
stripped (`vda1.ext4.img.zst` → `ext4`). Empty/unknown fstype → fail closed.

File URLs: strip the filename from `artifacts.manifest` to get the prefix,
then `GET $LABM_SERVER<prefix>/<name>`.

Manifest parsing recipe (flat-JSON, sufficient for this shape): split file
objects with `tr '{' '\n'`, keep lines containing `"name"`, and pull each key
with the plumbing helper `json_str <key>` (handles quoted strings and
unquoted numbers alike — `size` is unquoted).

## 7. CAPTURE pipeline (`task_capture` — worker-implemented)

Ordered steps; **any failure aborts the task** (plumbing reports complete(false)):

1. Resolve target disk: `real=$(readlink -f "$LABM_BY_ID_DIR/$TARGET_DEV_ID")`.
2. Enumerate partitions: glob `$LABM_BY_ID_DIR/$TARGET_DEV_ID-part*`; order by
   the numeric suffix after `-part` (strip prefix, `sort -n`, rebuild).
   **Zero partitions → fail.** For each partition, resolve its real path and
   probe `fstype=$(blkid -s TYPE -o value <real>)`; **empty fstype → fail**
   (probe all partitions before streaming anything).
3. **NTFS dirty-bit guard (US-008).** For every partition whose probed fstype
   is `ntfs`, run `ntfsfix -n <real>` (no-action: read-only, writes nothing)
   and **fail closed** — with a descriptive, operator-actionable error — when:
   - the output reports the volume **dirty** or **hibernated** (the image would
     carry a broken Windows boot state into every lab session), or
   - `ntfsfix` exits non-zero / prints nothing usable (**state cannot be
     determined** — never guess), or
   - an NTFS partition is present but `ntfsfix` is **not bundled** (cannot
     verify cleanliness).
   This runs **before** any geometry dump or stream. A clean NTFS volume (and
   disks with no NTFS partitions at all) proceed unchanged.
4. Dump geometry: `sfdisk -d <real> > "$LABM_SCRATCH_DIR/disk_geometry.sfdisk"`.
5. Stream geometry: `stream_blob disk_geometry.sfdisk <that file>`.
6. Per partition, in numeric order — **two-stage** (see deviation note):
   - `partclone.<fstype> -c -s <part-real> -o - > "$SCRATCH/<kpart>.raw"`
   - `zstd -c "$SCRATCH/<kpart>.raw" > "$SCRATCH/<kpart>.<fstype>.img.zst"`
   - `rm -f "$SCRATCH/<kpart>.raw"` (free RAM early)
   - `stream_blob <kpart>.<fstype>.img.zst <that file>`

**Deliberate deviation from the PRD's literal `partclone | zstd` pipe:**
busybox ash has no `pipefail`, so in `partclone … -o - | zstd -c > f` a
mid-stream partclone failure would be masked by zstd's success and a truncated
image would be promoted with a matching digest — silent corruption. The
two-stage form produces byte-identical output (same digests, same names) and
checks every stage explicitly. DEPLOY keeps the literal pipe (§8) because
there the blobs are digest-pre-verified and the pipe's final command (partclone)
is the one whose status matters. This deviation is recorded in progress.txt.

## 8. DEPLOY pipeline (`task_deploy` — worker-implemented)

**Verify-everything-before-writing-anything** (fail closed, no partial writes):

1. `MANIFEST_URL` must be non-empty (else fail — DEPLOY without a manifest).
2. Fetch manifest: `curl -sf -o "$SCRATCH/manifest.json" "$LABM_SERVER$MANIFEST_URL"`.
   Parse `files[]` (§6 recipe). No file entries → fail.
3. For each entry: fetch `$LABM_SERVER<prefix>/<name>` into scratch, then
   verify `sha256sum` and `wc -c` against the manifest values. **Any mismatch
   or fetch failure → fail before any device write.**
4. Geometry: `$SCRATCH/disk_geometry.sfdisk` must exist and be non-empty, then
   `sfdisk --force <target-real> < "$SCRATCH/disk_geometry.sfdisk"`.
5. Map blobs → target partitions: partition blobs sorted by name (C locale,
   `LC_ALL=C sort`) against the target machine's `$BY_ID_DIR/<target>-part*`
   entries ordered by numeric suffix. **Count mismatch → fail.** (Real-world
   note: after `sfdisk --force` the kernel may need a partition-table re-read
   before new `-part*` nodes appear; fixture-based verification uses stable
   by-id entries — the packaging gap is documented in progress.txt.)
6. Per mapped pair, in order:
   `zstd -d -c "$SCRATCH/<blob>" | partclone.<fstype> -r -s - -o <part-real>`
   (pipe status = partclone's, which is checked; blobs are digest-verified so
   zstd cannot fail on valid input).
7. **UEFI NVRAM boot-entry guard (US-008).** After every blob is restored, if
   the node booted via UEFI (`$LABM_EFI_DIR` exists):
   - Locate the restored ESP: the first partition whose `blkid -s TYPE` is
     `vfat`; read its partition number and `blkid -s PARTUUID`.
   - Snapshot `efibootmgr -v` and **verify** that some NVRAM entry references
     the restored ESP's PARTUUID (case-insensitive). If so, the machine is
     bootable — done.
   - If no entry references the restored ESP (NVRAM wiped, or still pointing at
     a stale ESP UUID from a different source disk), **restore** the known
     vendor boot entries with
     `efibootmgr --create --disk <target-real> --part <esp> --label <label>
     --loader <path> --unicode` for Windows Boot Manager
     (`/EFI/Microsoft/Boot/bootmgfw.efi`), Fedora (`/EFI/fedora/shim.efi`),
     ubuntu (`/EFI/ubuntu/shimx64.efi`), and the universal removable fallback
     `/EFI/BOOT/BOOTX64.EFI`. Entries already present are left untouched.

   **This step is deliberately non-fatal.** The payload is already restored and
   digest-intact, so a failure here (no vfat ESP found, `efibootmgr` not
   bundled, or `--create` failing) is logged as a WARNING and the DEPLOY still
   reports success — the worst case is falling back to the firmware boot menu,
   not a corrupted image. BIOS nodes skip the step entirely. (Recreating the
   full vendor list is best-effort bootability recovery; OS-targeted entry
   selection is future work pending real-hardware validation.)

## 9. Fail-closed rule table

| Failure point | Action |
|---|---|
| Missing/incomplete kernel args | reboot -f, **no API calls** |
| No carrier interface / udhcpc failure | reboot -f, no API calls |
| verify network error or 403/non-2xx | reboot -f, **no complete** (lease invalid/consumed) |
| Target disk absent after verify | complete(false) + reboot -f |
| Unknown mode | complete(false) + reboot -f |
| Zero partitions (CAPTURE) | complete(false) + reboot -f |
| Unknown/empty fstype (CAPTURE) | complete(false) + reboot -f, before any stream |
| NTFS dirty/hibernated, state undeterminable, or `ntfsfix` missing (CAPTURE) | complete(false) + reboot -f, **before geometry dump/stream**, with a descriptive error (§7 step 3) |
| sfdisk dump failure (CAPTURE) | complete(false) + reboot -f |
| partclone/zstd failure (CAPTURE) | complete(false) + reboot -f |
| Any stream failure | abort immediately: complete(false) + reboot -f |
| Manifest missing/unparseable/empty (DEPLOY) | complete(false) + reboot -f |
| Artifact fetch/digest/size mismatch (DEPLOY) | complete(false) + reboot -f, **before any device write** |
| Geometry missing/empty (DEPLOY) | complete(false) + reboot -f |
| sfdisk apply failure / blob-partition count mismatch | complete(false) + reboot -f |
| partclone restore failure | complete(false) + reboot -f |
| NVRAM guard: no ESP found / `efibootmgr` missing / `--create` failure (DEPLOY, UEFI) | **non-fatal** — log WARNING, DEPLOY still succeeds (§8 step 7); operator falls back to the firmware boot menu |
| complete() call itself fails | log warning + reboot -f (best effort) |

## 10. File ownership rules (binding for the implementing agent)

- **Orchestrator-owned, do not edit:** everything in `worker/rootfs/init`
  above the `WORKER` banner, all of `worker/test/**`, this SPEC,
  `worker/Makefile`.
- **Worker-implemented:** `task_capture`, `task_deploy`, and any new helper
  functions added **below** the `WORKER` banner in `worker/rootfs/init`.
- Gates (all must exit 0): `make -C worker check` (shellcheck, busybox
  dialect), `make -C worker test` (fixture harness), `make -C worker
  check-rootfs` (assembles `worker/build/worker.cpio.gz`), plus root
  `make vet test shellcheck`.
- Commit message: `feat(US-005): ephemeral BusyBox initramfs worker`.
