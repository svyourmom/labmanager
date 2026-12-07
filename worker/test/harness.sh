#!/bin/sh
# labmanager worker fixture harness (US-005).
#
# Drives worker/rootfs/init under `busybox ash` with the stub tools in
# worker/test/stubs/ first on PATH. Every case gets an isolated fixture
# directory (LABM_TEST_DIR) and overridable LABM_* paths (worker/SPEC.md §3),
# then asserts on the request logs the stubs wrote.
#
# This file is part of the test contract: workers must NOT edit it (or
# worker/test/**, or worker/SPEC.md). Report suspected harness bugs instead.
#
# Run: make -C worker test   (or ./test/harness.sh directly)

set -u

# CDPATH would make relative `cd` search extra paths; unset for determinism.
unset CDPATH
ROOT=$(cd -- "$(dirname -- "$0")/../.." && pwd)
WORKER="$ROOT/worker"
STUBS="$WORKER/test/stubs"
HARNESS_TMP=${LABM_HARNESS_TMP:-${TMPDIR:-/tmp}/labmanager-worker-harness}

TARGET=LABMDISK0001
MAC=AA:BB:CC:DD:EE:01
SERVER=http://10.0.0.5:8080

CASE=
DIR=
FX=
LOGD=
INIT_RC=
PASS=0
FAIL=0
FAILED=

# ---------------------------------------------------------------- helpers

new_case() {
	CASE="$1"
	DIR="$HARNESS_TMP/$CASE"
	rm -rf "$DIR"
	mkdir -p "$DIR/log" "$DIR/fixtures" "$DIR/devs" \
		"$DIR/by-id" "$DIR/scratch" "$DIR/sysfs"
	FX="$DIR/fixtures"
	LOGD="$DIR/log"
	export LABM_TEST_DIR="$DIR"
	export LABM_CMDLINE_FILE="$DIR/cmdline"
	export LABM_BY_ID_DIR="$DIR/by-id"
	export LABM_SCRATCH_DIR="$DIR/scratch"
	export LABM_SYSFS_NET="$DIR/sysfs"
	export LABM_IFACE=eth0
	# US-008: UEFI firmware dir. Defaults to a non-existent path (non-UEFI);
	# UEFI cases create it to simulate an EFI-booted node.
	export LABM_EFI_DIR="$DIR/sysfs/firmware/efi"
	write_cmdline full
}

write_cmdline() {
	case "$1" in
	full)
		printf 'labmanager.server=%s labmanager.token=TOK-%s labmanager.mac=%s console=ttyS0\n' \
			"$SERVER" "$CASE" "$MAC" > "$LABM_CMDLINE_FILE"
		;;
	bare) printf 'console=ttyS0 quiet\n' > "$LABM_CMDLINE_FILE" ;;
	esac
}

# make_devices full|diskonly — by-id entries + backing "block devices".
make_devices() {
	printf 'DISK-BYTES' > "$DIR/devs/vda"
	ln -s "$DIR/devs/vda" "$DIR/by-id/$TARGET"
	if [ "$1" = full ]; then
		printf 'PART1-BYTES' > "$DIR/devs/vda1"
		printf 'PART2-BYTES' > "$DIR/devs/vda2"
		ln -s "$DIR/devs/vda1" "$DIR/by-id/$TARGET-part1"
		ln -s "$DIR/devs/vda2" "$DIR/by-id/$TARGET-part2"
	fi
}

# sysfs with eth0 down (carrier=0), eth1 up (carrier=1).
make_sysfs_updown() {
	mkdir -p "$DIR/sysfs/eth0" "$DIR/sysfs/eth1"
	printf '0\n' > "$DIR/sysfs/eth0/carrier"
	printf '1\n' > "$DIR/sysfs/eth1/carrier"
}

write_verify_capture() {
	printf '0\n{"mode":"CAPTURE","target_dev_id":"%s","artifacts":{}}\n' \
		"$TARGET" > "$FX/verify"
}

write_verify_deploy() {
	printf '0\n{"mode":"DEPLOY","target_dev_id":"%s","revision_id":"REV-1","artifacts":{"manifest":"/api/v1/images/lab1/%s/rev_1/manifest.json"}}\n' \
		"$TARGET" "$MAC" > "$FX/verify"
}

run_init() {
	(
		export PATH="$STUBS:$PATH"
		busybox ash "$WORKER/rootfs/init"
	) > "$DIR/log/init.out" 2>&1
	INIT_RC=$?
}

ok() { PASS=$((PASS + 1)); }
bad() {
	FAIL=$((FAIL + 1))
	FAILED="$FAILED $CASE"
	printf '    FAIL: %s\n' "$*"
}

assert_eq() {
	if [ "$1" = "$2" ]; then ok; else bad "$3: got '$1', want '$2'"; fi
}

assert_grep() { # pattern file msg
	if grep -q -- "$1" "$2" 2>/dev/null; then ok; else bad "$3"; fi
}

assert_nogrep() { # pattern file msg
	if grep -q -- "$1" "$2" 2>/dev/null; then bad "$3"; else ok; fi
}

count_lines() { # pattern file
	if [ -f "$2" ]; then grep -c -- "$1" "$2"; else printf '0'; fi
}

assert_exit0_reboot() {
	assert_eq "$INIT_RC" 0 "init exit status (see log/init.out)"
	if [ -f "$LOGD/rebooted" ]; then ok; else bad "worker never reached reboot -f"; fi
}

# ---------------------------------------------------------------- capture

case_capture_happy() {
	new_case capture_happy
	make_devices full
	write_verify_capture
	printf 'ext4\n' > "$FX/blkid.vda1"
	printf 'ext4\n' > "$FX/blkid.vda2"
	printf 'label: gpt\nunit: sectors\nfirst-lba: 34\n' > "$FX/sfdisk.dump"
	dd if=/dev/urandom of="$FX/pc.save.bytes" bs=256 count=1 2>/dev/null

	run_init

	assert_exit0_reboot
	assert_grep 'VERIFY method=POST token=TOK-capture_happy' \
		"$LOGD/curl.log" "verify call missing/wrong token"
	assert_grep 'SFDISK_DUMP' "$LOGD/sfdisk.log" "sfdisk -d dump missing"
	# SPEC §7 order: geometry streams first (n=0), then partitions in order.
	assert_grep 'STREAM n=0 .*name=disk_geometry.sfdisk' \
		"$LOGD/curl.log" "geometry not the first stream"
	assert_grep 'STREAM n=1 .*name=vda1.ext4.img.zst' \
		"$LOGD/curl.log" "vda1 blob stream missing"
	assert_grep 'STREAM n=2 .*name=vda2.ext4.img.zst' \
		"$LOGD/curl.log" "vda2 blob stream missing"
	assert_eq "$(count_lines 'PARTCLONE mode=save' "$LOGD/partclone.log")" \
		2 "partclone save count"
	assert_grep 'PARTCLONE mode=save fs=ext4 src=.*devs/vda1 ' \
		"$LOGD/partclone.log" "vda1 not saved via partclone.ext4"

	# Geometry body must equal the sfdisk dump fixture.
	if cmp -s "$LOGD/stream-body-0-disk_geometry.sfdisk.bin" "$FX/sfdisk.dump"; then
		ok
	else
		bad "streamed geometry != sfdisk dump fixture"
	fi

	# Strong invariant: every streamed body's real digest/size equals what
	# the worker declared in X-SHA256/X-Size (SPEC §5.2).
	for b in "$LOGD"/stream-body-*.bin; do
		[ -f "$b" ] || continue
		base=$(basename "$b")
		n=$(printf '%s' "$base" | sed 's/^stream-body-//;s/-.*//')
		line=$(grep "^STREAM n=$n " "$LOGD/curl.log")
		want_sum=$(printf '%s' "$line" | sed 's/.*sha256=//;s/ size=.*//')
		want_size=$(printf '%s' "$line" | sed 's/.*size=//')
		got_sum=$(sha256sum "$b" | cut -d' ' -f1)
		got_size=$(wc -c < "$b")
		assert_eq "$got_sum" "$want_sum" "stream $base X-SHA256"
		assert_eq "$got_size" "$want_size" "stream $base X-Size"
	done

	# Partition blobs must decompress to exactly what partclone produced.
	if zstd -d -c "$LOGD/stream-body-1-vda1.ext4.img.zst.bin" 2>/dev/null |
		cmp -s - "$FX/pc.save.bytes"; then
		ok
	else
		bad "vda1 blob != zstd(partclone save output)"
	fi

	assert_grep 'COMPLETE .*"success":true' "$LOGD/curl.log" "complete(true) missing"
}

case_stream_rejected() {
	new_case stream_rejected
	make_devices full
	write_verify_capture
	printf 'ext4\n' > "$FX/blkid.vda1"
	printf 'ext4\n' > "$FX/blkid.vda2"
	printf 'label: dos\n' > "$FX/sfdisk.dump"
	printf '22\n{"error":"checksum mismatch"}\n' > "$FX/stream"

	run_init

	assert_exit0_reboot
	assert_eq "$(count_lines '^STREAM' "$LOGD/curl.log")" \
		1 "must abort immediately after first rejected stream"
	assert_grep 'COMPLETE .*"success":false' "$LOGD/curl.log" "complete(false) missing"
}

case_zero_partitions() {
	new_case zero_partitions
	make_devices diskonly
	write_verify_capture

	run_init

	assert_exit0_reboot
	assert_grep 'COMPLETE .*"success":false' "$LOGD/curl.log" "complete(false) missing"
	assert_nogrep 'STREAM' "$LOGD/curl.log" "must not stream with zero partitions"
	assert_nogrep 'SFDISK_DUMP' "$LOGD/sfdisk.log" \
		"must fail closed before dumping geometry"
}

case_unknown_fstype() {
	new_case unknown_fstype
	make_devices full
	write_verify_capture
	# No blkid.vda1 fixture → vda1 reports an unknown filesystem.
	printf 'ext4\n' > "$FX/blkid.vda2"

	run_init

	assert_exit0_reboot
	assert_grep 'COMPLETE .*"success":false' "$LOGD/curl.log" "complete(false) missing"
	assert_nogrep 'STREAM' "$LOGD/curl.log" "must fail closed before any stream"
	assert_nogrep 'PARTCLONE' "$LOGD/partclone.log" "must not save with unknown fstype"
}

# --- US-008: NTFS dirty-bit capture guardrail -------------------------------

case_capture_ntfs_dirty() {
	new_case capture_ntfs_dirty
	make_devices full
	write_verify_capture
	printf 'ntfs\n' > "$FX/blkid.vda1"
	printf 'ext4\n' > "$FX/blkid.vda2"
	# vda1 is an NTFS volume flagged dirty → capture must abort first.
	printf 'Checking NTFS volume...\nVolume is dirty. Please run chkdsk.\n' > "$FX/ntfsfix.vda1"
	printf 'label: gpt\nunit: sectors\nfirst-lba: 34\n' > "$FX/sfdisk.dump"

	run_init

	assert_exit0_reboot
	assert_grep 'NTFSFIX dev=vda1 noaction=yes' "$LOGD/ntfsfix.log" \
		"ntfsfix -n not run on the NTFS partition"
	assert_grep 'dirty or hibernated' "$LOGD/init.out" \
		"descriptive dirty-NTFS error missing"
	assert_grep 'COMPLETE .*"success":false' "$LOGD/curl.log" "complete(false) missing"
	assert_nogrep 'SFDISK_DUMP' "$LOGD/sfdisk.log" \
		"must fail closed before dumping geometry"
	assert_nogrep 'STREAM' "$LOGD/curl.log" "must abort before any stream"
	assert_nogrep 'PARTCLONE' "$LOGD/partclone.log" \
		"must not save with a dirty NTFS volume"
}

case_capture_ntfs_clean() {
	new_case capture_ntfs_clean
	make_devices full
	write_verify_capture
	printf 'ntfs\n' > "$FX/blkid.vda1"
	printf 'ext4\n' > "$FX/blkid.vda2"
	printf 'NTFS volume is clean.\n' > "$FX/ntfsfix.vda1"
	printf 'label: gpt\nunit: sectors\nfirst-lba: 34\n' > "$FX/sfdisk.dump"
	dd if=/dev/urandom of="$FX/pc.save.bytes" bs=256 count=1 2>/dev/null

	run_init

	assert_exit0_reboot
	assert_grep 'NTFSFIX dev=vda1 noaction=yes' "$LOGD/ntfsfix.log" \
		"ntfsfix -n not run on the NTFS partition"
	assert_grep 'is clean' "$LOGD/init.out" "clean NTFS not logged"
	assert_grep 'PARTCLONE mode=save fs=ntfs' "$LOGD/partclone.log" \
		"clean NTFS partition not saved"
	assert_grep 'COMPLETE .*"success":true' "$LOGD/curl.log" \
		"clean NTFS should capture successfully"
}

case_capture_ntfs_cannot_determine() {
	new_case capture_ntfs_cannot_determine
	make_devices full
	write_verify_capture
	printf 'ntfs\n' > "$FX/blkid.vda1"
	printf 'ext4\n' > "$FX/blkid.vda2"
	# ntfsfix exits non-zero with no usable output → state unknown → fail closed.
	: > "$FX/ntfsfix.vda1.fail"

	run_init

	assert_exit0_reboot
	assert_grep 'could not determine' "$LOGD/init.out" \
		"descriptive cannot-determine error missing"
	assert_grep 'COMPLETE .*"success":false' "$LOGD/curl.log" "complete(false) missing"
	assert_nogrep 'STREAM' "$LOGD/curl.log" "must abort before any stream"
	assert_nogrep 'PARTCLONE' "$LOGD/partclone.log" \
		"must not save when NTFS state is unknown"
}

# ---------------------------------------------------------------- deploy

# stage_deploy_artifacts — plaintext blobs + zstd-compressed GET fixtures +
# geometry. $1: manifest digest override for vda1 ("" = correct digest).
stage_deploy_artifacts() {
	yes 'BLOB-ONE-DATA' | head -n 30 > "$DIR/plain.vda1"
	yes 'BLOB-TWO-DATA' | head -n 40 > "$DIR/plain.vda2"
	printf 'label: gpt\nunit: sectors\nfirst-lba: 34\n' > "$DIR/geom"

	zstd -c "$DIR/plain.vda1" > "$FX/get.vda1.ext4.img.zst" 2>/dev/null
	zstd -c "$DIR/plain.vda2" > "$FX/get.vda2.ext4.img.zst" 2>/dev/null
	cp "$DIR/geom" "$FX/get.disk_geometry.sfdisk"

	if [ -n "$1" ]; then
		s1="$1"
	else
		s1=$(sha256sum "$FX/get.vda1.ext4.img.zst" | cut -d' ' -f1)
	fi
	n1=$(wc -c < "$FX/get.vda1.ext4.img.zst")
	s2=$(sha256sum "$FX/get.vda2.ext4.img.zst" | cut -d' ' -f1)
	n2=$(wc -c < "$FX/get.vda2.ext4.img.zst")
	sg=$(sha256sum "$FX/get.disk_geometry.sfdisk" | cut -d' ' -f1)
	ng=$(wc -c < "$FX/get.disk_geometry.sfdisk")

	printf '{"revision_id":"REV-1","node_mac":"%s","seq":1,"files":[{"name":"vda1.ext4.img.zst","sha256":"%s","size":%s},{"name":"vda2.ext4.img.zst","sha256":"%s","size":%s},{"name":"disk_geometry.sfdisk","sha256":"%s","size":%s}]}\n' \
		"$MAC" "$s1" "$n1" "$s2" "$n2" "$sg" "$ng" > "$DIR/manifest.json"
	{ printf '0\n'; cat "$DIR/manifest.json"; } > "$FX/get.manifest.json"
}

case_deploy_happy() {
	new_case deploy_happy
	make_devices full
	write_verify_deploy
	stage_deploy_artifacts ""

	run_init

	assert_exit0_reboot
	assert_grep 'GET .*manifest.json' "$LOGD/curl.log" "manifest not fetched"
	assert_grep 'GET .*vda1.ext4.img.zst' "$LOGD/curl.log" "vda1 blob not fetched"
	assert_grep 'GET .*vda2.ext4.img.zst' "$LOGD/curl.log" "vda2 blob not fetched"
	assert_grep 'GET .*disk_geometry.sfdisk' "$LOGD/curl.log" "geometry not fetched"
	assert_grep 'SFDISK_APPLY dev=.*bytes=[1-9]' "$LOGD/sfdisk.log" \
		"geometry not applied (empty or missing stdin)"
	assert_eq "$(count_lines 'PARTCLONE mode=restore' "$LOGD/partclone.log")" \
		2 "partclone restore count"
	# Blobs sorted by name map to partitions by index: vda1→part1, vda2→part2.
	if cmp -s "$LOGD/restore-0-ext4.bin" "$DIR/plain.vda1"; then
		ok
	else
		bad "first restore != decompressed vda1 blob"
	fi
	if cmp -s "$LOGD/restore-1-ext4.bin" "$DIR/plain.vda2"; then
		ok
	else
		bad "second restore != decompressed vda2 blob"
	fi
	assert_grep 'COMPLETE .*"success":true' "$LOGD/curl.log" "complete(true) missing"
}

case_deploy_digest_mismatch() {
	new_case deploy_digest_mismatch
	make_devices full
	write_verify_deploy
	# 64-char all-zeros digest for vda1 — verification must fail closed
	# before any device write (SPEC §8–§9).
	stage_deploy_artifacts "0000000000000000000000000000000000000000000000000000000000000000"

	run_init

	assert_exit0_reboot
	assert_grep 'GET .*manifest.json' "$LOGD/curl.log" "manifest not fetched"
	assert_nogrep 'SFDISK_APPLY' "$LOGD/sfdisk.log" \
		"must not apply geometry before all digests verify"
	assert_nogrep 'PARTCLONE' "$LOGD/partclone.log" \
		"must not restore before all digests verify"
	assert_grep 'COMPLETE .*"success":false' "$LOGD/curl.log" "complete(false) missing"
}

# --- US-008: UEFI NVRAM boot-entry guardrail --------------------------------

case_deploy_uefi_nvram_restore() {
	new_case deploy_uefi_nvram_restore
	mkdir -p "$DIR/sysfs/firmware/efi" # UEFI-booted node
	make_devices full
	write_verify_deploy
	stage_deploy_artifacts ""
	# vda1 is the restored ESP (vfat) with a PARTUUID; vda2 is data.
	printf 'vfat\n' > "$FX/blkid.vda1"
	printf '1111ABCD-2222-3333-4444-555566667777\n' > "$FX/blkid.vda1.partuuid"
	printf 'ext4\n' > "$FX/blkid.vda2"
	# NVRAM has an entry, but it references a stale ESP UUID → must recreate.
	printf 'BootCurrent: 0000\nTimeout: 0 seconds\nBootOrder: 0001\nBoot0001* Stale HD(0,GPT,deadbeef-0000-0000-0000-000000000000,0x1000,0x10000)/File(\\EFI\\old.efi)\n' >"$FX/efibootmgr.v"

	run_init

	assert_exit0_reboot
	assert_grep 'restored ESP is partition 1' "$LOGD/init.out" "ESP not detected"
	assert_grep 'EFIBOOTMGR mode=verbose' "$LOGD/efibootmgr.log" "efibootmgr -v not run"
	# Vendor boot entries must be recreated against the restored ESP (part 1).
	assert_grep 'EFIBOOTMGR mode=create .*part=1 .*label=Windows Boot Manager .*loader=/EFI/Microsoft/Boot/bootmgfw.efi' \
		"$LOGD/efibootmgr.log" "Windows Boot Manager not recreated"
	assert_grep 'EFIBOOTMGR mode=create .*part=1 .*label=linux-fallback .*loader=/EFI/BOOT/BOOTX64.EFI' \
		"$LOGD/efibootmgr.log" "removable-fallback entry not recreated"
	assert_grep 'COMPLETE .*"success":true' "$LOGD/curl.log" \
		"deploy must still succeed (NVRAM step is non-fatal)"
}

case_deploy_uefi_nvram_verified() {
	new_case deploy_uefi_nvram_verified
	mkdir -p "$DIR/sysfs/firmware/efi" # UEFI-booted node
	make_devices full
	write_verify_deploy
	stage_deploy_artifacts ""
	printf 'vfat\n' > "$FX/blkid.vda1"
	printf 'AAAA1111-BBBB-2222-CCCC-DDDDEEEEFFFF\n' > "$FX/blkid.vda1.partuuid"
	printf 'ext4\n' > "$FX/blkid.vda2"
	# NVRAM already references the restored ESP (case-insensitive match).
	printf 'BootCurrent: 0000\nBoot0000* Windows Boot Manager HD(1,GPT,aaaa1111-bbbb-2222-cccc-ddddeeeeffff,0x800,0x100000)/File(\\EFI\\Microsoft\\Boot\\bootmgfw.efi)\n' >"$FX/efibootmgr.v"

	run_init

	assert_exit0_reboot
	assert_grep 'verified' "$LOGD/init.out" "NVRAM not verified against the restored ESP"
	assert_nogrep 'mode=create' "$LOGD/efibootmgr.log" \
		"must not recreate entries when NVRAM already references the ESP"
	assert_grep 'COMPLETE .*"success":true' "$LOGD/curl.log" "deploy should succeed"
}

case_deploy_bios_skip_nvram() {
	new_case deploy_bios_skip_nvram
	# LABM_EFI_DIR points at a non-existent path → non-UEFI (BIOS) node.
	make_devices full
	write_verify_deploy
	stage_deploy_artifacts ""
	printf 'ext4\n' > "$FX/blkid.vda1"
	printf 'ext4\n' > "$FX/blkid.vda2"

	run_init

	assert_exit0_reboot
	assert_grep 'not a UEFI node' "$LOGD/init.out" "non-UEFI skip not logged"
	assert_nogrep 'EFIBOOTMGR' "$LOGD/efibootmgr.log" \
		"must not touch NVRAM on a BIOS node"
	assert_grep 'COMPLETE .*"success":true' "$LOGD/curl.log" "deploy should succeed"
}

# ---------------------------------------------------------------- plumbing

case_verify_forbidden() {
	new_case verify_forbidden
	make_devices full
	printf '22\n{"error":"forbidden"}\n' > "$FX/verify"

	run_init

	assert_exit0_reboot
	assert_grep 'UDHPC iface=eth0' "$LOGD/udhcpc.log" "dhcp should precede verify"
	assert_grep 'VERIFY' "$LOGD/curl.log" "verify not attempted"
	assert_nogrep 'STREAM' "$LOGD/curl.log" "must not stream after 403"
	assert_nogrep 'COMPLETE' "$LOGD/curl.log" "must not complete after 403 (lease invalid)"
	assert_nogrep 'GET' "$LOGD/curl.log" "must not fetch after 403"
}

case_target_disk_missing() {
	new_case target_disk_missing
	make_devices full
	# Verify succeeds but names a disk that is not present (PRD AC2).
	printf '0\n{"mode":"DEPLOY","target_dev_id":"LABMDISK9999","revision_id":"REV-1","artifacts":{"manifest":"/api/v1/images/lab1/%s/rev_1/manifest.json"}}\n' \
		"$MAC" > "$FX/verify"

	run_init

	assert_exit0_reboot
	assert_grep 'COMPLETE .*"success":false' "$LOGD/curl.log" "complete(false) missing (AC2)"
	assert_nogrep 'STREAM' "$LOGD/curl.log" "must not stream without target disk"
	assert_nogrep 'GET' "$LOGD/curl.log" "must not fetch without target disk"
}

case_missing_kernel_args() {
	new_case missing_kernel_args
	make_devices full
	write_cmdline bare

	run_init

	assert_exit0_reboot
	assert_nogrep 'UDHPC' "$LOGD/udhcpc.log" "must not dhcp without kernel args"
	assert_nogrep 'VERIFY' "$LOGD/curl.log" "must not verify without kernel args"
	assert_nogrep 'COMPLETE' "$LOGD/curl.log" "must not complete without kernel args"
}

case_dhcp_failure() {
	new_case dhcp_failure
	make_devices full
	write_verify_capture
	: > "$FX/dhcp.fail"

	run_init

	assert_exit0_reboot
	assert_grep 'UDHPC iface=eth0' "$LOGD/udhcpc.log" "udhcpc not attempted"
	assert_nogrep 'VERIFY' "$LOGD/curl.log" "must not verify without network"
	assert_nogrep 'COMPLETE' "$LOGD/curl.log" "must not complete without network"
}

case_iface_autodetect() {
	new_case iface_autodetect
	export LABM_IFACE=
	make_devices full
	make_sysfs_updown
	write_verify_capture

	run_init

	assert_exit0_reboot
	assert_grep 'UDHPC iface=eth1' "$LOGD/udhcpc.log" \
		"must select the interface with carrier=1"
	assert_nogrep 'UDHPC iface=eth0' "$LOGD/udhcpc.log" \
		"must not use the carrier-less interface"
}

# ---------------------------------------------------------------- runner

for c in capture_happy stream_rejected zero_partitions unknown_fstype \
	capture_ntfs_dirty capture_ntfs_clean capture_ntfs_cannot_determine \
	deploy_happy deploy_digest_mismatch \
	deploy_uefi_nvram_restore deploy_uefi_nvram_verified deploy_bios_skip_nvram \
	verify_forbidden target_disk_missing missing_kernel_args \
	dhcp_failure iface_autodetect; do
	before=$FAIL
	printf 'case %-24s ' "$c"
	"case_$c"
	if [ "$FAIL" -eq "$before" ]; then
		printf 'ok\n'
	else
		printf 'FAIL\n'
	fi
done

if [ "$FAIL" -eq 0 ]; then
	rm -rf "$HARNESS_TMP"
else
	printf 'harness fixtures kept in %s\n' "$HARNESS_TMP" >&2
fi

printf '\n%d assertions passed, %d failed\n' "$PASS" "$FAIL"
if [ "$FAIL" -gt 0 ]; then
	printf 'failed cases:%s\n' "$FAILED" >&2
	exit 1
fi
printf 'ALL WORKER FIXTURE CASES PASSED\n'
