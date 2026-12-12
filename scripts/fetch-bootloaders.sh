#!/bin/sh
# fetch-bootloaders.sh -- download real iPXE bootloaders from boot.ipxe.org
#
# iPXE version 2.0.0+ (g53685), fetched 2026-12-12.
#   ipxe.efi      -> x86_64-efi/ipxe.efi  (1,170,432 bytes)
#   undionly.kpxe -> root undionly.kpxe   (80,939 bytes)
#
# boot.ipxe.org 404s requests without a browser User-Agent, so a browser
# UA is sent. Downloads land in a temp file and are only moved into place
# after the sha256 matches, so a failed fetch never clobbers the
# committed assets.
#
# Usage:  sh scripts/fetch-bootloaders.sh
#
# sha256sums (authoritative):
#   ipxe.efi     8d7b9d358b7ca4327d11cac197b9e5e21d65163947fefe6965c33370b86ad7b9
#   undionly.kpxe 3cbebdef1abb6f6d844a9f348e4e2c041108404962341005ebe678dd2c93b50c

set -eu

ASSET_DIR="$(cd "$(dirname "$0")/../internal/tftp/assets" && pwd)"
BASE_URL="https://boot.ipxe.org"
BROWSER_UA="Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"

fetch() {
    url="$1"
    dst="$2"
    sha256exp="$3"
    printf "Fetching %s ...\n" "$dst"
    tmp="$(mktemp "$dst.XXXXXX")"
    if ! curl -f -s -L -A "$BROWSER_UA" -o "$tmp" "$url"; then
        rm -f "$tmp"
        printf "FETCH FAILED for %s\n" "$url" >&2
        exit 1
    fi
    actual_sha=$(sha256sum "$tmp" | cut -d' ' -f1)
    if [ "$actual_sha" != "$sha256exp" ]; then
        printf "SHA256 MISMATCH for %s:\n" "$dst"
        printf "  expected %s\n" "$sha256exp"
        printf "  got      %s\n" "$actual_sha"
        rm -f "$tmp"
        exit 1
    fi
    mv "$tmp" "$dst"
    printf "  OK %s (%d bytes)\n" "$dst" "$(wc -c < "$dst")"
}

mkdir -p "$ASSET_DIR"

fetch "${BASE_URL}/x86_64-efi/ipxe.efi" \
     "$ASSET_DIR/ipxe.efi" \
     "8d7b9d358b7ca4327d11cac197b9e5e21d65163947fefe6965c33370b86ad7b9"
fetch "${BASE_URL}/undionly.kpxe" \
     "$ASSET_DIR/undionly.kpxe" \
     "3cbebdef1abb6f6d844a9f348e4e2c041108404962341005ebe678dd2c93b50c"

printf "\nAll assets fetched and verified.\n"
