// Package ipxe builds iPXE boot scripts for lab nodes and provides the
// fail-closed body returned when a node is not eligible for boot.
package ipxe

import (
	"fmt"
)

// FailClosedBody is the exact response returned (HTTP 200, text/plain) when a
// node is missing, malformed, unregistered, unsupported arch, or in a
// non-bootable state. It consists of two lines (LF endings, trailing newline).
const FailClosedBody = "#!ipxe\nexit\n"

// ScriptParams holds the values needed to build a chainload iPXE script.
type ScriptParams struct {
	Server string // labmanager server address (e.g. "10.0.0.1")
	Token  string // single-use lease token
	MAC    string // normalized node MAC (lowercase colon-separated)
	Arch   string // target architecture: "amd64" or "arm64"
}

// BuildScript produces a valid iPXE chainload script that boots a kernel
// (and initramfs) with the required arguments. Returns an error if params
// are empty.
func BuildScript(params ScriptParams) (string, error) {
	if params.Server == "" || params.Token == "" || params.MAC == "" || params.Arch == "" {
		return "", fmt.Errorf("ipxe: build script: all params required (server, token, mac, arch)")
	}
	return fmt.Sprintf(`#!ipxe
set labserver %[1]s
set labtoken %[2]s
set labmac %[3]s

kernel /csls/kernels/%[4]s/vmlinuz root=/dev/ram0 console=ttyS0 labmanager.server=%[1]s labmanager.token=%[2]s labmanager.mac=%[3]s
initrd /csls/initrds/%[4]s/initrd.img
boot
`, params.Server, params.Token, params.MAC, params.Arch), nil
}

// HasPendingLease reports whether the given node state permits booting and
// there is an active PENDING lease (hasPending == true).
func HasPendingLease(nodeState string, hasPending bool) bool {
	if !hasPending {
		return false
	}
	switch nodeState {
	case "ARMED_CAPTURE", "ARMED_DEPLOY":
		return true
	}
	return false
}
