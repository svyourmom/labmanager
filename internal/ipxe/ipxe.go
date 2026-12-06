// Package ipxe builds iPXE boot scripts for lab nodes and provides the
// fail-closed body returned when a node is not eligible for boot.
package ipxe

import (
	"fmt"
)

// FailClosedBody is the exact response returned (HTTP 200, text/plain) when a
// node is missing, malformed, unregistered, unsupported arch, or in a
// non-bootable state. It consists of two lines with LF endings.
const FailClosedBody = "#!ipxe\nexit\n"

// ScriptParams holds the values needed to build a chainload iPXE script.
type ScriptParams struct {
	Server string // labmanager server base URL (e.g. "http://10.0.0.1:8080")
	Token  string // single-use lease token
	MAC    string // normalized node MAC (lowercase colon-separated)
	Arch   string // target architecture: "amd64" or "arm64"
}

// BuildScript produces a valid iPXE chainload script that boots the ephemeral
// worker kernel and initramfs with the labmanager kernel arguments. Returns
// an error if any param is empty.
func BuildScript(params ScriptParams) (string, error) {
	if params.Server == "" || params.Token == "" || params.MAC == "" || params.Arch == "" {
		return "", fmt.Errorf("ipxe: build script: all params required (server, token, mac, arch)")
	}
	return fmt.Sprintf(`#!ipxe
kernel /boot/kernel/%[4]s/vmlinuz labmanager.server=%[1]s labmanager.token=%[2]s labmanager.mac=%[3]s console=ttyS0
initrd /boot/initrd/%[4]s/worker.cpio.gz
boot
`, params.Server, params.Token, params.MAC, params.Arch), nil
}

// Bootable reports whether a node in the given state should receive a boot
// script, assuming an active lease exists. States mirror the store's node
// state constants (store.StateArmedCapture / store.StateArmedDeploy); every
// other state — IDLE, STREAMING, ERROR_HALT, or unknown — fails closed.
func Bootable(nodeState string) bool {
	switch nodeState {
	case "ARMED_CAPTURE", "ARMED_DEPLOY":
		return true
	}
	return false
}
