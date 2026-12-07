// Package wol builds and broadcasts Wake-on-LAN magic packets (US-007).
//
// A magic packet is 102 bytes: six 0xFF bytes ("preamble") followed by
// sixteen repetitions of the target's 48-bit MAC address. NICs ignore
// anything that does not match this layout exactly, so the builder is pure
// and unit-tested byte-for-byte; transmission is abstracted behind Sender
// so tests can capture frames without touching the network.
package wol

import (
	"fmt"
	"net"
	"strconv"
	"syscall"
)

// DefaultAddr is the broadcast destination magic packets are sent to.
const DefaultAddr = "255.255.255.255:9"

const (
	preambleLen = 6
	repeatLen   = 16
	macLen      = 6

	// PacketLen is the total magic-packet size: 102 bytes.
	PacketLen = preambleLen + repeatLen*macLen
)

// Sender transmits one raw magic packet. The production implementation is
// UDPSender; tests substitute a recorder.
type Sender interface {
	Send(packet []byte) error
}

// ParseMAC accepts the MAC forms labmanager deals with — colon- and
// hyphen-separated pairs, bare 12-digit hex, and Cisco dotted triples —
// case-insensitively, and returns the 6-byte hardware address. Separator
// characters are skipped rather than positionally validated; WoL targeting
// is lenient by design (a typo'd MAC simply never wakes anything).
func ParseMAC(raw string) (net.HardwareAddr, error) {
	clean := make([]byte, 0, 12)
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		switch {
		case c == ':' || c == '-' || c == '.':
			continue
		case (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'):
			clean = append(clean, c)
		case c == ' ' || c == '\t':
			// Surrounding (or stray) whitespace is tolerated, matching
			// store.NormalizeMAC; interior separators must be real ones.
			continue
		default:
			return nil, fmt.Errorf("wol: invalid MAC %q", raw)
		}
	}
	if len(clean) != 2*macLen {
		return nil, fmt.Errorf("wol: invalid MAC %q", raw)
	}
	hw := make(net.HardwareAddr, macLen)
	for i := range hw {
		b, err := strconv.ParseUint(string(clean[2*i:2*i+2]), 16, 8)
		if err != nil {
			return nil, fmt.Errorf("wol: invalid MAC %q", raw)
		}
		hw[i] = byte(b)
	}
	return hw, nil
}

// MagicPacket builds the 102-byte WoL magic packet for rawMAC.
func MagicPacket(rawMAC string) ([]byte, error) {
	hw, err := ParseMAC(rawMAC)
	if err != nil {
		return nil, err
	}
	pkt := make([]byte, PacketLen)
	for i := 0; i < preambleLen; i++ {
		pkt[i] = 0xFF
	}
	for i := 0; i < repeatLen; i++ {
		copy(pkt[preambleLen+i*macLen:], hw)
	}
	return pkt, nil
}

// UDPSender broadcasts magic packets over UDP with SO_BROADCAST.
type UDPSender struct {
	// Addr is the destination (host:port); empty means DefaultAddr.
	Addr string
}

// Send dials the destination, enables broadcast on the socket, writes the
// packet, and closes. Each packet gets a fresh connection: a lab switch
// sends a handful of packets, and holding sockets open buys nothing.
func (u *UDPSender) Send(packet []byte) error {
	addr := u.Addr
	if addr == "" {
		addr = DefaultAddr
	}
	ua, err := net.ResolveUDPAddr("udp4", addr)
	if err != nil {
		return fmt.Errorf("wol: resolve %s: %w", addr, err)
	}
	conn, err := net.DialUDP("udp4", nil, ua)
	if err != nil {
		return fmt.Errorf("wol: dial %s: %w", addr, err)
	}
	defer conn.Close()

	// Enable SO_BROADCAST on the socket: without it the kernel refuses to
	// send to 255.255.255.255 (EPERM).
	sc, err := conn.SyscallConn()
	if err != nil {
		return fmt.Errorf("wol: syscall conn %s: %w", addr, err)
	}
	var broadcastErr error
	if err := sc.Control(func(fd uintptr) {
		broadcastErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_BROADCAST, 1)
	}); err != nil {
		return fmt.Errorf("wol: control %s: %w", addr, err)
	}
	if broadcastErr != nil {
		return fmt.Errorf("wol: set broadcast on %s: %w", addr, broadcastErr)
	}

	n, err := conn.Write(packet)
	if err != nil {
		return fmt.Errorf("wol: write %s: %w", addr, err)
	}
	if n != len(packet) {
		return fmt.Errorf("wol: short write to %s: %d/%d bytes", addr, n, len(packet))
	}
	return nil
}
