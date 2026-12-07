package wol

import (
	"bytes"
	"net"
	"strings"
	"testing"
	"time"
)

// TestMagicPacketFrame verifies the exact 102-byte layout (US-007 AC2):
// six 0xFF preamble bytes followed by sixteen repetitions of the target
// MAC. This is the byte-for-byte contract NICs match on.
func TestMagicPacketFrame(t *testing.T) {
	target := "aa:bb:cc:dd:ee:01"
	pkt, err := MagicPacket(target)
	if err != nil {
		t.Fatalf("MagicPacket(%s): %v", target, err)
	}
	if len(pkt) != PacketLen || PacketLen != 102 {
		t.Fatalf("packet length = %d, want 102", len(pkt))
	}
	// Preamble: six 0xFF bytes.
	for i := 0; i < 6; i++ {
		if pkt[i] != 0xFF {
			t.Fatalf("byte %d = %#x, want 0xFF", i, pkt[i])
		}
	}
	// Body: the MAC repeated sixteen times.
	want := []byte{0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0x01}
	for i := 0; i < 16; i++ {
		got := pkt[6+i*6 : 6+(i+1)*6]
		if !bytes.Equal(got, want) {
			t.Fatalf("repeat %d = %x, want %x", i, got, want)
		}
	}
	// Nothing else may be in the packet.
	if !bytes.Equal(pkt[:6], bytes.Repeat([]byte{0xFF}, 6)) {
		t.Fatal("preamble is not six 0xFF bytes")
	}
	if !bytes.Equal(pkt[6:], bytes.Repeat(want, 16)) {
		t.Fatal("body is not 16x the target MAC")
	}
}

func TestMagicPacketMACForms(t *testing.T) {
	// Every accepted textual form must produce the identical frame.
	canonical := "aa:bb:cc:dd:ee:ff"
	want, err := MagicPacket(canonical)
	if err != nil {
		t.Fatalf("MagicPacket(%s): %v", canonical, err)
	}
	for _, form := range []string{
		"AA:BB:CC:DD:EE:FF",
		"aa-bb-cc-dd-ee-ff",
		"aabb.ccdd.eeff",
		"AABBCCDDEEFF",
		"aa bb cc dd ee ff", // spaces are separators, matching store.NormalizeMAC
		"  aa:bb:cc:dd:ee:ff  ",
	} {
		got, err := MagicPacket(form)
		if err != nil {
			t.Errorf("MagicPacket(%q): %v", form, err)
			continue
		}
		if !bytes.Equal(got, want) {
			t.Errorf("MagicPacket(%q) frame differs from canonical", form)
		}
	}
}

func TestMagicPacketInvalidMAC(t *testing.T) {
	for _, bad := range []string{
		"",
		"not-a-mac",
		"aa:bb:cc:dd:ee",       // too short
		"aa:bb:cc:dd:ee:ff:00", // too long
		"aa:bb:cc:dd:ee:gg",    // non-hex
		"aa:bb:cc:dd:ee/ff",    // slash is not a separator
	} {
		if _, err := MagicPacket(bad); err == nil {
			t.Errorf("MagicPacket(%q): nil error, want rejection", bad)
		}
	}
}

func TestParseMAC(t *testing.T) {
	hw, err := ParseMAC("AA:BB:CC:DD:EE:01")
	if err != nil {
		t.Fatalf("ParseMAC: %v", err)
	}
	if len(hw) != 6 || hw[0] != 0xAA || hw[5] != 0x01 {
		t.Fatalf("ParseMAC = %x", hw)
	}
	if _, err := ParseMAC("zz"); err == nil {
		t.Fatal("ParseMAC(\"zz\"): nil error, want rejection")
	}
}

// TestUDPSenderRoundTrip exercises the real transmission path against a
// local UDP listener (unicast on loopback — broadcast to 255.255.255.255 is
// not guaranteed inside containers, and the wire format is identical).
func TestUDPSenderRoundTrip(t *testing.T) {
	addr, err := net.ResolveUDPAddr("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	conn, err := net.ListenUDP("udp4", addr)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer conn.Close()

	sender := &UDPSender{Addr: conn.LocalAddr().String()}
	pkt, err := MagicPacket("aa:bb:cc:dd:ee:01")
	if err != nil {
		t.Fatalf("MagicPacket: %v", err)
	}
	if err := sender.Send(pkt); err != nil {
		t.Fatalf("Send: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 256)
	n, _, err := conn.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(buf[:n], pkt) {
		t.Fatalf("received %x, want the exact magic packet", buf[:n])
	}
}

func TestUDPSenderBadAddr(t *testing.T) {
	sender := &UDPSender{Addr: "not an addr"}
	if err := sender.Send(make([]byte, PacketLen)); err == nil ||
		!strings.Contains(err.Error(), "resolve") {
		t.Fatalf("Send(bad addr) = %v, want resolve error", err)
	}
}
