package tftp

import (
	"encoding/binary"
	"net"
	"strings"
	"testing"
	"time"
)

func TestDisabledServer(t *testing.T) {
	// New(":none") disables the server.
	if New(":none") != nil {
		t.Error("New(\":none\") should return nil")
	}
	// New("") disables the server.
	if New("") != nil {
		t.Error("New(\"\") should return nil")
	}

	// A nil receiver's Close and Start are no-ops.
	var s *Server
	if err := s.Start(); err != nil {
		t.Errorf("nil Start: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("nil Close: %v", err)
	}
}

func TestNewWithConnNil(t *testing.T) {
	if NewWithConn(nil) != nil {
		t.Error("NewWithConn(nil) should return nil")
	}
}

func TestRRQWithNegotiation(t *testing.T) {
	// Create a server socket and a client socket.
	serverConn, serverAddr, err := listenUDP()
	if err != nil {
		t.Fatalf("listenUDP: %v", err)
	}
	defer serverConn.Close()

	server := NewWithConn(serverConn)
	serverDone := make(chan struct{})
	go func() {
		_ = server.Start()
		close(serverDone)
	}()
	defer server.Close()

	// Create a client socket and connect to the server.
	clientConn, err := net.DialUDP("udp4", nil, serverAddr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer clientConn.Close()

	// Build RRQ with option negotiation for ipxe.efi.
	filename := "ipxe.efi\000"
	options := "blksize\000512\000tsize\0000\000"
	rrq := append(append([]byte{0, 1}, filename...), options...)

	_, err = clientConn.Write(rrq)
	if err != nil {
		t.Fatalf("write RRQ: %v", err)
	}

	// Server responds with OACK (opcode 6) — arrives on client socket.
	oack := make([]byte, 65535)
	n, _, err := clientConn.ReadFromUDP(oack)
	if err != nil {
		t.Fatalf("read OACK: %v", err)
	}
	if n < 4 {
		t.Fatalf("OACK too short: %d bytes", n)
	}
	if binary.BigEndian.Uint16(oack[0:2]) != 6 {
		t.Fatalf("expected OACK (opcode 6), got opcode %d", binary.BigEndian.Uint16(oack[0:2]))
	}

	// Verify OACK contains expected options.
	oackStr := string(oack[2:])
	for _, expected := range []string{"timeout\0008", "blksize\000512", "tsize\000"} {
		if !strings.Contains(oackStr, expected) {
			t.Errorf("OACK missing option %q; OACK raw: %q", expected, oackStr)
		}
	}

	// Client sends ACK(0) to acknowledge options.
	ack0 := []byte{0, 4, 0, 0} // opcode 4 (ACK), block 0
	_, err = clientConn.Write(ack0)
	if err != nil {
		t.Fatalf("write ACK(0): %v", err)
	}

	// Server should send DATA block 1.
	data := make([]byte, 65535)
	n, _, err = clientConn.ReadFromUDP(data)
	if err != nil {
		t.Fatalf("read DATA block 1: %v", err)
	}
	if n < 4 {
		t.Fatalf("DATA too short: %d bytes", n)
	}
	if binary.BigEndian.Uint16(data[0:2]) != 3 {
		t.Fatalf("expected DATA (opcode 3), got opcode %d", binary.BigEndian.Uint16(data[0:2]))
	}
	if binary.BigEndian.Uint16(data[2:4]) != 1 {
		t.Fatalf("expected block 1, got block %d", binary.BigEndian.Uint16(data[2:4]))
	}
}

func TestRRQWithoutNegotiation(t *testing.T) {
	serverConn, serverAddr, err := listenUDP()
	if err != nil {
		t.Fatalf("listenUDP: %v", err)
	}
	defer serverConn.Close()

	server := NewWithConn(serverConn)
	go func() {
		_ = server.Start()
	}()
	defer server.Close()

	clientConn, err := net.DialUDP("udp4", nil, serverAddr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer clientConn.Close()

	// RRQ without options: just "undionly.kpxe\000".
	rrq := []byte{0, 1}
	rrq = append(rrq, "undionly.kpxe\000"...)

	_, err = clientConn.Write(rrq)
	if err != nil {
		t.Fatalf("write RRQ: %v", err)
	}

	// Server sends DATA block 1 directly (no OACK) — arrives on client socket.
	data := make([]byte, 65535)
	_, _, err = clientConn.ReadFromUDP(data)
	if err != nil {
		t.Fatalf("read DATA: %v", err)
	}
	if binary.BigEndian.Uint16(data[0:2]) != 3 {
		t.Fatalf("expected DATA (opcode 3), got opcode %d", binary.BigEndian.Uint16(data[0:2]))
	}
	if binary.BigEndian.Uint16(data[2:4]) != 1 {
		t.Fatalf("expected block 1, got block %d", binary.BigEndian.Uint16(data[2:4]))
	}
}

func TestUnknownFile(t *testing.T) {
	serverConn, serverAddr, err := listenUDP()
	if err != nil {
		t.Fatalf("listenUDP: %v", err)
	}
	defer serverConn.Close()

	server := NewWithConn(serverConn)
	go func() {
		_ = server.Start()
	}()
	defer server.Close()

	clientConn, err := net.DialUDP("udp4", nil, serverAddr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer clientConn.Close()

	// RRQ for unknown file.
	rrq := []byte{0, 1}
	rrq = append(rrq, "unknown.bin\000"...)

	_, err = clientConn.Write(rrq)
	if err != nil {
		t.Fatalf("write RRQ: %v", err)
	}

	// Server should send ERROR (opcode 5) — arrives on client socket.
	resp := make([]byte, 65535)
	_, _, err = clientConn.ReadFromUDP(resp)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if len(resp) < 4 {
		t.Fatalf("response too short: %d bytes", len(resp))
	}
	if binary.BigEndian.Uint16(resp[0:2]) != 5 {
		t.Fatalf("expected ERROR (opcode 5), got opcode %d", binary.BigEndian.Uint16(resp[0:2]))
	}
	if binary.BigEndian.Uint16(resp[2:4]) != 0 {
		t.Fatalf("expected errcode 0, got %d", binary.BigEndian.Uint16(resp[2:4]))
	}
}

func TestShortPacketIgnored(t *testing.T) {
	serverConn, serverAddr, err := listenUDP()
	if err != nil {
		t.Fatalf("listenUDP: %v", err)
	}
	defer serverConn.Close()

	server := NewWithConn(serverConn)
	go func() {
		_ = server.Start()
	}()
	defer server.Close()

	clientConn, err := net.DialUDP("udp4", nil, serverAddr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer clientConn.Close()

	// Send a 3-byte packet (too short for any valid TFTP packet).
	_, err = clientConn.Write([]byte{0, 1, 1})
	if err != nil {
		t.Fatalf("write short: %v", err)
	}

	// Server should not respond. Wait a moment to ensure no response.
	resp := make([]byte, 65535)
	clientConn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	_, _, err = clientConn.ReadFromUDP(resp)
	clientConn.SetReadDeadline(time.Time{})
	if err == nil {
		t.Error("expected no response to short packet")
	}
}

func TestWrongOpcodeIgnored(t *testing.T) {
	serverConn, serverAddr, err := listenUDP()
	if err != nil {
		t.Fatalf("listenUDP: %v", err)
	}
	defer serverConn.Close()

	server := NewWithConn(serverConn)
	go func() {
		_ = server.Start()
	}()
	defer server.Close()

	clientConn, err := net.DialUDP("udp4", nil, serverAddr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer clientConn.Close()

	// Send opcode 7 (invalid).
	_, err = clientConn.Write([]byte{0, 7})
	if err != nil {
		t.Fatalf("write: %v", err)
	}

	// Server should not respond.
	resp := make([]byte, 65535)
	clientConn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	_, _, err = clientConn.ReadFromUDP(resp)
	clientConn.SetReadDeadline(time.Time{})
	if err == nil {
		t.Error("expected no response to invalid opcode")
	}
}

func TestAssetData(t *testing.T) {
	tests := []struct {
		name    string
		known   bool
		wantLen int
	}{
		{"ipxe.efi", true, 2048},
		{"undionly.kpxe", true, 3072},
		{"unknown.bin", false, 0},
		{"../etc/passwd", false, 0}, // path traversal
		{"", false, 0},              // empty
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, ok := assetData(tc.name)
			if ok != tc.known {
				t.Errorf("assetData(%q): known=%v, want %v", tc.name, ok, tc.known)
				return
			}
			if tc.known && len(data) != tc.wantLen {
				t.Errorf("assetData(%q): len=%d, want %d", tc.name, len(data), tc.wantLen)
			}
		})
	}
}

func TestParseOptions(t *testing.T) {
	// RRQ with options: opcode(2) + "ipxe.efi"(8) + null(1) + "blksize\000512\000tsize\0000\000"
	data := []byte{0, 1}
	data = append(data, "ipxe.efi\000"...)
	data = append(data, "blksize\000512\000tsize\0000\000"...)

	opts := parseOptions(data)
	if v, ok := opts["blksize"]; !ok || v != "512" {
		t.Errorf("blksize: got %q, want %q", v, "512")
	}
	if v, ok := opts["tsize"]; !ok || v != "0" {
		t.Errorf("tsize: got %q, want %q", v, "0")
	}
}

func TestGetOption(t *testing.T) {
	opts := map[string]string{"blksize": "1024", "timeout": "10"}

	if v, ok := getOption(opts, "blksize"); !ok || v != "1024" {
		t.Errorf("blksize: got %q, want %q", v, "1024")
	}
	if _, ok := getOption(opts, "missing"); ok {
		t.Error("getOption(missing) should return false")
	}
}

func TestErrorPacket(t *testing.T) {
	pkt := make([]byte, 2+2+15)             // ERROR + code 0 + "file not found\000"
	binary.BigEndian.PutUint16(pkt[0:2], 5) // ERROR opcode
	binary.BigEndian.PutUint16(pkt[2:4], 0) // errcode
	copy(pkt[4:], []byte("file not found\000"))
	_ = pkt[len(pkt)-1]

	if len(pkt) != 19 {
		t.Errorf("error packet length: %d, want 19", len(pkt))
	}
	if pkt[4] != 'f' {
		t.Errorf("error packet msg[0]: %q, want 'f'", pkt[4])
	}
}

func TestParseUint32(t *testing.T) {
	tests := []struct {
		input   string
		want    uint32
		wantErr bool
	}{
		{"0", 0, false},
		{"512", 512, false},
		{"65535", 65535, false},
		{"4294967295", 4294967295, false}, // Max uint32
		{"4294967296", 0, true},           // Overflow
		{"-1", 0, true},                   // Negative
		{"abc", 0, true},                  // Non-numeric
		{"", 0, true},                     // Empty
	}

	for _, tc := range tests {
		t.Run(tc.input, func(t *testing.T) {
			v, err := parseUint32(tc.input)
			if tc.wantErr {
				if err == nil {
					t.Errorf("parseUint32(%q): expected error", tc.input)
				}
			} else {
				if err != nil {
					t.Errorf("parseUint32(%q): unexpected error: %v", tc.input, err)
				}
				if v != tc.want {
					t.Errorf("parseUint32(%q): got %d, want %d", tc.input, v, tc.want)
				}
			}
		})
	}
}

// --- Helpers ---

func listenUDP() (*net.UDPConn, *net.UDPAddr, error) {
	conn, err := net.ListenUDP("udp4", nil) // ephemeral port
	if err != nil {
		return nil, nil, err
	}
	addr := conn.LocalAddr().(*net.UDPAddr)
	return conn, addr, nil
}
