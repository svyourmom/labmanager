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

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// listenUDP returns a random port UDP listener.
func listenUDP() (*net.UDPConn, *net.UDPAddr, error) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{Port: 0})
	if err != nil {
		return nil, nil, err
	}
	return conn, conn.LocalAddr().(*net.UDPAddr), nil
}

// testClient is a minimal TFTP client for integration tests.
// It listens on a local UDP port and can receive from any source.
type testClient struct {
	conn *net.UDPConn
	addr *net.UDPAddr
}

func newTestClient() (*testClient, error) {
	conn, err := net.ListenUDP("udp4", nil)
	if err != nil {
		return nil, err
	}
	return &testClient{
		conn: conn,
		addr: conn.LocalAddr().(*net.UDPAddr),
	}, nil
}

func (c *testClient) close() {
	c.conn.Close()
}

func (c *testClient) writeAddr(addr *net.UDPAddr, data []byte) error {
	_, err := c.conn.WriteTo(data, addr)
	return err
}

func (c *testClient) readFromDeadline(deadline time.Time) ([]byte, *net.UDPAddr, error) {
	buf := make([]byte, 65535)
	_ = c.conn.SetReadDeadline(deadline)
	n, from, err := c.conn.ReadFromUDP(buf)
	if err != nil {
		return nil, nil, err
	}
	return buf[:n], from, nil
}

// ---------------------------------------------------------------------------
// Integration tests
// ---------------------------------------------------------------------------

// TestRRQWithNegotiation exercises the full RRQ → OACK → ACK(0) → DATA flow.
func TestRRQWithNegotiationFull(t *testing.T) {
	serverConn, serverAddr, err := listenUDP()
	if err != nil {
		t.Fatalf("listenUDP: %v", err)
	}
	defer serverConn.Close()

	server := NewWithConn(serverConn)
	go func() { _ = server.Start() }()
	defer server.Close()

	client, err := newTestClient()
	if err != nil {
		t.Fatalf("newTestClient: %v", err)
	}
	defer client.close()

	// Send RRQ with negotiation options.
	var rrq []byte
	rrq = append(rrq, 0, 1)
	rrq = append(rrq, "ipxe.efi\000"...)
	rrq = append(rrq, "octet\000"...)
	rrq = append(rrq, "blksize\000512\000tsize\0000\000"...)

	if err := client.writeAddr(serverAddr, rrq); err != nil {
		t.Fatalf("write RRQ: %v", err)
	}

	// Wait for OACK.
	var oackPkt []byte
	var oackFrom *net.UDPAddr
	oackFound := false
	start := time.Now()
	for time.Since(start) < 5*time.Second {
		pkt, from, err := client.readFromDeadline(time.Now().Add(500 * time.Millisecond))
		if err != nil {
			continue
		}
		if binary.BigEndian.Uint16(pkt[0:2]) == 6 {
			oackFrom = from
			oackPkt = pkt
			oackFound = true
			break
		}
	}
	if !oackFound {
		t.Fatal("did not receive OACK within 5s")
	}

	// Verify OACK content.
	oackStr := string(oackPkt[2:])
	for _, want := range []string{"blksize\000512", "tsize"} {
		if !strings.Contains(oackStr, want) {
			t.Errorf("OACK missing %q", want)
		}
	}

	// Send ACK(0) back to the OACK source port.
	ack0 := []byte{0, 4, 0, 0}
	if err := client.writeAddr(oackFrom, ack0); err != nil {
		t.Fatalf("write ACK(0): %v", err)
	}

	// Wait for DATA block 1.
	dataFound := false
	start = time.Now()
	for time.Since(start) < 5*time.Second {
		pkt, from, err := client.readFromDeadline(time.Now().Add(500 * time.Millisecond))
		if err != nil {
			continue
		}
		opcode := binary.BigEndian.Uint16(pkt[0:2])
		if opcode == 3 && len(pkt) >= 4 && binary.BigEndian.Uint16(pkt[2:4]) == 1 {
			dataFound = true
			t.Logf("received DATA block 1, %d bytes", len(pkt)-4)
			// Send ACK(1).
			ack1 := []byte{0, 4, 0, 1}
			if err := client.writeAddr(from, ack1); err != nil {
				t.Fatalf("write ACK(1): %v", err)
			}
		}
	}
	if !dataFound {
		t.Fatal("did not receive DATA block 1")
	}
}

// TestRRQWithoutNegotiation exercises RRQ → DATA (no option negotiation).
func TestRRQWithoutNegotiation(t *testing.T) {
	serverConn, serverAddr, err := listenUDP()
	if err != nil {
		t.Fatalf("listenUDP: %v", err)
	}
	defer serverConn.Close()

	server := NewWithConn(serverConn)
	go func() { _ = server.Start() }()
	defer server.Close()

	client, err := newTestClient()
	if err != nil {
		t.Fatalf("newTestClient: %v", err)
	}
	defer client.close()

	// Send RRQ without options.
	var rrq []byte
	rrq = append(rrq, 0, 1)
	rrq = append(rrq, "undionly.kpxe\000"...)
	rrq = append(rrq, "octet\000"...)

	if err := client.writeAddr(serverAddr, rrq); err != nil {
		t.Fatalf("write RRQ: %v", err)
	}

	// Wait for DATA block 1.
	dataFound := false
	start := time.Now()
	for time.Since(start) < 5*time.Second {
		pkt, from, err := client.readFromDeadline(time.Now().Add(500 * time.Millisecond))
		if err != nil {
			continue
		}
		opcode := binary.BigEndian.Uint16(pkt[0:2])
		if opcode == 3 && len(pkt) >= 4 && binary.BigEndian.Uint16(pkt[2:4]) == 1 {
			dataFound = true
			t.Logf("received DATA block 1, %d bytes", len(pkt)-4)
			// Send ACK(1) and we're done.
			ack1 := []byte{0, 4, 0, 1}
			_ = client.writeAddr(from, ack1)
			break
		}
	}
	if !dataFound {
		t.Fatal("did not receive DATA block 1")
	}
}

// TestUnknownFile verifies the server sends ERROR for an unknown file.
func TestUnknownFile(t *testing.T) {
	serverConn, serverAddr, err := listenUDP()
	if err != nil {
		t.Fatalf("listenUDP: %v", err)
	}
	defer serverConn.Close()

	server := NewWithConn(serverConn)
	go func() { _ = server.Start() }()
	defer server.Close()

	client, err := newTestClient()
	if err != nil {
		t.Fatalf("newTestClient: %v", err)
	}
	defer client.close()

	var rrq []byte
	rrq = append(rrq, 0, 1)
	rrq = append(rrq, "unknown.bin\000"...)
	rrq = append(rrq, "octet\000"...)

	if err := client.writeAddr(serverAddr, rrq); err != nil {
		t.Fatalf("write RRQ: %v", err)
	}

	// The ERROR is sent on the main server socket (before transfer socket).
	start := time.Now()
	for time.Since(start) < 2*time.Second {
		pkt, _, err := client.readFromDeadline(time.Now().Add(500 * time.Millisecond))
		if err != nil {
			continue
		}
		opcode := binary.BigEndian.Uint16(pkt[0:2])
		if opcode == 5 {
			return // got ERROR as expected
		}
	}
	t.Fatal("did not receive ERROR for unknown file")
}

// TestPathTraversal verifies the server rejects path traversal attempts.
func TestPathTraversal(t *testing.T) {
	serverConn, serverAddr, err := listenUDP()
	if err != nil {
		t.Fatalf("listenUDP: %v", err)
	}
	defer serverConn.Close()

	server := NewWithConn(serverConn)
	go func() { _ = server.Start() }()
	defer server.Close()

	client, err := newTestClient()
	if err != nil {
		t.Fatalf("newTestClient: %v", err)
	}
	defer client.close()

	var rrq []byte
	rrq = append(rrq, 0, 1)
	rrq = append(rrq, "../../../etc/passwd\000"...)
	rrq = append(rrq, "octet\000"...)

	if err := client.writeAddr(serverAddr, rrq); err != nil {
		t.Fatalf("write RRQ: %v", err)
	}

	start := time.Now()
	for time.Since(start) < 2*time.Second {
		pkt, _, err := client.readFromDeadline(time.Now().Add(500 * time.Millisecond))
		if err != nil {
			continue
		}
		opcode := binary.BigEndian.Uint16(pkt[0:2])
		if opcode == 5 {
			return // got ERROR as expected
		}
	}
	t.Fatal("did not receive ERROR for path traversal")
}

// TestShortPacketIgnored verifies the server ignores packets shorter than 4 bytes.
func TestShortPacketIgnored(t *testing.T) {
	serverConn, serverAddr, err := listenUDP()
	if err != nil {
		t.Fatalf("listenUDP: %v", err)
	}
	defer serverConn.Close()

	server := NewWithConn(serverConn)
	go func() { _ = server.Start() }()
	defer server.Close()

	client, err := newTestClient()
	if err != nil {
		t.Fatalf("newTestClient: %v", err)
	}
	defer client.close()

	if err := client.writeAddr(serverAddr, []byte{0, 1, 1}); err != nil {
		t.Fatalf("write short: %v", err)
	}

	// Server should not respond.
	_ = client.conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	_, _, err = client.conn.ReadFromUDP(make([]byte, 65535))
	if err == nil {
		t.Error("expected no response to short packet")
	}
}

// TestWrongOpcodeIgnored verifies the server ignores invalid opcodes.
func TestWrongOpcodeIgnored(t *testing.T) {
	serverConn, serverAddr, err := listenUDP()
	if err != nil {
		t.Fatalf("listenUDP: %v", err)
	}
	defer serverConn.Close()

	server := NewWithConn(serverConn)
	go func() { _ = server.Start() }()
	defer server.Close()

	client, err := newTestClient()
	if err != nil {
		t.Fatalf("newTestClient: %v", err)
	}
	defer client.close()

	if err := client.writeAddr(serverAddr, []byte{0, 7}); err != nil {
		t.Fatalf("write: %v", err)
	}

	// Server should not respond.
	_ = client.conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	_, _, err = client.conn.ReadFromUDP(make([]byte, 65535))
	if err == nil {
		t.Error("expected no response to invalid opcode")
	}
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

// TestAssetData verifies the asset lookup.
func TestAssetData(t *testing.T) {
	tests := []struct {
		name    string
		known   bool
		wantLen int
	}{
		{"ipxe.efi", true, 1170432},
		{"undionly.kpxe", true, 80939},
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

// TestParseRRQ verifies the RRQ parser.
func TestParseRRQ(t *testing.T) {
	tests := []struct {
		name         string
		data         []byte
		wantFilename string
		wantMode     string
		wantOptsLen  int
		wantOk       bool
	}{
		{
			name:         "ipxe.efi with options",
			data:         append(append(append([]byte{0, 1}, "ipxe.efi\000"...), "octet\000"...), "blksize\000512\000tsize\0000\000"...),
			wantFilename: "ipxe.efi",
			wantMode:     "octet",
			wantOptsLen:  2,
			wantOk:       true,
		},
		{
			name:         "undionly.kpxe with mode only",
			data:         append(append([]byte{0, 1}, "undionly.kpxe\000"...), "octet\000"...),
			wantFilename: "undionly.kpxe",
			wantMode:     "octet",
			wantOptsLen:  0,
			wantOk:       true,
		},
		{name: "too short", data: []byte{0, 1, 1}, wantOk: false},
		{name: "empty filename", data: []byte{0, 1, 0, 1, 0}, wantOk: false},
		{name: "no null terminator on filename", data: []byte{0, 1, 'a', 'b', 'c'}, wantOk: false},
		{name: "empty mode", data: []byte{0, 1, 'f', 'i', 'l', 'e', 0, 0, 0}, wantOk: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			filename, mode, opts, ok := parseRRQ(tc.data)
			if ok != tc.wantOk {
				t.Errorf("parseRRQ(): ok=%v, want %v", ok, tc.wantOk)
				return
			}
			if ok && (filename != tc.wantFilename || mode != tc.wantMode || len(opts) != tc.wantOptsLen) {
				t.Errorf("parseRRQ(): filename=%q mode=%q opts=%d, want filename=%q mode=%q opts=%d",
					filename, mode, len(opts), tc.wantFilename, tc.wantMode, tc.wantOptsLen)
			}
			if ok && tc.wantOptsLen > 0 {
				if _, ok2 := opts["blksize"]; !ok2 {
					t.Errorf("parseRRQ(): expected 'blksize' option")
				}
			}
		})
	}
}

// TestBuildOACK verifies the OACK builder.
func TestBuildOACK(t *testing.T) {
	pairs := [][2]string{
		{"timeout", "8"},
		{"blksize", "512"},
		{"tsize", "0"},
	}

	pkt := buildOACK(pairs)

	if len(pkt) < 2 {
		t.Fatalf("buildOACK returned too short packet: %d bytes", len(pkt))
	}
	if binary.BigEndian.Uint16(pkt[0:2]) != 6 {
		t.Fatalf("expected OACK opcode 6, got %d", binary.BigEndian.Uint16(pkt[0:2]))
	}

	pktStr := string(pkt[2:])
	for _, pair := range pairs {
		expected := pair[0] + "\000" + pair[1] + "\000"
		if !strings.Contains(pktStr, expected) {
			t.Errorf("OACK missing option pair %q=%q; raw: %q", pair[0], pair[1], pktStr)
		}
	}
}

// TestBuildDATA verifies the DATA builder.
func TestBuildDATA(t *testing.T) {
	payload := []byte{1, 2, 3, 4}

	pkt := buildDATA(1, payload)

	if len(pkt) != 8 {
		t.Fatalf("buildDATA len=%d, want 8", len(pkt))
	}
	if binary.BigEndian.Uint16(pkt[0:2]) != 3 {
		t.Fatalf("expected DATA opcode 3, got %d", binary.BigEndian.Uint16(pkt[0:2]))
	}
	if binary.BigEndian.Uint16(pkt[2:4]) != 1 {
		t.Fatalf("expected block 1, got %d", binary.BigEndian.Uint16(pkt[2:4]))
	}
	for i := 0; i < 4; i++ {
		if pkt[4+i] != payload[i] {
			t.Errorf("buildDATA payload[%d]=%d, want %d", i, pkt[4+i], payload[i])
		}
	}

	pkt2 := buildDATA(65535, []byte{})
	if binary.BigEndian.Uint16(pkt2[2:4]) != 65535 {
		t.Errorf("buildDATA(65535): block=%d, want 65535", binary.BigEndian.Uint16(pkt2[2:4]))
	}
}
