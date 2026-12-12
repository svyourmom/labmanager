package tftp

import (
	"bytes"
	"encoding/binary"
	"net"
	"strconv"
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

// startTestServer boots a TFTP server on an ephemeral port (never :69) and
// returns its address. The server is shut down when the test finishes.
func startTestServer(t *testing.T) *net.UDPAddr {
	t.Helper()
	conn, addr, err := listenUDP()
	if err != nil {
		t.Fatalf("listenUDP: %v", err)
	}
	server := NewWithConn(conn)
	go func() { _ = server.Start() }()
	t.Cleanup(func() { _ = server.Close() })
	return addr
}

// parseOACKStrict parses an OACK (opcode 6) by walking its null-terminated
// name\0value\0 pairs from byte 2. It fails the test if any name or value
// lacks its null terminator or if a name is empty, so a malformed OACK can
// never pass silently.
func parseOACKStrict(t *testing.T, pkt []byte) map[string]string {
	t.Helper()
	opts := make(map[string]string)
	i := 2
	for i < len(pkt) {
		j := bytes.IndexByte(pkt[i:], 0)
		if j < 0 {
			t.Fatalf("OACK option name lacks null terminator: %q", pkt[i:])
		}
		name := string(pkt[i : i+j])
		i += j + 1
		if name == "" {
			t.Fatal("OACK contains an empty option name")
		}
		if i >= len(pkt) {
			t.Fatalf("OACK option %q has no value and no null terminator", name)
		}
		j = bytes.IndexByte(pkt[i:], 0)
		if j < 0 {
			t.Fatalf("OACK option %q value lacks null terminator: %q", name, pkt[i:])
		}
		opts[name] = string(pkt[i : i+j])
		i += j + 1
	}
	return opts
}

// fullTransfer performs one complete TFTP transfer and reassembles the
// payload:
//
//   - it sends rrq from an ephemeral client socket;
//   - if the first response is an OACK (opcode 6), it parses the OACK
//     strictly, requires it to carry exactly the options in wantOACK, and
//     replies ACK(0); if the first response is DATA (opcode 3), that is
//     block 1 of a plain transfer and wantOACK must be nil — a plain RRQ
//     must never see an OACK;
//   - it then reads DATA packets, requires block numbers to increase by 1,
//     appends every pkt[4:] to the reassembly buffer, and ACKs each block
//     promptly;
//   - it stops after a payload SHORTER than wantBlksize (the short or
//     zero-length final block terminates the transfer per RFC 1350);
//   - it compares the reassembled bytes against the embedded asset
//     wantName byte-for-byte.
//
// It returns the reassembled payload and the length of the final DATA
// payload, so callers can assert on the shape of the last block.
func fullTransfer(t *testing.T, serverAddr *net.UDPAddr, rrq []byte, wantName string, wantBlksize int, wantOACK map[string]string) ([]byte, int) {
	t.Helper()

	want, ok := assetData(wantName)
	if !ok {
		t.Fatalf("assetData(%q) failed", wantName)
	}

	client, err := newTestClient()
	if err != nil {
		t.Fatalf("newTestClient: %v", err)
	}
	defer client.close()

	if err := client.writeAddr(serverAddr, rrq); err != nil {
		t.Fatalf("write RRQ: %v", err)
	}

	// Per-read budget: the server retransmits every 5s (its default
	// timeout), so 10s comfortably absorbs one retransmit on a loaded CI
	// machine.
	readTimeout := 10 * time.Second

	// --- first response: OACK (negotiated) or DATA block 1 (plain) ---
	pkt, from, err := client.readFromDeadline(time.Now().Add(readTimeout))
	if err != nil {
		t.Fatalf("first response: %v", err)
	}
	if len(pkt) < 2 {
		t.Fatalf("first response too short: %d bytes", len(pkt))
	}
	switch op := binary.BigEndian.Uint16(pkt[0:2]); op {
	case opOACK:
		if wantOACK == nil {
			t.Fatalf("plain RRQ unexpectedly received an OACK (%d bytes)", len(pkt))
		}
		oack := parseOACKStrict(t, pkt)
		if len(oack) != len(wantOACK) {
			t.Fatalf("OACK carries %d option(s), want %d: %q", len(oack), len(wantOACK), oack)
		}
		for k, wantVal := range wantOACK {
			if gotVal := oack[k]; gotVal != wantVal {
				t.Fatalf("OACK %s = %q, want %q", k, gotVal, wantVal)
			}
		}
		// Confirm the negotiated options with ACK(0).
		if err := client.writeAddr(from, []byte{0, opACK, 0, 0}); err != nil {
			t.Fatalf("write ACK(0): %v", err)
		}
		pkt, from, err = client.readFromDeadline(time.Now().Add(readTimeout))
		if err != nil {
			t.Fatalf("DATA after OACK: %v", err)
		}
	case opDATA:
		if wantOACK != nil {
			t.Fatalf("negotiated RRQ unexpectedly received DATA; wanted OACK with %q", wantOACK)
		}
	default:
		t.Fatalf("first response: expected OACK (6) or DATA (3), got opcode %d", op)
	}

	// --- reassemble DATA blocks until a short (or zero-length) final one ---
	var got []byte
	block := 0
	lastLen := 0
	for {
		if len(pkt) < 4 {
			t.Fatalf("DATA packet too short: %d bytes", len(pkt))
		}
		if op := binary.BigEndian.Uint16(pkt[0:2]); op != opDATA {
			t.Fatalf("expected DATA (opcode 3), got opcode %d", op)
		}
		n := int(binary.BigEndian.Uint16(pkt[2:4]))
		if n != block+1 {
			t.Fatalf("block numbers out of order: got %d, want %d", n, block+1)
		}
		block = n
		payload := pkt[4:]
		got = append(got, payload...)
		lastLen = len(payload)
		// ACK this block promptly so the server never needs to retransmit.
		ack := []byte{0, opACK, byte(block >> 8), byte(block)}
		if err := client.writeAddr(from, ack); err != nil {
			t.Fatalf("write ACK(%d): %v", block, err)
		}
		if lastLen < wantBlksize {
			break // short (or zero-length) block: end of transfer (RFC 1350)
		}
		pkt, from, err = client.readFromDeadline(time.Now().Add(readTimeout))
		if err != nil {
			t.Fatalf("read DATA block %d: %v", block+1, err)
		}
	}

	if !bytes.Equal(got, want) {
		t.Fatalf("transfer mismatch for %s: got %d bytes, want %d", wantName, len(got), len(want))
	}
	return got, lastLen
}

// TestFullTransferPlainIPXE reassembles ipxe.efi over a plain RRQ with no
// options: the first response must be DATA block 1 (never an OACK), the
// reassembled bytes must equal the embedded asset, and the final DATA
// payload length must equal len(asset) % 512 — computed, never hardcoded.
// The asset size is an exact multiple of 512, so that expectation is a
// zero-length final block.
func TestFullTransferPlainIPXE(t *testing.T) {
	serverAddr := startTestServer(t)

	rrq := append([]byte{0, opRRQ}, "ipxe.efi\000"...)
	rrq = append(rrq, "octet\000"...)

	got, lastLen := fullTransfer(t, serverAddr, rrq, "ipxe.efi", 512, nil)

	want, ok := assetData("ipxe.efi")
	if !ok {
		t.Fatalf("assetData(%q) failed", "ipxe.efi")
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("transfer mismatch for ipxe.efi: got %d bytes, want %d", len(got), len(want))
	}
	if wantLast := len(want) % 512; lastLen != wantLast {
		t.Fatalf("final DATA payload = %d bytes, want %d (len(asset) %% 512)", lastLen, wantLast)
	}
}

// TestFullTransferPlainUndionly reassembles undionly.kpxe over a plain RRQ
// with no options: the first response must be DATA block 1, the reassembled
// bytes must equal the embedded asset, and the final DATA payload must be a
// short block whose length equals len(asset) % 512 (computed, not
// hardcoded).
func TestFullTransferPlainUndionly(t *testing.T) {
	serverAddr := startTestServer(t)

	rrq := append([]byte{0, opRRQ}, "undionly.kpxe\000"...)
	rrq = append(rrq, "octet\000"...)

	got, lastLen := fullTransfer(t, serverAddr, rrq, "undionly.kpxe", 512, nil)

	want, ok := assetData("undionly.kpxe")
	if !ok {
		t.Fatalf("assetData(%q) failed", "undionly.kpxe")
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("transfer mismatch for undionly.kpxe: got %d bytes, want %d", len(got), len(want))
	}
	if wantLast := len(want) % 512; lastLen != wantLast {
		t.Fatalf("final DATA payload = %d bytes, want %d (len(asset) %% 512)", lastLen, wantLast)
	}
}

// TestFullTransferNegotiatedIPXE performs a negotiated RRQ for ipxe.efi
// with blksize=1024 and tsize=0: the OACK must carry exactly
// blksize=1024 and tsize=len(asset) (verified by strict pair walking), and
// the full reassembly at blksize 1024 must be byte-identical to the asset.
func TestFullTransferNegotiatedIPXE(t *testing.T) {
	serverAddr := startTestServer(t)

	want, ok := assetData("ipxe.efi")
	if !ok {
		t.Fatalf("assetData(%q) failed", "ipxe.efi")
	}

	rrq := append([]byte{0, opRRQ}, "ipxe.efi\000"...)
	rrq = append(rrq, "octet\000"...)
	rrq = append(rrq, "blksize\0001024\000tsize\0000\000"...)

	wantOACK := map[string]string{
		"blksize": "1024",
		"tsize":   strconv.Itoa(len(want)),
	}
	got, _ := fullTransfer(t, serverAddr, rrq, "ipxe.efi", 1024, wantOACK)

	if !bytes.Equal(got, want) {
		t.Fatalf("transfer mismatch for ipxe.efi: got %d bytes, want %d", len(got), len(want))
	}
}

// TestRRQNetasciiRejected verifies the server rejects a netascii RRQ with
// an ERROR packet (opcode 5, errcode 0) instead of a transfer.
func TestRRQNetasciiRejected(t *testing.T) {
	serverAddr := startTestServer(t)

	client, err := newTestClient()
	if err != nil {
		t.Fatalf("newTestClient: %v", err)
	}
	defer client.close()

	rrq := append([]byte{0, opRRQ}, "ipxe.efi\000"...)
	rrq = append(rrq, "netascii\000"...)
	if err := client.writeAddr(serverAddr, rrq); err != nil {
		t.Fatalf("write RRQ: %v", err)
	}

	pkt, _, err := client.readFromDeadline(time.Now().Add(2 * time.Second))
	if err != nil {
		t.Fatalf("did not receive ERROR for netascii RRQ: %v", err)
	}
	if len(pkt) < 4 {
		t.Fatalf("ERROR packet too short: %d bytes", len(pkt))
	}
	if op := binary.BigEndian.Uint16(pkt[0:2]); op != opERROR {
		t.Fatalf("expected ERROR (opcode 5), got opcode %d", op)
	}
	if code := binary.BigEndian.Uint16(pkt[2:4]); code != 0 {
		t.Fatalf("ERROR errcode = %d, want 0", code)
	}
}

// TestRRQSubdirectoryRejected verifies the server rejects an RRQ whose
// filename contains a path separator with an ERROR packet (opcode 5).
func TestRRQSubdirectoryRejected(t *testing.T) {
	serverAddr := startTestServer(t)

	client, err := newTestClient()
	if err != nil {
		t.Fatalf("newTestClient: %v", err)
	}
	defer client.close()

	rrq := append([]byte{0, opRRQ}, "sub/ipxe.efi\000"...)
	rrq = append(rrq, "octet\000"...)
	if err := client.writeAddr(serverAddr, rrq); err != nil {
		t.Fatalf("write RRQ: %v", err)
	}

	pkt, _, err := client.readFromDeadline(time.Now().Add(2 * time.Second))
	if err != nil {
		t.Fatalf("did not receive ERROR for sub/ipxe.efi RRQ: %v", err)
	}
	if len(pkt) < 4 {
		t.Fatalf("ERROR packet too short: %d bytes", len(pkt))
	}
	if op := binary.BigEndian.Uint16(pkt[0:2]); op != opERROR {
		t.Fatalf("expected ERROR (opcode 5), got opcode %d", op)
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
