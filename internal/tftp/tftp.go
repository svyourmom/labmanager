// Package tftp implements a fail-closed TFTP server (RFC 1350 with the
// RFC 2347 option extensions) that serves the iPXE bootloaders embedded
// at compile time.
//
// Fail-closed design:
//
//   - Only the asset names "ipxe.efi" and "undionly.kpxe" are served, and
//     only from the go:embed filesystem — no disk path is consulted
//     anywhere in the lookup. Filenames containing "/" or "\" are
//     rejected before the lookup; anything else not on the allowlist gets
//     ERROR 0 (file not found).
//   - Only octet-mode RRQs are served; the bootloaders are binary, so
//     netascii (and any other mode) is rejected.
//
// Protocol design (decisions recorded in progress.txt):
//
//   - Two-port model per RFC 1350: every transfer gets its own ephemeral
//     UDP socket (TID). The listen socket only ever sees RRQs and error
//     replies for rejected requests.
//   - One goroutine per transfer, so a client that stalls or vanishes
//     cannot wedge the boot server for anyone else.
//   - OACK (RFC 2347) is sent only when the client requested at least one
//     option the server can honor, and it acknowledges exactly the
//     options it honors: blksize within [8, 65464], tsize with the true
//     file size, timeout clamped to [1, 60] seconds. A plain RRQ —
//     including the standard "filename\0octet\0" form — never sees an
//     OACK, and an RRQ whose options are all unhonorable proceeds
//     option-less rather than failing.
//   - Every OACK/DATA payload boundary is null-terminated per the RFCs;
//     DATA blocks are sliced per block; a short (or zero-length) final
//     DATA block always terminates the transfer, even when the file size
//     is an exact multiple of blksize (RFC 1350: transfer ends with a
//     DATA packet carrying fewer than blksize bytes).
//   - Every ACK is validated for opcode, block number, and source
//     address; outstanding packets are retransmitted up to retxMax times
//     and the transfer is then abandoned. All reads carry deadlines.
//   - Close() closes the listen socket and every live transfer socket,
//     so graceful shutdown never hangs on a stalled client.
//
// Disabled mode: New(":none"), New(""), and NewWithConn(nil) return nil,
// and all methods are nil-receiver safe, so the daemon can skip TFTP
// without special-case logic.
package tftp

import (
	"embed"
	"encoding/binary"
	"fmt"
	"log"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed assets/ipxe.efi assets/undionly.kpxe
var assetFS embed.FS

// knownAssets is the fail-closed allowlist of servable names.
var knownAssets = map[string]string{
	"ipxe.efi":      "assets/ipxe.efi",
	"undionly.kpxe": "assets/undionly.kpxe",
}

// TFTP opcodes (RFC 1350) and the option ACK (RFC 2347).
const (
	opRRQ   = 1
	opDATA  = 3
	opACK   = 4
	opERROR = 5
	opOACK  = 6
)

const (
	defaultBlksize = 512
	minBlksize     = 8     // RFC 2347
	maxBlksize     = 65464 // RFC 2347
	defaultTimeout = 5 * time.Second
	minTimeoutSecs = 1
	maxTimeoutSecs = 60
	defaultRetxMax = 4 // retransmits before a transfer is abandoned
	maxPacket      = 65535
)

// Server is a TFTP server. The nil receiver is valid: every method is a
// no-op, letting the daemon treat "TFTP disabled" as just another Server.
type Server struct {
	conn *net.UDPConn // listen socket (UDP/69 in production)
	port string       // listen address, used when conn == nil

	timeout time.Duration // per-packet retransmit timeout
	retxMax int           // retransmits before abandoning a transfer

	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup
	xfers  map[*net.UDPConn]struct{} // live transfer sockets, closed on shutdown
}

// New creates a TFTP server bound to addr (e.g. ":69"). Passing ":none"
// or "" disables the server and returns nil. Binding :69 in production
// requires root or NET_BIND_SERVICE (see Dockerfile).
func New(addr string) *Server {
	if addr == ":none" || addr == "" {
		return nil
	}
	return &Server{
		port:    addr,
		timeout: defaultTimeout,
		retxMax: defaultRetxMax,
		xfers:   make(map[*net.UDPConn]struct{}),
	}
}

// NewWithConn creates a TFTP server on an existing UDP connection. This
// is the test seam: callers listen on an ephemeral port and inject the
// socket, because binding :69 needs privileges tests must not require.
func NewWithConn(conn *net.UDPConn) *Server {
	if conn == nil {
		return nil
	}
	return &Server{
		conn:    conn,
		timeout: defaultTimeout,
		retxMax: defaultRetxMax,
		xfers:   make(map[*net.UDPConn]struct{}),
	}
}

// Start binds the listen socket (unless one was injected) and serves RRQs
// until Close or a fatal read error. Each RRQ is dispatched to its own
// transfer goroutine, so the listen loop never blocks on a slow client.
func (s *Server) Start() error {
	if s == nil {
		return nil
	}
	if s.conn == nil {
		addr, err := net.ResolveUDPAddr("udp4", s.port)
		if err != nil {
			return fmt.Errorf("tftp: resolve %s: %w", s.port, err)
		}
		conn, err := net.ListenUDP("udp4", addr)
		if err != nil {
			return fmt.Errorf("tftp: listen %s: %w", s.port, err)
		}
		s.conn = conn
	}
	log.Printf("tftp: listening on %s", s.conn.LocalAddr())

	buf := make([]byte, maxPacket)
	for {
		n, raddr, err := s.conn.ReadFromUDP(buf)
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return nil // graceful shutdown
			}
			return fmt.Errorf("tftp: read: %w", err)
		}
		s.handleDatagram(buf[:n], raddr)
	}
}

// Close shuts the server down: the closed flag stops new transfers, the
// listen socket and every live transfer socket are closed (unblocking any
// in-flight read), and it then waits for the transfers to unwind. Safe on
// a nil receiver; repeated calls are harmless.
func (s *Server) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	s.closed = true
	for x := range s.xfers {
		_ = x.Close()
	}
	s.mu.Unlock()

	var err error
	if s.conn != nil {
		err = s.conn.Close()
	}
	s.wg.Wait()
	return err
}

// handleDatagram parses one listen-socket datagram. Only RRQs are acted
// on: ACKs and ERRORs belong to per-transfer TIDs and never arrive here,
// and anything else is ignored (fail-closed silence).
func (s *Server) handleDatagram(data []byte, raddr *net.UDPAddr) {
	if len(data) < 4 {
		return // too short for any valid TFTP packet
	}
	if binary.BigEndian.Uint16(data[:2]) != opRRQ {
		return
	}
	filename, mode, opts, ok := parseRRQ(data)
	if !ok {
		return // malformed — ignore; the source cannot be trusted
	}

	// Fail-closed: reject path separators before any lookup.
	if strings.ContainsAny(filename, "/\\") {
		s.sendError(raddr, 0, "access violation: bad filename")
		return
	}
	assetPath, ok := knownAssets[filename]
	if !ok {
		s.sendError(raddr, 0, "file not found: "+filename)
		return
	}
	// Fail-closed: the bootloaders are binary; netascii is not served.
	if !strings.EqualFold(mode, "octet") {
		s.sendError(raddr, 0, "only octet mode is supported")
		return
	}
	asset, err := assetFS.ReadFile(assetPath)
	if err != nil {
		log.Printf("tftp: internal error reading %s: %v", assetPath, err)
		return
	}

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.serveTransfer(&net.UDPAddr{IP: raddr.IP, Port: raddr.Port, Zone: raddr.Zone}, asset, opts)
	}()
}

// serveTransfer runs one complete RRQ exchange on its own TID socket.
func (s *Server) serveTransfer(client *net.UDPAddr, asset []byte, opts map[string]string) {
	xfer, err := net.ListenUDP("udp4", &net.UDPAddr{Port: 0})
	if err != nil {
		log.Printf("tftp: transfer socket: %v", err)
		return
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = xfer.Close()
		return
	}
	s.xfers[xfer] = struct{}{}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.xfers, xfer)
		s.mu.Unlock()
		_ = xfer.Close()
	}()

	// --- option negotiation (RFC 2347) ---
	// blksize: honored only within the RFC range; otherwise the transfer
	// silently proceeds at the default 512.
	blkSize := defaultBlksize
	blkOK := false
	if v, asked := opts["blksize"]; asked {
		if n, err := strconv.Atoi(v); err == nil && n >= minBlksize && n <= maxBlksize {
			blkSize, blkOK = n, true
		}
	}
	// timeout: seconds, clamped to a sane lab-LAN range.
	timeout := s.timeout
	timeoutOK := false
	if v, asked := opts["timeout"]; asked {
		if n, err := strconv.Atoi(v); err == nil && n >= minTimeoutSecs && n <= maxTimeoutSecs {
			timeout = time.Duration(n) * time.Second
			timeoutOK = true
		}
	}

	// Acknowledge exactly the options the client requested and we honor.
	var oack [][2]string
	if blkOK {
		oack = append(oack, [2]string{"blksize", strconv.Itoa(blkSize)})
	}
	if _, asked := opts["tsize"]; asked {
		oack = append(oack, [2]string{"tsize", strconv.Itoa(len(asset))})
	}
	if timeoutOK {
		oack = append(oack, [2]string{"timeout", strconv.Itoa(int(timeout / time.Second))})
	}

	buf := make([]byte, maxPacket)
	if len(oack) > 0 {
		// The client must confirm the options with ACK(0) before data.
		if !s.exchange(xfer, client, buf, buildOACK(oack), isOptsACK) {
			return
		}
	}

	// --- data transfer ---
	for block := 1; ; block++ {
		off := (int64(block) - 1) * int64(blkSize)
		end := off + int64(blkSize)
		if end > int64(len(asset)) {
			end = int64(len(asset))
		}
		payload := asset[off:end]

		pkt := buildDATA(uint16(block), payload)
		want := block
		if !s.exchange(xfer, client, buf, pkt, func(p []byte) bool {
			return len(p) >= 4 &&
				binary.BigEndian.Uint16(p[:2]) == opACK &&
				binary.BigEndian.Uint16(p[2:4]) == uint16(want)
		}) {
			return
		}
		if len(payload) < blkSize {
			return // short (or zero-length) block: end of transfer
		}
		if block == math.MaxUint16 {
			// 16-bit block numbers cannot wrap; refuse rather than
			// corrupt. Unreachable for assets of this size.
			log.Printf("tftp: block number exhausted for %s", client)
			return
		}
	}
}

// exchange sends pkt and waits for a response from client satisfying
// match, retransmitting pkt up to s.retxMax times. It reports false when
// the transfer was abandoned: timeout exhausted, client ERROR, or
// shutdown (Close closes the transfer socket, unblocking the read).
func (s *Server) exchange(xfer *net.UDPConn, client *net.UDPAddr, buf, pkt []byte, match func([]byte) bool) bool {
	for attempt := 0; ; attempt++ {
		if _, err := xfer.WriteToUDP(pkt, client); err != nil {
			log.Printf("tftp: write to %s: %v", client, err)
			return false
		}
		for {
			_ = xfer.SetReadDeadline(time.Now().Add(s.timeout))
			n, from, err := xfer.ReadFromUDP(buf)
			if err != nil {
				if ne, ok := err.(net.Error); ok && ne.Timeout() {
					break // deadline: fall through to retransmit
				}
				return false // socket closed (shutdown) or fatal
			}
			// Compare address fields to reject spoofed sources.
			if from.IP == nil || from.Port != client.Port ||
				!from.IP.Equal(client.IP) || from.Zone != client.Zone {
				continue
			}
			resp := buf[:n]
			if len(resp) >= 4 && binary.BigEndian.Uint16(resp[:2]) == opERROR {
				msg := strings.TrimRight(string(resp[4:]), "\x00")
				log.Printf("tftp: %s aborted the transfer: ERROR %d: %s",
					client, binary.BigEndian.Uint16(resp[2:4]), msg)
				return false
			}
			if match(resp) {
				return true
			}
			// Mismatched or stale packet: keep waiting for the current one.
		}
		if attempt >= s.retxMax {
			log.Printf("tftp: %s never acknowledged; giving up after %d retransmits", client, attempt)
			return false
		}
		log.Printf("tftp: retransmitting to %s (%d/%d)", client, attempt+1, s.retxMax)
	}
}

// sendError sends a TFTP ERROR packet from the listen socket. Pre-transfer
// rejections (unknown file, bad mode) conventionally come from the server's
// well-known port.
func (s *Server) sendError(to *net.UDPAddr, code uint16, msg string) {
	pkt := make([]byte, 4, 4+len(msg)+1)
	binary.BigEndian.PutUint16(pkt, opERROR)
	binary.BigEndian.PutUint16(pkt[2:], code)
	pkt = append(pkt, msg...)
	pkt = append(pkt, 0) // null-terminated message
	if _, err := s.conn.WriteToUDP(pkt, to); err != nil {
		log.Printf("tftp: error write: %v", err)
	}
}

// buildOACK renders an OACK: opcode followed by null-terminated
// option-name/value pairs (RFC 2347 — every value is null-terminated;
// there is no extra trailing null).
func buildOACK(pairs [][2]string) []byte {
	pkt := make([]byte, 2, 2+32*len(pairs))
	binary.BigEndian.PutUint16(pkt, opOACK)
	for _, p := range pairs {
		pkt = append(pkt, p[0]...)
		pkt = append(pkt, 0)
		pkt = append(pkt, p[1]...)
		pkt = append(pkt, 0)
	}
	return pkt
}

// buildDATA renders a DATA packet: opcode, 16-bit block number, payload.
func buildDATA(block uint16, payload []byte) []byte {
	pkt := make([]byte, 4, 4+len(payload))
	binary.BigEndian.PutUint16(pkt, opDATA)
	binary.BigEndian.PutUint16(pkt[2:], block)
	return append(pkt, payload...)
}

// isOptsACK matches the ACK(0) a client sends to confirm an OACK.
func isOptsACK(p []byte) bool {
	return len(p) >= 4 &&
		binary.BigEndian.Uint16(p[:2]) == opACK &&
		binary.BigEndian.Uint16(p[2:4]) == 0
}

// parseRRQ splits an RRQ datagram into filename, mode, and options.
// Wire format: opcode(2) filename\0 mode\0 [optname\0 optval\0]*.
// It reports ok=false for datagrams without a properly terminated
// filename and mode; trailing option garbage is dropped silently.
func parseRRQ(data []byte) (filename, mode string, opts map[string]string, ok bool) {
	if len(data) < 4 {
		return "", "", nil, false
	}
	// strAt returns the null-terminated string starting at i and the
	// index just past its terminator.
	strAt := func(i int) (string, int, bool) {
		for j := i; j < len(data); j++ {
			if data[j] == 0 {
				return string(data[i:j]), j + 1, true
			}
		}
		return "", i, false
	}

	filename, i, ok1 := strAt(2)
	if !ok1 || filename == "" {
		return "", "", nil, false
	}
	mode, i, ok2 := strAt(i)
	if !ok2 || mode == "" {
		return "", "", nil, false
	}

	opts = make(map[string]string)
	for i < len(data) {
		k, j, okk := strAt(i)
		if !okk || k == "" {
			break
		}
		v, j2, okv := strAt(j)
		if !okv {
			break
		}
		opts[k] = v
		i = j2
	}
	return filename, mode, opts, true
}

// assetData returns the embedded asset bytes for the given filename, or
// (nil, false) if the name is unknown or unsafe. This is the same
// fail-closed lookup the server uses, exposed for tests.
func assetData(name string) ([]byte, bool) {
	if name == "" || strings.ContainsAny(name, "/\\") {
		return nil, false
	}
	path, ok := knownAssets[name]
	if !ok {
		return nil, false
	}
	data, err := assetFS.ReadFile(path)
	if err != nil {
		return nil, false
	}
	return data, true
}
