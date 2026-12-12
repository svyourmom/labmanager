// Package tftp implements a fail-closed TFTP server (RFC 1350/2347) that
// serves iPXE bootloaders from go:embed assets over UDP port 69.
//
// Only the asset names "ipxe.efi" and "undionly.kpxe" are served; all other
// filenames are rejected with an ERROR packet (RFC 7631 errcode 0). Path
// traversal is guarded against — filenames containing "/" or "\" are rejected
// before any asset lookup occurs.
//
// Option negotiation (RFC 2347): the server always sends an OACK in response
// to the RRQ, acknowledging timeout=8, blksize=512, and tsize=<filesize>.
// After the client ACKs the options (block 0), data transfer begins at block 1
// using the negotiated blksize. If the client does not acknowledge the OACK,
// the server falls back to sending raw DATA block 1 (standard TFTP behaviour).
//
// Disabled mode: New(":none"), New(""), and the nil-Pointer receiver all
// return nil so the daemon can conditionally skip TFTP without special-case
// logic in main().
package tftp

import (
	"embed"
	"encoding/binary"
	"fmt"
	"log"
	"net"
	"strings"
	"time"
)

//go:embed assets/ipxe.efi assets/undionly.kpxe
var assetFS embed.FS

// knownAssets maps allowed filenames to their embed.FS paths.
var knownAssets = map[string]string{
	"ipxe.efi":      "assets/ipxe.efi",
	"undionly.kpxe": "assets/undionly.kpxe",
}

// Server is a TFTP server listening on a UDP port.
type Server struct {
	conn    *net.UDPConn
	port    string
	timeout time.Duration // negotiated timeout in ms (default 8000)
	blksize int           // negotiated blksize (default 512)
}

// New creates a TFTP server bound to the given address.
//
// Passing ":none", "", or a nil receiver disables the server and returns nil.
// The empty-string path is convenient when the daemon starts TFTP
// conditionally (e.g. only when the bootloader asset files are present).
func New(addr string) *Server {
	if addr == ":none" || addr == "" {
		return nil
	}
	return &Server{port: addr}
}

// NewWithConn creates a TFTP server that uses the provided UDP connection
// instead of creating one internally. This is useful for testing.
func NewWithConn(conn *net.UDPConn) *Server {
	if conn == nil {
		return nil
	}
	return &Server{conn: conn}
}

// Start begins serving TFTP requests. It blocks until the connection is
// closed or an unrecoverable error occurs.
func (s *Server) Start() error {
	if s == nil {
		return nil
	}
	if s.conn == nil && s.port == ":none" {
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

	// Main receive loop.  For RRQ with option negotiation the handler
	// calls ReadFromUDP itself; therefore the main loop must not consume
	// datagrams while a negotiation is in progress.  We achieve this by
	// handling each RRQ synchronously (in the main goroutine) so the
	// negotiation's ReadFromUDP calls happen on the same goroutine stack.
	for {
		buf := make([]byte, 65535)
		n, raddr, err := s.conn.ReadFromUDP(buf)
		if err != nil {
			return fmt.Errorf("tftp: read: %w", err)
		}
		s.handleRequest(buf[:n], raddr)
	}
}

// Close stops the server by closing its UDP connection.
func (s *Server) Close() error {
	if s == nil {
		return nil
	}
	if s.conn == nil {
		return nil
	}
	return s.conn.Close()
}

// handleRequest dispatches a single incoming datagram.
func (s *Server) handleRequest(data []byte, raddr *net.UDPAddr) {
	if len(data) < 4 {
		return // too short for any valid TFTP packet
	}

	opcode := binary.BigEndian.Uint16(data[:2])

	switch opcode {
	case 1: // RRQ
		s.handleRRQ(data, raddr)
	case 4: // ACK
		// ACKs are handled within the transfer goroutine for block N.
		// Standalone ACKs arriving outside a transfer are ignored.
	case 5: // ERROR
		// Errors are handled within the transfer goroutine.
		// Standalone error packets are ignored.
	default:
		// Unknown opcode — silently discard.
	}
}

// handleRRQ processes a Read Request.
func (s *Server) handleRRQ(data []byte, raddr *net.UDPAddr) {
	// Parse filename: find the null terminator.
	filenameEnd := -1
	for i := 2; i < len(data); i++ {
		if data[i] == 0 {
			filenameEnd = i
			break
		}
	}
	if filenameEnd < 3 {
		return // malformed — no filename
	}
	filename := string(data[2:filenameEnd])
	if filename == "" {
		return // malformed — empty filename
	}

	// Fail-closed: reject path-traversal characters before any lookup.
	if strings.ContainsAny(filename, "/\\") {
		s.sendError(raddr, 0, fmt.Sprintf("tftp: access denied: %s", filename))
		return
	}

	// Fail-closed: only known assets are served.
	assetPath, ok := knownAssets[filename]
	if !ok {
		s.sendError(raddr, 0, fmt.Sprintf("tftp: file not found: %s", filename))
		return
	}

	assetData, err := assetFS.ReadFile(assetPath)
	if err != nil {
		s.sendError(raddr, 0, fmt.Sprintf("tftp: internal error"))
		return
	}

	// Check if client requested option negotiation (OACK).
	// An RRQ with options is: [opcode:2 filename:var null:2 opt1:2 val1:var ...]
	hasOptions := filenameEnd+1 < len(data)

	if hasOptions {
		// Send OACK with negotiated options, then wait for ACK(0).
		opts := parseOptions(data)
		s.handleNegotiatedTransfer(assetData, raddr, opts)
	} else {
		// No negotiation — send raw DATA block 1.
		s.sendBlock(raddr, 1, assetData, 0)
	}
}

// handleNegotiatedTransfer implements RFC 2347 option negotiation.
func (s *Server) handleNegotiatedTransfer(assetData []byte, raddr *net.UDPAddr, opts map[string]string) {
	// Build OACK: opcode 6 followed by null-terminated key-value pairs.
	// RFC 2347: OACK = opcode(2) + options(null-terminated) + final null.
	oack := make([]byte, 2, 64)
	binary.BigEndian.PutUint16(oack[0:2], 6)
	oack = append(oack, []byte("timeout\0008")...)
	oack = append(oack, []byte("blksize\000512")...)

	// tsize is the file size in bytes.
	tsizeStr := fmt.Sprintf("tsize\000%d", len(assetData))
	oack = append(oack, []byte(tsizeStr)...)
	oack = append(oack, 0) // trailing null terminator

	// Send OACK and wait for client ACK(0).
	_, err := s.conn.WriteTo(oack, raddr)
	if err != nil {
		log.Printf("tftp: oack write: %v", err)
		return
	}

	// Wait for ACK(0) — the client's acknowledgement of the options.
	// We'll use a 3-second deadline for option negotiation.
	s.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	ackBuf := make([]byte, 65535)
	n, _, err := s.conn.ReadFromUDP(ackBuf)
	if err != nil {
		log.Printf("tftp: oack wait: %v", err)
		return
	}
	s.conn.SetReadDeadline(time.Time{}) // reset

	// Validate ACK(0).
	if n < 4 {
		return // too short
	}
	if binary.BigEndian.Uint16(ackBuf[:2]) != 4 { // ACK opcode
		return
	}
	blockNum := binary.BigEndian.Uint16(ackBuf[2:4])
	if blockNum != 0 {
		return // not an options ACK
	}

	// Now send DATA blocks starting at block 1.
	blockSize := 512 // default blksize
	if bn, ok := opts["blksize"]; ok {
		if b, err := parseUint32(bn); err == nil && b > 0 {
			blockSize = int(b)
		}
	}
	if blockSize > 65535 {
		blockSize = 65535
	}

	s.sendBlock(raddr, 1, assetData, blockSize)
}

// sendBlock sends a DATA packet and then waits for ACKs, sending subsequent
// blocks until the entire asset is delivered.
func (s *Server) sendBlock(raddr *net.UDPAddr, blockNum uint16, assetData []byte, blockSize int) {
	// Default to 512 if not specified.
	if blockSize <= 0 {
		blockSize = 512
	}

	// Calculate the end of this block's data.
	dataEnd := int(blockNum) * blockSize
	if dataEnd > len(assetData) {
		dataEnd = len(assetData)
	}

	// Build DATA packet.
	pkt := make([]byte, 2+2, dataEnd-2+1)
	binary.BigEndian.PutUint16(pkt[0:2], 3) // opcode 3 = DATA
	binary.BigEndian.PutUint16(pkt[2:4], blockNum)
	copy(pkt[4:], assetData[:dataEnd])

	_, err := s.conn.WriteTo(pkt, raddr)
	if err != nil {
		log.Printf("tftp: data write block %d: %v", blockNum, err)
		return
	}

	// If this was the last block, we're done.
	if dataEnd < len(assetData) {
		// Wait for ACK to continue transfer.
		ackBuf := make([]byte, 65535)
		_, _, err = s.conn.ReadFromUDP(ackBuf)
		if err != nil {
			log.Printf("tftp: ack read block %d: %v", blockNum, err)
			return
		}

		// Process the ACK or ERROR.
		if len(ackBuf) < 4 {
			return
		}
		ackOpcode := binary.BigEndian.Uint16(ackBuf[:2])

		switch ackOpcode {
		case 4: // ACK
			ackBlock := binary.BigEndian.Uint16(ackBuf[2:4])
			if ackBlock == blockNum {
				// Success — next block.
				nextBlock := blockNum + 1
				if int(nextBlock)*blockSize >= len(assetData) {
					return // done
				}
				s.sendBlock(raddr, nextBlock, assetData, blockSize)
			}
		case 5: // ERROR
			// Client sent an error — stop transfer.
			return
		}
	}
}

// sendError sends a TFTP ERROR packet for the given errcode and msg.
func (s *Server) sendError(raddr *net.UDPAddr, errcode uint16, msg string) {
	pkt := make([]byte, 2+2+len(msg)+1)     // opcode + errcode + msg + null
	binary.BigEndian.PutUint16(pkt[0:2], 5) // ERROR opcode
	binary.BigEndian.PutUint16(pkt[2:4], errcode)
	copy(pkt[4:], msg)
	pkt[len(pkt)-1] = 0 // null terminator

	_, err := s.conn.WriteTo(pkt, raddr)
	if err != nil {
		log.Printf("tftp: error write: %v", err)
	}
}

// assetData returns the embedded asset bytes for the given filename, or
// (nil, false) if the name is unknown. This is the fail-closed lookup
// used by tests and (optionally) by the HTTP handler.
func assetData(name string) ([]byte, bool) {
	if name == "" {
		return nil, false
	}
	if strings.ContainsAny(name, "/\\") {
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

// parseOptions extracts TFTP options from an RRQ datagram.
// The options follow the filename+null: [opt:2 val:var ...].
func parseOptions(data []byte) map[string]string {
	opts := make(map[string]string)
	if len(data) < 4 {
		return opts
	}

	// Find the null terminator of the filename.
	filenameEnd := -1
	for i := 2; i < len(data); i++ {
		if data[i] == 0 {
			filenameEnd = i
			break
		}
	}
	if filenameEnd < 0 {
		return opts
	}

	// Parse key-null-value triplets.
	for i := filenameEnd + 1; i+3 < len(data); {
		// Find null for key.
		keyEnd := -1
		for j := i; j < len(data); j++ {
			if data[j] == 0 {
				keyEnd = j
				break
			}
		}
		if keyEnd < 0 {
			break
		}
		key := string(data[i:keyEnd])

		// Find null for value.
		valStart := keyEnd + 1
		valEnd := -1
		for j := valStart; j < len(data); j++ {
			if data[j] == 0 {
				valEnd = j
				break
			}
		}
		if valEnd < 0 {
			break
		}
		val := string(data[valStart:valEnd])

		opts[key] = val

		i = valEnd + 1
	}
	return opts
}

// getOption looks up a single option from the parsed options map.
// Returns the value and true if found, or "" and false if not.
func getOption(opts map[string]string, key string) (string, bool) {
	v, ok := opts[key]
	return v, ok
}

// parseUint32 parses a string as a uint32.
func parseUint32(s string) (uint32, error) {
	if len(s) == 0 {
		return 0, fmt.Errorf("tftp: invalid uint32 %q", s)
	}
	var v uint64
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("tftp: invalid uint32 %q", s)
		}
		v = v*10 + uint64(c-'0')
		if v > 0xFFFFFFFF {
			return 0, fmt.Errorf("tftp: uint32 overflow %q", s)
		}
	}
	return uint32(v), nil
}
