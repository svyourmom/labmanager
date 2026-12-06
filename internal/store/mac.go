package store

import (
	"crypto/rand"
	"fmt"
	"strings"
)

// NormalizeMAC converts a MAC address in any of the common formats
// (aa:bb:cc:dd:ee:ff, AA-BB-CC-DD-EE-FF, aabb.ccdd.eeff, AABBCCDDEEFF, or
// bare hex) to the canonical lowercase colon-separated form
// aa:bb:cc:dd:ee:ff required by the nodes schema.
//
// It returns an error for anything that is not exactly 12 hex digits —
// including MACs that merely look close. Fail-closed: unparseable MACs are
// rejected at the store boundary, never silently coerced.
func NormalizeMAC(raw string) (string, error) {
	// Strip the separators we tolerate; keep only hex digits.
	var b strings.Builder
	b.Grow(17)
	for _, r := range strings.ToLower(strings.TrimSpace(raw)) {
		switch {
		case r >= '0' && r <= '9', r >= 'a' && r <= 'f':
			b.WriteRune(r)
		case r == ':', r == '-', r == '.', r == ' ':
			// separator: ignored
		default:
			return "", fmt.Errorf("store: invalid MAC %q: unexpected character %q", raw, r)
		}
	}
	hex := b.String()
	if len(hex) != 12 {
		return "", fmt.Errorf("store: invalid MAC %q: got %d hex digits, want 12", raw, len(hex))
	}
	out := make([]byte, 17)
	for b := 0; b < 6; b++ {
		out[b*3] = hex[b*2]
		out[b*3+1] = hex[b*2+1]
		if b < 5 {
			out[b*3+2] = ':'
		}
	}
	return string(out), nil
}

// newUUID returns a cryptographically random UUID v4 string. Used for
// revision ids and one-shot lease tokens.
func newUUID() (string, error) {
	var u [16]byte
	if _, err := rand.Read(u[:]); err != nil {
		return "", fmt.Errorf("store: generate uuid: %w", err)
	}
	u[6] = (u[6] & 0x0f) | 0x40 // version 4
	u[8] = (u[8] & 0x3f) | 0x80 // variant RFC 4122
	return fmt.Sprintf("%x-%x-%x-%x-%x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:16]), nil
}
