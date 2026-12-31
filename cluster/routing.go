package cluster

import (
	"crypto/sha256"
	"encoding/binary"
	"strconv"
)

// Choose the available node with the highest hash for this key.
func routeScore(service, key, node string) uint64 {
	// Typical service, key and node IDs fit on the stack. append still
	// supports arbitrary lengths and preserves the existing hash input.
	var buf [128]byte
	input := buf[:0]
	for _, part := range []string{service, key, node} {
		input = strconv.AppendInt(input, int64(len(part)), 10)
		input = append(input, ':')
		input = append(input, part...)
	}
	sum := sha256.Sum256(input)
	return binary.BigEndian.Uint64(sum[:8])
}
