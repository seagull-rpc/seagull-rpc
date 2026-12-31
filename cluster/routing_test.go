package cluster

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
)

func TestRouteScoreCompatibility(t *testing.T) {
	for _, key := range []string{"", "room", "a:12", "кімната", strings.Repeat("x", 117), strings.Repeat("аб", 8192)} {
		for _, id := range []string{"0", "node-1", "12:b"} {
			legacy := fmt.Sprintf("4:Chat%d:%s%d:%s", len(key), key, len(id), id)
			sum := sha256.Sum256([]byte(legacy))
			if routeScore("Chat", key, id) != binary.BigEndian.Uint64(sum[:8]) {
				t.Fatal("changed routing for", len(key), id)
			}
		}
	}
}
