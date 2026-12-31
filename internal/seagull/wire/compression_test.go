package wire

import (
	"testing"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestSelectCompression(t *testing.T) {
	off, plain, dict := rpc.CompressionOff, rpc.CompressionZstd, rpc.CompressionDictionary
	clients := []rpc.CompressionMode{"", off, plain, dict}
	for _, tc := range []struct {
		server rpc.CompressionMode
		want   []rpc.CompressionMode
	}{
		{"", []rpc.CompressionMode{plain, off, plain, plain}},
		{off, []rpc.CompressionMode{off, off, off, off}},
		{plain, []rpc.CompressionMode{plain, off, plain, plain}},
		{dict, []rpc.CompressionMode{dict, off, plain, dict}},
	} {
		for i, client := range clients {
			got, err := SelectCompression(tc.server, client)
			if err != nil || got != tc.want[i] {
				t.Errorf("server %q, client %q: got %q (%v), want %q", tc.server, client, got, err, tc.want[i])
			}
		}
	}
	// The off policy must still report a configuration error on the other side.
	for _, pair := range [][2]rpc.CompressionMode{{"gzip", off}, {off, "gzip"}, {"zstd-dict", "ZSTD"}} {
		if result, err := SelectCompression(pair[0], pair[1]); err == nil || result != "" {
			t.Errorf("accepted invalid pair %q", pair)
		}
	}
}
