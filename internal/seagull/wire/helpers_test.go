package wire

import (
	"net"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
)

func frameCodecPair(t *testing.T) (*Channel, *Channel) {
	t.Helper()
	a, b := net.Pipe()
	key := make([]byte, 32)
	key[0] = 77
	left, err := NewChannel(transport.NewStream(a, nil), key, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	right, err := NewChannel(transport.NewStream(b, nil), key, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { left.Close(); right.Close() })
	return left, right
}
