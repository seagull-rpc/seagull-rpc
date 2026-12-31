package dial

import (
	"context"
	"errors"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/protection"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
)

type failingPeerProtection struct {
	channel *partialPeerChannel
	err     error
}

func (*failingPeerProtection) ID() string { return "test-peer" }
func (*failingPeerProtection) Handshake(context.Context, transport.FrameConn) (protection.Channel, error) {
	panic("unexpected handshake")
}
func (d *failingPeerProtection) Peer([]byte, bool) (protection.Channel, error) {
	return d.channel, d.err
}

type partialPeerChannel struct {
	closed int
	err    error
}

func (*partialPeerChannel) Seal(b []byte) ([]byte, error) { return b, nil }
func (*partialPeerChannel) Open(b []byte) ([]byte, error) { return b, nil }
func (c *partialPeerChannel) Close() error                { c.closed++; return c.err }

func TestPeerChannelClosesPartialProtection(t *testing.T) {
	peerErr, closeErr := errors.New("peer"), errors.New("close")
	partial := &partialPeerChannel{err: closeErr}
	s := &Session{client: &Client{config: options{Config: Config{Protection: &failingPeerProtection{channel: partial, err: peerErr}}}}}
	channel, err := s.peerChannel(nil, nil, false, false, "peer")
	if channel != nil || !errors.Is(err, peerErr) || !errors.Is(err, closeErr) || partial.closed != 1 {
		t.Fatalf("channel=%v err=%v close count=%d", channel, err, partial.closed)
	}
}
