package server

import (
	"context"
	"net"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/session"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func frameCodecPair(t *testing.T) (*wire.Channel, *wire.Channel) {
	t.Helper()
	a, b := net.Pipe()
	key := make([]byte, 32)
	key[0] = 77
	left, err := wire.NewChannel(transport.NewStream(a, nil), key, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	right, err := wire.NewChannel(transport.NewStream(b, nil), key, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { left.Close(); right.Close() })
	return left, right
}

type sessionView interface{ Context() context.Context }

func sessionEngine(s sessionView) *session.Engine {
	return session.FromContext(s.Context())
}

func openPeerStream(s sessionView, ctx context.Context, state protocol.UploadState) (*wire.Channel, error) {
	c, ok := session.FromContext(s.Context()).Channel(state.ChannelID)
	if !ok {
		return nil, session.ErrChannelClosed
	}
	return wire.OpenUploadStream(ctx, c.Codec.(*wire.Channel), state)
}

type SessionDrainService struct{ Started, Release chan struct{} }

func (s *SessionDrainService) Hang(_ rpc.Request, _ *ChannelEchoArgs, out *ChannelEchoReply) error {
	close(s.Started)
	<-s.Release
	out.Value = "late"
	return nil
}
func (*SessionDrainService) Fast(_ rpc.Request, in *ChannelEchoArgs, out *ChannelEchoReply) error {
	out.Value = in.Value
	return nil
}

func activePeerChannel(s sessionView, ctx context.Context) (string, error) {
	e := session.FromContext(s.Context())
	for {
		changed := e.Changed()
		c, ok := e.Active()
		if ok && c.Healthy {
			return c.ID, nil
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-e.Done():
			return "", session.ErrChannelClosed
		case <-changed:
		}
	}
}

func activeChannelID(s sessionView) string {
	channel, _ := sessionEngine(s).Active()
	return channel.ID
}

// callControl exercises library controls without exposing them as application RPC.
func callControl(ctx context.Context, c *rpcclient.Client, method string, args, reply any) error {
	return c.Session().Endpoint().Controls(drivercontrol.Key{}).Call(ctx, method, args, reply)
}
