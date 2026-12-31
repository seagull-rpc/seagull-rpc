package dial

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestClientCutoverWaitsForServerActiveConfirmation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	a, b := frameCodecPair(t)
	candidate, _ := frameCodecPair(t)
	s := newConnection(ctx, "session", "ws", "old", a, time.Minute)
	defer s.Close()
	s.client = &Client{}
	conn := s.engine.Connection(false, s.openStream)
	if err := s.bind(channel.Session{Endpoint: rpc.NewEndpoint(conn, nil)}); err != nil {
		t.Fatal(err)
	}
	s.engine.Add("candidate", candidate, "quic")
	s.offer = newOffer(ctx, protocol.Control{ChannelID: "candidate", Epoch: 1}, time.Second)
	defer s.offer.cancel()
	done := make(chan struct{})
	go func() {
		s.handleControl(protocol.Control{Kind: "commit", ChannelID: "candidate", Epoch: 1})
		close(done)
	}()
	var ack rpc.Message
	if err := b.ReadMessage(&ack); err != nil {
		t.Fatal(err)
	}
	<-done
	if s.ActiveTransport() != "ws" {
		t.Fatal("client moved before authoritative server active confirmation")
	}
	s.handleControl(protocol.Control{Kind: "active", ChannelID: "candidate", Epoch: 1})
	if s.ActiveTransport() != "quic" {
		t.Fatal("confirmed candidate was not activated")
	}
}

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
