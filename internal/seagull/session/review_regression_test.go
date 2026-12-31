package session

import (
	"context"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

type failedReplyCodec struct{ *wire.Channel }

func (*failedReplyCodec) WriteMessage(*rpc.Message) error { return context.Canceled }

func TestReplyWriteFailureKeepsFallbackSession(t *testing.T) {
	for _, method := range []string{"Service.Missing", "_seagull.control.missing"} {
		t.Run(method, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			old, oldPeer := frameCodecPair(t)
			newer, newPeer := frameCodecPair(t)
			session := newSessionCodec("old", &failedReplyCodec{old}, time.Minute)
			defer session.Close()
			if err := session.add("new", newer); err != nil {
				t.Fatal(err)
			}
			switched := make(chan error, 1)
			session.mu.Lock()
			session.onLoss = func(id string) {
				if id == "old" {
					switched <- session.switchTo("new")
				}
			}
			session.mu.Unlock()
			endpoint := rpc.NewEndpoint(session, nil)
			defer endpoint.Close()
			go endpoint.Serve()
			registry := rpc.NewRegistry()
			rpc.Bind(registry, "ChannelEchoService.Echo", (&ChannelEchoService{}).Echo)
			peer := rpc.NewEndpoint(newPeer, registry)
			defer peer.Close()
			go peer.Serve()
			if err := oldPeer.WriteMessage(&rpc.Message{ID: 1, Func: method}); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-switched:
				if err != nil {
					t.Fatal(err)
				}
			case <-endpoint.Done():
				t.Fatal("reply error closed a healthy fallback")
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			var reply ChannelEchoReply
			if err := endpoint.CallContext(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "after-loss"}, &reply); err != nil {
				t.Fatal(err)
			}
			if reply.Value != "after-loss" {
				t.Fatalf("fallback response: %+v", reply)
			}
		})
	}
}

func TestStalePeerDrainPreservesRestoredChannel(t *testing.T) {
	a, b := frameCodecPair(t)
	c, d := frameCodecPair(t)
	server := newSessionCodec("old", a, time.Minute)
	client := newSessionCodec("old", b, time.Minute)
	defer server.Close()
	defer client.Close()
	server.add("new", c)
	client.add("new", d)
	started := make(chan struct{})
	releaseStale := make(chan struct{})
	delivered := make(chan struct{})
	client.onDrain = func(id string, epoch uint64) {
		if id != "old" {
			return
		}
		close(started)
		<-releaseStale
		server.peerDrain(id, epoch)
		close(delivered)
	}
	server.switchTo("new")
	client.switchTo("new")
	<-started
	server.switchTo("old")
	client.switchTo("old")
	// An upload stream opened after fallback must survive the next switch.
	finish, err := client.hold("old")
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	close(releaseStale)
	<-delivered
	server.switchTo("new")
	server.mu.Lock()
	old := server.channels["old"]
	server.mu.Unlock()
	if old == nil {
		t.Fatal("stale drain ACK closed a channel with a new peer stream")
	}
}

func TestPeerDrainBeforeCutoverUsesSharedEpoch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	a, b := frameCodecPair(t)
	c, d := frameCodecPair(t)
	server := newSessionCodec("old", a, time.Minute)
	client := newSessionCodec("old", b, time.Minute)
	defer server.Close()
	defer client.Close()
	if err := server.add("new", c); err != nil {
		t.Fatal(err)
	}
	if err := client.add("new", d); err != nil {
		t.Fatal(err)
	}
	clientSession := &Engine{codec: client, endpoint: rpc.NewEndpoint(client, nil), ctx: ctx}
	defer clientSession.endpoint.Close()
	client.mu.Lock()
	client.onDrain = func(id string, epoch uint64) {
		_ = client.writeControl(id, &rpc.Message{Func: protocol.ControlRoute, Args: protocol.Control{Kind: "drained", ChannelID: id, Epoch: epoch}})
	}
	client.mu.Unlock()
	serverSession := &Engine{codec: server}
	received := make(chan error, 1)
	go func() {
		var msg rpc.Message
		err := server.ReadMessage(&msg)
		if err == nil {
			var control protocol.Control
			err = server.UnmarshalArgs(&msg, &control)
			if err == nil {
				if control.Kind != "drained" || control.ChannelID != "old" || control.Epoch != 20 {
					t.Errorf("wrong drain control generation: %+v", control)
				}
				serverSession.codec.peerDrain(control.ChannelID, control.Epoch)
			}
		}
		received <- err
	}()
	// Failed negotiations may skip epochs. An ACK on another channel may arrive before
	// the server switches locally.
	if err := client.switchTo("new", 20); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-received:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := server.switchTo("new", 20); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	old := server.channels["old"]
	server.mu.Unlock()
	if old != nil {
		t.Fatal("acknowledged drain did not complete after local cutover")
	}
}
