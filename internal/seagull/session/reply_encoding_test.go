package session

import (
	"context"
	"errors"
	netrpc "net/rpc"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type UnencodableReply struct{ Value chan int }

type ReplyEncodingService struct{}

func (*ReplyEncodingService) Bad(_ rpc.Request, _ *ChannelEchoArgs, out *UnencodableReply) error {
	out.Value = make(chan int)
	return nil
}

func TestReplyEncodingFailureCompletesRPCAndPreservesCallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	a, b := frameCodecPair(t)
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "ReplyEncodingService.Bad", (&ReplyEncodingService{}).Bad)
	rpc.Bind(registry, "ChannelEchoService.Echo", (&ChannelEchoService{}).Echo)
	callbacks := rpc.NewRegistry()
	service := &SessionDrainService{Started: make(chan struct{}), Release: make(chan struct{})}
	rpc.Bind(callbacks, "SessionDrainService.Hang", (service).Hang)
	rpc.Bind(callbacks, "SessionDrainService.Fast", (service).Fast)
	server := newTestSession(ctx, "encoding", "ws", "one", a, registry, nil, time.Minute)
	client := newTestSession(ctx, "encoding", "ws", "one", b, callbacks, nil, time.Minute)
	defer server.Close()
	defer client.Close()
	server.start()
	client.start()

	// Each direction has its own RPC with ID 1. A reply failure must preserve the
	// outgoing server callback with the same numeric ID.
	callback := make(chan error, 1)
	var callbackReply ChannelEchoReply
	go func() {
		callback <- server.Call(ctx, "SessionDrainService.Hang", &ChannelEchoArgs{}, &callbackReply)
	}()
	released := false
	defer func() {
		if !released {
			close(service.Release)
		}
	}()
	select {
	case <-service.Started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var reply UnencodableReply
	err := client.Call(ctx, "ReplyEncodingService.Bad", &ChannelEchoArgs{}, &reply)
	var serverError netrpc.ServerError
	if !errors.As(err, &serverError) {
		t.Fatalf("reply encoding failure did not complete the RPC with an explicit response: %v", err)
	}
	close(service.Release)
	released = true
	select {
	case err := <-callback:
		if err != nil || callbackReply.Value != "late" {
			t.Fatalf("reply error broke an independent callback: reply=%q error=%v", callbackReply.Value, err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var healthy ChannelEchoReply
	if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "healthy"}, &healthy); err != nil || healthy.Value != "healthy" {
		t.Fatalf("reply error broke a healthy session: %+v %v", healthy, err)
	}
}

type rejectedErrorReplyCodec struct{ *wire.Channel }

func (c *rejectedErrorReplyCodec) WriteMessage(msg *rpc.Message) error {
	if msg.Func == "" && msg.Error != nil {
		return wire.NotSentError{Err: errors.New("could not send error reply")}
	}
	return c.Channel.WriteMessage(msg)
}

func TestReplyEncodingFailureDropsOnlyChannelWhenErrorReplyFails(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	a, b := frameCodecPair(t)
	nextServer, nextClient := frameCodecPair(t)
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "ReplyEncodingService.Bad", (&ReplyEncodingService{}).Bad)
	rpc.Bind(registry, "ChannelEchoService.Echo", (&ChannelEchoService{}).Echo)
	server := newTestSession(ctx, "encoding", "ws", "old", a, registry, nil, time.Minute)
	client := newTestSession(ctx, "encoding", "ws", "old", b, nil, nil, time.Minute)
	defer server.Close()
	defer client.Close()
	server.codec.channels["old"].codec = &rejectedErrorReplyCodec{a}
	if err := server.codec.add("new", nextServer, "ws"); err != nil {
		t.Fatal(err)
	}
	if err := client.codec.add("new", nextClient, "ws"); err != nil {
		t.Fatal(err)
	}
	switched := make(chan error, 2)
	for _, session := range []*Engine{server, client} {
		session.codec.mu.Lock()
		session.codec.onLoss = func(id string) {
			if id == "old" {
				switched <- session.codec.switchTo("new")
			}
		}
		session.codec.mu.Unlock()
	}
	server.start()
	client.start()
	var reply UnencodableReply
	err := client.Call(ctx, "ReplyEncodingService.Bad", &ChannelEchoArgs{}, &reply)
	if err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unsent error reply left the caller waiting: %v", err)
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-switched:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	var healthy ChannelEchoReply
	if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "fallback"}, &healthy); err != nil || healthy.Value != "fallback" {
		t.Fatalf("reply error broke a healthy fallback: %+v %v", healthy, err)
	}
}
