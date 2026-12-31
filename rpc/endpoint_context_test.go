package rpc

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
)

func TestEndpointCallContextDiscardsLateReply(t *testing.T) {
	codec := &codecStub{newTransportStub()}
	endpoint := NewEndpoint(codec, nil)
	defer endpoint.Close()
	_ = serveEndpoint(t, endpoint)
	ctx, cancel := context.WithCancel(context.Background())
	reply := "unchanged"
	done := make(chan error, 1)
	go func() { done <- endpoint.CallContext(ctx, "Service.Hang", nil, &reply) }()
	request := receiveMessage(t, codec.writes)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("call ignored cancellation")
	}
	codec.reads <- transportRead{msg: Message{ID: request.ID, Result: "late"}}
	next := ""
	go func() { done <- endpoint.CallContext(context.Background(), "Service.Next", nil, &next) }()
	nextRequest := receiveMessage(t, codec.writes)
	codec.reads <- transportRead{msg: Message{ID: nextRequest.ID, Result: "fresh"}}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("late reply destroyed session")
	}
	if reply != "unchanged" || next != "fresh" {
		t.Fatalf("reply mutated after cancellation: %q %q", reply, next)
	}
}

func TestShutdownCallback(t *testing.T) {
	for _, first := range []string{"owner", "endpoint", "both", "already closed"} {
		t.Run(first, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				ep := NewEndpoint(&codecStub{newTransportStub()}, nil)
				defer ep.Close()
				if first == "already closed" {
					ep.Close()
				}
				calls := make(chan struct{}, 2)
				ep.Controls(drivercontrol.Key{}).OnShutdown(ctx, func() { calls <- struct{}{} })
				switch first {
				case "owner":
					cancel()
				case "endpoint":
					ep.Close()
				case "both":
					go cancel()
					go ep.Close()
				}
				synctest.Wait()
				if len(calls) != 1 {
					t.Fatalf("first shutdown: got %d callbacks, want 1", len(calls))
				}
				cancel()
				ep.Close()
				synctest.Wait()
				if len(calls) != 1 {
					t.Fatalf("duplicate shutdown: got %d callbacks, want 1", len(calls))
				}
			})
		})
	}
}
