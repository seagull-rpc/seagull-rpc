package session

import (
	"context"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestNotificationDoesNotBlockChannelDrain(t *testing.T) {
	old, peer := frameCodecPair(t)
	newer, _ := frameCodecPair(t)
	handled := make(chan struct{})
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "Example.Notify", func(rpc.Request, *struct{}, *struct{}) error { close(handled); return nil })
	engine, err := newTestEngine(context.Background(), testConfig{ID: "session", Profile: "ws", ChannelID: "old", Codec: old, Registry: registry, DrainTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	if err := engine.Add("new", newer, "quic"); err != nil {
		t.Fatal(err)
	}
	drained := make(chan struct{}, 1)
	engine.codec.mu.Lock()
	engine.codec.onDrain = func(string, uint64) { drained <- struct{}{} }
	engine.codec.mu.Unlock()
	engine.Start()
	if err := peer.WriteMessage(&rpc.Message{Func: "Example.Notify", Args: struct{}{}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-handled:
	case <-time.After(time.Second):
		t.Fatal("notification not handled")
	}
	if err := engine.Switch("new", 1); err != nil {
		t.Fatal(err)
	}
	select {
	case <-drained:
	case <-time.After(time.Second):
		t.Fatal("completed notification still blocks drain")
	}
}

func TestDrainWaitsForAllNotificationHandlers(t *testing.T) {
	old, peer := frameCodecPair(t)
	next, _ := frameCodecPair(t)
	started := make(chan int, 2)
	finished := make(chan int, 2)
	releases := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "Example.Notify", func(_ rpc.Request, q *struct{ Index int }, _ *struct{}) error {
		started <- q.Index
		<-releases[q.Index]
		finished <- q.Index
		return nil
	})
	engine, err := newTestEngine(context.Background(), testConfig{ID: "session", Profile: "ws", ChannelID: "old", Codec: old, Registry: registry, DrainTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	if err := engine.Add("new", next, "quic"); err != nil {
		t.Fatal(err)
	}
	drained := make(chan struct{}, 1)
	engine.codec.mu.Lock()
	engine.codec.onDrain = func(string, uint64) { drained <- struct{}{} }
	engine.codec.mu.Unlock()
	engine.Start()
	for i := 0; i < 2; i++ {
		if err := peer.WriteMessage(&rpc.Message{Func: "Example.Notify", Args: struct{ Index int }{i}}); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("notification not started")
		}
	}
	if err := engine.Switch("new", 1); err != nil {
		t.Fatal(err)
	}
	select {
	case <-drained:
		t.Fatal("drained while handlers running")
	default:
	}
	close(releases[0])
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("first handler did not finish")
	}
	select {
	case <-drained:
		t.Fatal("drained while second handler running")
	default:
	}
	close(releases[1])
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("second handler did not finish")
	}
	select {
	case <-drained:
	case <-time.After(time.Second):
		t.Fatal("completed notifications still block drain")
	}
}

func TestOutboundNotificationHoldsOnlyWhileWriting(t *testing.T) {
	old, peer := frameCodecPair(t)
	next, _ := frameCodecPair(t)
	session := newSessionCodec("old", old, 5*time.Second)
	defer session.Close()
	if err := session.add("new", next); err != nil {
		t.Fatal(err)
	}
	drained := make(chan struct{}, 1)
	session.mu.Lock()
	session.onDrain = func(string, uint64) { drained <- struct{}{} }
	session.mu.Unlock()
	sent := make(chan error, 1)
	go func() { sent <- session.WriteMessage(&rpc.Message{Func: "Example.Notify", Args: struct{}{}}) }()
	var received rpc.Message
	if err := peer.ReadMessage(&received); err != nil {
		t.Fatal(err)
	}
	if err := <-sent; err != nil || received.ID != 0 || received.Func != "Example.Notify" {
		t.Fatalf("notification %+v: %v", received, err)
	}
	if err := session.switchTo("new", 1); err != nil {
		t.Fatal(err)
	}
	select {
	case <-drained:
	case <-time.After(time.Second):
		t.Fatal("written notification is waiting for a reply")
	}
}
