package session

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

type SessionDrainService struct {
	Started chan struct{}
	Release chan struct{}
}

func TestSessionCodecRejectsResponseOnWrongChannel(t *testing.T) {
	a, b := frameCodecPair(t)
	newer, peer := frameCodecPair(t)
	s := newSessionCodec("old", a, time.Second)
	defer s.Close()
	s.add("new", newer)
	sent := make(chan error, 1)
	go func() { sent <- s.WriteMessage(&rpc.Message{ID: 42, Func: "Service.Read"}) }()
	var msg rpc.Message
	if err := b.ReadMessage(&msg); err != nil {
		t.Fatal(err)
	}
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	read := make(chan error, 1)
	go func() { read <- s.ReadMessage(&msg) }()
	if err := peer.WriteMessage(&rpc.Message{ID: 42, Result: "forged"}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-read:
		t.Fatalf("wrong channel response accepted: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	if err := b.WriteMessage(&rpc.Message{ID: 42, Result: "correct"}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-read:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("correct response lost")
	}

	var result string
	if err := s.UnmarshalResult(&msg, &result); err != nil {
		t.Fatal(err)
	}
	if result != "correct" || msg.ChannelID != "old" {
		t.Fatal("response changed RPC channel binding")
	}
}

func TestSessionCodecIgnoresStaleDrainTimeoutAfterFallback(t *testing.T) {
	a, _ := frameCodecPair(t)
	b, _ := frameCodecPair(t)
	s := newSessionCodec("old", a, time.Minute)
	defer s.Close()
	s.add("new", b)
	s.switchTo("new")
	s.mu.Lock()
	old := s.channels["old"]
	epoch := old.drainEpoch
	s.mu.Unlock()
	s.switchTo("old")
	s.expireDrain(old, epoch)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.channels["old"] == nil || old.closed {
		t.Fatal("old timer closed promoted active channel")
	}
}

func TestSessionCodecQueuedCancellationKeepsConnection(t *testing.T) {
	a, b := frameCodecPair(t)
	q := &queuedCodec{Codec: a, token: make(chan struct{}, 1)}
	q.token <- struct{}{}
	s := newSessionCodec("one", q, time.Minute)
	defer s.Close()
	<-q.token
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.WriteMessage(&rpc.Message{ID: 1, Func: "Service.Cancel", Context: ctx}) }()
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	q.token <- struct{}{}
	go func() { done <- s.WriteMessage(&rpc.Message{ID: 2, Func: "Service.Next"}) }()
	var msg rpc.Message
	if err := b.ReadMessage(&msg); err != nil {
		t.Fatalf("queued cancellation closed healthy connection: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if msg.ID != 2 {
		t.Fatal("canceled RPC sent later")
	}
}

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

func TestSessionEndpointDrainFailsOnlyOldCalls(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	a, b := frameCodecPair(t)
	registry := rpc.NewRegistry()
	service := &SessionDrainService{Started: make(chan struct{}), Release: make(chan struct{})}
	rpc.Bind(registry, "SessionDrainService.Hang", (service).Hang)
	rpc.Bind(registry, "SessionDrainService.Fast", (service).Fast)
	server := newTestSession(ctx, "session", "ws", "old", a, registry, nil, 30*time.Millisecond)
	client := newTestSession(ctx, "session", "ws", "old", b, nil, nil, 30*time.Millisecond)
	defer server.Close()
	defer client.Close()
	defer close(service.Release)
	server.start()
	client.start()
	result := make(chan error, 1)
	go func() {
		var out ChannelEchoReply
		result <- client.Call(ctx, "SessionDrainService.Hang", &ChannelEchoArgs{}, &out)
	}()
	select {
	case <-service.Started:
	case <-ctx.Done():
		t.Fatal("RPC not started")
	}
	nextServer, nextClient := frameCodecPair(t)
	if err := server.codec.add("new", nextServer); err != nil {
		t.Fatal(err)
	}
	if err := client.codec.add("new", nextClient); err != nil {
		t.Fatal(err)
	}
	if err := server.codec.switchTo("new"); err != nil {
		t.Fatal(err)
	}
	if err := client.codec.switchTo("new"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("hanging RPC succeeded")
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("drain timeout did not release old RPC")
	}
	var reply ChannelEchoReply
	if err := client.Call(ctx, "SessionDrainService.Fast", &ChannelEchoArgs{Value: "healthy"}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Value != "healthy" {
		t.Fatal("new channel not usable")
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

func TestSessionCodecMigrationPinsResponses(t *testing.T) {
	a, b := frameCodecPair(t)
	newer, peer := frameCodecPair(t)
	session := newSessionCodec("old", a, time.Second)
	defer session.Close()
	if err := session.add("new", newer); err != nil {
		t.Fatal(err)
	}
	write := make(chan error, 1)
	go func() { write <- b.WriteMessage(&rpc.Message{ID: 7, Func: "Service.Slow", Args: "test"}) }()
	var request rpc.Message
	if err := session.ReadMessage(&request); err != nil {
		t.Fatal(err)
	}
	if err := <-write; err != nil {
		t.Fatal(err)
	}
	if err := session.switchTo("new"); err != nil {
		t.Fatal(err)
	}
	request.Func = ""
	request.Args = nil
	request.Result = "old-result"
	go func() { write <- session.WriteMessage(&request) }()
	var response rpc.Message
	if err := b.ReadMessage(&response); err != nil {
		t.Fatal(err)
	}
	if response.ID != 7 {
		t.Fatalf("wrong response: %+v", response)
	}
	if err := <-write; err != nil {
		t.Fatal(err)
	}
	go func() { write <- session.WriteMessage(&rpc.Message{ID: 8, Func: "Service.Fast", Args: "new"}) }()
	if err := peer.ReadMessage(&request); err != nil {
		t.Fatal(err)
	}
	if request.Func != "Service.Fast" {
		t.Fatalf("new call lost: %+v", request)
	}
	if err := <-write; err != nil {
		t.Fatal(err)
	}
}

func TestSessionCodecDrainTimeoutKeepsNewChannel(t *testing.T) {
	a, b := frameCodecPair(t)
	newer, peer := frameCodecPair(t)
	session := newSessionCodec("old", a, 20*time.Millisecond)
	defer session.Close()
	failed := make(chan []uint64, 1)
	session.failPending = func(ids []uint64, err error) {
		if err == nil {
			t.Error("missing timeout error")
		}
		failed <- ids
	}
	result := make(chan error, 1)
	go func() { result <- session.WriteMessage(&rpc.Message{ID: 10, Func: "Service.Hang"}) }()
	var msg rpc.Message
	if err := b.ReadMessage(&msg); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if err := session.add("new", newer); err != nil {
		t.Fatal(err)
	}
	if err := session.switchTo("new"); err != nil {
		t.Fatal(err)
	}
	select {
	case ids := <-failed:
		if len(ids) != 1 || ids[0] != 10 {
			t.Fatalf("wrong calls failed: %v", ids)
		}
	case <-time.After(time.Second):
		t.Fatal("drain not bounded")
	}
	go func() { result <- session.WriteMessage(&rpc.Message{ID: 11, Func: "Service.Fast"}) }()
	if err := peer.ReadMessage(&msg); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if msg.ID != 11 {
		t.Fatalf("new channel failed: %+v", msg)
	}
}

func TestSessionCodecFailureDoesNotRetryMessage(t *testing.T) {
	a, b := frameCodecPair(t)
	newer, peer := frameCodecPair(t)
	session := newSessionCodec("old", a, time.Second)
	defer session.Close()
	if err := session.add("new", newer); err != nil {
		t.Fatal(err)
	}
	if err := session.switchTo("new"); err != nil {
		t.Fatal(err)
	}
	peer.Close()
	if err := session.WriteMessage(&rpc.Message{ID: 99, Func: "Service.Mutate"}); err == nil {
		t.Fatal("uncertain delivery reported successful")
	}
	b.Frame().SetReadDeadline(time.Now().Add(30 * time.Millisecond))
	var msg rpc.Message
	if err := b.ReadMessage(&msg); err == nil {
		t.Fatal("message retried on old channel")
	}
	if session.FatalWriteError(errors.New("write")) {
		t.Fatal("available old channel lost session")
	}
}

type queuedCodec struct {
	rpc.Codec
	token chan struct{}
}

func (q *queuedCodec) WriteMessage(m *rpc.Message) error {
	ctx := m.Context
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-ctx.Done():
		return wire.NotSentError{Err: ctx.Err()}
	case <-q.token:
	}
	defer func() { q.token <- struct{}{} }()
	return q.Codec.WriteMessage(m)
}
