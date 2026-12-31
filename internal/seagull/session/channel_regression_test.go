package session

import (
	"context"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestControlWriteMustPreserveFallback(t *testing.T) {
	a, _ := frameCodecPair(t)
	newer, peer := frameCodecPair(t)
	s := newSessionCodec("old", a, time.Minute)
	defer s.Close()
	if err := s.add("new", newer); err != nil {
		t.Fatal(err)
	}
	if err := s.switchTo("new"); err != nil {
		t.Fatal(err)
	}
	peer.Close()
	deadline := time.Now().Add(time.Second)
	for {
		s.mu.Lock()
		dropped := s.channels["new"] == nil
		s.mu.Unlock()
		if dropped {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("new not dropped")
		}
		time.Sleep(time.Millisecond)
	}
	ep := rpc.NewEndpoint(s, nil)
	defer ep.Close()
	if err := ep.Controls(drivercontrol.Key{}).Send(protocol.ControlRoute, protocol.Control{Kind: "active"}); err == nil {
		t.Fatal("expected unavailable active")
	}
	select {
	case <-ep.Done():
		t.Fatal("control write destroyed session with live old fallback")
	default:
	}
}

type reviewEOFFrame struct{}

func (reviewEOFFrame) ReadMessage() (int, []byte, error) { return 0, nil, context.Canceled }

func (reviewEOFFrame) WriteMessage(int, []byte) error { return nil }

func (reviewEOFFrame) SetReadLimit(int64) {}

func (reviewEOFFrame) SetReadDeadline(time.Time) error { return nil }

func (reviewEOFFrame) SetWriteDeadline(time.Time) error { return nil }

func (reviewEOFFrame) Close() error { return nil }

func TestImmediateChannelEOFCannotPanic(t *testing.T) {
	for i := 0; i < 50000; i++ {
		func() {
			defer func() {
				if p := recover(); p != nil {
					t.Fatalf("newTestSession panicked on peer EOF at iteration %d: %v", i, p)
				}
			}()
			codec, err := wire.NewChannel(reviewEOFFrame{}, make([]byte, 32), true, nil)
			if err != nil {
				t.Fatal(err)
			}
			s := newTestSession(context.Background(), "s", "ws", "c", codec, nil, nil, time.Minute)
			s.Close()
		}()
	}
}
