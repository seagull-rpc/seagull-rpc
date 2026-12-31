package rpc

import (
	"context"
	"io"
	"testing"
)

// An auxiliary socket can remain writable briefly after the authenticated
// session has closed. Model that order without relying on scheduler timing.
type delayedLaneClose struct{ *codecStub }

func (*delayedLaneClose) Close() error { return nil }

func TestStreamShutdownDoesNotSendWorkerCancellation(t *testing.T) {
	for _, shutdown := range []bool{true, false} {
		name := "application cancellation"
		if shutdown {
			name = "endpoint shutdown"
		}
		t.Run(name, func(t *testing.T) {
			reg := NewRegistry()
			ep := NewEndpointWithPerm(&codecStub{newTransportStub()}, reg, nil)
			defer ep.Close()
			lane := &delayedLaneClose{&codecStub{newTransportStub()}}
			defer lane.transportStub.Close()
			lane.reads <- transportRead{msg: Message{Func: streamFin}}
			called := false
			BindDuplex(reg, "Store.Export", func(r Request, _ *struct{}, s Duplex, _ *struct{}) error {
				var b [1]byte
				if _, err := s.Read(b[:]); err != io.EOF {
					t.Fatalf("expected end of upload, got %v", err)
				}
				called = true
				if shutdown {
					if err := ep.Close(); err != nil {
						t.Fatal(err)
					}
					return r.Err()
				}
				return context.Canceled
			})
			if ep.ServeStream(lane, &Message{Func: "Store.Export", ID: 1, Args: struct{}{}}) || !called {
				t.Fatal("expected non-reusable completed stream")
			}
			if len(lane.writes) == 0 || (<-lane.writes).Func != streamReady {
				t.Fatal("missing ready")
			}
			if shutdown {
				if len(lane.writes) > 0 {
					m := <-lane.writes
					t.Fatalf("worker sent a final response after session shutdown: %+v", m.Error)
				}
			} else if len(lane.writes) != 1 {
				t.Fatal("lost application error while session was still live")
			} else if m := <-lane.writes; m.Error == nil || m.Error.Code != Canceled {
				t.Fatalf("unexpected application cancellation: %+v", m.Error)
			}
		})
	}
}
