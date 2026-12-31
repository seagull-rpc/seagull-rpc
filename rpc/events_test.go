package rpc

import (
	"testing"
	"testing/synctest"
	"time"
)

func ackEvents(t *testing.T, c *transportStub, msg Message, first int) int {
	t.Helper()
	ops := []BatchOperation{{Method: msg.Func, Args: msg.Args}}
	var ack any = struct{}{}
	if msg.Func == BatchFunction {
		group, ok := msg.Args.(BatchRequest)
		if !ok || !group.OrderedEvents || len(group.Calls) < 2 || len(group.Calls) > maxEventBatch {
			t.Fatalf("invalid event group: %#v", msg.Args)
		}
		ops = group.Calls
		ack = eventBatchAck{Delivered: len(ops)}
	}
	for i, op := range ops {
		if op.Method != "Inbox.Event" || op.Args != first+i {
			t.Fatalf("event %d: %#v", first+i, op)
		}
	}
	c.reads <- transportRead{msg: Message{ID: msg.ID, Result: ack}}
	return len(ops)
}

// A pending event can race the final reply to logout. Once the reset has
// been accepted, only the reply path may decide when to close the endpoint.
func TestBroadcastDuringResetDoesNotCloseReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := NewRegistry()
		release := make(chan struct{})
		Bind(reg, "Access.Logout", func(r Request, _ *int, _ *int) error {
			if err := r.Session.Reset(r); err != nil {
				return err
			}
			<-release
			return nil
		})
		ep, codec := identityEndpoint(t, reg)
		defer ep.Close()
		var sessions Sessions
		sessions.Track(ep)
		accept := func(*Session) bool { return true }
		sessions.Broadcast(accept, "Inbox.Event", 1)
		first := receiveMessage(t, codec.writes)
		sessions.Broadcast(accept, "Inbox.Event", 2)
		if err := ep.serveRequest(&Message{ID: 42, Func: "Access.Logout", Args: 0}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		sessions.Range(func(string, *Session) { t.Error("retired subscriber was listed") })
		sessions.Broadcast(func(*Session) bool {
			t.Error("retired subscriber admitted another event")
			return true
		}, "Inbox.Event", 3)
		if err := ep.serveResponse(&Message{ID: first.ID, Result: struct{}{}}); err != nil {
			t.Error(err)
		}
		synctest.Wait()
		close(release)
		synctest.Wait()
		select {
		case <-ep.Done():
			t.Fatal("queued event closed the session before the reset reply")
		default:
		}
		if reply := receiveMessage(t, codec.writes); reply.ID != 42 || !reply.Reset || reply.Error != nil {
			t.Fatalf("unexpected logout reply: %+v", reply)
		}
		if len(codec.writes) != 0 {
			t.Error("sent another event after reset")
		}
	})
}

func TestBroadcastBoundedBurst(t *testing.T) {
	ss := NewSessions(512)
	c := newTransportStub()
	ep := NewEndpoint(&codecStub{c}, nil)
	serveEndpoint(t, ep)
	defer ep.Close()
	ss.Track(ep)
	for i := range 500 {
		ss.Broadcast(func(*Session) bool { return true }, "Inbox.Event", i)
	}
	for i := 0; i < 500; {
		i += ackEvents(t, c, receiveMessage(t, c.writes), i)
	}
	if ep.lifetime.Err() != nil {
		t.Fatalf("lost session: %v", ep.lifetime.Err())
	}
}

func TestBroadcastConfiguredLimit(t *testing.T) {
	ss := NewSessions(2)
	c := newTransportStub()
	ep := NewEndpoint(&codecStub{c}, nil)
	serveEndpoint(t, ep)
	defer ep.Close()
	ss.Track(ep)
	accept := func(*Session) bool { return true }
	ss.Broadcast(accept, "Inbox.Event", 0)
	receiveMessage(t, c.writes)
	for i := range 3 {
		ss.Broadcast(accept, "Inbox.Event", i+1)
	}
	select {
	case <-ep.Done():
	case <-time.After(time.Second):
		t.Fatal("configured queue did not terminate stalled receiver")
	}
}

// Isolate queue storage. The older value channel stored a string and an
// interface per slot. Neither case includes the endpoint or payload.
func BenchmarkBroadcastQueue(b *testing.B) {
	b.Run("values-64", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = make(chan struct {
				method string
				data   any
			}, 64)
		}
	})
	for _, tc := range []struct {
		name string
		size int
	}{{"pointers-64", 64}, {"pointers-512", 512}} {
		b.Run(tc.name, func(b *testing.B) {
			ss := NewSessions(tc.size)
			b.ReportAllocs()
			for b.Loop() {
				_ = ss.eventQueue()
			}
		})
	}
}

func TestBroadcastFIFO(t *testing.T) {
	var ss Sessions
	slow, fast := newTransportStub(), newTransportStub()
	for _, c := range []*transportStub{slow, fast} {
		ep := NewEndpoint(&codecStub{c}, nil)
		serveEndpoint(t, ep)
		t.Cleanup(func() { ep.Close() })
		ss.Track(ep)
		ss.Track(ep)
	}
	accept := func(*Session) bool { return true }
	for i := 0; i < 12; i++ {
		ss.Broadcast(accept, "Inbox.Event", i)
	}
	for _, c := range []*transportStub{fast, slow} {
		for i := 0; i < 12; {
			msg := receiveMessage(t, c.writes)
			if i == 0 {
				select {
				case <-c.writes:
					t.Fatal("second delivery before acknowledgement")
				case <-time.After(15 * time.Millisecond):
				}
			}
			i += ackEvents(t, c, msg, i)
		}
	}
}
func TestBroadcastOverflowDisconnects(t *testing.T) {
	var ss Sessions
	c := newTransportStub()
	ep := NewEndpoint(&codecStub{c}, nil)
	serveEndpoint(t, ep)
	ss.Track(ep)
	accept := func(*Session) bool { return true }
	ss.Broadcast(accept, "Inbox.Event", 0)
	receiveMessage(t, c.writes)
	for i := 1; i <= 65; i++ {
		ss.Broadcast(accept, "Inbox.Event", i)
	}
	select {
	case <-ep.Done():
	case <-time.After(time.Second):
		t.Fatal("subscriber stuck")
	}
}
