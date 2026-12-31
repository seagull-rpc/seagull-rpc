package rpc

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestBroadcastDrainsQueuedGroups(t *testing.T) {
	ss := NewSessions(32)
	c := newTransportStub()
	ep := NewEndpoint(&codecStub{c}, nil)
	done := serveEndpoint(t, ep)
	defer func() { ep.Close(); <-done }()
	ss.Track(ep)
	push := func(i int) { ss.Broadcast(func(*Session) bool { return true }, "Inbox.Event", i) }
	push(0)
	first := receiveMessage(t, c.writes)
	if first.Func != "Inbox.Event" || first.Args != 0 {
		t.Fatalf("single event: %#v", first)
	}
	// Hold the first acknowledgement until two groups are queued.
	const count = maxEventBatch + 3
	for i := 1; i <= count; i++ {
		push(i)
	}
	c.reads <- transportRead{msg: Message{ID: first.ID, Result: struct{}{}}}
	for start := 1; start <= count; {
		m := receiveMessage(t, c.writes)
		group, ok := m.Args.(BatchRequest)
		if !ok || len(group.Calls) != min(maxEventBatch, count-start+1) {
			t.Fatalf("batch: %#v", m)
		}
		start += ackEvents(t, c, m, start)
	}
}

func TestEventBatchStopsOnMissingAck(t *testing.T) {
	for _, tc := range []struct {
		name    string
		result  any
		failure *Error
	}{
		{"missing count", eventBatchAck{}, nil},
		{"partial", eventBatchAck{Delivered: 1}, nil},
		{"extra", eventBatchAck{Delivered: 9}, nil},
		{"handler failure", nil, &Error{Msg: "failed"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTransportStub()
			ep := NewEndpoint(&codecStub{c}, nil)
			done := serveEndpoint(t, ep)
			defer func() { ep.Close(); <-done }()
			ss := NewSessions(16)
			ss.Track(ep)
			send := func(n int) { ss.Broadcast(func(*Session) bool { return true }, "Inbox.Event", n) }
			send(0)
			first := receiveMessage(t, c.writes)
			for i := 1; i <= maxEventBatch+1; i++ {
				send(i)
			}
			c.reads <- transportRead{msg: Message{ID: first.ID, Result: struct{}{}}}
			group := receiveMessage(t, c.writes)
			if group.Func != BatchFunction {
				t.Fatal("expected batch")
			}
			c.reads <- transportRead{msg: Message{ID: group.ID, Result: tc.result, Error: tc.failure}}
			select {
			case <-ep.Done():
			case <-time.After(time.Second):
				t.Fatal("kept session after invalid acknowledgement")
			}
			if len(c.writes) > 0 {
				t.Fatal("replayed a batch or sent later events after failed ack")
			}
		})
	}
}

func TestOrderedEventCancellationStopsNextHandler(t *testing.T) {
	c := newTransportStub()
	reg := NewRegistry()
	started := make(chan struct{})
	var seen []int
	Bind(reg, "Inbox.Event", func(r Request, n *int, _ *struct{}) error {
		seen = append(seen, *n)
		if *n == 1 {
			close(started)
			<-r.Done()
		}
		// Even if the handler ignores cancellation and reports success,
		// the dispatcher must check the parent before the next event.
		return nil
	})
	ep := NewEndpoint(&codecStub{c}, reg)
	done := serveEndpoint(t, ep)
	defer func() { ep.Close(); <-done }()
	c.reads <- transportRead{msg: Message{
		ID: 37, ChannelID: "original", BudgetUS: -1, Func: BatchFunction,
		Args: BatchRequest{OrderedEvents: true, Calls: []BatchOperation{
			{Method: "Inbox.Event", Args: 1},
			{Method: "Inbox.Event", Args: 2},
		}},
	}}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("first handler did not start")
	}
	c.reads <- transportRead{msg: Message{ChannelID: "original", Func: CancelFunction, Args: Cancellation{ID: 37}}}
	result := receiveMessage(t, c.writes)
	if result.ID != 37 || result.Error == nil || result.Error.Code != Canceled || result.Result != nil {
		t.Fatalf("canceled batch: %#v", result)
	}
	if len(seen) != 1 || seen[0] != 1 {
		t.Fatalf("executed more events after cancellation: %v", seen)
	}
}

func TestOrderedEventDispatch(t *testing.T) {
	c := newTransportStub()
	reg := NewRegistry()
	var seen []int
	Bind(reg, "Inbox.Event", func(_ Request, n *int, _ *struct{}) error {
		seen = append(seen, *n)
		if *n == 3 {
			return errors.New("stop")
		}
		return nil
	})
	ep := NewEndpointWithPerm(&codecStub{c}, reg, AllowOnly("Inbox.Event"))
	done := serveEndpoint(t, ep)
	defer func() { ep.Close(); <-done }()
	event := func(n int) BatchOperation { return BatchOperation{Method: "Inbox.Event", Args: n} }
	request := func(calls ...BatchOperation) Message {
		c.reads <- transportRead{msg: Message{ID: 37, Func: BatchFunction, Args: BatchRequest{OrderedEvents: true, Calls: calls}}}
		return receiveMessage(t, c.writes)
	}
	result := request(event(1), event(2))
	if result.Error != nil || result.Result != (eventBatchAck{Delivered: 2}) || fmt.Sprint(seen) != "[1 2]" {
		t.Fatalf("ack: %#v, seen %v", result, seen)
	}
	for _, op := range []BatchOperation{{Method: "Inbox.Forbidden"}, {Method: BatchFunction}, {Method: CancelFunction}} {
		if result := request(op, event(42)); result.Error == nil || result.Result != nil {
			t.Fatalf("invalid event accepted: %#v", op)
		}
	}
	if result := request(event(3), event(4)); result.Error == nil || result.Result != nil {
		t.Fatalf("partial failure: %#v", result)
	}
	if result := request(make([]BatchOperation, maxEventBatch+1)...); result.Error == nil {
		t.Fatal("oversized batch")
	}
	if fmt.Sprint(seen) != "[1 2 3]" {
		t.Fatalf("executed events after error: %v", seen)
	}
}

type eventWriteFailure struct{ unsent bool }

func (e eventWriteFailure) Error() string { return "write failed" }
func (e eventWriteFailure) NotSent() bool { return e.unsent }

type rejectingBatchCodec struct {
	*codecStub
	unsent bool
}

func (c *rejectingBatchCodec) FatalWriteError(error) bool { return false }
func (c *rejectingBatchCodec) WriteMessage(m *Message) error {
	if m.Func == BatchFunction {
		return eventWriteFailure{c.unsent}
	}
	if err := c.codecStub.WriteMessage(m); err != nil {
		return err
	}
	c.reads <- transportRead{msg: Message{ID: m.ID, Result: struct{}{}}}
	return nil
}
func TestBroadcastOnlySplitsProvenUnsentBatches(t *testing.T) {
	for _, unsent := range []bool{false, true} {
		c := &rejectingBatchCodec{&codecStub{newTransportStub()}, unsent}
		ep := NewEndpoint(c, nil)
		done := serveEndpoint(t, ep)
		pending := make(chan *event, 1)
		pending <- newEvent("Inbox.Event", 2)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err := ep.deliverEvents(ctx, newEvent("Inbox.Event", 1), pending)
		cancel()
		ep.Close()
		<-done
		if unsent {
			if err != nil || len(c.writes) != 2 {
				t.Fatalf("split: %v, writes %d", err, len(c.writes))
			}
			for i := 1; i <= 2; i++ {
				if m := <-c.writes; m.Func != "Inbox.Event" || m.Args != i {
					t.Fatalf("split order %d: %#v", i, m)
				}
			}
		} else if err == nil || len(c.writes) != 0 {
			t.Fatalf("uncertain send replayed: %v", err)
		}
	}
}
