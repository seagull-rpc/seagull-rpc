package rpc

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/broadcast"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
)

// Sessions associates a logical endpoint with state shared by all services.
// The zero value is ready for use and permits 64 queued events per endpoint.
type Sessions struct {
	peers            sync.Map
	maxPendingEvents int
}

// NewSessions limits each endpoint to maxPendingEvents queued events in
// addition to its in-flight batch. A nonpositive limit uses 64. A full queue
// disconnects the subscriber so it can reload history.
func NewSessions(maxPendingEvents int) *Sessions {
	return &Sessions{maxPendingEvents: maxPendingEvents}
}

func (ss *Sessions) eventQueue() chan *event {
	size := ss.maxPendingEvents
	if size <= 0 {
		size = 64
	}
	return make(chan *event, size)
}

type event struct {
	method  string
	data    any
	origin  *observe.EventOrigin
	single  broadcast.Body
	mu      sync.Mutex
	batches map[batchKey]*eventBatch
}

func newEvent(method string, data any) *event {
	return &event{method: method, data: data, single: broadcast.Body{Items: []*broadcast.Item{new(broadcast.Item)}}}
}

// The first event owns its groups. Keys point only to standalone
// byte cells, never to the following events and their own batch maps.
type batchKey [maxEventBatch - 1]*broadcast.Item
type eventBatch struct {
	request BatchRequest
	body    broadcast.Body
}

func (first *event) batch(events []*event) *eventBatch {
	var key batchKey
	for i, ev := range events[1:] {
		key[i] = ev.single.Items[0]
	}
	first.mu.Lock()
	defer first.mu.Unlock()
	if b := first.batches[key]; b != nil {
		return b
	}
	if first.batches == nil {
		first.batches = make(map[batchKey]*eventBatch)
	}
	b := &eventBatch{
		request: BatchRequest{Calls: make([]BatchOperation, len(events)), OrderedEvents: true},
		body:    broadcast.Body{Items: make([]*broadcast.Item, len(events))},
	}
	for i, ev := range events {
		b.request.Calls[i] = BatchOperation{Method: ev.method, Args: ev.data}
		b.body.Items[i] = ev.single.Items[0]
	}
	first.batches[key] = b
	return b
}

// Carry only tracing links across the FIFO, never the request context.
func eventContext(ctx context.Context, events []*event) context.Context {
	var group *observe.EventBatch
	for _, ev := range events {
		if ev.origin == nil {
			continue
		}
		if group == nil {
			group = new(observe.EventBatch)
		}
		group.Add(ev.method, ev.origin)
	}
	if group == nil {
		return ctx
	}
	return group.Context(ctx)
}

type subscription struct {
	view    *Session
	pending chan *event
	stop    context.CancelFunc
}

func (e *Endpoint) acceptsEvents() bool {
	return !e.session.identity.retired.Load() && e.lifetime.Err() == nil
}

// Track starts delivering events to ep until its logical session ends.
// Tracking the same endpoint more than once has no effect.
func (ss *Sessions) Track(ep *Endpoint) {
	ctx, stop := context.WithCancel(ep.lifetime)
	sub := &subscription{view: ep.State().ReadOnly(), pending: ss.eventQueue(), stop: stop}
	if _, loaded := ss.peers.LoadOrStore(ep, sub); loaded {
		stop()
		return
	}
	go func() {
		defer ss.peers.CompareAndDelete(ep, sub)
		defer stop()
		defer func() {
			// After Reset, the reply writer owns the last frame and shutdown.
			// A queued notification may fail while that reply is still pending.
			if !ep.session.identity.retired.Load() {
				_ = ep.Close()
			}
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case next := <-sub.pending:
				if ctx.Err() != nil || ep.session.identity.retired.Load() {
					return
				}
				call, cancel := context.WithTimeout(ctx, 4*time.Second)
				err := ep.deliverEvents(call, next, sub.pending)
				cancel()
				if err != nil {
					return
				}
			}
		}
	}()
}

func (ep *Endpoint) deliverEvents(ctx context.Context, first *event, pending <-chan *event) error {
	// Each subscription has exactly one consumer. Take only the events
	// already present, so the first event never waits for another one.
	n := min(len(pending), maxEventBatch-1)
	if n == 0 {
		return ep.invoke(eventContext(ctx, []*event{first}), first.method, first.data, &struct{}{}, &first.single)
	}
	var events [maxEventBatch]*event
	events[0] = first
	for i := 1; i <= n; i++ {
		events[i] = <-pending
	}
	batch := first.batch(events[:n+1])
	calls := batch.request.Calls
	var ack eventBatchAck
	err := ep.invoke(eventContext(ctx, events[:n+1]), BatchFunction, batch.request, &ack, &batch.body)
	if err != nil {
		// Large events may fit individually but exceed the frame limit
		// together. Only split a batch known to have never reached the wire.
		var unsent interface{ NotSent() bool }
		if ctx.Err() != nil || !errors.As(err, &unsent) || !unsent.NotSent() {
			return err
		}
		for i, call := range calls {
			if err := ep.invoke(eventContext(ctx, events[i:i+1]), call.Method, call.Args, &struct{}{}, &events[i].single); err != nil {
				return err
			}
		}
		return nil
	}
	if ack.Delivered != len(calls) {
		return errors.New("rpc: incomplete event batch acknowledgement")
	}
	return nil
}

// Range visits read-only views of active logical sessions, independent of
// the current transport. The order is unspecified and the set can change
// during the visit.
func (ss *Sessions) Range(visit func(id string, state *Session)) {
	ss.peers.Range(func(k, v any) bool {
		ep := k.(*Endpoint)
		if ep.acceptsEvents() {
			visit(ep.Meta().ID, v.(*subscription).view)
		}
		return true
	})
}

// Broadcast enqueues data for endpoints whose sessions satisfy accept.
// The caller must not modify data after passing it to Broadcast. Delivery is
// asynchronous and ordered per endpoint. Up to eight queued events share
// one acknowledgement and a four-second deadline. A full queue, failed
// handler, or missing acknowledgement ends that session.
func (ss *Sessions) Broadcast(accept func(*Session) bool, method string, data any) {
	ss.BroadcastContext(context.Background(), accept, method, data)
}

// BroadcastContext is like [Sessions.Broadcast] but records the producer's
// context for tracing. Canceling ctx does not cancel queued deliveries.
func (ss *Sessions) BroadcastContext(ctx context.Context, accept func(*Session) bool, method string, data any) {
	// All recipients share the immutable envelope. Each FIFO only needs a
	// pointer per slot, even for a large burst with many subscribers.
	next := newEvent(method, data)
	next.origin = observe.CaptureEvent(ctx)
	ss.peers.Range(func(k, v any) bool {
		ep := k.(*Endpoint)
		sub := v.(*subscription)
		if !ep.acceptsEvents() || !accept(sub.view) {
			return true
		}
		select {
		case sub.pending <- next:
		default:
			sub.stop()
		}
		return true
	})
}
