package rpc

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestBroadcastGroupsAreOrderedAndScopedToTheirEvents(t *testing.T) {
	a, b, c := newEvent("A.One", 1), newEvent("A.Two", 2), newEvent("A.Three", 3)
	expected := a.batch([]*event{a, b, c})
	if expected == a.batch([]*event{a, c, b}) || expected == a.batch([]*event{a, c}) ||
		expected == a.batch([]*event{a, newEvent("A.Two", 2), c}) {
		t.Fatal("matched a different FIFO or broadcast")
	}
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			if a.batch([]*event{a, b, c}) != expected {
				t.Error("same batch not reused")
			}
			if a.batch([]*event{a, c}).body.Items[1] != expected.body.Items[2] {
				t.Error("overlapping event not reused")
			}
		})
	}
	wg.Wait()
}

type blockedDelivery struct {
	*codecStub
	started chan struct{}
}

func (c *blockedDelivery) WriteMessage(m *Message) error {
	if m.Broadcast == nil {
		return c.codecStub.WriteMessage(m)
	}
	close(c.started)
	<-m.Context.Done()
	return m.Context.Err()
}

func TestQueuedWriteCancellationDoesNotLeavePendingCall(t *testing.T) {
	c := &blockedDelivery{&codecStub{newTransportStub()}, make(chan struct{})}
	ep := NewEndpoint(c, nil)
	ep.remoteCancel = true
	done := serveEndpoint(t, ep)
	defer func() { ep.Close(); <-done }()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- ep.deliverEvents(ctx, newEvent("Inbox.Event", 1), nil) }()
	select {
	case <-c.started:
	case <-time.After(time.Second):
		t.Fatal("writer did not start")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("writer did not unblock")
	}
	ep.client.mutex.Lock()
	defer ep.client.mutex.Unlock()
	if len(ep.client.pending) != 0 {
		t.Fatal("leaked pending delivery")
	}
}
