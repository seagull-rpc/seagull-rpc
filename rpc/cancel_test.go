package rpc

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestCancellationScopeAndCleanup(t *testing.T) {
	ep := NewEndpoint(&codecStub{newTransportStub()}, nil)
	defer ep.Close()
	key := inboundID{channel: "original", id: 7}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := ep.track(key, cancel); err != nil {
		t.Fatal(err)
	}
	if err := ep.track(key, func() {}); err == nil {
		t.Fatal("duplicate ID replaced a live handler")
	}
	for _, bad := range []Message{
		{ID: 1, ChannelID: "original", Args: Cancellation{ID: 7}},
		{ChannelID: "new", Args: Cancellation{ID: 7}},
		{ChannelID: "original", Args: Cancellation{ID: 7, Stream: true}},
		{ChannelID: "original", Args: Cancellation{ID: 8}},
	} {
		ep.cancelInbound(&bad)
		if ctx.Err() != nil {
			t.Fatal("unrelated call cancelled", bad)
		}
	}
	ep.cancelInbound(&Message{ChannelID: "original", Args: Cancellation{ID: 7}})
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatal(ctx.Err())
	}
	ep.untrack(key)
	if len(ep.server.calls) != 0 {
		t.Fatal("handler retained")
	}
	for _, err := range []error{context.Canceled, context.DeadlineExceeded} {
		if !errors.Is(wireError(fmt.Errorf("handler: %w", err)).remote(), err) {
			t.Fatal("lost wire status", err)
		}
		if errors.Is(wireError(errors.New(err.Error())).remote(), err) {
			t.Fatal("inferred status from message")
		}
	}
}

func TestCarrierLossForgetsAbandonedIDs(t *testing.T) {
	codec := &codecStub{newTransportStub()}
	ep := NewEndpoint(codec, nil)
	defer ep.Close()
	serveEndpoint(t, ep)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- ep.CallContext(ctx, "Test.Wait", nil, nil) }()
	req := receiveMessage(t, codec.writes)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	pending := ep.Go("Test.Other", nil, nil, nil)
	second := receiveMessage(t, codec.writes)
	ep.FailCalls([]uint64{req.ID, second.ID}, context.DeadlineExceeded)
	if err := (<-pending.Done).Error; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	ep.client.mutex.Lock()
	defer ep.client.mutex.Unlock()
	if len(ep.client.abandoned) != 0 || len(ep.client.pending) != 0 {
		t.Fatal("pending state retained")
	}
}

func TestIncomingBudgets(t *testing.T) {
	for _, tc := range []struct {
		us              int64
		stream, limited bool
	}{
		{0, false, true}, {-1, false, true}, {0, true, false}, {-1, true, false},
		{1 << 62, true, true}, {60_000_000, false, true}, {-2, true, true},
	} {
		ctx, cancel := incomingContext(t.Context(), tc.us, tc.stream)
		d, ok := ctx.Deadline()
		if ok != tc.limited || !tc.stream && time.Until(d) > 10*time.Second || tc.us == 1<<62 && time.Until(d) < time.Hour {
			t.Errorf("budget %+v: %v %t", tc, d, ok)
		}
		cancel()
	}
}

func TestAdmissionOrderAndPermissionChange(t *testing.T) {
	for _, mode := range []string{"direct", "virtual", "guest", "revoked", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			reg := NewRegistry()
			perm := DenyOnly()
			var order string
			release := make(chan struct{})
			entered := make(chan struct{})
			reg.Mount(ServiceFunc(func(r *Registry) {
				BeforeRoute(r, "Item.Save", func(req Request, q *string) error {
					order += "admit "
					if mode == "guest" {
						return &Error{Code: 401, Msg: "guest"}
					}
					if mode == "revoked" {
						perm.Deny("Item.Save")
					}
					if mode == "cancelled" {
						close(entered)
						select {
						case <-req.Done():
						case <-release:
						}
					}
					return nil
				})
				Bind(r, "Item.Save", func(req Request, q, out *string) error { order += "execute"; *out = *q; return nil })
			}), Placement{Dispatch: func(Request, string, any, any) (bool, error) { order += "reserve "; return false, nil }})
			BindForward(reg, "VirtualItem.Save", "Item.Save", func(_ Request, _ *string) error { order += "client "; return nil })
			codec := &codecStub{newTransportStub()}
			ep := NewEndpointWithPerm(codec, reg, perm)
			defer ep.Close()
			defer close(release)
			serveEndpoint(t, ep)
			method := "Item.Save"
			if mode == "virtual" {
				method = "VirtualItem.Save"
			}
			codec.reads <- transportRead{msg: Message{ID: 1, Func: method, Args: "abc", BudgetUS: -1}}
			if mode == "cancelled" {
				select {
				case <-entered:
				case <-time.After(time.Second):
					t.Fatal("not admitted")
				}
				codec.reads <- transportRead{msg: Message{Func: CancelFunction, Args: Cancellation{ID: 1}}}
			}
			got := receiveMessage(t, codec.writes)
			want := map[string]string{"direct": "admit reserve execute", "virtual": "client admit reserve execute", "guest": "admit ", "revoked": "admit ", "cancelled": "admit "}[mode]
			if order != want || (got.Error == nil) != (mode == "direct" || mode == "virtual") {
				t.Fatalf("order %q error %v", order, got.Error)
			}
		})
	}
}
