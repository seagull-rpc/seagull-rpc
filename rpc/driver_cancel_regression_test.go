package rpc

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
)

func TestDriverControlCancellationAndCarrierLifetime(t *testing.T) {
	for _, mode := range []string{"cancel", "carrier", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			codec := &codecStub{newTransportStub()}
			ep := NewEndpoint(codec, nil)
			defer ep.Close()
			channelCtx, channelCancel := context.WithCancel(t.Context())
			defer channelCancel()
			started := make(chan context.Context, 1)
			if err := ep.Controls(drivercontrol.Key{}).SetDriverHandler(drivercontrol.Prefix+"ws.test", func(m *Message) { started <- m.Context; <-m.Context.Done() }); err != nil {
				t.Fatal(err)
			}
			serveEndpoint(t, ep)
			budget := int64(-1)
			if mode == "deadline" {
				budget = 30_000
			}
			codec.reads <- transportRead{msg: Message{ID: 7, Func: drivercontrol.Prefix + "ws.test", ChannelID: "ch", Context: channelCtx, BudgetUS: budget}}
			var ctx context.Context
			select {
			case ctx = <-started:
			case <-time.After(time.Second):
				t.Fatal("handler not started")
			}
			if mode == "cancel" {
				codec.reads <- transportRead{msg: Message{Func: CancelFunction, ChannelID: "ch", Args: Cancellation{ID: 7}}}
			} else if mode == "carrier" {
				channelCancel()
			}
			select {
			case <-ctx.Done():
				if mode == "deadline" && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
					t.Fatalf("deadline: %v", ctx.Err())
				}
			case <-time.After(100 * time.Millisecond):
				t.Fatal("handler context not cancelled")
			}
		})
	}
}

type cancelDriverCodec struct {
	*codecStub
	cancelled chan Cancellation
}

func (c *cancelDriverCodec) CancelCall(id Cancellation) { c.cancelled <- id }

func TestDriverCallerPropagatesCancellationOnlyWhenNegotiated(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "legacy", true: "negotiated"}[enabled], func(t *testing.T) {
			codec := &cancelDriverCodec{codecStub: &codecStub{newTransportStub()}, cancelled: make(chan Cancellation, 1)}
			ep := NewEndpoint(codec, nil)
			defer ep.Close()
			ep.SetRemoteCancellation(drivercontrol.Key{}, enabled)
			serveEndpoint(t, ep)
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- ep.Controls(drivercontrol.Key{}).Call(ctx, drivercontrol.Prefix+"ws.test", nil, nil) }()
			msg := receiveMessage(t, codec.writes)
			if (msg.BudgetUS != 0) != enabled {
				t.Fatalf("budget %d, enabled %v", msg.BudgetUS, enabled)
			}
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if enabled {
				select {
				case c := <-codec.cancelled:
					if c.ID != msg.ID || c.Stream {
						t.Fatalf("cancel %+v", c)
					}
				case <-time.After(time.Second):
					t.Fatal("cancel not sent")
				}
			} else {
				select {
				case c := <-codec.cancelled:
					t.Fatalf("legacy cancel %+v", c)
				default:
				}
			}
		})
	}
}
