package rpc

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
)

func TestCorrelatedControlCancellation(t *testing.T) {
	codec := &codecStub{newTransportStub()}
	ep := NewEndpoint(codec, nil)
	defer ep.Close()
	entered := make(chan context.Context, 1)
	done := make(chan struct{})
	err := ep.Controls(drivercontrol.Key{}).SetCorrelatedHandler("_seagull.control.test.wait", func(msg *Message) {
		entered <- msg.Context
		<-msg.Context.Done()
		_ = ep.Controls(drivercontrol.Key{}).Reply(msg, nil, msg.Context.Err())
		close(done)
	})
	if err != nil {
		t.Fatal(err)
	}
	serveEndpoint(t, ep)
	codec.reads <- transportRead{msg: Message{ID: 7, Func: "_seagull.control.test.wait", BudgetUS: -1, ChannelID: "original"}}
	var callCtx context.Context
	select {
	case callCtx = <-entered:
	case <-time.After(time.Second):
		t.Fatal("control did not start")
	}
	codec.reads <- transportRead{msg: Message{Func: CancelFunction, ChannelID: "other", Args: Cancellation{ID: 7}}}
	select {
	case <-callCtx.Done():
		t.Fatal("unrelated carrier cancelled control")
	case <-time.After(20 * time.Millisecond):
	}
	codec.reads <- transportRead{msg: Message{Func: CancelFunction, ChannelID: "original", Args: Cancellation{ID: 7}}}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("control not cancelled")
	}
	reply := receiveMessage(t, codec.writes)
	if reply.ID != 7 || reply.Error == nil || !errors.Is(reply.Error, context.Canceled) {
		t.Fatalf("reply %+v", reply)
	}
}

func TestBuiltInControlBudgetAndCancel(t *testing.T) {
	codec := &cancelDriverCodec{codecStub: &codecStub{newTransportStub()}, cancelled: make(chan Cancellation, 1)}
	ep := NewEndpoint(codec, nil)
	defer ep.Close()
	ep.SetRemoteCancellation(drivercontrol.Key{}, true)
	serveEndpoint(t, ep)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- ep.Controls(drivercontrol.Key{}).Call(ctx, "_seagull.control.test.wait", struct{}{}, nil)
	}()
	request := receiveMessage(t, codec.writes)
	if request.BudgetUS != -1 {
		t.Fatalf("budget=%d", request.BudgetUS)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	select {
	case id := <-codec.cancelled:
		if id.ID != request.ID || id.Stream {
			t.Fatalf("cancel %+v", id)
		}
	case <-time.After(time.Second):
		t.Fatal("cancel not sent")
	}
}
