package session

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestLostStreamLaneAfterFIN(t *testing.T) {
	reg := rpc.NewRegistry()
	started := make(chan struct{})
	stopped := make(chan error, 1)
	rpc.BindStream(reg, "Job.Wait", func(r rpc.Request, _ *struct{}, in io.Reader, _ *struct{}) error {
		if _, err := io.Copy(io.Discard, in); err != nil {
			return err
		}
		close(started)
		<-r.Done()
		stopped <- r.Err()
		return r.Err()
	})
	main, _ := frameCodecPair(t)
	ep := rpc.NewEndpoint(main, reg)
	defer ep.Close()
	recv, send := frameCodecPair(t)
	finished := make(chan bool, 1)
	go func() {
		lane := &rpc.InputLane{Codec: recv}
		var first rpc.Message
		if lane.ReadMessage(&first) != nil {
			finished <- false
			return
		}
		finished <- ep.ServeStream(lane, &first)
	}()
	// No client deadline, no CancelCall, no loss of the main carrier.
	s, err := rpc.OpenStream(t.Context(), rpc.Lane{Codec: send, Release: func(bool) { send.Close() }}, "Job.Wait", struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("FIN was not received")
	}
	_ = send.Close()
	select {
	case err := <-stopped:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("lost lane did not cancel handler after EOF")
	}
	select {
	case reusable := <-finished:
		if reusable {
			t.Fatal("lost lane reusable")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stream still running")
	}
	select {
	case <-ep.Done():
		t.Fatal("closed primary")
	default:
	}
}

func TestCancellationDuringMigration(t *testing.T) {
	for _, disconnect := range []bool{true, false} {
		t.Run(map[bool]string{true: "loss", false: "control"}[disconnect], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			a, b := frameCodecPair(t)
			reg := rpc.NewRegistry()
			entered := make(chan struct{})
			exited := make(chan error, 1)
			rpc.Bind(reg, "Job.Wait", func(r rpc.Request, _ *ChannelEchoArgs, _ *ChannelEchoReply) error {
				close(entered)
				<-r.Done()
				exited <- r.Err()
				return r.Err()
			})
			rpc.Bind(reg, "Job.Fast", (&ChannelEchoService{}).Echo)
			server := newTestSession(ctx, "session", "ws", "old", a, reg, nil, time.Minute)
			client := newTestSession(ctx, "session", "ws", "old", b, nil, nil, time.Minute)
			defer server.Close()
			defer client.Close()
			if !disconnect {
				client.endpoint.SetRemoteCancellation(drivercontrol.Key{}, true)
			}
			server.start()
			client.start()
			call, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 1)
			go func() { done <- client.Call(call, "Job.Wait", &ChannelEchoArgs{}, &ChannelEchoReply{}) }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			c, d := frameCodecPair(t)
			for _, err := range []error{server.codec.add("new", c), client.codec.add("new", d), server.codec.switchTo("new"), client.codec.switchTo("new")} {
				if err != nil {
					t.Fatal(err)
				}
			}
			if disconnect {
				b.Close()
			} else {
				stop()
			}
			select {
			case err := <-exited:
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("original handler not cancelled")
			}
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("interrupted call succeeded")
				}
			case <-ctx.Done():
				t.Fatal("pending call on old carrier")
			}
			var out ChannelEchoReply
			if err := client.Call(ctx, "Job.Fast", &ChannelEchoArgs{Value: "ok"}, &out); err != nil || out.Value != "ok" {
				t.Fatal("new carrier", err, out)
			}
		})
	}
}

func TestUnansweredCancellationLimitOnlyClosesAffectedCarrier(t *testing.T) {
	a, _ := frameCodecPair(t)
	next, _ := frameCodecPair(t)
	s := newSessionCodec("old", a, time.Minute)
	defer s.Close()
	if err := s.add("new", next); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	channel := s.channels["old"]
	channel.outbound[7] = false
	channel.abandoned = maxUnansweredCancellations
	s.mu.Unlock()
	if err := s.switchTo("new"); err != nil {
		t.Fatal(err)
	}
	s.CancelCall(rpc.Cancellation{ID: 7})
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.channels["old"] != nil || s.channels["new"] == nil || s.active != "new" {
		t.Fatal("wrong carrier removed")
	}
}
