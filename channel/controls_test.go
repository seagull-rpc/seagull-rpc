package channel_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

type controlText struct{ Value string }

type controlListener struct {
	*memoryListener
	sessions           chan channel.Session
	entered, cancelled chan struct{}
	deadlineDone       chan struct{}
	probeCalls         atomic.Int32
}

func (l *controlListener) Listen(ctx context.Context, o channel.ServerOptions) error {
	open := o.Open
	o.Open = func(ctx context.Context, conn channel.Conn, auth channel.Authorization) (channel.Session, error) {
		s, err := open(ctx, conn, auth)
		if err != nil {
			return s, err
		}
		if err = channel.BindControl(s.Controls, "probe", func(_ context.Context, q *controlText) (controlText, error) {
			l.probeCalls.Add(1)
			return controlText{"server " + q.Value}, nil
		}); err != nil {
			s.Close()
			return channel.Session{}, err
		}
		if err = channel.BindControl(s.Controls, "wait", func(ctx context.Context, _ *controlText) (controlText, error) {
			close(l.entered)
			<-ctx.Done()
			close(l.cancelled)
			return controlText{}, ctx.Err()
		}); err != nil {
			s.Close()
			return channel.Session{}, err
		}
		if err = channel.BindControl(s.Controls, "deadline", func(ctx context.Context, _ *controlText) (controlText, error) {
			<-ctx.Done()
			close(l.deadlineDone)
			return controlText{}, ctx.Err()
		}); err != nil {
			s.Close()
			return channel.Session{}, err
		}
		if err = channel.BindControl(s.Controls, "panic", func(context.Context, *controlText) (controlText, error) { panic("sensitive panic") }); err != nil {
			s.Close()
			return channel.Session{}, err
		}
		if err = channel.BindControl(s.Controls, "failure", func(context.Context, *controlText) (controlText, error) {
			return controlText{}, errors.New("sensitive error")
		}); err != nil {
			s.Close()
			return channel.Session{}, err
		}
		l.sessions <- s
		return s, nil
	}
	return l.memoryListener.Listen(ctx, o)
}

type controlDialer struct {
	*memoryDialer
	sessions chan channel.Session
}

func (d *controlDialer) Start(ctx context.Context, o channel.ClientOptions) error {
	open := o.Open
	o.Open = func(ctx context.Context, conn channel.Conn, role rpc.Role) (channel.Session, error) {
		s, err := open(ctx, conn, role)
		if err != nil {
			return s, err
		}
		if err = channel.BindControl(s.Controls, "probe", func(_ context.Context, q *controlText) (controlText, error) {
			return controlText{"client " + q.Value}, nil
		}); err != nil {
			s.Close()
			return channel.Session{}, err
		}
		d.sessions <- s
		return s, nil
	}
	return d.memoryDialer.Start(ctx, o)
}

func TestIndependentChannelPrivateControls(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	l := &controlListener{memoryListener: new(memoryListener), sessions: make(chan channel.Session, 1), entered: make(chan struct{}), cancelled: make(chan struct{}), deadlineDone: make(chan struct{})}
	srv, err := server.New(nil, l)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if err := srv.Start(ctx, server.Config{Registry: rpc.NewRegistry(), Authorize: func(context.Context, []byte) (server.Authorization, error) { return server.Authorization{}, nil }}); err != nil {
		t.Fatal(err)
	}
	d := &controlDialer{memoryDialer: &memoryDialer{listener: l.memoryListener}, sessions: make(chan channel.Session, 1)}
	cli, err := client.New(d)
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	if err := cli.Start(ctx, client.Config{Registry: rpc.NewRegistry()}); err != nil {
		t.Fatal(err)
	}
	serverSession, clientSession := <-l.sessions, <-d.sessions
	for _, tc := range []struct {
		c    *channel.Controls
		want string
	}{{clientSession.Controls, "server hello"}, {serverSession.Controls, "client hello"}} {
		var out controlText
		if err := tc.c.Call(ctx, "probe", controlText{"hello"}, &out); err != nil || out.Value != tc.want {
			t.Fatalf("call %+v: %v", out, err)
		}
	}
	for _, name := range []string{"", "1a", "a.b", "a/b", "a b", "é", strings.Repeat("x", 65), "attach", "attached"} {
		if err := clientSession.Controls.Call(ctx, name, nil, nil); err == nil {
			t.Errorf("accepted name %q", name)
		}
		if err := channel.BindControl(clientSession.Controls, name, func(context.Context, *controlText) (controlText, error) { return controlText{}, nil }); err == nil {
			t.Errorf("bound name %q", name)
		}
	}
	if err := channel.BindControl(clientSession.Controls, "probe", func(context.Context, *controlText) (controlText, error) { return controlText{"replaced"}, nil }); err == nil {
		t.Fatal("duplicate accepted")
	}
	var result controlText
	if err := serverSession.Controls.Call(ctx, "probe", controlText{"again"}, &result); err != nil || result.Value != "client again" {
		t.Fatalf("duplicate replaced handler: %+v %v", result, err)
	}
	if err := channel.BindControl[controlText, controlText](clientSession.Controls, "empty", nil); err == nil {
		t.Fatal("nil handler accepted")
	}
	if err := clientSession.Controls.Call(ctx, "probe", "not an object", &result); err == nil || strings.Contains(err.Error(), "not an object") {
		t.Fatalf("invalid request: %v", err)
	}
	var registered atomic.Int32
	var bindings sync.WaitGroup
	for i := 0; i < 16; i++ {
		bindings.Go(func() {
			if channel.BindControl(clientSession.Controls, "simultaneous", func(context.Context, *controlText) (controlText, error) { return controlText{}, nil }) == nil {
				registered.Add(1)
			}
		})
	}
	bindings.Wait()
	if registered.Load() != 1 {
		t.Fatalf("duplicate race: %d successful registrations", registered.Load())
	}
	for _, name := range []string{"panic", "failure"} {
		err := clientSession.Controls.Call(ctx, name, controlText{"secret"}, &result)
		if err == nil || strings.Contains(err.Error(), "sensitive") || strings.Contains(err.Error(), "secret") {
			t.Fatalf("unsanitized %s: %v", name, err)
		}
	}
	// Applications cannot enter the private namespace through ordinary APIs.
	private := "_seagull.control.driver.probe"
	before := l.probeCalls.Load()
	if err := d.conn.WriteMessage(&rpc.Message{Func: private, Args: controlText{Value: "untagged"}}); err != nil {
		t.Fatal(err)
	}
	if err := clientSession.Controls.Call(ctx, "probe", controlText{"barrier"}, &result); err != nil {
		t.Fatal(err)
	}
	if got := l.probeCalls.Load(); got != before+1 {
		t.Fatalf("untagged private notification invoked handler: %d → %d", before, got)
	}
	if err := clientSession.Endpoint.Call(private, controlText{}, &result); err == nil {
		t.Error("Call accepted private method")
	}
	if call := <-clientSession.Endpoint.Go(private, controlText{}, &result, nil).Done; call.Error == nil {
		t.Error("Go accepted private method")
	}
	if err := clientSession.Endpoint.Controls(drivercontrol.Key{}).Send(private, nil); err == nil {
		t.Error("SendControl accepted private method")
	}
	if err := clientSession.Endpoint.Controls(drivercontrol.Key{}).SetHandler(private, func(*rpc.Message) {}); err == nil {
		t.Error("SetControlHandler accepted private method")
	}
	if _, err := clientSession.Endpoint.CallBatchContext(ctx, []rpc.BatchCall{{Method: private}}); err == nil {
		t.Error("batch accepted private method")
	}
	waitCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- clientSession.Controls.Call(waitCtx, "wait", controlText{}, &result) }()
	select {
	case <-l.entered:
	case <-ctx.Done():
		t.Fatal("control not started")
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel call: %v", err)
	}
	select {
	case <-l.cancelled:
	case <-ctx.Done():
		t.Fatal("remote control not cancelled")
	}
	deadlineCtx, deadlineCancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer deadlineCancel()
	if err := clientSession.Controls.Call(deadlineCtx, "deadline", controlText{}, &result); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline: %v", err)
	}
	select {
	case <-l.deadlineDone:
	case <-ctx.Done():
		t.Fatal("remote deadline not delivered")
	}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Go(func() {
			var got controlText
			if err := clientSession.Controls.Call(ctx, "probe", controlText{"parallel"}, &got); err != nil || got.Value != "server parallel" {
				t.Error(fmt.Errorf("parallel control: %+v: %w", got, err))
			}
		})
	}
	wg.Wait()
	if err := cli.Reconnect(ctx); err == nil {
		t.Fatal("replaced a live session")
	}
	if err := clientSession.Controls.Call(ctx, "probe", controlText{"live"}, &result); err != nil || result.Value != "server live" {
		t.Fatalf("active controls changed: %+v %v", result, err)
	}
	clientSession.Close()
	if err := cli.Reconnect(ctx); err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	select {
	case <-clientSession.Endpoint.Done():
	case <-ctx.Done():
		t.Fatal("old session still open")
	}
	newServer, newClient := <-l.sessions, <-d.sessions
	if newClient.Endpoint.Meta().ID == clientSession.Endpoint.Meta().ID || newClient.Endpoint.Meta().ID != newServer.Endpoint.Meta().ID {
		t.Fatal("reconnect must agree on a fresh logical session ID")
	}
	if err := newServer.Controls.Call(ctx, "probe", controlText{"new"}, &result); err != nil || result.Value != "client new" {
		t.Fatalf("new session: %+v %v", result, err)
	}
	if err := clientSession.Controls.Call(ctx, "probe", controlText{}, &result); !errors.Is(err, rpc.ErrEndpointClosed) {
		t.Fatalf("old control still usable: %v", err)
	}
	clientSession = newClient
	if err := cli.Close(); err != nil {
		t.Fatal(err)
	}
	closedCtx, closedCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer closedCancel()
	if err := clientSession.Controls.Call(closedCtx, "probe", controlText{}, &result); !errors.Is(err, rpc.ErrEndpointClosed) {
		t.Fatalf("closed session call: %v", err)
	}
	if err := channel.BindControl(clientSession.Controls, "afterClose", func(context.Context, *controlText) (controlText, error) { return controlText{}, nil }); !errors.Is(err, rpc.ErrEndpointClosed) {
		t.Fatalf("closed session bind: %v", err)
	}
}

func TestReservedStreamMethodsReleaseWithoutWriting(t *testing.T) {
	for _, method := range []string{"_seagull.control.speedtest.download", "_seagull.control.driver.probe", rpc.BatchFunction} {
		for _, endpointCall := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/endpoint=%t", method, endpointCall), func(t *testing.T) {
				a, peer := codecPair(newMemoryPipe())
				defer a.Close()
				ep := rpc.NewEndpoint(a, nil)
				defer ep.Close()
				ep.SetRemoteCancellation(drivercontrol.Key{}, true)
				var releases atomic.Int32
				reusable := make(chan bool, 1)
				lane := rpc.Lane{Codec: a, Release: func(ok bool) { releases.Add(1); reusable <- ok }}
				result := make(chan error, 1)
				go func() {
					var err error
					if endpointCall {
						_, err = ep.OpenStream(t.Context(), lane, method, struct{}{})
					} else {
						_, err = rpc.OpenStream(t.Context(), lane, method, struct{}{})
					}
					result <- err
				}()
				select {
				case err := <-result:
					if err == nil {
						t.Fatal("reserved stream accepted")
					}
				case <-time.After(time.Second):
					_ = a.Close()
					t.Fatal("reserved stream did not return before reading")
				}
				if releases.Load() != 1 || <-reusable {
					t.Fatal("lane was not released exactly once as non-reusable")
				}
				select {
				case <-peer.in:
					t.Fatal("reserved stream wrote a frame")
				default:
				}
			})
		}
	}
}
