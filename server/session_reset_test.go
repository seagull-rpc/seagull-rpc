package server

import (
	"context"
	"crypto/ed25519"
	"errors"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/quic"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
	"github.com/v-grabko1999/seagull-rpc/serialization/jsoncodec"
)

func TestSessionReset(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		upgrade, reject, interrupt bool
		derived, cancelOnSession   bool
		format                     serialization.Serializer
	}{
		{name: "websocket"},
		{name: "json", format: jsoncodec.Serializer{}},
		{name: "quic", upgrade: true},
		{name: "reauthorization-refused", reject: true},
		{name: "caller-cancels-reconnect", interrupt: true},
		{name: "derived-context-cancels-reconnect", interrupt: true, derived: true},
		{name: "caller-cancels-during-on-session", cancelOnSession: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			pub, key, err := ed25519.GenerateKey(nil)
			if err != nil {
				t.Fatal(err)
			}
			bootstrap := ws.New(ws.Config{})
			host := httptest.NewServer(bootstrap.Handle())
			defer host.Close()
			listen := []transport.Provider{bootstrap}
			dial := []transport.Provider{ws.New(ws.Config{URL: "ws" + strings.TrimPrefix(host.URL, "http")})}
			if tc.upgrade {
				ice := quic.Config{ID: "ice", Mode: quic.ICE, BindIP: "127.0.0.1", IncludeLoopback: true}
				listen = append(listen, quic.New(ice))
				dial = append(dial, quic.New(ice))
			}
			srv, err := New(nil, seagull.NewServer(seagull.ServerConfig{SignPriv: key, KeyID: "local", Providers: listen, Priorities: map[string]int{"ws": 1, "ice": 2}}))
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Close()
			var grants, stores, resets atomic.Int32
			var denied atomic.Bool
			parent, abort := context.WithCancel(ctx)
			defer abort()
			cancelCaller := make(chan context.CancelFunc, 1)
			unblock := make(chan struct{})
			defer close(unblock)
			newStore := func(context.Context, string) (rpc.SessionStore, error) {
				stores.Add(1)
				return rpc.NewMemoryStore(), nil
			}
			reg := rpc.NewRegistry()
			type generation struct{}
			rpc.Bind(reg, "Access.Who", func(r rpc.Request, _ *struct{}, out *int32) error {
				*out = r.Value(generation{}).(int32)
				return nil
			})
			rpc.Bind(reg, "Access.Logout", func(r rpc.Request, _ *struct{}, out *int) error {
				if err := r.Session.Reset(r); err != nil {
					return err
				}
				resets.Add(1)
				denied.Store(tc.reject || tc.interrupt)
				*out = 17
				return nil
			})
			opened := make(chan *Session, 4)
			if err := srv.Start(ctx, Config{Registry: reg, StoreFactory: newStore, DefaultRole: "visitor", Serializer: tc.format,
				Authorize: func(ctx context.Context, _ []byte) (Authorization, error) {
					if denied.Load() {
						if tc.interrupt {
							(<-cancelCaller)()
							select {
							case <-unblock:
							case <-ctx.Done():
							}
						}
						return Authorization{}, errors.New("revoked")
					}
					return Authorization{Context: context.WithValue(ctx, generation{}, grants.Add(1))}, nil
				}, OnSession: func(s *Session) { opened <- s },
			}); err != nil {
				t.Fatal(err)
			}
			cl, err := client.New(seagull.NewClient(seagull.ClientConfig{Providers: dial, SignPub: pub, KeyID: "local"}))
			if err != nil {
				t.Fatal(err)
			}
			defer cl.Close()
			var clientSessions atomic.Int32
			if err := cl.Start(ctx, client.Config{Serializer: tc.format, StoreFactory: newStore, OnSession: func(*client.Session) {
				if clientSessions.Add(1) == 2 && tc.cancelOnSession {
					(<-cancelCaller)()
					select {
					case <-unblock:
					case <-ctx.Done():
					}
				}
			}}); err != nil {
				t.Fatal(err)
			}
			session := func() *Session {
				t.Helper()
				select {
				case s := <-opened:
					return s
				case <-ctx.Done():
					t.Fatal("missing server session")
					return nil
				}
			}
			first := session()
			old := cl.Session()
			if tc.upgrade {
				for {
					now := old.Stats()
					if now.Transport == "ice" {
						break
					}
					select {
					case <-now.Changed:
					case <-ctx.Done():
						t.Fatal("no upgrade before reset")
					}
				}
			}
			owner, replica := first.Endpoint().State(), old.Endpoint().State()
			if err := owner.SetIdentity(ctx, "user-A", "writer"); err != nil {
				t.Fatal(err)
			}
			if err := owner.SetOnce(ctx, "private", "A"); err != nil {
				t.Fatal(err)
			}
			if replica.Get("private") != "A" || cl.GetRole() != "writer" {
				t.Fatal("missing original state")
			}
			if replica.Reset(ctx) == nil || owner.Reset(ctx) == nil {
				t.Fatal("unbound reset was accepted")
			}
			failures, err := cl.CallBatch(ctx, []rpc.BatchCall{{Method: "Access.Logout", Args: struct{}{}, Reply: new(int)}})
			if err != nil || len(failures) != 1 || failures[0] == nil || cl.Session() != old || cl.GetRole() != "writer" {
				t.Fatalf("reset cannot run inside a batch: %v %v", failures, err)
			}
			var reply int
			lost := cl.Disconnected()
			// Generated methods also bind their prepare step to the old session.
			req, finish := old.Endpoint().BeginRequestContext(parent)
			var callCtx context.Context = req
			cancelCall := abort
			if tc.derived {
				callCtx, cancelCall = context.WithCancel(req)
				defer cancelCall()
			}
			cancelCaller <- cancelCall
			callDone := make(chan error, 1)
			go func() { callDone <- old.Call(callCtx, "Access.Logout", struct{}{}, &reply) }()
			select {
			case err = <-callDone:
			case <-ctx.Done():
				t.Fatal("Logout did not return")
			}
			finish()
			if reply != 17 || resets.Load() != 1 {
				t.Fatalf("lost or repeated reset, reply=%d count=%d err=%v", reply, resets.Load(), err)
			}
			select {
			case <-old.Done():
			default:
				t.Fatal("old session still active after confirmed reset")
			}
			if replica.Get("private") != "" || owner.Get("private") != "" || first.Endpoint().Meta().PrincipalID != "" || replica.GetRole() != "" {
				t.Fatal("old session exposed state after reset")
			}
			select {
			case <-first.Done():
			case <-ctx.Done():
				t.Fatal("server did not close the old session")
			}
			if tc.reject || tc.interrupt {
				select {
				case <-lost:
				default:
					t.Fatal("failed replacement did not signal disconnect")
				}
				if tc.interrupt && !errors.Is(err, context.Canceled) {
					t.Fatal("caller cancellation was lost", err)
				}
				if !errors.Is(err, client.ErrReconnect) || cl.GetRole() != "" {
					t.Fatalf("expected confirmed reset and failed reconnection: %v", err)
				}
				denied.Store(false)
				if err := cl.Reconnect(ctx); err != nil {
					t.Fatal(err)
				}
				if cl.Disconnected() == lost {
					t.Fatal("manual reconnect must create a new disconnect signal")
				}
			} else {
				if tc.cancelOnSession {
					if !errors.Is(err, context.Canceled) || !errors.Is(err, client.ErrReconnect) {
						t.Fatalf("want cancellation after a confirmed reset, got %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
				if cl.Disconnected() != lost {
					t.Fatal("successful replacement changed the disconnect signal")
				}
			}
			select {
			case <-cl.Disconnected():
				t.Fatal("fresh connection reported as disconnected")
			default:
			}
			next := session()
			fresh := cl.Session()
			if fresh == old || fresh.ID() == "" || fresh.ID() == old.ID() || next.ID() != fresh.ID() ||
				fresh.GetRole() != "visitor" || fresh.Endpoint().State().Get("private") != "" ||
				next.Endpoint().Meta().PrincipalID != "" || stores.Load() != 4 || grants.Load() != 2 {
				t.Fatalf("session was not rebuilt from scratch, stores=%d grants=%d", stores.Load(), grants.Load())
			}
			var who int32
			if err := cl.Call(ctx, "Access.Who", struct{}{}, &who); err != nil || who != 2 {
				t.Fatalf("reused authorization state: %d %v", who, err)
			}
			if err := next.Endpoint().State().SetOnce(ctx, "private", "B"); err != nil || fresh.Endpoint().State().Get("private") != "B" {
				t.Fatal("new replica revision or store was not reset", err)
			}
		})
	}
}

type countReconnectDialer struct {
	channel.Dialer
	reconnects atomic.Int32
}

func (d *countReconnectDialer) Reconnect(ctx context.Context) error {
	d.reconnects.Add(1)
	return d.Dialer.Reconnect(ctx)
}

type pauseResetReply struct {
	jsoncodec.Serializer
	ctx     context.Context
	entered chan<- struct{}
	release <-chan struct{}
}

func (s pauseResetReply) UnmarshalResult(m *rpc.Message, out any) error {
	if m.Reset {
		close(s.entered)
		select {
		case <-s.release:
		case <-s.ctx.Done():
			return s.ctx.Err()
		}
	}
	return s.Serializer.UnmarshalResult(m, out)
}

func TestConcurrentReconnectCanCompleteConfirmedReset(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	listener := seagull.NewServer(seagull.ServerConfig{SignPriv: key, KeyID: "fixture"})
	host := httptest.NewServer(listener.Handle())
	defer host.Close()
	srv, err := New(nil, listener)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	reg := rpc.NewRegistry()
	var resets atomic.Int32
	rpc.Bind(reg, "Access.Logout", func(r rpc.Request, _ *struct{}, out *int32) error {
		if err := r.Session.Reset(r); err != nil {
			return err
		}
		*out = resets.Add(1)
		return nil
	})
	authorizing, finishAuth := make(chan struct{}), make(chan struct{})
	var authorizations atomic.Int32
	if err := srv.Start(ctx, Config{Registry: reg, Serializer: jsoncodec.Serializer{}, Authorize: func(ctx context.Context, _ []byte) (Authorization, error) {
		if authorizations.Add(1) == 2 {
			close(authorizing)
			select {
			case <-finishAuth:
			case <-ctx.Done():
				return Authorization{}, ctx.Err()
			}
		}
		return Authorization{}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	dialer := &countReconnectDialer{Dialer: seagull.NewClient(seagull.ClientConfig{
		SignPub: pub, KeyID: "fixture", URL: "ws" + strings.TrimPrefix(host.URL, "http"), Upgrade: seagull.WS,
	})}
	cl, err := client.New(dialer)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	decoding, finishDecode := make(chan struct{}), make(chan struct{})
	if err := cl.Start(ctx, client.Config{Serializer: pauseResetReply{ctx: ctx, entered: decoding, release: finishDecode}}); err != nil {
		t.Fatal(err)
	}
	old := cl.Session()
	logout := make(chan error, 1)
	var reply int32
	go func() { logout <- old.Call(ctx, "Access.Logout", struct{}{}, &reply) }()
	select {
	case <-decoding:
	case <-ctx.Done():
		t.Fatal("client did not receive the reset reply")
	}
	_ = old.Close()
	manual := make(chan error, 1)
	go func() { manual <- cl.Reconnect(ctx) }()
	select {
	case <-authorizing:
	case err := <-manual:
		t.Fatal("manual reconnect did not proceed", err)
	case <-ctx.Done():
		t.Fatal("manual reconnect did not reach authorization")
	}
	close(finishDecode)
	close(finishAuth)
	for _, result := range []<-chan error{manual, logout} {
		select {
		case err := <-result:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("reconnect did not finish")
		}
	}
	if reply != 1 || resets.Load() != 1 || dialer.reconnects.Load() != 1 || cl.Session().ID() == old.ID() {
		t.Fatalf("reply=%d, resets=%d, reconnects=%d, session=%s", reply, resets.Load(), dialer.reconnects.Load(), cl.Session().ID())
	}
}
