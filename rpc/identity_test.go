package rpc

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
)

func identityEndpoint(t *testing.T, reg *Registry) (*Endpoint, *codecStub) {
	t.Helper()
	codec := &codecStub{newTransportStub()}
	ep := NewEndpoint(codec, reg)
	ep.InitMeta(drivercontrol.Key{}, EndpointMeta{ID: "session", PrincipalID: "user-A"})
	if err := ep.InitStore(drivercontrol.Key{}, t.Context(), "session", nil, "writer", true); err != nil {
		t.Fatal(err)
	}
	return ep, codec
}

func TestLogoutWaitsForBatchReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := NewRegistry()
		release := make(chan struct{})
		var committed atomic.Bool
		Bind(reg, "Notes.Write", func(r Request, _ *int, out *int) error {
			return r.WithIdentity(func(id string, role Role) error {
				if id != "user-A" || role != "writer" {
					t.Error("wrong writer")
				}
				committed.Store(true)
				*out = 1
				return nil
			})
		})
		Bind(reg, "Notes.Read", func(r Request, _ *int, out *int) error {
			<-release
			return nil
		})
		Bind(reg, "Access.Logout", func(r Request, _ *int, out *int) error {
			return r.Session.Reset(r)
		})
		ep, codec := identityEndpoint(t, reg)
		defer ep.Close()
		batch := BatchRequest{Calls: []BatchOperation{
			{Method: "Notes.Write", Args: 1}, {Method: "Notes.Read", Args: 2},
		}}
		if err := ep.serveRequest(&Message{ID: 1, Func: BatchFunction, Args: batch}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if !committed.Load() {
			t.Fatal("first operation did not finish")
		}
		if err := ep.serveRequest(&Message{ID: 2, Func: "Access.Logout", Args: 0}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(codec.writes) != 0 {
			t.Error("logout overtook the batch reply")
		}
		close(release)
		synctest.Wait()
		first := receiveMessage(t, codec.writes)
		second := receiveMessage(t, codec.writes)
		if first.ID != 1 || first.Error != nil || first.Reset || second.ID != 2 || !second.Reset || second.Error != nil {
			t.Fatalf("unexpected reply sequence: %#v %#v", first, second)
		}
		result, ok := first.Result.(BatchResponse)
		if !ok || len(result.Results) != 2 || result.Results[0].Error != nil || result.Results[1].Error != nil {
			t.Fatal("lost completed batch result")
		}
	})
}

func TestIdentityChangeCancelledDuringWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ep, _ := identityEndpoint(t, NewRegistry())
		defer ep.Close()
		write, finish := ep.BeginRequestContext(t.Context())
		defer finish()
		another, end := ep.BeginRequestContext(t.Context())
		defer end()
		release := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- write.WithIdentity(func(id string, role Role) error {
				if err := write.Session.SetRole(write, "other"); !IsAccessDenied(err) {
					return errors.New("an identity change inside its own operation must fail")
				}
				<-release
				return nil
			})
		}()
		synctest.Wait()
		ctx, cancel := context.WithCancel(another)
		transition := make(chan error, 1)
		go func() { transition <- another.Session.SetIdentity(ctx, "user-B", "writer") }()
		synctest.Wait()
		if len(transition) > 0 {
			t.Error("identity changed before the transaction ended")
		}
		if err := another.WithIdentity(func(string, Role) error { return nil }); !IsAccessDenied(err) {
			t.Errorf("new write entered a closing session: %v", err)
		}
		cancel()
		if err := <-transition; !errors.Is(err, context.Canceled) {
			t.Error("wrong cancellation", err)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if err := another.WithIdentity(func(id string, role Role) error {
			if id != "user-A" || role != "writer" {
				return errors.New("cancelled switch changed identity")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStaleAndDelegatedRequestCannotHoldIdentity(t *testing.T) {
	ep, _ := identityEndpoint(t, NewRegistry())
	defer ep.Close()
	r, finish := ep.BeginRequestContext(t.Context())
	defer finish()
	denied := func(req Request) {
		t.Helper()
		if err := req.WithIdentity(func(string, Role) error { t.Fatal("unexpected authority"); return nil }); !IsAccessDenied(err) {
			t.Fatal(err)
		}
	}
	denied(r.WithOrigin(Origin{Caller: r.Caller(), Role: "writer"}, nil))
	for revision, id := range []string{"user-B", "user-A"} {
		if err := ep.session.applyState(Change{Key: roleKey, Value: "writer", Revision: revision + 2}, &id); err != nil {
			t.Fatal(err)
		}
		denied(r)
		if err := ep.session.SetRole(r, "reader"); !IsAccessDenied(err) {
			t.Fatal("stale role change", err)
		}
	}
}

func TestLogoutWaitsForStreamReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := NewRegistry()
		release := make(chan struct{})
		BindStream(reg, "Notes.Import", func(r Request, _ *int, in io.Reader, out *int) error {
			if _, err := io.Copy(io.Discard, in); err != nil {
				return err
			}
			if r.Session.Reset(r.UnaryChild()) == nil {
				t.Error("a stream cannot request a reset via a dependency")
			}
			if err := r.WithIdentity(func(string, Role) error { *out = 5; return nil }); err != nil {
				return err
			}
			<-release
			return nil
		})
		Bind(reg, "Access.Logout", func(r Request, _ *int, out *int) error { return r.Session.Reset(r) })
		ep, codec := identityEndpoint(t, reg)
		defer ep.Close()
		lane := &codecStub{newTransportStub()}
		defer lane.Close()
		lane.reads <- transportRead{msg: Message{Func: streamFin}}
		go ep.ServeStream(lane, &Message{ID: 1, Func: "Notes.Import", Args: 0})
		synctest.Wait()
		if ready := receiveMessage(t, lane.writes); ready.Func != streamReady {
			t.Fatalf("stream not ready: %#v", ready)
		}
		if err := ep.serveRequest(&Message{ID: 2, Func: "Access.Logout", Args: 0}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(codec.writes) != 0 {
			t.Error("logout overtook a committed stream")
		}
		close(release)
		synctest.Wait()
		result := receiveMessage(t, lane.writes)
		if result.Error != nil || result.ID != 1 || result.Reset || *result.Result.(*int) != 5 {
			t.Fatalf("lost stream result: %#v", result)
		}
		if done := receiveMessage(t, codec.writes); !done.Reset || done.Error != nil {
			t.Fatal("logout did not finish")
		}
	})
}

func TestResetAfterFailedRevocationKeepsSession(t *testing.T) {
	reg := NewRegistry()
	rejected := errors.New("revocation failed")
	Bind(reg, "Access.Logout", func(r Request, _ *int, out *int) error {
		return r.Session.ResetAfter(r, func() error { return rejected })
	})
	ep, codec := identityEndpoint(t, reg)
	defer ep.Close()
	if err := ep.serveRequest(&Message{ID: 1, Func: "Access.Logout", Args: 0}); err != nil {
		t.Fatal(err)
	}
	if result := receiveMessage(t, codec.writes); result.Reset || result.Error == nil {
		t.Fatal("failed revocation was acknowledged")
	}
	req, finish := ep.BeginRequestContext(t.Context())
	defer finish()
	if err := req.WithIdentity(func(string, Role) error { return nil }); err != nil {
		t.Fatal("identity was lost after a storage error", err)
	}
}

func TestResetCancelledWhileWaitingForSessionWrite(t *testing.T) {
	ep, _ := identityEndpoint(t, NewRegistry())
	defer ep.Close()
	s := ep.State()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req, finish := ep.BeginRequestContext(ctx)
	defer finish()
	req.reply = &admission{}
	result := make(chan error, 1)

	func() {
		s.writes.Lock()
		defer s.writes.Unlock()
		go func() { result <- s.Reset(req) }()
		wait, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			s.mu.RLock()
			changing := s.identity.changing
			s.mu.RUnlock()
			if changing {
				cancel()
				return
			}
			select {
			case <-tick.C:
			case <-wait.Done():
				t.Fatal("reset did not begin while the session write was held")
			}
		}
	}()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("Reset returned %v, want cancellation", err)
	}
	if s.GetRole() != "writer" || req.reply.state.Load() != 0 {
		t.Fatal("cancelled reset retired the session")
	}
}

func TestResetAfterRetiresSessionAfterCommittedRevocation(t *testing.T) {
	reg := NewRegistry()
	Bind(reg, "Access.Logout", func(r Request, _ *int, out *int) error {
		ctx, cancel := context.WithCancel(r)
		defer cancel()
		return r.Session.ResetAfter(ctx, func() error {
			cancel()
			return nil
		})
	})
	ep, codec := identityEndpoint(t, reg)
	defer ep.Close()
	if err := ep.serveRequest(&Message{ID: 1, Func: "Access.Logout", Args: 0}); err != nil {
		t.Fatal(err)
	}
	if result := receiveMessage(t, codec.writes); !result.Reset || result.Error != nil || ep.State().GetRole() != "" {
		t.Fatal("cancelled call kept a revoked session", result.Error)
	}
}
