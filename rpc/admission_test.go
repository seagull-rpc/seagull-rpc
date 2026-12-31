package rpc

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
)

type pausedDecode struct {
	*codecStub
	entered chan struct{}
	proceed chan struct{}
}

func (c *pausedDecode) UnmarshalArgs(m *Message, args any) error {
	close(c.entered)
	<-c.proceed
	return c.codecStub.UnmarshalArgs(m, args)
}

func TestIdentityChangeDuringAdmission(t *testing.T) {
	for _, action := range []string{"login", "switchToSameRole", "logoutThenLogin", "role", "ordinaryWrite"} {
		t.Run(action, func(t *testing.T) {
			codec := &pausedDecode{&codecStub{newTransportStub()}, make(chan struct{}), make(chan struct{})}
			reg := NewRegistry()
			var invoked atomic.Bool
			Bind(reg, "Account.Read", func(req Request, _ *int, _ *int) error {
				invoked.Store(true)
				if req.Caller().PrincipalID != "first" || req.Session.GetRole() != "reader" || !req.SessionUnchanged() {
					t.Error("inconsistent caller")
				}
				return nil
			})
			ep := NewEndpoint(codec, reg)
			defer ep.Close()
			ep.InitMeta(drivercontrol.Key{}, EndpointMeta{ID: "session"})
			set := func(revision int, user, role string) {
				t.Helper()
				if err := ep.session.applyState(Change{Key: roleKey, Value: role, Revision: revision}, &user); err != nil {
					t.Fatal(err)
				}
			}
			set(1, "first", "reader")
			completed := make(chan struct{})
			go func() {
				defer close(completed)
				ep.call(reg.functions["Account.Read"], &Message{Context: context.Background(), ID: 1, Func: "Account.Read", Args: 42})
			}()
			select {
			case <-codec.entered:
			case <-time.After(time.Second):
				t.Fatal("decoder did not start")
			}
			switch action {
			case "login":
				set(2, "second", "operator")
			case "switchToSameRole":
				set(2, "second", "reader")
			case "role":
				set(2, "first", "operator")
			case "logoutThenLogin":
				set(2, "", "guest")
				set(3, "first", "reader")
			case "ordinaryWrite":
				if err := ep.session.apply(Change{Key: "pref", Value: "dark", Revision: 2}); err != nil {
					t.Fatal(err)
				}
			}
			close(codec.proceed)
			select {
			case <-completed:
			case <-time.After(time.Second):
				t.Fatal("call blocked")
			}
			select {
			case msg := <-codec.writes:
				if action == "ordinaryWrite" {
					if msg.Error != nil || !invoked.Load() {
						t.Fatalf("unrelated session value prevented admission: %v", msg.Error)
					}
				} else if msg.Error == nil || msg.Error.Code != 403 || invoked.Load() {
					t.Fatalf("identity changed, handler=%t, error=%v", invoked.Load(), msg.Error)
				}
			default:
				t.Fatal("reply not sent")
			}
		})
	}
}

func TestPeerAdmissionUsesReadOnlyReplica(t *testing.T) {
	owner := NewEndpoint(&codecStub{newTransportStub()}, NewRegistry())
	defer owner.Close()
	owner.InitMeta(drivercontrol.Key{}, EndpointMeta{ID: "recipient"})
	id := "verified"
	if err := owner.session.applyState(Change{Key: roleKey, Value: "reader", Revision: 17}, &id); err != nil {
		t.Fatal(err)
	}
	peer := NewEndpoint(&codecStub{newTransportStub()}, NewRegistry())
	defer peer.Close()
	peer.session.source = owner.State()
	peer.session.peer = nil
	caller, role, revision := peer.admission()
	if caller.ID != "" || caller.PrincipalID != "" || role != "reader" || revision != 17 {
		t.Fatalf("caller=%+v, role=%s revision=%d", caller, role, revision)
	}
	if _, ok := peer.session.admittedRevision(revision); !ok {
		t.Fatal("unchanged peer session denied")
	}
	if err := owner.session.apply(Change{Key: roleKey, Value: "guest", Revision: 18}); err != nil {
		t.Fatal(err)
	}
	if _, ok := peer.session.admittedRevision(revision); ok {
		t.Fatal("role change ignored")
	}
}
