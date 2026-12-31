package auth

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thecodearcher/limen"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type unusedStore struct{ limen.DatabaseAdapter }

type fakeDelivery struct{}

func (fakeDelivery) Send(context.Context, User, string) error { return nil }

func TestInvalidConfiguration(t *testing.T) {
	config := Config{
		Store: unusedStore{}, Secret: make([]byte, 32),
		Authorize: func(context.Context, User) (Access, error) { return Access{Role: "reader"}, nil },
	}
	for name, edit := range map[string]func(*Config){
		"missing driver":  func(c *Config) { c.Store = nil },
		"short key":       func(c *Config) { c.Secret = c.Secret[:31] },
		"missing policy":  func(c *Config) { c.Authorize = nil },
		"empty channel":   func(c *Config) { c.Channels = map[string]Delivery{"": fakeDelivery{}} },
		"reserved TOTP":   func(c *Config) { c.Channels = map[string]Delivery{TOTP: fakeDelivery{}} },
		"missing channel": func(c *Config) { c.Channels = map[string]Delivery{"sms": nil} },
	} {
		t.Run(name, func(t *testing.T) {
			c := config
			edit(&c)
			if _, err := New(c); err == nil {
				t.Fatal("accepted incomplete configuration")
			}
		})
	}
}

func TestCodeWindow(t *testing.T) {
	now := time.Now()
	var inactive codeWindow
	if inactive.take(now) {
		t.Fatal("no active request")
	}
	w := newCodeWindow()
	for i := range maxChecks {
		if !w.take(now) {
			t.Fatalf("attempt %d rejected", i+1)
		}
	}
	if w.take(now) {
		t.Fatal("verification limit exceeded")
	}
	w = newCodeWindow()
	if !w.take(w.until.Add(-time.Nanosecond)) || w.take(w.until) {
		t.Fatal("expiration")
	}
}

func TestSessionStateIsolation(t *testing.T) {
	m := new(Manager)
	r := rpc.Request{Context: m.WithSession(t.Context()), Session: &rpc.Session{}}
	other := m.WithSession(t.Context())
	if _, err := m.lock(rpc.Request{}); !errors.Is(err, ErrSession) {
		t.Fatal(err)
	}
	if _, err := m.lock(rpc.Request{Context: t.Context(), Session: r.Session}); !errors.Is(err, ErrSession) {
		t.Fatal(err)
	}
	s, err := m.lock(r)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Unlock()
	if _, err := m.lock(r); !errors.Is(err, ErrSession) {
		t.Fatal("allowed concurrent changes")
	}
	s.user.Store(&account{User: User{ID: "one"}})
	if _, ok := m.User(other); ok {
		t.Fatal("user from another session")
	}
	if _, ok := new(Manager).User(r); ok {
		t.Fatal("context from another manager")
	}
	if got, ok := m.User(r); !ok || got.ID != "one" {
		t.Fatal(got)
	}
	s.setup = newCodeWindow()
	s.provider, s.nonce = "sample", "test"
	s.pending = &challenge{window: newCodeWindow()}
	s.clear()
	if s.setup.take(time.Now()) || s.provider != "" || s.nonce != "" || s.pending != nil {
		t.Fatal("unfinished actions remain")
	}
}

func TestAccessRequiresValidServerPolicy(t *testing.T) {
	var grant Access
	m := &Manager{channels: map[string]Delivery{"mail": fakeDelivery{}}, authorize: func(context.Context, User) (Access, error) { return grant, nil }}
	u := &account{User: User{ID: "one"}}
	for _, bad := range []Access{{}, {Role: "two roles"}, {Role: "reader", Channel: "sms"}, {Role: "reader", Channel: TOTP}} {
		grant = bad
		if _, err := m.access(t.Context(), u); !errors.Is(err, ErrDenied) {
			t.Fatalf("accepted %v", bad)
		}
	}
	grant = Access{Role: "reader", Channel: "mail"}
	if g, err := m.access(t.Context(), u); err != nil || g != grant {
		t.Fatal(g, err)
	}
	u.totp = true
	if g, err := m.access(t.Context(), u); err != nil || g.Channel != TOTP || g.Role != "reader" {
		t.Fatal(g, err)
	}
	if _, err := m.accept(rpc.Request{Context: t.Context()}, &state{}, &limen.User{ID: 1}); !errors.Is(err, ErrStore) {
		t.Fatal("invalid second factor field must prevent sign-in")
	}
}
