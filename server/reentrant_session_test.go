package server

import (
	"context"
	"crypto/ed25519"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestClientOnSessionCanReconnectAndReset(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	provider := ws.New(ws.Config{})
	host := httptest.NewServer(provider.Handle())
	defer host.Close()
	srv, err := New(nil, seagull.NewServer(seagull.ServerConfig{
		SignPriv: key, KeyID: "fixture", Providers: []transport.Provider{provider},
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	reg := rpc.NewRegistry()
	var resets atomic.Int32
	rpc.Bind(reg, "Access.Logout", func(r rpc.Request, _ *struct{}, reply *int32) error {
		if err := r.Session.Reset(r); err != nil {
			return err
		}
		*reply = resets.Add(1)
		return nil
	})
	if err := srv.Start(ctx, Config{Registry: reg, Authorize: func(context.Context, []byte) (Authorization, error) {
		return Authorization{}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	cl, err := client.New(seagull.NewClient(seagull.ClientConfig{
		SignPub: pub, KeyID: "fixture", URL: "ws" + strings.TrimPrefix(host.URL, "http"), Upgrade: "ws",
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	type result struct {
		initial   *client.Session
		reconnect error
		logout    error
		reply     int32
	}
	results := make(chan result, 1)
	start := make(chan error, 1)
	var callbacks atomic.Int32
	go func() {
		start <- cl.Start(ctx, client.Config{OnSession: func(s *client.Session) {
			if callbacks.Add(1) != 1 {
				return
			}
			res := result{initial: s, reconnect: cl.Reconnect(ctx)}
			res.logout = s.Call(ctx, "Access.Logout", struct{}{}, &res.reply)
			results <- res
		}})
	}()
	select {
	case err := <-start:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Start did not return from OnSession")
	}
	select {
	case res := <-results:
		if res.reconnect == nil {
			t.Fatal("Reconnect accepted an active session")
		}
		if res.logout != nil || res.reply != 1 || resets.Load() != 1 {
			t.Fatalf("Logout reply = %d, error = %v, reset count = %d", res.reply, res.logout, resets.Load())
		}
		if fresh := cl.Session(); fresh == nil || fresh.ID() == res.initial.ID() || fresh.Context().Err() != nil || callbacks.Load() != 2 {
			t.Fatal("Logout returned before the fresh session was ready")
		}
	case <-ctx.Done():
		t.Fatal("OnSession did not report the Logout result")
	}
}
