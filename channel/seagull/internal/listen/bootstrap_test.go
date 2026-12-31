package listen

import (
	"context"
	"crypto/ed25519"
	"errors"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/internal/dial"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/server"
)

func TestReadySessionWaitsForBootstrap(t *testing.T) {
	for _, outcome := range []string{"ready", "caller canceled", "target closed"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				target, stop := context.WithCancel(t.Context())
				defer stop()
				s := &Session{ctx: target, ready: make(chan struct{})}
				b := &Server{sessions: map[string]*Session{"peer": s}}
				got := make(chan *Session, 1)
				go func() { got <- b.readySession(ctx, "peer") }()
				synctest.Wait()
				select {
				case <-got:
					t.Fatal("lookup completed before Ready")
				default:
				}
				if b.readySession(ctx, "unknown") != nil {
					t.Fatal("unexpected session for unknown ID")
				}
				var want *Session
				switch outcome {
				case "ready":
					close(s.ready)
					want = s
				case "caller canceled":
					cancel()
				case "target closed":
					stop()
				}
				if <-got != want {
					t.Fatalf("unexpected lookup result after %s", outcome)
				}
			})
		})
	}
}

// A transport can deliver Ready before its WriteMessage returns. Hold the
// server writer there until the client has received its session ID.
type readyProvider struct {
	transport.Provider
	authorized atomic.Bool
	release    chan error
	done       chan struct{}
}

func (p *readyProvider) StartServer(ctx context.Context, o transport.ServerOptions) (transport.ServerRuntime, error) {
	accept := o.Accept
	o.Accept = func(ctx context.Context, conn transport.FrameConn) error {
		defer close(p.done)
		return accept(ctx, &readyConn{conn, p, ctx})
	}
	return p.Provider.StartServer(ctx, o)
}

type readyConn struct {
	transport.FrameConn
	p   *readyProvider
	ctx context.Context
}

func (c *readyConn) WriteMessage(kind int, data []byte) error {
	if err := c.FrameConn.WriteMessage(kind, data); err != nil {
		return err
	}
	if !c.p.authorized.CompareAndSwap(true, false) {
		return nil
	}
	select {
	case err := <-c.p.release:
		return err
	case <-c.ctx.Done():
		return c.ctx.Err()
	}
}

func TestSessionRegisteredBeforeReady(t *testing.T) {
	for _, scenario := range []string{"success", "write failure", "shutdown"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			pub, priv, err := ed25519.GenerateKey(nil)
			if err != nil {
				t.Fatal(err)
			}
			w := ws.New(ws.Config{})
			host := httptest.NewServer(w.Handle())
			defer host.Close()
			p := &readyProvider{Provider: w, release: make(chan error, 1), done: make(chan struct{})}
			listener, err := New(Config{SignPriv: priv, KeyID: "test"}, []transport.Provider{p})
			if err != nil {
				t.Fatal(err)
			}
			srv, err := server.New(nil, listener)
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Close()
			started := make(chan struct{})
			err = srv.Start(ctx, server.Config{
				Authorize: func(context.Context, []byte) (server.Authorization, error) {
					p.authorized.Store(true)
					return server.Authorization{}, nil
				},
				OnSession: func(*server.Session) { close(started) },
			})
			if err != nil {
				t.Fatal(err)
			}
			provider := ws.New(ws.Config{URL: "ws" + strings.TrimPrefix(host.URL, "http")})
			d, err := dial.New(dial.Config{SignPub: pub, KeyID: "test"}, []transport.Provider{provider})
			if err != nil {
				t.Fatal(err)
			}
			c, err := client.New(d)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if err := c.Start(ctx, client.Config{}); err != nil {
				t.Fatal(err)
			}
			id := c.Session().ID()
			listener.mu.Lock()
			s := listener.sessions[id]
			listener.mu.Unlock()
			if s == nil {
				t.Fatal("client received Ready before the session was registered")
			}
			switch scenario {
			case "success":
				p.release <- nil
				select {
				case <-started:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				c.Close()
			case "write failure":
				p.release <- errors.New("could not finish Ready")
			case "shutdown":
				srv.Close()
			}
			select {
			case <-p.done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			listener.mu.Lock()
			defer listener.mu.Unlock()
			if listener.sessions[id] != nil || s.ctx.Err() == nil {
				t.Fatal("closed session is still registered or running")
			}
			if scenario != "success" {
				select {
				case <-started:
					t.Fatal("application started after failed bootstrap")
				default:
				}
			}
		})
	}
}
