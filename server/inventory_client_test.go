package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/quic"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/dev"
	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestClientAndServerInventoryOwnership(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(map[bool]string{false: "separate", true: "shared"}[shared], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			sr, err := dev.Local(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer sr.Close()
			cr := sr
			if !shared {
				cr, err = dev.Local(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer cr.Close()
			}
			pub, priv, err := ed25519.GenerateKey(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			provider := ws.New(ws.Config{})
			host := httptest.NewServer(provider.Handle())
			defer host.Close()
			seen := make(chan *Session, 1)
			srv, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{provider}, SignPriv: priv, KeyID: "test"}))
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Close()
			err = srv.Start(sr.Context(), Config{Authorize: func(context.Context, []byte) (Authorization, error) {
				return Authorization{Principal: channel.Principal{ID: "server-user"}}, nil
			}, OnSession: func(s *Session) { seen <- s }})
			if err != nil {
				t.Fatal(err)
			}
			cli, err := client.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(host.URL, "http"), SignPub: pub, KeyID: "test"}))
			if err != nil {
				t.Fatal(err)
			}
			defer cli.Close()
			var observed []inspect.Session
			err = cli.Start(cr.Context(), client.Config{OnSession: func(*client.Session) { observed = inspect.From(cr.Context()).Sessions() }})
			if err != nil {
				t.Fatal(err)
			}
			if len(observed) != 1 {
				t.Fatalf("OnSession inventory: %+v", observed)
			}
			var ss *Session
			select {
			case ss = <-seen:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err = ss.SetRole(ctx, rpc.Role("editor")); err != nil {
				t.Fatal(err)
			}
			wantSide := "client"
			wantUser := ""
			if shared {
				wantSide = "server"
				wantUser = "server-user"
			}
			inv := inspect.From(cr.Context())
			for {
				rows := inv.Sessions()
				if len(rows) == 1 && rows[0].Side == wantSide && rows[0].Role == "editor" && rows[0].UserID == wantUser && rows[0].Transport == "ws" {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("inventory %+v", rows)
				case <-time.After(time.Millisecond):
				}
			}
			cli.Close()
			for {
				rows := inv.Sessions()
				if len(rows) == 1 && rows[0].State == "closed" {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("not closed %+v", rows)
				case <-time.After(time.Millisecond):
				}
			}
		})
	}
}

func TestInventoryTracksMigrationOnBothSides(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	sr, err := dev.Local(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	cr, err := dev.Local(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cr.Close()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	wsProvider := ws.New(ws.Config{ID: "ws"})
	host := httptest.NewServer(wsProvider.Handle())
	defer host.Close()
	ice := quic.Config{ID: "ice", Mode: quic.ICE, BindIP: "127.0.0.1", IncludeLoopback: true}
	srv, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{wsProvider, quic.New(ice)}, SignPriv: priv, KeyID: "test", Priorities: map[string]int{"ws": 1, "ice": 2}}))
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if err = srv.Start(sr.Context(), Config{Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, nil }}); err != nil {
		t.Fatal(err)
	}
	cli, err := client.New(seagull.NewClient(seagull.ClientConfig{SignPub: pub, KeyID: "test", Providers: []transport.Provider{ws.New(ws.Config{ID: "ws", URL: "ws" + strings.TrimPrefix(host.URL, "http")}), quic.New(ice)}}))
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	if err = cli.Start(cr.Context(), client.Config{}); err != nil {
		t.Fatal(err)
	}
	for {
		a, b := inspect.From(sr.Context()).Sessions(), inspect.From(cr.Context()).Sessions()
		if len(a) == 1 && len(b) == 1 && a[0].Transport == "ice" && b[0].Transport == "ice" && len(a[0].Paths) >= 2 && len(b[0].Paths) >= 2 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("migration missing from inventory: server=%+v client=%+v", a, b)
		case <-time.After(time.Millisecond):
		}
	}
}
