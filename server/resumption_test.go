package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	wstransport "github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/standard"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestRotatedChannelKeyDifferentFromLegacyAndReplay(t *testing.T) {
	root := bytes.Repeat([]byte{1}, 32)
	first := standard.ResumptionMAC(bytes.Repeat([]byte{2}, 32), []byte("transcript-1"))
	second := standard.ResumptionMAC(bytes.Repeat([]byte{2}, 32), []byte("transcript-2"))
	a, err := standard.RotateResumptionKey(root, first)
	if err != nil {
		t.Fatal(err)
	}
	b, err := standard.RotateResumptionKey(root, second)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(a, b) || bytes.Equal(a, root) {
		t.Fatal("rotation reused the same AES key")
	}
	clear(a)
	clear(b)
}

func hybridKeys(t *testing.T) ([]byte, []byte) {
	t.Helper()
	pub, priv, err := mldsa65.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return pub.Bytes(), priv.Bytes()
}

func TestGoClientResumptionCreatesFreshAuthorizedSessions(t *testing.T) {
	t.Run("v5", func(t *testing.T) { testResumption(t, nil, nil) })
	t.Run("v6", func(t *testing.T) { pub, priv := hybridKeys(t); testResumption(t, pub, priv) })
}

func testResumption(t *testing.T, pqPub, pqPriv []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ws := wstransport.New(wstransport.Config{})
	link := seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{ws}, SignPriv: priv, KeyID: "fixture", MLDSAPrivateKey: pqPriv, ResumptionIdentity: func(context.Context) (string, error) { return "user:7", nil }})
	peer, err := New(unavailableStorage{}, link)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	var authorizations, connections atomic.Int32
	var revoked atomic.Bool
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "ChannelEchoService.Echo", (&ChannelEchoService{}).Echo)
	seen := make(chan *Session, 8)
	if err := peer.Start(ctx, Config{Registry: registry,
		Authorize: func(authCtx context.Context, credentials []byte) (Authorization, error) {
			authorizations.Add(1)
			if revoked.Load() || string(credentials) != "fixture-token" {
				return Authorization{}, errors.New("credentials rejected")
			}
			return Authorization{Context: authCtx}, nil
		}, OnSession: func(s *Session) { seen <- s },
	}); err != nil {
		t.Fatal(err)
	}
	handler := ws.Handle()
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { connections.Add(1); handler.ServeHTTP(w, r) }))
	defer host.Close()
	client, err := rpcclient.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(host.URL, "http"), Upgrade: "ws", SignPub: pub, KeyID: "fixture", MLDSAPublicKey: pqPub}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Start(ctx, rpcclient.Config{Credentials: []byte("fixture-token")}); err != nil {
		t.Fatal(err)
	}

	if client.Session().Stats().Resumed {
		t.Fatal("first handshake should not be resumed")
	}
	firstSession := client.Session().ID()
	disconnect := func() {
		t.Helper()
		select {
		case remote := <-seen:
			remote.Close()
		case <-ctx.Done():
			t.Fatal("server session did not appear")
		}
		select {
		case <-client.Session().Done():
		case <-ctx.Done():
			t.Fatal("client session did not close")
		}
	}
	disconnect()
	if err := client.Reconnect(ctx); err != nil {
		t.Fatal(err)
	}
	if !client.Session().Stats().Resumed {
		t.Fatal("valid ticket was not used")
	}
	if client.Session().ID() == firstSession {
		t.Fatal("resumption reused a ticket or SessionID")
	}
	if authorizations.Load() != 2 || connections.Load() != 2 {
		t.Fatalf("resumption must pass Authorize without an extra fallback: authorize=%d connections=%d", authorizations.Load(), connections.Load())
	}
	var reply ChannelEchoReply
	if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "resumed"}, &reply); err != nil || reply.Value != "resumed" {
		t.Fatalf("RPC after resumption: reply=%+v err=%v", reply, err)
	}
	link.RevokeResumptionIdentity("user:7")
	disconnect()
	if err := client.Reconnect(ctx); err != nil {
		t.Fatal(err)
	}
	if client.Session().Stats().Resumed {
		t.Fatal("fresh fallback marked as resumed")
	}
	if connections.Load() != 4 || authorizations.Load() != 3 {
		t.Fatalf("revoked ticket should trigger one fresh fallback: connections=%d authorize=%d", connections.Load(), authorizations.Load())
	}
	revoked.Store(true)
	disconnect()
	if err := client.Reconnect(ctx); err == nil || errors.Is(err, channel.ErrServerKey) {
		t.Fatalf("resumption bypassed credential rejection or reported a key error: %v", err)
	}
	if connections.Load() != 6 || authorizations.Load() != 5 {
		t.Fatalf("credential rejection did not stop retries: connections=%d authorize=%d", connections.Load(), authorizations.Load())
	}
}
