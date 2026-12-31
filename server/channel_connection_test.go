package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	wstransport "github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

type unavailableStorage struct{}

func (unavailableStorage) Begin(context.Context, protocol.UploadMeta) (PendingFile, error) {
	return nil, errors.New("storage unavailable")
}

type ChannelEchoService struct{}

type ChannelEchoArgs struct{ Value string }

type ChannelEchoReply struct{ Value string }

func (*ChannelEchoService) Echo(_ rpc.Request, in *ChannelEchoArgs, out *ChannelEchoReply) error {
	out.Value = in.Value
	return nil
}

func TestChannelWSOnlyAuthenticatedRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	provider := wstransport.New(wstransport.Config{})
	host := httptest.NewServer(provider.Handle())
	defer host.Close()
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "ChannelEchoService.Echo", (&ChannelEchoService{}).Echo)
	registry.RequireRoles("ChannelEchoService", "editor")
	rpc.Bind(registry, "ChannelEchoService.Hidden", (&ChannelEchoService{}).Echo)
	registry.RequireRoles("ChannelEchoService.Echo", "visitor", "editor")
	server, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{provider}, SignPriv: priv, KeyID: "fixture"}))
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	seen := make(chan *Session, 1)
	if err := server.Start(ctx, Config{
		Registry: registry, DefaultRole: "visitor",
		Authorize: func(_ context.Context, credentials []byte) (Authorization, error) {
			if string(credentials) != "fixture-token" {
				return Authorization{}, errors.New("credentials rejected")
			}
			return Authorization{Permission: rpc.AllowOnly("ChannelEchoService.Echo")}, nil
		},
		OnSession: func(s *Session) { seen <- s },
	}); err != nil {
		t.Fatal(err)
	}
	client, err := rpcclient.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(host.URL, "http"), Upgrade: "ws", SignPub: pub, KeyID: "fixture"}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Start(ctx, rpcclient.Config{Credentials: []byte("fixture-token")}); err != nil {
		t.Fatal(err)
	}
	var reply ChannelEchoReply
	if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "hello"}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Value != "hello" {
		t.Fatalf("wrong reply: %q", reply.Value)
	}
	select {
	case session := <-seen:
		if session.GetRole() != "visitor" || client.GetRole() != "visitor" {
			t.Fatal("wrong initial role")
		}
		replica := client.Session().Endpoint().State()
		owner := session.Endpoint().State()
		if replica.SetRole(ctx, "editor") == nil || replica.ResetRole(ctx) == nil ||
			owner.Set(ctx, "_seagull.role", "editor") == nil || owner.SetOnce(ctx, "_seagull.future", "1") == nil ||
			session.SetRole(ctx, "bad role") == nil || session.GetRole() != "visitor" {
			t.Fatal("invalid role assignment accepted")
		}
		if err := session.SetRole(ctx, "editor"); err != nil || client.GetRole() != "editor" {
			t.Fatal("role update", err)
		}
		if err := client.Call(ctx, "ChannelEchoService.Hidden", &ChannelEchoArgs{}, &reply); err == nil {
			t.Fatal("role must not override the connection permission")
		}
		if err := session.ResetRole(ctx); err != nil || client.GetRole() != "visitor" {
			t.Fatal("role reset", err)
		}
		if session.ID() == "" || session.ID() != client.Session().ID() {
			t.Fatal("logical session mismatch")
		}
	case <-ctx.Done():
		t.Fatal("server session not exposed")
	}
	if err := client.Call(ctx, "ChannelEchoService.Missing", &ChannelEchoArgs{}, &reply); err == nil {
		t.Fatal("permission not enforced")
	}
}

func TestChannelRejectsInvalidConfiguration(t *testing.T) {
	listener := seagull.NewServer(seagull.ServerConfig{})
	if s, err := New(nil, listener); err != nil {
		t.Fatal("server without file module", err)
	} else {
		defer s.Close()
	}
	if _, err := rpcclient.New(nil); err == nil {
		t.Fatal("nil dialer accepted")
	}
	p := wstransport.New(wstransport.Config{ID: "ws"})
	c, err := rpcclient.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{p, p}}))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err = c.Start(t.Context(), rpcclient.Config{}); err == nil {
		t.Fatal("duplicate profiles accepted")
	}
}

func TestChannelRejectsCredentialsBeforeDispatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	provider := wstransport.New(wstransport.Config{ID: "ws"})
	host := httptest.NewServer(provider.Handle())
	defer host.Close()
	server, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{provider}, SignPriv: priv, KeyID: "fixture"}))
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	err = server.Start(ctx, Config{Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, errors.New("forbidden") }})
	if err != nil {
		t.Fatal(err)
	}
	client, _ := rpcclient.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(host.URL, "http"), Upgrade: "ws", SignPub: pub, KeyID: "fixture"}))
	defer client.Close()
	if err := client.Start(ctx, rpcclient.Config{Credentials: []byte("bad")}); err == nil {
		t.Fatal("unauthorized session ready")
	}
	if client.Session() != nil {
		t.Fatal("unauthorized endpoint published")
	}
}
