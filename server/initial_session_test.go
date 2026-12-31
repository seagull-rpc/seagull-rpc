package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	wstransport "github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/dev"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestServerHandlesFirstRPCBeforeOnSessionCompletes(t *testing.T) {
	parent, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	runtime, err := dev.Local(parent)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	defer runtime.Close()
	ctx := runtime.Context()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	ws := wstransport.New(wstransport.Config{})
	host := httptest.NewServer(ws.Handle())
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "ChannelEchoService.Echo", (&ChannelEchoService{}).Echo)
	server, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{ws}, SignPriv: priv, KeyID: "stats"}))
	if err != nil {
		t.Fatal(err)
	}
	gate, entered := make(chan struct{}), make(chan struct{})
	if err = server.Start(ctx, Config{Registry: registry, Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, nil }, OnSession: func(s *Session) { close(entered); <-gate }}); err != nil {
		t.Fatal(err)
	}
	client, err := rpcclient.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{wstransport.New(wstransport.Config{URL: "ws" + strings.TrimPrefix(host.URL, "http")})}, SignPub: pub, KeyID: "stats"}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { close(gate); client.Close(); server.Close(); host.Close(); cancel() }()
	if err = client.Start(ctx, rpcclient.Config{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var reply ChannelEchoReply
	if err = client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "first"}, &reply); err != nil || reply.Value != "first" {
		t.Fatalf("first RPC while OnSession is blocked: %+v, %v", reply, err)
	}
	for {
		for _, stage := range runtime.Metrics() {
			if stage.Side == "server" && stage.Stage == "handler" && stage.Count > 0 {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("first RPC handler missing from telemetry while OnSession is blocked")
		case <-time.After(time.Millisecond):
		}
	}
}
