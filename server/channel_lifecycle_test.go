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
)

func TestChannelReconnectCreatesFreshSession(t *testing.T) {
	ctx, client, _ := uploadFixture(t, false, &diskStorage{root: t.TempDir()}, UploadConfig{})
	old := client.Session()
	old.Close()
	select {
	case <-old.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := client.Reconnect(ctx); err != nil {
		t.Fatal(err)
	}
	if client.Session() == old || client.Session().ID() == old.ID() {
		t.Fatal("reconnect resumed old session")
	}
	var reply ChannelEchoReply
	if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "fresh"}, &reply); err != nil {
		t.Fatal(err)
	}
}

func TestChannelSequentialBootstrapAndPinnedIdentity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	x := wstransport.New(wstransport.Config{ID: "ws"})
	host := httptest.NewServer(x.Handle())
	defer host.Close()
	server, _ := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{x}, SignPriv: priv, KeyID: "fixture"}))
	defer server.Close()
	if err := server.Start(ctx, Config{Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, nil }}); err != nil {
		t.Fatal(err)
	}
	url := "ws" + strings.TrimPrefix(host.URL, "http")
	client, _ := rpcclient.New(seagull.NewClient(seagull.ClientConfig{SignPub: pub, KeyID: "fixture", Providers: []transport.Provider{wstransport.New(wstransport.Config{ID: "unavailable", URL: "ws://127.0.0.1:1"}), wstransport.New(wstransport.Config{ID: "ws", URL: url})}}))
	defer client.Close()
	if err := client.Start(ctx, rpcclient.Config{}); err != nil {
		t.Fatal(err)
	}
	if client.Session().Stats().Transport != "ws" {
		t.Fatal("fallback skipped working provider")
	}
	badPub, _, _ := ed25519.GenerateKey(rand.Reader)
	bad, _ := rpcclient.New(seagull.NewClient(seagull.ClientConfig{URL: url, Upgrade: "ws", SignPub: badPub, KeyID: "fixture"}))
	defer bad.Close()
	if err := bad.Start(ctx, rpcclient.Config{}); err == nil || bad.Session() != nil {
		t.Fatal("unpinned server accepted")
	}
}

func TestChannelRejectsUnsafeUploadConfiguration(t *testing.T) {
	for _, upload := range []UploadConfig{{MaxFileSize: -1}, {ChunkSize: -1}, {ChunkSize: 1 << 21}, {MaxConcurrent: -1}, {MaxConcurrent: 17}, {IdleTimeout: -1}} {
		_, priv, _ := ed25519.GenerateKey(rand.Reader)
		server, _ := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{SignPriv: priv, KeyID: "fixture"}))
		err := server.Start(context.Background(), Config{Upload: upload, Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, nil }})
		server.Close()
		if err == nil {
			t.Errorf("invalid upload limits accepted: %+v", upload)
		}
	}
}

func TestChannelOwnsAuthenticationConfiguration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	x := wstransport.New(wstransport.Config{})
	host := httptest.NewServer(x.Handle())
	defer host.Close()
	server, _ := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{x}, SignPriv: priv, KeyID: "fixture"}))
	defer server.Close()
	if err := server.Start(ctx, Config{Authorize: func(_ context.Context, credentials []byte) (Authorization, error) {
		if string(credentials) != "owned-token" {
			return Authorization{}, context.Canceled
		}
		return Authorization{}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	clear(priv)
	client, _ := rpcclient.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(host.URL, "http"), Upgrade: "ws", SignPub: pub, KeyID: "fixture"}))
	defer client.Close()
	credentials := []byte("owned-token")
	if err := client.Start(ctx, rpcclient.Config{Credentials: credentials}); err != nil {
		t.Fatalf("server borrowed private key: %v", err)
	}
	clear(pub)
	clear(credentials)
	client.Session().Close()
	if err := client.Reconnect(ctx); err != nil {
		t.Fatalf("client borrowed pinned identity or credentials: %v", err)
	}
}

func TestChannelRPCEncodingFailureKeepsSession(t *testing.T) {
	ctx, client, _ := uploadFixture(t, false, &diskStorage{root: t.TempDir()}, UploadConfig{})
	var reply ChannelEchoReply
	if err := client.Call(ctx, "ChannelEchoService.Echo", make(chan int), &reply); err == nil {
		t.Fatal("unencodable args accepted")
	}
	if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "after-error"}, &reply); err != nil {
		t.Fatalf("local encoding error terminated session: %v", err)
	}
}
