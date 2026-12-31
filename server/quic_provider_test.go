package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/quic"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestChannelDirectQUICOnlyRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	provider := quic.New(quic.Config{ID: "quic", Mode: quic.Direct, ListenAddr: "127.0.0.1:0"})
	server, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{provider}, SignPriv: priv, KeyID: "fixture"}))
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "ChannelEchoService.Echo", (&ChannelEchoService{}).Echo)
	if err := server.Start(ctx, Config{Registry: registry, Authorize: func(context.Context, []byte) (Authorization, error) { return Authorization{}, nil }}); err != nil {
		t.Fatal(err)
	}
	clientProvider := quic.New(quic.Config{ID: "quic", Mode: quic.Direct, ServerAddr: provider.Addr(), TLS: &tls.Config{
		MinVersion: tls.VersionTLS13, InsecureSkipVerify: true,
		VerifyPeerCertificate: quic.VerifyCertificateFingerprint(provider.Fingerprint()),
	}})
	client, err := rpcclient.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{clientProvider}, SignPub: pub, KeyID: "fixture"}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Start(ctx, rpcclient.Config{}); err != nil {
		t.Fatal(err)
	}
	var reply ChannelEchoReply
	if err := client.Call(ctx, "ChannelEchoService.Echo", &ChannelEchoArgs{Value: "quic-only"}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Value != "quic-only" {
		t.Fatal("QUIC RPC lost")
	}
}
