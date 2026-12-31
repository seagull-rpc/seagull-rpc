package seagull_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	wstransport "github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	rpcclient "github.com/v-grabko1999/seagull-rpc/client"
	rpcserver "github.com/v-grabko1999/seagull-rpc/server"
)

func TestSeagullTrustedWSS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	ws := wstransport.New(wstransport.Config{})
	server, _ := rpcserver.New(fileStorage{}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{ws}, SignPriv: priv, KeyID: "tls-test"}))
	defer server.Close()
	if err := server.Start(ctx, rpcserver.Config{Authorize: func(context.Context, []byte) (rpcserver.Authorization, error) {
		return rpcserver.Authorization{}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	host := httptest.NewTLSServer(ws.Handle())
	defer host.Close()
	dialer := *websocket.DefaultDialer
	dialer.TLSClientConfig = host.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	client, _ := rpcclient.New(seagull.NewClient(seagull.ClientConfig{Providers: []transport.Provider{wstransport.New(wstransport.Config{URL: "ws" + strings.TrimPrefix(host.URL, "http"), Dialer: &dialer})}, SignPub: pub, KeyID: "tls-test"}))
	defer client.Close()
	if err := client.Start(ctx, rpcclient.Config{}); err != nil {
		t.Fatal(err)
	}
}
