// Command server is an ephemeral TCP fixture for cross-language transport tests.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"log"
	"os"
	"os/signal"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/tcp"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

type message struct{ Value string }

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		log.Fatal(err)
	}
	registry := rpc.NewRegistry()
	rpc.Bind(registry, "Demo.Echo", func(_ rpc.Request, q *message, out *message) error { out.Value = q.Value; return nil })
	rpc.Bind(registry, "Demo.Callback", func(r rpc.Request, q *message, out *message) error {
		return r.Endpoint.CallContext(r.Context, "Client.Echo", q, out)
	})
	provider := tcp.New(tcp.Config{ListenAddr: "127.0.0.1:0"})
	srv, err := server.New(nil, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{provider}, SignPriv: key, KeyID: "fixture"}))
	if err != nil {
		log.Fatal(err)
	}
	defer srv.Close()
	if err := srv.Start(ctx, server.Config{Registry: registry, Authorize: func(context.Context, []byte) (server.Authorization, error) { return server.Authorization{}, nil }}); err != nil {
		log.Fatal(err)
	}
	err = json.NewEncoder(os.Stdout).Encode(struct {
		Address   string `json:"address"`
		PublicKey string `json:"publicKey"`
		KeyID     string `json:"keyID"`
	}{provider.Addr().String(), base64.StdEncoding.EncodeToString(pub), "fixture"})
	if err != nil {
		log.Fatal(err)
	}
	<-ctx.Done()
}
