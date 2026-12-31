// Command roundtrip runs a Go RPC server and client over a loopback WebSocket.
package main

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"log"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

func main() {
	reply, err := run(context.Background())
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(reply)
}

func run(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	// Generate a temporary identity for this loopback server.
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		return "", err
	}

	type Message struct{ Text string }

	// Ask the caller to format the greeting before replying.
	methods := rpc.NewRegistry()
	rpc.Bind(methods, "Greeting.Hello", func(req rpc.Request, in *Message, out *Message) error {
		greeting := Message{Text: "Hello, " + in.Text + "!"}
		return req.Endpoint.CallContext(req, "Client.Format", &greeting, out)
	})
	listener := seagull.NewServer(seagull.ServerConfig{SignPriv: priv, KeyID: "demo"})
	srv, err := server.New(nil, listener)
	if err != nil {
		return "", err
	}
	defer srv.Close()
	if err := srv.Start(ctx, server.Config{
		Registry: methods,
		Authorize: func(context.Context, []byte) (server.Authorization, error) {
			return server.Authorization{Permission: rpc.AllowOnly("Greeting.Hello")}, nil
		},
	}); err != nil {
		return "", fmt.Errorf("start server: %w", err)
	}
	host := httptest.NewServer(listener.Handle())
	defer host.Close()

	// Register the callback before the client accepts requests.
	callbacks := rpc.NewRegistry()
	rpc.Bind(callbacks, "Client.Format", func(_ rpc.Request, in *Message, out *Message) error {
		out.Text = strings.ToUpper(in.Text)
		return nil
	})
	dialer := seagull.NewClient(seagull.ClientConfig{
		URL:     "ws" + strings.TrimPrefix(host.URL, "http"),
		SignPub: pub,
		KeyID:   "demo",
		Upgrade: seagull.WS,
	})
	c, err := client.New(dialer)
	if err != nil {
		return "", err
	}
	defer c.Close()
	if err := c.Start(ctx, client.Config{Registry: callbacks}); err != nil {
		return "", fmt.Errorf("start client: %w", err)
	}

	var reply Message
	if err := c.Call(ctx, "Greeting.Hello", &Message{Text: "Seagull"}, &reply); err != nil {
		return "", fmt.Errorf("call Greeting.Hello: %w", err)
	}
	return reply.Text, nil
}
