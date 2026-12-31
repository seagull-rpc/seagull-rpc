package server_test

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

// This example runs a server and its client on the loopback interface.
// The two ends share a temporary public key for the duration of the test.
func Example() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	type Numbers struct{ A, B int }
	methods := rpc.NewRegistry()
	rpc.Bind(methods, "Math.Add", func(_ rpc.Request, n *Numbers, sum *int) error {
		*sum = n.A + n.B
		return nil
	})

	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		panic(err)
	}
	listener := seagull.NewServer(seagull.ServerConfig{SignPriv: priv, KeyID: "demo"})
	srv, err := server.New(nil, listener)
	if err != nil {
		panic(err)
	}
	defer srv.Close()
	err = srv.Start(ctx, server.Config{
		Registry: methods,
		Authorize: func(context.Context, []byte) (server.Authorization, error) {
			return server.Authorization{Permission: rpc.AllowOnly("Math.Add")}, nil
		},
	})
	if err != nil {
		panic(err)
	}
	host := httptest.NewServer(listener.Handle())
	defer host.Close()

	dialer := seagull.NewClient(seagull.ClientConfig{
		URL:     "ws" + strings.TrimPrefix(host.URL, "http"),
		SignPub: pub, KeyID: "demo", Upgrade: seagull.WS,
	})
	c, err := client.New(dialer)
	if err != nil {
		panic(err)
	}
	defer c.Close()
	if err := c.Start(ctx, client.Config{}); err != nil {
		panic(err)
	}
	var sum int
	if err := c.Call(ctx, "Math.Add", &Numbers{A: 2, B: 3}, &sum); err != nil {
		panic(err)
	}
	fmt.Println(sum)
	// Output: 5
}
