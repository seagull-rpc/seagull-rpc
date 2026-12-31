package transport_test

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

type duplexRequest struct{}
type duplexResponse struct{ Received string }

func TestConcurrentBidirectionalStreams(t *testing.T) {
	for _, mode := range []string{seagull.WS, seagull.WebRTC, seagull.QUIC} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
			defer cancel()
			pub, priv, err := ed25519.GenerateKey(nil)
			if err != nil {
				t.Fatal(err)
			}
			entered := make(chan struct{}, 2)
			release := make(chan struct{})
			registry := func() *rpc.Registry {
				reg := rpc.NewRegistry()
				rpc.BindDuplex(reg, "Test.Duplex", func(r rpc.Request, _ *duplexRequest, s rpc.Duplex, out *duplexResponse) error {
					entered <- struct{}{}
					select {
					case <-release:
					case <-r.Done():
						return r.Err()
					}
					if _, err := s.Write([]byte("response")); err != nil {
						return err
					}
					data, err := io.ReadAll(s)
					out.Received = string(data)
					return err
				})
				return reg
			}
			link := seagull.NewServer(seagull.ServerConfig{SignPriv: priv, KeyID: "test", WS: ws.Config{MaxStreamConnections: 4}})
			host := httptest.NewServer(link.Handle())
			defer host.Close()
			srv, err := server.New(nil, link)
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Close()
			ready := make(chan *server.Session, 1)
			if err := srv.Start(ctx, server.Config{Registry: registry(), Authorize: func(context.Context, []byte) (server.Authorization, error) { return server.Authorization{}, nil }, OnSession: func(s *server.Session) { ready <- s }}); err != nil {
				t.Fatal(err)
			}
			c, err := client.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(host.URL, "http"), Upgrade: mode, SignPub: pub, KeyID: "test", WS: ws.Config{MaxStreamConnections: 4}}))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if err := c.Start(ctx, client.Config{Registry: registry()}); err != nil {
				t.Fatal(err)
			}
			var session *server.Session
			select {
			case session = <-ready:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			for c.Session().Stats().Transport != mode || session.Stats().Transport != mode {
				select {
				case <-ctx.Done():
					t.Fatalf("transport client=%s server=%s: %v", c.Session().Stats().Transport, session.Stats().Transport, ctx.Err())
				case <-time.After(10 * time.Millisecond):
				}
			}
			errs := make(chan error, 2)
			for _, open := range []func(context.Context, string, any) (*rpc.Stream, error){c.OpenStream, session.OpenStream} {
				go func(open func(context.Context, string, any) (*rpc.Stream, error)) {
					stream, err := open(ctx, "Test.Duplex", duplexRequest{})
					if err != nil {
						errs <- err
						return
					}
					defer stream.Close()
					written := make(chan error, 1)
					go func() {
						_, err := stream.Write([]byte("request"))
						written <- err
					}()
					buf := make([]byte, len("response"))
					if _, err := io.ReadFull(stream, buf); err != nil {
						errs <- err
						return
					}
					if string(buf) != "response" {
						errs <- fmt.Errorf("response %q", buf)
						return
					}
					if err := <-written; err != nil {
						errs <- err
						return
					}
					var out duplexResponse
					if err := stream.Result(&out); err != nil {
						errs <- err
						return
					}
					if out.Received != "request" {
						errs <- fmt.Errorf("request %q", out.Received)
						return
					}
					errs <- nil
				}(open)
			}
			for i := 0; i < 2; i++ {
				select {
				case <-entered:
				case err := <-errs:
					t.Fatalf("stream ended before both handlers entered: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			close(release)
			for i := 0; i < 2; i++ {
				select {
				case err := <-errs:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
		})
	}
}

func TestStandardWSRejectsNegativeStreamLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	link := seagull.NewServer(seagull.ServerConfig{SignPriv: priv, KeyID: "test", WS: ws.Config{MaxStreamConnections: -1}})
	srv, err := server.New(nil, link)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if err := srv.Start(ctx, server.Config{Authorize: func(context.Context, []byte) (server.Authorization, error) { return server.Authorization{}, nil }}); err == nil || !strings.Contains(err.Error(), "MaxStreamConnections") {
		t.Fatalf("server error = %v, want invalid MaxStreamConnections", err)
	}
	c, err := client.New(seagull.NewClient(seagull.ClientConfig{URL: "ws://127.0.0.1:1", Upgrade: seagull.WS, SignPub: pub, KeyID: "test", WS: ws.Config{MaxStreamConnections: -1}}))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Start(ctx, client.Config{}); err == nil || !strings.Contains(err.Error(), "MaxStreamConnections") {
		t.Fatalf("client error = %v, want invalid MaxStreamConnections", err)
	}
}
