package cluster

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

// A worker can disconnect or reject a request while the caller still owns the
// upload half. The gateway must send the final RPC error before closing the lane.
func TestRelayFailureWithOpenUpload(t *testing.T) {
	for _, tt := range []struct {
		name string
		code int
		fin  bool
	}{{"lost worker", UnknownOutcome, false}, {"rejected", 403, false},
		{"lost worker after FIN", UnknownOutcome, true}, {"rejected after FIN", 403, true}} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			reg := rpc.NewRegistry()
			g := New("1", reg)
			var local atomic.Int32
			fail := make(chan struct{})
			svc := func(remote bool) rpc.ServiceFunc {
				return func(reg *rpc.Registry) {
					rpc.BindDuplex(reg, "Store.Pipe", func(r rpc.Request, q *query, s rpc.Duplex, out *reply) error {
						if !remote {
							local.Add(1)
							return errors.New("unexpected local replay")
						}
						if tt.fin {
							if _, err := io.Copy(io.Discard, s); err != nil {
								return err
							}
						}
						if _, err := s.Write([]byte("ready")); err != nil {
							return err
						}
						select {
						case <-r.Done():
							return r.Err()
						case <-fail:
							return &rpc.Error{Code: 403, Msg: "access revoked"}
						}
					})
				}
			}
			g.Register(svc(false), Access{})
			rpc.Bind(reg, "Other.Ping", func(r rpc.Request, q *query, out *reply) error { out.Text = "ok"; return nil })
			cfg, provider := listener(t, t.Context(), func(bus *server.Server) *rpc.Registry {
				return g.Control(bus, func(id, service string) bool { return id == "worker" && service == "Store" })
			})
			cfg.Credentials = []byte("worker")
			w, err := NewWorker("1", 1, svc(true)).Connect(ctx, cfg, provider())
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			public, dial := listener(t, t.Context(), func(*server.Server) *rpc.Registry { return reg })
			public.Credentials = []byte("alice")
			public.Registry = rpc.NewRegistry()
			c, err := client.New(dial())
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if err = c.Start(ctx, public); err != nil {
				t.Fatal(err)
			}
			stream, err := c.OpenStream(ctx, "Store.Pipe", query{})
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			if tt.fin {
				if err = stream.CloseWrite(); err != nil {
					t.Fatal(err)
				}
			}
			var buf [5]byte
			if _, err = io.ReadFull(stream, buf[:]); err != nil || string(buf[:]) != "ready" {
				t.Fatalf("initial data %q: %v", buf, err)
			}
			if tt.code == UnknownOutcome {
				w.Close()
			} else {
				close(fail)
			}
			_, err = stream.Read(buf[:])
			var failure *rpc.Error
			if !errors.As(err, &failure) || failure.Code != tt.code {
				t.Fatalf("want RPC error %d, got %T %v", tt.code, err, err)
			}
			if local.Load() != 0 {
				t.Fatal("ambiguous stream replayed locally")
			}
			var out reply
			if err = c.Call(ctx, "Other.Ping", query{}, &out); err != nil || out.Text != "ok" {
				t.Fatalf("lost caller session: %+v %v", out, err)
			}
		})
	}
}
