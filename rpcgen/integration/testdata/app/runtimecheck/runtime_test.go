package runtimecheck

import (
	"context"
	"crypto/ed25519"
	"fixture/contracts"
	api "fixture/generated/server"
	"fixture/local"
	"fixture/room"
	"fixture/service"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/cluster"
	"github.com/v-grabko1999/seagull-rpc/cluster/nodehost"
	nodeseagull "github.com/v-grabko1999/seagull-rpc/cluster/nodehost/seagull"
	"github.com/v-grabko1999/seagull-rpc/dev"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

func TestGeneratedRuntime(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	rt, err := dev.Local(t.Context(), dev.Process(recorder))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := rt.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx := rt.Context()
	app, err := api.NewApplication(ctx, &service.Factory{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { app.Close() })
	if room.Created.Load() != 1 || local.Created.Load() != 1 {
		t.Fatalf("server objects: room=%d local=%d", room.Created.Load(), local.Created.Load())
	}
	reg := rpc.NewRegistry()
	app.Register(reg)
	mux := http.NewServeMux()
	dir := filepath.Join(t.TempDir(), "authority")
	closeNodes, err := app.ServeNodes(ctx, mux, dir, nodeseagull.Server(dir, nil))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeNodes() })
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	link := seagull.NewServer(seagull.ServerConfig{SignPriv: key, KeyID: "public"})
	bus, err := server.New(nil, link)
	if err != nil {
		t.Fatal(err)
	}
	if err = bus.Start(ctx, server.Config{Registry: reg, Authorize: func(context.Context, []byte) (server.Authorization, error) {
		return server.Authorization{Principal: channel.Principal{ID: "user"}}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bus.Close() })
	mux.Handle("GET /rpc", link.Handle())
	host := httptest.NewServer(mux)
	t.Cleanup(host.Close)
	cl, err := client.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + host.URL[len("http"):] + "/rpc", Upgrade: "ws", KeyID: "public", SignPub: pub}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	if err = cl.Start(ctx, client.Config{Credentials: []byte("user")}); err != nil {
		t.Fatal(err)
	}
	if got := cl.Session().Endpoint().CompressionStats(); got != (rpc.CompressionStat{Known: true, Enabled: true, Algorithm: "zstd"}) {
		t.Fatalf("default client compression: %+v", got)
	}
	call := func(method string, wantRoom, wantLocal, wantHops, wantCallbacks int) {
		t.Helper()
		traceCtx, span := rt.Telemetry("fixture").Start(ctx, "root")
		root := trace.SpanContextFromContext(traceCtx)
		req, release := cl.Session().Endpoint().BeginRequestContext(traceCtx)
		var out contracts.Response
		err := cl.Call(req, method, contracts.Request{}, &out)
		release()
		span.End()
		if err != nil || out.Room != wantRoom || out.Local != wantLocal {
			t.Fatalf("%s got %+v: %v", method, out, err)
		}
		spans := recorder.Started()
		child := func(parent trace.SpanContext, name string, kind trace.SpanKind) trace.SpanContext {
			t.Helper()
			var found trace.SpanContext
			for _, s := range spans {
				if s.Name() != name || s.SpanKind() != kind || s.Parent().SpanID() != parent.SpanID() || s.SpanContext().TraceID() != root.TraceID() {
					continue
				}
				if found.IsValid() {
					t.Fatalf("multiple %s spans %s under %s", kind, name, parent.SpanID())
				}
				found = s.SpanContext()
			}
			if !found.IsValid() {
				t.Fatalf("missing %s span %s under %s", kind, name, parent.SpanID())
			}
			return found
		}
		executor := root
		for range wantHops {
			executor = child(executor, method, trace.SpanKindClient)
			executor = child(executor, method, trace.SpanKindServer)
		}
		if wantCallbacks != 0 {
			outbound := child(executor, "Dependency.Room.Increment", trace.SpanKindClient)
			child(outbound, "Dependency.Room.Increment", trace.SpanKindServer)
		}
		var clientSpans, serverSpans int
		for _, s := range spans {
			if s.SpanContext().TraceID() != root.TraceID() {
				continue
			}
			switch s.SpanKind() {
			case trace.SpanKindClient:
				clientSpans++
			case trace.SpanKindServer:
				serverSpans++
			}
		}
		if want := wantHops + wantCallbacks; clientSpans != want || serverSpans != want {
			t.Fatalf("%s RPC spans: client=%d server=%d want=%d per side", method, clientSpans, serverSpans, want)
		}
	}
	call("Chat.Query", 1, 1, 1, 0)
	call("Auth.Status", 0, 1, 1, 0)
	authority, err := nodeseagull.Open(dir, api.NodeProfiles())
	if err != nil {
		t.Fatal(err)
	}
	join := func(profile, id string) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "node.json")
		if err := authority.Issue(profile, id, path); err != nil {
			t.Fatal(err)
		}
		credential, err := nodehost.Read(path)
		if err != nil {
			t.Fatal(err)
		}
		cfg, dialer, err := nodeseagull.Settings(host.URL, credential)
		if err != nil {
			t.Fatal(err)
		}
		services, closeWorker, err := api.NodeBuilders()[profile](ctx, &service.Factory{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := closeWorker(); err != nil {
				t.Error(err)
			}
		})
		worker, err := cluster.NewWorker(api.ApplicationVersion, 2, services...).Connect(ctx, cfg, dialer())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { worker.Close() })
		want := rpc.CompressionStat{Known: true, Algorithm: "off"}
		if local, remote := worker.Session().Endpoint().CompressionStats(), app.Gateway.Nodes()[id].Compression; local != want || remote != want {
			t.Fatalf("default compression for %s: worker=%+v gateway=%+v", id, local, remote)
		}
	}
	join("auth", "auth-1")
	// Chat still runs on the server. It must not call the remote Auth.
	call("Chat.Query", 2, 2, 1, 0)
	call("Auth.Status", 0, 0, 2, 0)
	join("chat", "n1")
	if room.Created.Load() != 1 || local.Created.Load() != 2 {
		t.Fatalf("node objects room=%d local=%d", room.Created.Load(), local.Created.Load())
	}
	call("Chat.Query", 3, 1, 2, 1)
	call("Audit.Query", 4, 2, 2, 1)
	call("Auth.Status", 0, 0, 2, 0)
	if n := service.LocalChecks.Load(); n != 4 {
		t.Fatalf("local Auth.Check executed %d times, want 4", n)
	}
	nodes := app.Gateway.Nodes()
	if nodes["n1"].Calls != 2 || nodes["auth-1"].Calls != 2 || len(nodes["n1"].CallsByService) != 2 {
		t.Fatalf("unexpected node reservations: %+v", nodes)
	}
	if err = cl.Call(ctx, "Dependency.Room.Increment", struct{}{}, &struct{}{}); err == nil {
		t.Fatal("private dependency exposed")
	}
	if err = cl.Call(ctx, "Room.Increment", struct{}{}, &struct{}{}); err == nil {
		t.Fatal("private service exposed")
	}
}
