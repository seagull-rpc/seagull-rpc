package cluster

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/dev"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

func listener(t testing.TB, ctx context.Context, registry func(*server.Server) *rpc.Registry) (client.Config, func() channel.Dialer) {
	t.Helper()
	cfg, url, pub := listenerURL(t, ctx, registry)
	return cfg, func() channel.Dialer {
		return seagull.NewClient(seagull.ClientConfig{URL: url, Upgrade: "ws", SignPub: pub, KeyID: "test"})
	}
}

func listenerURL(t testing.TB, ctx context.Context, registry func(*server.Server) *rpc.Registry) (client.Config, string, ed25519.PublicKey) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	link := seagull.NewServer(seagull.ServerConfig{SignPriv: key, KeyID: "test"})
	bus, err := server.New(nil, link)
	if err != nil {
		t.Fatal(err)
	}
	host := httptest.NewServer(link.Handle())
	t.Cleanup(host.Close)
	t.Cleanup(func() { bus.Close() })
	err = bus.Start(ctx, server.Config{Registry: registry(bus), Authorize: func(_ context.Context, b []byte) (server.Authorization, error) {
		return server.Authorization{Principal: channel.Principal{ID: string(b)}}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	return client.Config{}, "ws" + strings.TrimPrefix(host.URL, "http"), pub
}

func localTrace(t *testing.T) (*dev.Runtime, *tracetest.SpanRecorder) {
	t.Helper()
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
	return rt, recorder
}

func traceChild(t *testing.T, recorder *tracetest.SpanRecorder, parent trace.SpanContext, name string, kind trace.SpanKind) trace.SpanContext {
	t.Helper()
	var child trace.SpanContext
	for _, span := range recorder.Started() {
		if span.Name() != name || span.SpanKind() != kind || span.Parent().SpanID() != parent.SpanID() || span.SpanContext().TraceID() != parent.TraceID() {
			continue
		}
		if child.IsValid() {
			t.Fatalf("multiple %s spans %s under %s", kind, name, parent.SpanID())
		}
		child = span.SpanContext()
	}
	if !child.IsValid() {
		t.Fatalf("missing %s span %s under %s", kind, name, parent.SpanID())
	}
	return child
}

type query struct{ Action string }
type reply struct {
	Text  string
	Count int64
}

func TestDelegation(t *testing.T) {
	rt, recorder := localTrace(t)
	ctx, cancel := context.WithTimeout(rt.Context(), 15*time.Second)
	defer cancel()
	reg := rpc.NewRegistry()
	g := New("1", reg)
	var local atomic.Int32
	svc := func(remote bool) rpc.ServiceFunc {
		return func(reg *rpc.Registry) {
			reg.RequireRoles("Store.Run", "reader")
			rpc.Bind(reg, "Store.Run", func(r rpc.Request, q *query, out *reply) error {
				if r.Session.GetRole() != "reader" {
					return errors.New("wrong caller role")
				}
				if !remote {
					local.Add(1)
					out.Text = "local"
					return nil
				}
				if r.Session.SetRole(r, "admin") == nil {
					return errors.New("worker changed caller role")
				}
				if r.Caller().PrincipalID != "alice" || r.Caller().ID != r.Session.ID() || r.Session.Get("secret") != "" {
					return errors.New("invalid origin")
				}
				switch q.Action {
				case "dependency":
					return CallDependency(r, "Dependency.Test.Check", q, out)
				case "fail":
					return errors.New("do not replay")
				case "deny":
					return r.Session.Set(r, "secret", "no")
				case "write":
					return r.Session.SetOnce(r, "color", "red")
				default:
					out.Text = r.Session.Get("color")
					return nil
				}
			})
			rpc.BindDuplex(reg, "Store.Pipe", func(r rpc.Request, q *query, s rpc.Duplex, out *reply) error {
				if !remote {
					return errors.New("unexpected local stream")
				}
				if _, err := s.Write([]byte("ready")); err != nil {
					return err
				}
				if err := s.CloseWrite(); err != nil {
					return err
				}
				var err error
				out.Count, err = io.Copy(io.Discard, s)
				return err
			})
		}
	}
	g.RegisterRouted(svc(false), Access{Write: []string{"color"}}, func(rpc.Request, string, any) string {
		return "store"
	})
	rpc.Bind(reg, "Other.Enter", func(r rpc.Request, _ *query, _ *reply) error {
		return r.Session.SetRole(r, "reader")
	})
	rpc.Bind(reg, "Other.Check", func(r rpc.Request, q *query, out *reply) error { out.Text = r.Session.Get("color"); return nil })
	cfg, provider := listener(t, ctx, func(bus *server.Server) *rpc.Registry {
		control := g.Control(bus, func(id, s string) bool { return id == "worker" && s == "Store" })
		BindDependency(g, control, "Store", "Dependency.Test.Check", func(original rpc.Request, _ *query, out *reply) error {
			if original.Caller().PrincipalID != "alice" || trace.SpanFromContext(original).SpanContext().IsRemote() {
				return errors.New("dependency did not receive the original caller and local span")
			}
			out.Text = trace.SpanContextFromContext(original).TraceID().String()
			return nil
		})
		return control
	})
	cfg.Credentials = []byte("worker")
	bad := NewWorker("1", 1, svc(true))
	bad.manifest.Services["Store"] = "wrong"
	for _, w := range []*Worker{bad, NewWorker("2", 1, svc(true)), NewWorker("1", 0, svc(true))} {
		if c, err := w.Connect(ctx, cfg, provider()); err == nil {
			c.Close()
			t.Fatal("accepted incompatible worker")
		}
	}
	denied := cfg
	denied.Credentials = []byte("guest")
	w := NewWorker("1", 1, svc(true))
	if c, err := w.Connect(ctx, denied, provider()); err == nil {
		c.Close()
		t.Fatal("accepted unauthorized worker")
	}
	worker, err := w.Connect(ctx, cfg, provider())
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	want := rpc.CompressionStat{Known: true, Algorithm: "off"}
	if local, remote := worker.Session().Endpoint().CompressionStats(), g.Nodes()["worker"].Compression; local != want || remote != want {
		t.Fatalf("node compression: worker=%+v gateway=%+v", local, remote)
	}
	if c, err := w.Connect(ctx, cfg, provider()); err == nil {
		c.Close()
		t.Fatal("duplicate id")
	}
	public, dial := listener(t, ctx, func(*server.Server) *rpc.Registry { return reg })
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
	call := func(method, action string, success bool, want string) {
		t.Helper()
		var out reply
		err := c.Call(ctx, method, query{action}, &out)
		if success != (err == nil) || out.Text != want {
			t.Fatal(method, action, out, err)
		}
	}
	call("Store.Run", "write", false, "")
	call("Other.Enter", "", true, "")
	if c.GetRole() != "reader" || c.Session().GetRole() != "reader" {
		t.Fatal("client role not replicated")
	}
	traceCtx, root := rt.Telemetry("test").Start(ctx, "test client")
	var traced reply
	req, release := c.Session().Endpoint().BeginRequestContext(traceCtx)
	err = c.Call(req, "Store.Run", query{"dependency"}, &traced)
	release()
	root.End()
	if err != nil || traced.Text != trace.SpanContextFromContext(traceCtx).TraceID().String() {
		t.Fatal("trace did not reach dependency", traced, err)
	}
	parent := trace.SpanContextFromContext(traceCtx)
	for _, method := range []string{"Store.Run", "Store.Run", "Dependency.Test.Check"} {
		parent = traceChild(t, recorder, parent, method, trace.SpanKindClient)
		parent = traceChild(t, recorder, parent, method, trace.SpanKindServer)
	}
	call("Store.Run", "write", true, "")
	call("Store.Run", "write", false, "")
	call("Other.Check", "", true, "red")
	call("Store.Run", "check", true, "red")
	call("Store.Run", "deny", false, "")
	call("Store.Run", "fail", false, "")
	if local.Load() != 0 {
		t.Fatal("replayed service error")
	}
	streamCtx, streamRoot := rt.Telemetry("test").Start(ctx, "stream client")
	defer streamRoot.End()
	s, err := c.OpenStream(streamCtx, "Store.Pipe", query{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	data, err := io.ReadAll(s)
	if err != nil || string(data) != "ready" {
		t.Fatal(string(data), err)
	}
	call("Store.Run", "busy", true, "local")
	payload := bytes.Repeat([]byte("abc"), rpc.BlockSize)
	if _, err = s.Write(payload); err != nil {
		t.Fatal(err)
	}
	var out reply
	if err = s.Result(&out); err != nil || out.Count != int64(len(payload)) {
		t.Fatal("upload after FIN", out, err)
	}
	parent = trace.SpanContextFromContext(streamCtx)
	for range 2 {
		parent = traceChild(t, recorder, parent, "Store.Pipe", trace.SpanKindClient)
		parent = traceChild(t, recorder, parent, "Store.Pipe", trace.SpanKindServer)
	}
	if len(g.Nodes()) != 1 || g.Nodes()["worker"].Busy != 0 {
		t.Fatal(g.Nodes())
	}
}

func TestStreamEarlyReturnTrace(t *testing.T) {
	rt, rec := localTrace(t)
	ctx := rt.Context()
	reg := rpc.NewRegistry()
	rpc.BindDuplex(reg, "Test.Early", func(r rpc.Request, q *query, s rpc.Duplex, a *reply) error { return nil })
	cfg, dial := listener(t, ctx, func(*server.Server) *rpc.Registry { return reg })
	cfg.Registry = rpc.NewRegistry()
	c, err := client.New(dial())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err = c.Start(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	traceCtx, root := rt.Telemetry("test").Start(ctx, "early stream")
	defer root.End()
	clientSpan := trace.SpanContextFromContext(traceCtx)
	s, err := c.OpenStream(traceCtx, "Test.Early", query{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	err = s.Result(&reply{})
	if err == nil || !strings.Contains(err.Error(), "before EOF") {
		t.Fatalf("stream result: %v", err)
	}
	clientSpan = traceChild(t, rec, clientSpan, "Test.Early", trace.SpanKindClient)
	serverSpan := traceChild(t, rec, clientSpan, "Test.Early", trace.SpanKindServer)
	deadline := time.After(2 * time.Second)
	for {
		for _, span := range rec.Ended() {
			if span.SpanContext().Equal(serverSpan) {
				if span.Status().Code != codes.Error {
					t.Fatal(span.Status())
				}
				return
			}
		}
		select {
		case <-deadline:
			t.Fatal("no server span")
		case <-time.After(time.Millisecond):
		}
	}
}

func TestRouteByKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	reg := rpc.NewRegistry()
	g := New("1", reg)
	store := func(id string) rpc.ServiceFunc {
		return func(reg *rpc.Registry) {
			rpc.Bind(reg, "Store.Run", func(r rpc.Request, q *query, out *reply) error { out.Text = id; return nil })
		}
	}
	g.RegisterRouted(store("local"), Access{}, func(_ rpc.Request, _ string, q any) string { return q.(*query).Action })
	cfg, dial := listener(t, t.Context(), func(bus *server.Server) *rpc.Registry {
		return g.Control(bus, func(id, s string) bool { return (id == "A" || id == "B") && s == "Store" })
	})
	for _, id := range []string{"A", "B"} {
		cfg.Credentials = []byte(id)
		w, err := NewWorker("1", 2, store(id)).Connect(ctx, cfg, dial())
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
	}
	public, connect := listener(t, t.Context(), func(*server.Server) *rpc.Registry { return reg })
	public.Registry = rpc.NewRegistry()
	c, err := client.New(connect())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err = c.Start(ctx, public); err != nil {
		t.Fatal(err)
	}
	// Alternate repeated requests using fixed pairs for the current hash function.
	for _, key := range []string{"a", "f", "f", "a"} {
		var out reply
		if err := c.Call(ctx, "Store.Run", query{key}, &out); err != nil {
			t.Fatal(err)
		}
		if want := map[string]string{"a": "B", "f": "A"}[key]; out.Text != want {
			t.Fatalf("key %s: got %q, want %q", key, out.Text, want)
		}
	}
}
