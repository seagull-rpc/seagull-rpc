package cluster

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/dev"
	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

type diagnosticRow struct {
	SessionID, UserID, Role, ErrorID, Node, Method, Side, Kind string
}

type diagnosticTrace struct {
	Summary diagnosticRow
	Spans   []diagnosticRow
}

func readDiagnostic(t *testing.T, url string, value any) {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("%s: %s", url, res.Status)
	}
	if err := json.NewDecoder(res.Body).Decode(value); err != nil {
		t.Fatal(err)
	}
}

func TestWorkerPanicAndMalformedBatchDiagnostics(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	viewer, err := dev.Start(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer viewer.Close()
	ctx = viewer.Context()
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	reg := rpc.NewRegistry()
	gateway := New("1", reg)
	service := func(panicOnWorker bool) rpc.ServiceFunc {
		return func(reg *rpc.Registry) {
			rpc.Bind(reg, "Store.Panic", func(r rpc.Request, _ *query, _ *reply) error {
				if panicOnWorker {
					panic("private panic value")
				}
				return errors.New("unexpected local execution")
			})
		}
	}
	gateway.RegisterRouted(service(false), Access{}, nil)
	link := seagull.NewServer(seagull.ServerConfig{SignPriv: key, KeyID: "test"})
	bus, err := server.New(nil, link)
	if err != nil {
		t.Fatal(err)
	}
	defer bus.Close()
	host := httptest.NewServer(link.Handle())
	defer host.Close()
	control := gateway.Control(bus, func(id, svc string) bool { return id == "worker" && svc == "Store" })
	if err := bus.Start(ctx, server.Config{Registry: control, DefaultRole: "reader", Authorize: func(_ context.Context, b []byte) (server.Authorization, error) {
		return server.Authorization{Principal: channel.Principal{ID: string(b)}}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	publicLink := seagull.NewServer(seagull.ServerConfig{SignPriv: key, KeyID: "test"})
	publicBus, err := server.New(nil, publicLink)
	if err != nil {
		t.Fatal(err)
	}
	defer publicBus.Close()
	publicHost := httptest.NewServer(publicLink.Handle())
	defer publicHost.Close()
	if err := publicBus.Start(ctx, server.Config{Registry: reg, DefaultRole: "reader", Authorize: func(_ context.Context, b []byte) (server.Authorization, error) {
		return server.Authorization{Principal: channel.Principal{ID: string(b)}}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	url := "ws" + strings.TrimPrefix(host.URL, "http")
	dial := func(url string) channel.Dialer {
		return seagull.NewClient(seagull.ClientConfig{URL: url, Upgrade: seagull.WS, SignPub: pub, KeyID: "test"})
	}
	worker, err := NewWorker("1", 1, service(true)).Connect(ctx, client.Config{Credentials: []byte("worker")}, dial(url))
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	c, err := client.New(dial("ws" + strings.TrimPrefix(publicHost.URL, "http")))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Start(ctx, client.Config{Credentials: []byte("account-opaque")}); err != nil {
		t.Fatal(err)
	}
	wantSession := inspect.SessionRef(c.Session().ID())
	check := func(method string, call func() error, node string) {
		t.Helper()
		var failure *rpc.Error
		if err := call(); !errors.As(err, &failure) || failure.ErrorID == "" {
			t.Fatalf("%s: expected correlated error, got %v", method, err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			var logs []diagnosticRow
			readDiagnostic(t, viewer.URL()+"/api/logs", &logs)
			var index struct{ Traces []struct{ ID, Method string } }
			readDiagnostic(t, viewer.URL()+"/api/traces", &index)
			foundLog, foundSpan, count := false, false, 0
			var logEntry diagnosticRow
			var spans []diagnosticRow
			for _, entry := range logs {
				if entry.ErrorID != failure.ErrorID {
					continue
				}
				count++
				foundLog = entry.SessionID == wantSession && entry.UserID == "account-opaque" && entry.Role == "reader" && entry.Node == node
				logEntry = entry
			}
			for _, root := range index.Traces {
				if root.Method != method {
					continue
				}
				var detail diagnosticTrace
				readDiagnostic(t, viewer.URL()+"/api/traces/"+root.ID, &detail)
				for _, span := range detail.Spans {
					if span.ErrorID == failure.ErrorID {
						spans = append(spans, span)
					}
					if span.Method == method && span.ErrorID == failure.ErrorID && span.SessionID == wantSession && span.UserID == "account-opaque" && span.Role == "reader" && (node == "" && span.Side == "server" || node != "" && span.Side == "node") {
						foundSpan = true
					}
				}
			}
			if foundLog && foundSpan && count == 1 {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: log=%t span=%t count=%d want session=%s node=%s log=%+v spans=%+v", method, foundLog, foundSpan, count, wantSession, node, logEntry, spans)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	check("Store.Panic", func() error { return c.Call(ctx, "Store.Panic", query{}, &reply{}) }, "worker")
	check(rpc.BatchFunction, func() error { return c.Call(ctx, rpc.BatchFunction, rpc.BatchRequest{}, &rpc.BatchResponse{}) }, "")
	check(rpc.BatchFunction, func() error { return c.Call(ctx, rpc.BatchFunction, "not a batch", &rpc.BatchResponse{}) }, "")
}
