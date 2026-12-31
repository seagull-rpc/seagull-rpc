package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/dev"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type streamRecorder struct {
	*tracetest.SpanRecorder
	ended chan struct{}
}

func (r streamRecorder) OnEnd(s sdktrace.ReadOnlySpan) {
	r.SpanRecorder.OnEnd(s)
	if s.Name() == "Trace.Echo" {
		select {
		case r.ended <- struct{}{}:
		default:
		}
	}
}

func TestDuplexStreamTelemetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	callerSpans, handlerSpans := tracetest.NewSpanRecorder(), tracetest.NewSpanRecorder()
	caller, err := dev.Local(ctx, dev.Sample(1), dev.Process(callerSpans))
	if err != nil {
		t.Fatal(err)
	}
	defer caller.Close()
	handlerEnded := make(chan struct{}, 1)
	handler, err := dev.Start(ctx, 0, dev.Sample(1), dev.Process(streamRecorder{handlerSpans, handlerEnded}))
	if err != nil {
		t.Fatal(err)
	}
	defer handler.Close()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	provider := ws.New(ws.Config{MaxStreamConnections: 2})
	host := httptest.NewServer(provider.Handle())
	defer host.Close()
	reg := rpc.NewRegistry()
	const privateError = "private-stream-handler-error"
	rpc.BindDuplex(reg, "Trace.Echo", func(_ rpc.Request, q *bufferRequest, stream rpc.Duplex, reply *bufferReply) error {
		n, err := io.Copy(stream, stream)
		reply.Size = n
		if err != nil {
			return err
		}
		if q.Name == "error" {
			return errors.New(privateError)
		}
		return nil
	})
	srv, err := New(&diskStorage{root: t.TempDir()}, seagull.NewServer(seagull.ServerConfig{Providers: []transport.Provider{provider}, SignPriv: key, KeyID: "test"}))
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if err := srv.Start(handler.Context(), Config{Registry: reg, Authorize: func(context.Context, []byte) (Authorization, error) {
		return Authorization{Permission: rpc.DenyOnly()}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	c, err := client.New(seagull.NewClient(seagull.ClientConfig{URL: "ws" + strings.TrimPrefix(host.URL, "http"), Upgrade: "ws", SignPub: pub, KeyID: "test", WS: ws.Config{MaxStreamConnections: 2}}))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Start(caller.Context(), client.Config{}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"ok", "error"} {
		stream, err := c.OpenStream(ctx, "Trace.Echo", bufferRequest{Name: name})
		if err != nil {
			t.Fatalf("%s: open: %v", name, err)
		}
		if _, err := stream.Write([]byte("ping")); err != nil {
			t.Fatal(err)
		}
		var received [4]byte
		if _, err := io.ReadFull(stream, received[:]); err != nil || string(received[:]) != "ping" {
			t.Fatalf("echo %q: %v", received, err)
		}
		var reply bufferReply
		err = stream.Result(&reply)
		if name == "ok" && (err != nil || reply.Size != 4) || name == "error" && err == nil {
			t.Fatalf("%s: result=%+v err=%v", name, reply, err)
		}
		// The caller can consume the final frame before the remote handler
		// records the write duration and ends its span.
		select {
		case <-handlerEnded:
		case <-ctx.Done():
			t.Fatalf("%s: handler did not finish its span: %v", name, ctx.Err())
		}
	}
	var cs, ss, parents []trace.SpanContext
	for _, s := range callerSpans.Ended() {
		if s.Name() == "Trace.Echo" {
			cs = append(cs, s.SpanContext())
		}
	}
	for _, s := range handlerSpans.Ended() {
		if s.Name() == "Trace.Echo" {
			ss = append(ss, s.SpanContext())
			parents = append(parents, s.Parent())
		}
	}
	if len(cs) != 2 || len(ss) != 2 {
		t.Fatalf("stream spans caller=%d handler=%d", len(cs), len(ss))
	}
	for i := range cs {
		if !cs[i].TraceID().IsValid() || cs[i].TraceID() != ss[i].TraceID() {
			t.Errorf("call %d: caller trace %s, handler trace %s", i, cs[i].TraceID(), ss[i].TraceID())
		}
		if parents[i].SpanID() != cs[i].SpanID() {
			t.Errorf("call %d: handler parent %s, caller span %s", i, parents[i].SpanID(), cs[i].SpanID())
		}
	}
	for _, tc := range []struct {
		side     string
		recorder *tracetest.SpanRecorder
	}{{"caller", callerSpans}, {"handler", handlerSpans}} {
		for _, span := range tc.recorder.Ended() {
			if span.Name() != "Trace.Echo" {
				continue
			}
			stages := make(map[string]bool)
			for _, e := range span.Events() {
				stages[e.Name] = true
			}
			for _, stage := range []string{"open", "encode", "seal", "frame.write"} {
				if !stages["seagull."+stage] {
					t.Errorf("%s stream span missing %s: %v", tc.side, stage, stages)
				}
			}
		}
	}
	resp, err := http.Get(handler.URL() + "/api/logs")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var logs []struct{ TraceID, SpanID, ErrorID, Method string }
	if err := json.Unmarshal(body, &logs); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), privateError) {
		t.Error("handler error text appeared in logs")
	}
	found := false
	for _, log := range logs {
		if log.Method == "Trace.Echo" && log.TraceID == ss[1].TraceID().String() && log.SpanID != "" && log.ErrorID != "" {
			found = true
		}
	}
	if !found {
		t.Errorf("missing correlated handler error log: %s", body)
	}
}
