package dev

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/v-grabko1999/seagull-rpc/internal/observe"
)

func TestHistoryEvictionAndLimits(t *testing.T) {
	h := newHistory(2, 3, 3)
	h.add("first", span{ID: "1", Method: "First.Call", Steps: []step{{Stage: "rpc"}}})
	h.add("first", span{ID: "1", Method: "duplicate"})
	h.add("second", span{ID: "2", Steps: []step{{Stage: "write"}}})
	h.add("third", span{ID: "3", Steps: []step{{Stage: "read"}}})
	if _, ok := h.detail("first"); ok {
		t.Fatal("oldest trace retained")
	}
	idx := h.index()
	if idx.Evicted != 1 || len(idx.Traces) != 2 || idx.Traces[0].ID != "third" || idx.Traces[1].ID != "second" {
		t.Fatalf("index %+v", idx)
	}
	h.add("third", span{ID: "4", Steps: []step{{}, {}, {}, {}}})
	if h.index().Dropped != 1 {
		t.Fatalf("oversized span not dropped: %+v", h.index())
	}
	d, ok := h.detail("third")
	if !ok || len(d.Spans) != 1 || d.Spans[0].Steps[0].Stage != "read" {
		t.Fatalf("detail %+v", d)
	}
}

func TestHistorySameTraceCallbacksAndLinks(t *testing.T) {
	h := newHistory(10, 20, 30)
	h.add("trace", span{ID: "root", Method: "Chat.Send", StartUS: 10})
	h.add("trace", span{ID: "call1", Parent: "root", Kind: "client", Side: "server", Method: "Inbox.Receive", Links: []link{{"trace", "root"}}})
	h.add("trace", span{ID: "call2", Parent: "root", Kind: "client", Side: "server", Method: "Inbox.Receive", Links: []link{{"trace", "root"}}})
	h.add("delivery", span{ID: "remote", Kind: "client", Side: "server", Links: []link{{"trace", "call1"}, {"trace", "call2"}}})
	d, ok := h.detail("trace")
	if !ok || d.Summary.Spans != 3 || d.Summary.Callbacks != 2 || d.Summary.Related != 1 {
		t.Fatalf("trace %+v", d)
	}
	if len(d.Spans[1].Links) != 1 || len(d.Spans[2].Links) != 1 || d.Spans[1].Links[0].Span != "root" || d.Spans[2].Links[0].Span != "root" {
		t.Fatal("same-trace links lost")
	}
	r, ok := h.detail("delivery")
	if !ok || len(r.Spans[0].Links) != 2 || r.Spans[0].Links[0].Span == r.Spans[0].Links[1].Span {
		t.Fatalf("distinct links lost: %+v", r)
	}
	if len(d.Related) != 1 || d.Related[0] != (link{"delivery", "remote"}) {
		t.Fatalf("reverse links %+v", d.Related)
	}
}

func TestSampleAffectsTraceNotStageMetrics(t *testing.T) {
	for _, rate := range []float64{0, 1} {
		t.Run(fmt.Sprint(rate), func(t *testing.T) {
			h := newHistory(10, 100, 100)
			rt, err := start(context.Background(), h, Sample(rate))
			if err != nil {
				t.Fatal(err)
			}
			defer rt.Close()
			scope := observe.From(rt.Context())
			_, sp := rt.tracer.Start(rt.Context(), "Example.Call", trace.WithSpanKind(trace.SpanKindClient))
			frame := observe.Frame{Scope: scope, Flow: observe.Outgoing, Transport: "ws", Span: recording(sp)}
			frame.Add("frame.write", time.Now(), time.Millisecond, 12, 7, 2)
			sp.End()
			rows := rt.Metrics()
			if len(rows) != 1 || rows[0].Count != 1 || rows[0].InputBytes != 12 || rows[0].OutputBytes != 7 || rows[0].Items != 2 {
				t.Fatalf("metrics %+v", rows)
			}
			n := len(h.index().Traces)
			if n != int(rate) {
				t.Fatalf("sample %v recorded %d traces", rate, n)
			}
			if rate == 1 {
				d, ok := h.detail(h.index().Traces[0].ID)
				if !ok || len(d.Spans) != 1 || len(d.Spans[0].Steps) != 1 || d.Spans[0].Steps[0].Stage != "frame.write" {
					t.Fatalf("trace %+v", d)
				}
			}
		})
	}
}

func TestSDKScopeAndProjection(t *testing.T) {
	h := newHistory(5, 20, 50)
	p := sdk.NewTracerProvider(sdk.WithSpanProcessor(h))
	defer p.Shutdown(context.Background())
	_, other := p.Tracer("other").Start(context.Background(), "Not.Tracked")
	other.End()
	_, s := p.Tracer("seagull-rpc").Start(context.Background(), "Notes.Echo", trace.WithAttributes(attribute.String("seagull.side", "server"), attribute.String("secret.payload", "PRIVATE")))
	s.AddEvent("seagull.write", trace.WithAttributes(attribute.Int64("seagull.duration_ns", 42), attribute.Int64("seagull.input_bytes", 15), attribute.String("secret.payload", "PRIVATE")))
	s.AddEvent("unrelated", trace.WithAttributes(attribute.String("secret.payload", "PRIVATE")))
	s.End()
	idx := h.index()
	if len(idx.Traces) != 1 {
		t.Fatalf("traces %+v", idx)
	}
	d, _ := h.detail(idx.Traces[0].ID)
	got := d.Spans[0]
	if got.Side != "server" || len(got.Steps) != 1 || got.Steps[0].Stage != "write" || got.Steps[0].DurationNS != 42 || got.Steps[0].InputBytes != 15 {
		t.Fatalf("projection %+v", got)
	}
}

func TestHistoryConcurrentAccess(t *testing.T) {
	h := newHistory(10, 80, 80)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for n := 0; n < 20; n++ {
				id := fmt.Sprint(i)
				h.add(id, span{ID: fmt.Sprint(n)})
				h.index()
				h.detail(id)
			}
		}(i)
	}
	wg.Wait()
}

func TestSDKTwoCallbacksInOneTraceRetainLinks(t *testing.T) {
	h := newHistory(10, 50, 100)
	p := sdk.NewTracerProvider(sdk.WithSpanProcessor(h))
	defer p.Shutdown(context.Background())
	tracer := p.Tracer("seagull-rpc")
	ctx, root := tracer.Start(context.Background(), "Chat.Send")
	rootContext := root.SpanContext()
	for range 2 {
		_, call := tracer.Start(ctx, "Inbox.Receive", trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.String("seagull.side", "server")), trace.WithLinks(trace.Link{SpanContext: rootContext}))
		call.End()
	}
	root.End()
	idx := h.index()
	if len(idx.Traces) != 1 {
		t.Fatalf("expected one trace: %+v", idx)
	}
	d, ok := h.detail(idx.Traces[0].ID)
	if !ok || d.Summary.Callbacks != 2 || len(d.Spans) != 3 || d.Summary.Method != "Chat.Send" {
		t.Fatalf("trace %+v", d)
	}
	count := 0
	for _, s := range d.Spans {
		if s.Method == "Inbox.Receive" {
			count++
			if s.Parent != rootContext.SpanID().String() || len(s.Links) != 1 || s.Links[0].Trace != rootContext.TraceID().String() || s.Links[0].Span != rootContext.SpanID().String() {
				t.Fatalf("callback %+v", s)
			}
		}
	}
	if count != 2 {
		t.Fatalf("callbacks %d", count)
	}
}

func TestSampleZeroStopsRemoteTraceBeforeCallback(t *testing.T) {
	const parent = "00-0123456789abcdef0123456789abcdef-1234567890abcdef-01"
	for _, rate := range []float64{0, 1} {
		t.Run(fmt.Sprint(rate), func(t *testing.T) {
			rt, err := Local(t.Context(), Sample(rate))
			if err != nil {
				t.Fatal(err)
			}
			defer rt.Close()
			ctx, server := observe.StartServer(rt.Context(), "Notes.Save", parent, "", nil)
			defer server.End()
			ctx, span := rt.Telemetry("Notes").Start(ctx, "save")
			defer span.End()
			if captured := rt.Telemetry("Notes").Capture(ctx); (captured != nil) != (rate == 1) {
				t.Fatalf("sample %g: unexpected deferred parent", rate)
			}
			ctx, call := observe.StartOutgoing(ctx, observe.From(ctx), "Inbox.Receive", time.Now(), 1)
			call.Written()
			defer call.Finish(nil)
			header, _, ok := observe.Inject(ctx)
			if ok != (rate == 1) || ok && header[3:35] != parent[3:35] {
				t.Fatalf("sample %g: traceparent %q", rate, header)
			}
		})
	}
}
