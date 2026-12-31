package dev

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

func TestTracePropagationAndEventBatchLinks(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	rt, err := Local(t.Context(), Process(recorder))
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	provider := rt.provider
	base := observe.Side(rt.Context(), observe.Server)
	parentCtx, first := provider.Tracer("test").Start(base, "first")
	otherCtx, second := provider.Tracer("test").Start(base, "second")
	firstOrigin, secondOrigin := observe.CaptureEvent(parentCtx), observe.CaptureEvent(otherCtx)
	firstID, secondID := first.SpanContext().SpanID(), second.SpanContext().SpanID()
	var batch observe.EventBatch
	batch.Add("event.first", firstOrigin)
	batch.Add("event.second", secondOrigin)
	ctx, flight := observe.StartOutgoing(batch.Context(base), observe.From(base), "batch", time.Now(), 2)
	parent, state, ok := observe.Inject(ctx)
	if !ok || parent == "" {
		t.Fatal("missing trace propagation")
	}
	_, server := observe.StartServer(base, "rpc.call", parent, state, nil)
	server.Fail("invoke")
	server.End()
	flight.Written()
	flight.Finish(nil)
	first.End()
	second.End()
	var outgoing, received sdktrace.ReadOnlySpan
	for _, span := range recorder.Ended() {
		switch span.Name() {
		case "batch":
			outgoing = span
		case "rpc.call":
			received = span
		}
	}
	if outgoing == nil || received == nil {
		t.Fatal("missing spans")
	}
	if outgoing.Parent().SpanID() != firstID || len(outgoing.Links()) != 1 || outgoing.Links()[0].SpanContext.SpanID() != secondID {
		t.Fatalf("parent=%v links=%v", outgoing.Parent(), outgoing.Links())
	}
	if received.Parent().SpanID() != outgoing.SpanContext().SpanID() || received.Status().Code != codes.Error {
		t.Fatalf("server parent/status: %v %+v", received.Parent(), received.Status())
	}
	foundWait := false
	for _, event := range outgoing.Events() {
		if event.Name == "seagull.event.wait" {
			foundWait = true
		}
	}
	if !foundWait {
		t.Fatal("missing queue timing")
	}
}

func TestTraceContextKeepsDestinationAndIgnoresCanceledProducer(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	rt, err := Local(t.Context(), Process(recorder))
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	provider := rt.provider
	source, cancel := context.WithCancel(rt.Context())
	source, span := provider.Tracer("test").Start(source, "producer")
	origin := observe.CaptureEvent(source)
	cancel()
	type key struct{}
	destination := context.WithValue(context.Background(), key{}, "value")
	adopted := observe.AdoptSpan(destination, source)
	if adopted.Value(key{}) != "value" || adopted.Err() != nil || trace.SpanContextFromContext(adopted).SpanID() != span.SpanContext().SpanID() {
		t.Fatal("span adoption lost destination context")
	}
	var batch observe.EventBatch
	batch.Add("event", origin)
	delivered := batch.Context(destination)
	if delivered.Err() != nil || delivered.Value(key{}) != "value" || trace.SpanContextFromContext(delivered).SpanID() != span.SpanContext().SpanID() {
		t.Fatal("delivery inherited producer lifetime")
	}
	if _, s := observe.StartClient(delivered, "rpc.call", false); s != nil {
		t.Fatal("created duplicate client span")
	}
	if _, s := observe.StartClient(destination, "control", true); s != nil {
		t.Fatal("created span for control call")
	}
	ctx, admission := observe.StartAdmission(source, "rpc.call")
	if admission == nil || !trace.SpanFromContext(ctx).IsRecording() || ctx == source {
		t.Fatal("admission span missing")
	}
	admission.Fail("permission")
	admission.End()
	span.End()
}

// The host process may use its own global provider. Opting out of Seagull
// instrumentation must also disable a provider inherited from a parent.
func TestNoImplicitGlobalTracing(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	global := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(global)
	defer func() { otel.SetTracerProvider(previous); _ = global.Shutdown(context.Background()) }()
	rt, err := Local(t.Context(), Process(rec))
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	parent, root := rt.tracer.Start(rt.Context(), "host")
	defer root.End()
	for _, ctx := range []context.Context{t.Context(), telemetry.WithProvider(parent, nil)} {
		caller := observe.Side(ctx, observe.Server)
		if observe.From(caller) != nil {
			t.Fatal("disabled scope remained visible")
		}
		r, op := observe.StartServer(caller, "Notes.Save", "", "", nil)
		op.End()
		if _, _, ok := observe.Inject(r); ok || observe.CaptureEvent(r) != nil {
			t.Fatal("disabled scope propagated a parent")
		}
	}
	if n := len(rec.Started()); n != 1 {
		t.Fatalf("unexpected traces in disabled scope: %d", n)
	}
}
