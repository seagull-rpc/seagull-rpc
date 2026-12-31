package dev

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// rpcTracer owns the protocol adapter. It never reads or installs a process
// global tracer, so independent servers can coexist in the same application.
type rpcTracer struct {
	tracer trace.Tracer
}

func (t rpcTracer) Inject(ctx context.Context) (parent, state string) {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return "", ""
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier.Get("traceparent"), carrier.Get("tracestate")
}

func (t rpcTracer) Extract(ctx context.Context, parent, state string) context.Context {
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": parent, "tracestate": state})
}

func (t rpcTracer) Current(ctx context.Context) observe.Recording {
	return recording(trace.SpanFromContext(ctx))
}

func (t rpcTracer) Capture(ctx context.Context) telemetry.Origin {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return nil
	}
	return func(dst context.Context) context.Context { return trace.ContextWithSpanContext(dst, sc) }
}

func (t rpcTracer) Start(ctx context.Context, op observe.Operation) (context.Context, observe.Recording) {
	if op.Kind == "admission" {
		ctx, span := t.tracer.Start(ctx, "seagull.admission", trace.WithAttributes(attribute.String("rpc.method", op.Method)))
		return ctx, recording(span)
	}
	kind := trace.SpanKindClient
	if op.Kind == "server" {
		kind = trace.SpanKindServer
	}
	options := []trace.SpanStartOption{trace.WithSpanKind(kind)}
	if !op.Started.IsZero() {
		options = append(options, trace.WithTimestamp(op.Started))
	}
	if len(op.Links) > 0 {
		links := make([]trace.Link, 0, len(op.Links))
		for _, origin := range op.Links {
			parent := trace.SpanContextFromContext(origin(context.Background()))
			if parent.IsValid() {
				links = append(links, trace.Link{SpanContext: parent})
			}
		}
		options = append(options, trace.WithLinks(links...))
	}
	ctx, span := t.tracer.Start(ctx, op.Method, options...)
	if !span.IsRecording() {
		return ctx, nil
	}
	call := rpcRecording{span}
	call.Identify(observe.IdentityOf(ctx))
	service, _, _ := strings.Cut(strings.TrimPrefix(op.Method, "Dependency."), ".")
	span.SetAttributes(attribute.String("seagull.side", op.Side), attribute.String("rpc.system", "seagull"),
		attribute.String("rpc.service", service), attribute.String("rpc.method", op.Method))
	if op.Items != 0 {
		span.SetAttributes(attribute.Int("seagull.items", op.Items))
	}
	if op.Event != "" {
		span.SetAttributes(attribute.Bool("seagull.broadcast", true), attribute.String("seagull.event", op.Event))
	}
	return ctx, call
}

type rpcRecording struct{ span trace.Span }

func recording(sp trace.Span) observe.Recording {
	if !sp.IsRecording() {
		return nil
	}
	return rpcRecording{sp}
}

func (r rpcRecording) Attach(ctx context.Context) context.Context {
	return trace.ContextWithSpan(ctx, r.span)
}

func (r rpcRecording) End()              { r.span.End() }
func (r rpcRecording) Fail(phase string) { r.span.SetStatus(codes.Error, phase) }

func (r rpcRecording) Identify(i observe.Identity) {
	r.span.SetAttributes(
		attribute.String("seagull.session.id", inspect.SessionRef(i.Session)),
		attribute.String("seagull.user.id", i.User),
		attribute.String("seagull.role", i.Role))
	if i.Node != "" {
		r.span.SetAttributes(attribute.String("seagull.node", i.Node))
	}
	if i.ErrorID != "" {
		r.span.SetAttributes(attribute.String("seagull.error.id", i.ErrorID))
	}
	if i.Transport != "" {
		r.Transport(i.Transport)
	}
}

func (r rpcRecording) Execution(kind, detail string) {
	key := "seagull.node"
	if kind == "local" {
		key = "seagull.local_reason"
	}
	r.span.SetAttributes(attribute.String("seagull.execution", kind), attribute.String(key, detail))
}

func (r rpcRecording) Transport(name string) {
	r.span.SetAttributes(attribute.String("network.transport", name))
}

func (r rpcRecording) Measure(m observe.Step) {
	r.span.AddEvent("seagull."+m.Name, trace.WithTimestamp(m.Start), trace.WithAttributes(
		attribute.Int64("seagull.duration_ns", int64(m.Duration)),
		attribute.String("seagull.flow", m.Flow), attribute.String("network.transport", m.Transport),
		attribute.Int64("seagull.input_bytes", m.InputBytes), attribute.Int64("seagull.output_bytes", m.OutputBytes),
		attribute.Int("seagull.items", m.Items)))
}
