package observe

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// Span is the lifecycle of one RPC observation. A provider decorating a
// runtime can supply its own named instruments alongside the local trace.
type Span struct {
	span      Recording
	external  telemetry.Span
	recording context.Context
}

func (s *Span) End() {
	if s == nil {
		return
	}
	if s.external != nil {
		s.external.End()
	}
	if s.span != nil {
		s.span.End()
	}
}

func (s *Span) Fail(phase string) {
	if s == nil {
		return
	}
	if s.external != nil {
		s.external.Error(errors.New(phase))
	}
	if s.span != nil {
		s.span.Fail(phase)
	}
}

func current(ctx context.Context) Recording {
	if s := From(ctx); s != nil && s.Tracer != nil {
		return s.Tracer.Current(ctx)
	}
	return nil
}

func start(ctx context.Context, scope *Scope, op Operation) (context.Context, *Span) {
	if scope == nil {
		return ctx, nil
	}
	op.Side = scope.Side
	call := new(Span)
	if scope.Tracer != nil {
		ctx, call.span = scope.Tracer.Start(ctx, op)
	}
	if scope.rpc != nil {
		ctx, call.external = scope.rpc.Start(ctx, op.Method,
			slog.String("seagull.side", op.Side), slog.String("span.kind", op.Kind))
	}
	if scope.channel != nil {
		call.recording = ctx
	}
	return ctx, call
}

// StartClient keeps an existing caller span and skips internal control calls.
func StartClient(ctx context.Context, method string, control bool) (context.Context, *Span) {
	if control || current(ctx) != nil {
		return ctx, nil
	}
	return StartStream(ctx, method)
}

func StartStream(ctx context.Context, method string) (context.Context, *Span) {
	return start(ctx, From(ctx), Operation{Method: method, Kind: "client"})
}

const maxTraceField = 512

// Inject delegates propagation to the configured runtime. Only the two
// bounded W3C fields cross the RPC boundary.
func Inject(ctx context.Context) (parent, state string, ok bool) {
	p := propagator(ctx)
	if p == nil {
		return "", "", false
	}
	parent, state = p.Inject(ctx)
	if parent == "" || len(parent) > maxTraceField || len(state) > maxTraceField {
		return "", "", false
	}
	return parent, state, true
}

func propagator(ctx context.Context) telemetry.Propagator {
	if scope := From(ctx); scope != nil {
		if scope.propagator != nil {
			return scope.propagator
		}
		return scope.Tracer
	}
	return nil
}

func StartServer(ctx context.Context, method, parent, state string, frame *Frame) (context.Context, *Span) {
	scope := From(ctx)
	if scope == nil {
		return ctx, nil
	}
	if parent != "" && len(parent) <= maxTraceField && len(state) <= maxTraceField {
		if p := propagator(ctx); p != nil {
			ctx = p.Extract(ctx, parent, state)
		}
	}
	op := Operation{Method: method, Kind: "server"}
	if frame != nil {
		op.Started = frame.First
	}
	ctx, span := start(ctx, scope, op)
	frame.attach(span, Request)
	return ctx, span
}

// StartAdmission records a child only when the runtime is tracing its parent.
func StartAdmission(ctx context.Context, method string) (context.Context, *Span) {
	if current(ctx) == nil {
		return ctx, nil
	}
	ctx, span := From(ctx).Tracer.Start(ctx, Operation{Method: method, Kind: "admission"})
	return ctx, &Span{span: span}
}

func StartOutgoing(ctx context.Context, scope *Scope, method string, startAt time.Time, items int) (context.Context, *Flight) {
	op := Operation{Method: method, Kind: "client", Started: startAt, Items: items}
	delivery, _ := ctx.Value(deliveryKey{}).(*EventBatch)
	if delivery != nil {
		op.Event, op.Links = delivery.method, delivery.links
	}
	ctx, span := start(ctx, scope, op)
	flight := &Flight{scope: scope, call: span, Started: startAt, items: items, identity: IdentityOf(ctx)}
	if delivery != nil {
		flight.Out().Add("event.wait", delivery.first.queued, startAt.Sub(delivery.first.queued), 0, 0, items)
	}
	return ctx, flight
}

// Execution annotates the current call with its selected execution target.
func Execution(ctx context.Context, kind, detail string) {
	if span := current(ctx); span != nil {
		span.Execution(kind, detail)
	}
}

// AdoptSpan retains the destination's lifetime and application values.
func AdoptSpan(dst, src context.Context) context.Context {
	if span := current(src); span != nil {
		dst = span.Attach(dst)
	}
	if s := From(src); s != nil && s.rpc != nil {
		if origin := s.rpc.Capture(src); origin != nil {
			dst = origin(dst)
		}
	}
	return dst
}

type EventOrigin struct {
	parent, external telemetry.Origin
	queued           time.Time
}

func CaptureEvent(ctx context.Context) *EventOrigin {
	s := From(ctx)
	if s == nil {
		return nil
	}
	var parent, external telemetry.Origin
	if s.Tracer != nil {
		parent = s.Tracer.Capture(ctx)
	}
	if s.rpc != nil {
		external = s.rpc.Capture(ctx)
	}
	if parent == nil && external == nil {
		return nil
	}
	return &EventOrigin{parent: parent, external: external, queued: time.Now()}
}

type deliveryKey struct{}
type EventBatch struct {
	first  *EventOrigin
	method string
	links  []telemetry.Origin
}

func (b *EventBatch) Add(method string, origin *EventOrigin) {
	if origin == nil {
		return
	}
	if b.first == nil {
		b.method, b.first = method, origin
		return
	}
	if origin.parent != nil {
		b.links = append(b.links, origin.parent)
	}
}

func (b *EventBatch) Context(ctx context.Context) context.Context {
	if b.first == nil {
		return ctx
	}
	if parent := b.first.parent; parent != nil {
		ctx = parent(ctx)
	}
	if external := b.first.external; external != nil {
		ctx = external(ctx)
	}
	return context.WithValue(ctx, deliveryKey{}, b)
}
