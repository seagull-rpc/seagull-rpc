package dev

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

var _ telemetry.Provider = (*Runtime)(nil)

type instruments struct {
	observe.Native
	rt      *Runtime
	service string
}

// Telemetry returns instruments for service. Pass each operation's context
// when recording a span or measurement.
func (rt *Runtime) Telemetry(service string) telemetry.Telemetry {
	if rt.provider == nil {
		return telemetry.FromContext(context.Background()).Telemetry(service)
	}
	return instruments{rt: rt, service: label(service)}
}

// Logger returns a structured logger for service. The context passed to
// each log call associates the record with the current trace.
func (rt *Runtime) Logger(service string) telemetry.Logger {
	if rt.provider == nil {
		return telemetry.FromContext(context.Background()).Logger(service)
	}
	return slog.New(logHandler{rt: rt, service: label(service)})
}

func side(ctx context.Context) string {
	if scope := observe.From(ctx); scope != nil && scope.Side != "" {
		return scope.Side
	}
	return "app"
}

type operation struct{ trace.Span }

func (op operation) Error(err error) {
	if err != nil {
		op.SetStatus(codes.Error, "error")
	}
}
func (op operation) End() { op.Span.End() }

func (t instruments) Start(ctx context.Context, name string, attrs ...slog.Attr) (context.Context, telemetry.Span) {
	name = label(name)
	if name == "" {
		name = "application"
	}
	ctx, sp := t.rt.tracer.Start(ctx, name)
	if sp.IsRecording() {
		rpcRecording{sp}.Identify(observe.IdentityOf(ctx))
		sp.SetAttributes(attribute.String("seagull.service", t.service), attribute.String("seagull.side", side(ctx)))
		for k, v := range attributes(attrs) {
			sp.SetAttributes(attribute.String("app."+k, v))
		}
	}
	return ctx, operation{sp}
}

func (t instruments) Capture(ctx context.Context) telemetry.Origin {
	sc := trace.SpanContextFromContext(ctx)
	if t.rt.rate == 0 || !sc.IsValid() || !sc.IsSampled() {
		return nil
	}
	return func(destination context.Context) context.Context {
		return trace.ContextWithSpanContext(destination, sc)
	}
}

func (t instruments) Record(ctx context.Context, m telemetry.Measurement) {
	if label(m.Name) == "" || m.Duration < 0 {
		return
	}
	flow := t.service
	if flow == "" {
		flow = "app"
	}
	f := observe.Frame{Scope: &observe.Scope{Side: side(ctx), Totals: &t.rt.totals}, Transport: label(m.Transport), Flow: flow, Span: recording(trace.SpanFromContext(ctx))}
	f.Add(m.Name, time.Now().Add(-m.Duration), m.Duration, int(m.InputBytes), int(m.OutputBytes), 0)
}

const maxSeries = observe.MaxSeries

type countKey struct{ Service, Name string }
type counterValue struct {
	Service, Name string
	Value         int64
}
type counters struct {
	mu     sync.Mutex
	values map[countKey]int64
}

func (c *counters) add(key countKey, n int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.values == nil {
		c.values = make(map[countKey]int64)
	}
	if _, ok := c.values[key]; !ok && len(c.values) >= maxSeries {
		return
	}
	if n > 0 && c.values[key]+n >= 0 {
		c.values[key] += n
	}
}

func (c *counters) snapshot() []counterValue {
	c.mu.Lock()
	out := make([]counterValue, 0, len(c.values))
	for k, n := range c.values {
		out = append(out, counterValue{k.Service, k.Name, n})
	}
	c.mu.Unlock()
	slices.SortFunc(out, func(a, b counterValue) int {
		return cmp.Or(cmp.Compare(a.Service, b.Service), cmp.Compare(a.Name, b.Name))
	})
	return out
}

func (c *counters) reset() {
	c.mu.Lock()
	clear(c.values)
	c.mu.Unlock()
}

type appCounter struct {
	rt  *Runtime
	key countKey
}

func (t instruments) Counter(name string) telemetry.Counter {
	return appCounter{t.rt, countKey{t.service, label(name)}}
}

func (c appCounter) Add(ctx context.Context, n int64) {
	if n <= 0 || c.key.Name == "" {
		return
	}
	if e := c.rt.remote; e != nil {
		e.counter.Add(ctx, n, metric.WithAttributes(attribute.String("seagull.service", c.key.Service), attribute.String("seagull.counter", c.key.Name)))
		return
	}
	c.rt.counters.add(c.key, n)
}
