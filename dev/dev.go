// Package dev attaches OpenTelemetry and a local RPC inspector to a Seagull
// application. Pass the returned Context to the server, including nodehost.
// No global OTel provider, application routes or logging policy are changed.
package dev

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"sync"
	"time"

	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// Stage summarizes measurements for one operation in the current window.
// [Runtime.ResetMetrics] starts a new window.
type Stage = observe.Stage

type options struct {
	rate       float64
	processors []sdk.SpanProcessor
}

// Option configures a telemetry runtime. See [Sample] and [Process].
type Option func(*options)

// Sample sets the fraction of new root traces to keep. A zero rate stops
// tracing, including incoming parents. Logs and measurements stay enabled.
func Sample(rate float64) Option { return func(o *options) { o.rate = rate } }

// Process also forwards local SDK spans to an application-supplied processor.
// Its Shutdown is called on Close, including for a BatchSpanProcessor.
func Process(p sdk.SpanProcessor) Option {
	return func(o *options) { o.processors = append(o.processors, p) }
}

// Runtime belongs to one application lifetime. A process can host independent
// inspectors, for example when testing a gateway and its workers together.
type Runtime struct {
	ctx       context.Context
	cancel    context.CancelFunc
	provider  *sdk.TracerProvider
	tracer    trace.Tracer
	totals    observe.Totals
	store     *history
	inventory *inspect.Inventory
	remote    *exporters
	logs      logHistory
	counters  counters
	adminMu   sync.Mutex
	server    *http.Server
	served    chan struct{}
	address   string
	once      sync.Once
	closed    error
	rate      float64
}

// Local enables bounded in-process telemetry. It does not open a port.
func Local(ctx context.Context, opts ...Option) (*Runtime, error) {
	rt, err := start(ctx, newHistory(256, 8192, 65536), opts...)
	if err != nil {
		return nil, err
	}
	rt.watch()
	return rt, nil
}

// Start is shorthand for Local followed by StartAdmin. Port zero lets the OS
// choose an available loopback port. A bind failure is returned synchronously.
func Start(ctx context.Context, port int, opts ...Option) (*Runtime, error) {
	rt, err := Local(ctx, opts...)
	if err != nil {
		return nil, err
	}
	if err := rt.StartAdmin(port); err != nil {
		return nil, errors.Join(err, rt.Close())
	}
	return rt, nil
}

func start(parent context.Context, h *history, opts ...Option) (*Runtime, error) {
	if err := parent.Err(); err != nil {
		return nil, err
	}
	o := options{rate: 1}
	for _, option := range opts {
		option(&o)
	}
	if o.rate < 0 || o.rate > 1 || math.IsNaN(o.rate) {
		return nil, errors.New("trace sampling fraction must be between 0 and 1")
	}
	rt := &Runtime{store: h, rate: o.rate}
	sdkOpts := []sdk.TracerProviderOption{sdk.WithSampler(sdk.ParentBased(sdk.TraceIDRatioBased(o.rate)))}
	if h != nil {
		rt.inventory = inspect.New()
		parent = inspect.With(parent, rt.inventory)
		sdkOpts = append(sdkOpts, sdk.WithSpanProcessor(h))
	}
	for _, p := range o.processors {
		sdkOpts = append(sdkOpts, sdk.WithSpanProcessor(p))
	}
	rt.provider = sdk.NewTracerProvider(sdkOpts...)
	scope := &observe.Scope{Totals: &rt.totals}
	if o.rate == 0 {
		rt.tracer = noop.NewTracerProvider().Tracer("seagull-rpc")
		parent = trace.ContextWithSpanContext(parent, trace.SpanContext{})
	} else {
		rt.tracer = rt.provider.Tracer("seagull-rpc")
		scope.Tracer = rpcTracer{rt.tracer}
	}
	rt.ctx, rt.cancel = context.WithCancel(observe.With(telemetry.WithProvider(parent, rt), scope))
	return rt, nil
}
func (rt *Runtime) watch() { go func() { <-rt.ctx.Done(); _ = rt.Close() }() }

// Context returns the application context carrying the runtime's provider.
// Pass it to the RPC server and workers to include them in the same trace.
func (rt *Runtime) Context() context.Context { return rt.ctx }

// URL returns an empty string while the administration server is stopped.
func (rt *Runtime) URL() string {
	rt.adminMu.Lock()
	defer rt.adminMu.Unlock()
	if rt.address == "" {
		return ""
	}
	return "http://" + rt.address
}

// Listener counts TCP writes below TLS on the application's own listener.
// Use srv.Serve or srv.ServeTLS with this listener.
func (rt *Runtime) Listener(ln net.Listener) net.Listener {
	if rt.provider == nil {
		return ln
	}
	return observe.Listener{Listener: ln}
}

// Metrics returns a snapshot of the stage totals since startup or the
// most recent call to [Runtime.ResetMetrics].
func (rt *Runtime) Metrics() []Stage { return rt.totals.Snapshot() }

// ResetMetrics starts a fresh measurement window. In-flight work is counted
// as each stage completes. Stop warm-up traffic before calling it.
func (rt *Runtime) ResetMetrics() {
	rt.totals.Reset()
	rt.counters.reset()
}

// Close cancels the runtime context, stops the administration server,
// and shuts down the telemetry providers. Repeated calls return the
// result of the first call.
func (rt *Runtime) Close() error {
	rt.once.Do(func() {
		if rt.cancel == nil {
			return
		}
		rt.cancel()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		rt.closed = errors.Join(rt.StopAdmin(ctx), rt.provider.Shutdown(ctx))
		if rt.remote != nil {
			rt.closed = errors.Join(rt.closed, rt.remote.shutdown(ctx))
		}
	})
	return rt.closed
}

// Flags integrates with the application's existing FlagSet.
type Flags struct {
	Enabled   bool
	Port      int
	Sample    float64
	Telemetry string
	Endpoint  string
}

// Bind registers the developer panel and telemetry flags on fs.
// Parse fs before calling [Flags.Start] on the returned flags.
func Bind(fs *flag.FlagSet) *Flags {
	f := &Flags{}
	fs.BoolVar(&f.Enabled, "dev", false, "Enable local telemetry and the Seagull admin panel")
	fs.IntVar(&f.Port, "dev-port", 6060, "Panel port on 127.0.0.1, or 0 to choose a free port")
	fs.Float64Var(&f.Sample, "dev-sample", 1, "Fraction of new traces to sample, from 0 to 1. Set to 0 to disable trace sampling")
	fs.StringVar(&f.Telemetry, "telemetry", "", "Seagull telemetry mode (off, local, or otlp)")
	fs.StringVar(&f.Endpoint, "otlp-endpoint", "", "OTLP receiver base URL (HTTP or HTTPS)")
	return f
}

// Start is off by default. -dev selects local collection with the panel.
// -telemetry=local collects data before an application calls StartAdmin.
func (f *Flags) Start(ctx context.Context) (*Runtime, error) {
	mode := f.Telemetry
	if mode == "" {
		mode = "off"
		if f.Enabled {
			mode = "local"
		}
	}
	if f.Enabled && mode != "local" {
		return nil, errors.New("-dev requires local telemetry")
	}
	if mode != "otlp" && f.Endpoint != "" {
		return nil, errors.New("-otlp-endpoint requires -telemetry=otlp")
	}
	switch mode {
	case "off":
		return &Runtime{ctx: ctx}, nil
	case "local":
		if !f.Enabled {
			return Local(ctx, Sample(f.Sample))
		}
		rt, err := Start(ctx, f.Port, Sample(f.Sample))
		if err == nil {
			log.Printf("Seagull · admin panel · %s", rt.URL())
		}
		return rt, err
	case "otlp":
		return Export(ctx, f.Endpoint, Sample(f.Sample))
	default:
		return nil, fmt.Errorf("unknown telemetry mode %q", mode)
	}
}
