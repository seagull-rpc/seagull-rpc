// Package telemetry defines the instrumentation available to RPC applications,
// channel drivers and background tasks. Implementations must be safe for
// simultaneous use. A provider never holds the identity of a current request.
package telemetry

import (
	"context"
	"log/slog"
	"time"
)

// Telemetry instruments one service. Pass the request context to retain the
// current trace, caller and session, including on a remote worker.
type Telemetry interface {
	// Start creates a child span. Pass the returned context to nested calls
	// and call [Span.End] when the operation finishes.
	Start(ctx context.Context, name string, attrs ...slog.Attr) (context.Context, Span)

	// Record adds a completed measurement to the current service's totals.
	Record(ctx context.Context, measurement Measurement)

	// Counter returns a counter scoped to the service. Use a stable name
	// shared by all requests measuring the same event.
	Counter(name string) Counter

	// Capture returns a parent for delayed work, or nil if the current trace
	// is not sampled. An implementation must not retain the request context.
	Capture(context.Context) Origin
}

// Origin attaches just the sampled parent to the destination's context.
// The destination owns cancellation, deadlines and the authenticated user.
type Origin func(context.Context) context.Context

// Measurement describes one completed operation. Name and Transport should be
// bounded sets of labels. Never put an identity or request body in a label.
type Measurement struct {
	Name                    string
	Transport               string
	Duration                time.Duration
	InputBytes, OutputBytes int64
}

// Span represents a running operation. End it once, even on failure.
type Span interface {
	Error(error)
	End()
}

// Counter accumulates a named measurement. Use [Telemetry.Counter] to
// look up a counter and pass the operation's context to Add.
type Counter interface {
	Add(context.Context, int64)
}

// Logger is the contextual part of log/slog.Logger. It accepts structured
// attributes and alternating key/value arguments.
type Logger interface {
	DebugContext(context.Context, string, ...any)
	InfoContext(context.Context, string, ...any)
	WarnContext(context.Context, string, ...any)
	ErrorContext(context.Context, string, ...any)
}

// Provider creates named instruments. Applications can supply their own
// implementation without importing an OpenTelemetry package.
type Provider interface {
	Telemetry(service string) Telemetry
	Logger(service string) Logger
}

// Propagator is an optional extension of Provider. It carries the W3C
// traceparent and tracestate across RPC hops. Extract must ignore invalid
// values. Neither field conveys a session, an identity or an access grant.
type Propagator interface {
	Inject(ctx context.Context) (parent, state string)
	Extract(ctx context.Context, parent, state string) context.Context
}

type providerKey struct{}

// WithProvider installs a provider for the application lifetime. A nil provider
// explicitly disables instrumentation, including any inherited provider.
func WithProvider(ctx context.Context, p Provider) context.Context {
	if p == nil {
		p = disabled{}
	}
	return context.WithValue(ctx, providerKey{}, p)
}

// FromContext returns the provider installed by [WithProvider]. If ctx has
// no provider, the returned provider discards all measurements and logs.
func FromContext(ctx context.Context) Provider {
	if ctx != nil {
		if p, ok := ctx.Value(providerKey{}).(Provider); ok {
			return p
		}
	}
	return disabled{}
}

type disabled struct{}

var discard = slog.New(slog.DiscardHandler)

func (disabled) Telemetry(string) Telemetry { return disabled{} }
func (disabled) Logger(string) Logger       { return discard }
func (disabled) Start(ctx context.Context, _ string, _ ...slog.Attr) (context.Context, Span) {
	return ctx, disabled{}
}
func (disabled) Record(context.Context, Measurement) {}
func (disabled) Counter(string) Counter              { return disabled{} }
func (disabled) Add(context.Context, int64)          {}
func (disabled) Capture(context.Context) Origin      { return nil }
func (disabled) Error(error)                         {}
func (disabled) End()                                {}

// Enabled reports whether a provider is installed. Use it to avoid preparing
// expensive attributes on the disabled path.
func Enabled(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	p, _ := ctx.Value(providerKey{}).(Provider)
	_, off := p.(disabled)
	return p != nil && !off
}
