package observe

import (
	"context"
	"strings"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

type traceParentKey struct{}

// This provider has no dependency on an OpenTelemetry implementation.
type propagatingProvider struct {
	telemetry.Provider
	state string
}

func (p propagatingProvider) Inject(ctx context.Context) (string, string) {
	parent, _ := ctx.Value(traceParentKey{}).(string)
	return parent, p.state
}

func (p propagatingProvider) Extract(ctx context.Context, parent, state string) context.Context {
	if state != p.state {
		return ctx
	}
	return context.WithValue(ctx, traceParentKey{}, parent)
}

func TestCustomTracePropagation(t *testing.T) {
	const parent = "00-0123456789abcdef0123456789abcdef-1234567890abcdef-01"
	provider := propagatingProvider{Provider: telemetry.FromContext(context.Background()), state: "vendor=abc"}
	ctx := telemetry.WithProvider(t.Context(), provider)
	src := Side(context.WithValue(ctx, traceParentKey{}, parent), Client)
	header, state, ok := Inject(src)
	if !ok || header != parent || state != provider.state {
		t.Fatal("missing custom client propagation")
	}
	dst := Inherit(t.Context(), Side(ctx, Server))
	in, span := StartServer(dst, "Notes.Save", header, state, nil)
	span.End()
	if in.Value(traceParentKey{}) != parent || From(in).Side != Server {
		t.Fatal("server did not inherit the incoming trace")
	}
	if _, _, ok := Inject(telemetry.WithProvider(in, nil)); ok {
		t.Fatal("disabled provider leaked a trace")
	}
	for _, inbound := range []bool{false, true} {
		big := strings.Repeat("a", maxTraceField+1)
		if inbound {
			bad, op := StartServer(dst, "Notes.Save", big, state, nil)
			op.End()
			if bad.Value(traceParentKey{}) != nil {
				t.Fatal("oversize header reached the provider")
			}
		} else if _, _, ok := Inject(context.WithValue(src, traceParentKey{}, big)); ok {
			t.Fatal("oversize trace header was sent")
		}
	}
}
