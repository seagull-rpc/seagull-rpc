package observe

import (
	"context"
	"time"

	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// Tracer connects the richer RPC observations to a runtime. The optional
// public Provider API remains sufficient for individual spans and counters.
type Tracer interface {
	telemetry.Propagator
	Start(context.Context, Operation) (context.Context, Recording)
	Current(context.Context) Recording
	Capture(context.Context) telemetry.Origin
}

// Operation describes one RPC or admission check. The first event in a
// delivery is the parent. Additional producers are links, never ancestors.
type Operation struct {
	Method, Kind, Side string
	Started            time.Time
	Items              int
	Event              string
	Links              []telemetry.Origin
}

// Recording belongs to one call. A nil recording means there is no active
// span. An unsampled parent can still be propagated to the next hop.
type Recording interface {
	Attach(context.Context) context.Context
	Identify(Identity)
	Execution(kind, detail string)
	Transport(string)
	Measure(Step)
	Fail(phase string)
	End()
}

type Step struct {
	telemetry.Measurement
	Start time.Time
	Flow  string
	Items int
}
