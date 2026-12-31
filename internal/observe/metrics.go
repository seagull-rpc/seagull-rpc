// Package observe correlates RPC calls and channel measurements. It has no
// dependency on a listener, an exporter or the OTel SDK.
package observe

import (
	"cmp"
	"context"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

const (
	Server   = "server"
	Gateway  = "gateway.node"
	Worker   = "node"
	Client   = "client"
	Request  = "request"
	Reply    = "reply"
	Outgoing = "outgoing"
	Incoming = "incoming"
)

// Scope is immutable and shared by every channel of a logical session.
type Scope struct {
	rpc, channel telemetry.Telemetry
	Tracer       Tracer
	propagator   telemetry.Propagator
	Totals       *Totals
	Side         string
}
type key struct{}

func With(ctx context.Context, s *Scope) context.Context {
	if s == nil {
		return ctx
	}
	return context.WithValue(ctx, key{}, s)
}
func From(ctx context.Context) *Scope {
	if ctx == nil {
		return nil
	}
	s, _ := ctx.Value(key{}).(*Scope)
	if s != nil && !telemetry.Enabled(ctx) {
		return nil
	}
	return s
}

// Native marks instruments already recorded by the scope's tracer and totals.
// A provider can delegate individual components without recording them twice.
type Native struct{}

func (Native) recordedByScope() {}

func external(t telemetry.Telemetry) telemetry.Telemetry {
	if _, native := t.(interface{ recordedByScope() }); native {
		return nil
	}
	return t
}

func Side(ctx context.Context, side string) context.Context {
	current := From(ctx)
	if current == nil && !telemetry.Enabled(ctx) {
		return ctx
	}
	var s Scope
	if current != nil {
		s = *current
	}
	s.Side = side
	if telemetry.Enabled(ctx) {
		p := telemetry.FromContext(ctx)
		s.propagator, _ = p.(telemetry.Propagator)
		s.rpc = external(p.Telemetry("rpc"))
		s.channel = external(p.Telemetry("channel"))
	}
	return With(ctx, &s)
}

type group struct{ Side, Transport, Flow, Stage string }
type counter struct {
	count, ns, input, output, items, max atomic.Uint64
	bins                                 [40]atomic.Uint64
}

// Stage uses nanoseconds. P95UpperNS is a histogram bucket upper bound,
// not a percentile calculated from rounded means.
type Stage struct {
	Side, Transport, Flow, Stage                                      string
	Count, TotalNS, MaxNS, P95UpperNS, InputBytes, OutputBytes, Items uint64
}

// Totals either accumulates local stages or forwards each measurement.
// Export is optional and must be configured before the first frame.
type Totals struct {
	counts sync.Map
	mu     sync.Mutex
	series int
	Export func(side, transport, flow, name string, d time.Duration, input, output, items int)
}

const MaxSeries = 1024

func (t *Totals) load(g group) *counter {
	if v, ok := t.counts.Load(g); ok {
		return v.(*counter)
	}
	// Slow path only on discovering a new stage. Limit lifetime cardinality.
	t.mu.Lock()
	defer t.mu.Unlock()
	if v, ok := t.counts.Load(g); ok {
		return v.(*counter)
	}
	if t.series >= MaxSeries {
		return nil
	}
	c := new(counter)
	t.series++
	t.counts.Store(g, c)
	return c
}

func (t *Totals) Measure(side, transport, flow, name string, d time.Duration, input, output int) {
	t.add(group{side, transport, flow, name}, d, input, output, 0)
}

// Merge combines a validated delta histogram or one of its byte counters.
func (t *Totals) Merge(s Stage, bins []uint64) {
	c := t.load(group{s.Side, s.Transport, s.Flow, s.Stage})
	if c == nil {
		return
	}
	c.ns.Add(s.TotalNS)
	c.input.Add(s.InputBytes)
	c.output.Add(s.OutputBytes)
	c.items.Add(s.Items)
	for prev := c.max.Load(); s.MaxNS > prev && !c.max.CompareAndSwap(prev, s.MaxNS); prev = c.max.Load() {
	}
	for i, n := range bins[:min(len(bins), len(c.bins))] {
		c.bins[i].Add(n)
	}
	c.count.Add(s.Count)
}

func (t *Totals) add(g group, d time.Duration, input, output, items int) {
	if t == nil || d < 0 {
		return
	}
	if t.Export != nil {
		t.Export(g.Side, g.Transport, g.Flow, g.Stage, d, input, output, items)
		return
	}
	c := t.load(g)
	if c == nil {
		return
	}
	n := uint64(d)
	c.ns.Add(n)
	if input > 0 {
		c.input.Add(uint64(input))
	}
	if output > 0 {
		c.output.Add(uint64(output))
	}
	if items > 0 {
		c.items.Add(uint64(items))
	}
	for prev := c.max.Load(); n > prev && !c.max.CompareAndSwap(prev, n); prev = c.max.Load() {
	}
	c.bins[min(bits.Len64(n), len(c.bins)-1)].Add(1)
	c.count.Add(1)
}

func (t *Totals) Reset() {
	t.mu.Lock()
	t.counts.Clear()
	t.series = 0
	t.mu.Unlock()
}
func (t *Totals) Snapshot() []Stage {
	rows := []Stage{}
	t.counts.Range(func(k, v any) bool {
		g, c := k.(group), v.(*counter)
		n := c.count.Load()
		if n == 0 {
			return true
		}
		left := (n*95 + 99) / 100
		upper := c.max.Load()
		for i := range c.bins {
			value := c.bins[i].Load()
			if left <= value {
				if i < len(c.bins)-1 {
					upper = min(upper, 1<<i-1)
				}
				break
			}
			left -= value
		}
		rows = append(rows, Stage{g.Side, g.Transport, g.Flow, g.Stage, n, c.ns.Load(), c.max.Load(), upper, c.input.Load(), c.output.Load(), c.items.Load()})
		return true
	})
	slices.SortFunc(rows, func(a, b Stage) int {
		return cmp.Or(cmp.Compare(a.Side, b.Side), cmp.Compare(a.Transport, b.Transport), cmp.Compare(a.Flow, b.Flow), cmp.Compare(a.Stage, b.Stage))
	})
	return rows
}
