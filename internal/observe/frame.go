package observe

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// Frame never crosses the wire. On ingress the envelope is still encrypted,
// so attach the first three measurements once the RPC can be identified.
type Frame struct {
	Scope           *Scope
	Transport, Flow string
	First           time.Time
	Span            Recording
	Flight          *Flight
	recording       context.Context
	early           [3]measurement
	pending         int
}

type measurement struct {
	name                 string
	start                time.Time
	duration             time.Duration
	input, output, items int
}

func (f *Frame) Start() time.Time {
	if f == nil {
		return time.Time{}
	}
	return time.Now()
}
func (f *Frame) End(stage string, start time.Time, input, output int) {
	if f == nil {
		return
	}
	f.Add(stage, start, time.Since(start), input, output, 0)
}

func (f *Frame) Add(name string, start time.Time, d time.Duration, in, out, items int) {
	if f == nil || d < 0 {
		return
	}
	if f.Flow == "" {
		if f.pending < len(f.early) {
			f.early[f.pending] = measurement{name, start, d, in, out, items}
			f.pending++
		}
		return
	}
	f.Scope.Totals.add(group{f.Scope.Side, f.Transport, f.Flow, name}, d, in, out, items)
	if f.Span == nil && f.recording == nil {
		return
	}
	m := telemetry.Measurement{
		Name: name, Transport: f.Transport, Duration: d,
		InputBytes: int64(in), OutputBytes: int64(out),
	}
	if f.recording != nil && f.Scope.channel != nil {
		f.Scope.channel.Record(f.recording, m)
	}
	if f.Span != nil {
		f.Span.Measure(Step{Measurement: m, Start: start, Flow: f.Flow, Items: items})
	}
}

func (f *Frame) attach(call *Span, flow string) {
	if f == nil {
		return
	}
	span := call.span
	f.Span, f.Flow, f.recording = span, flow, call.recording
	if span != nil {
		span.Transport(f.Transport)
	}
	var last time.Time
	for i := 0; i < f.pending; i++ {
		m := f.early[i]
		f.Add(m.name, m.start, m.duration, m.input, m.output, m.items)
		last = m.start.Add(m.duration)
	}
	f.pending = 0
	if !last.IsZero() {
		f.End("dispatch.wait", last, 0, 0)
	}
}

// Stream links the frames of an exclusive duplex lane to its owning call.
// Each read and write has its own timing, including simultaneous transfers.
type Stream struct {
	scope         *Scope
	span          *Span
	send, receive string
}

func ClientStream(ctx context.Context, span *Span) *Stream {
	if scope := From(ctx); scope != nil && span != nil {
		return &Stream{scope: scope, span: span, send: Outgoing, receive: Incoming}
	}
	return nil
}

func ServerStream(ctx context.Context, span *Span) *Stream {
	if scope := From(ctx); scope != nil && span != nil {
		return &Stream{scope: scope, span: span, send: Reply, receive: Request}
	}
	return nil
}

func (s *Stream) Write() *Frame {
	if s == nil {
		return nil
	}
	return &Frame{Scope: s.scope, Span: s.span.span, recording: s.span.recording, Flow: s.send, First: time.Now()}
}

func (s *Stream) Read(f *Frame) {
	if s != nil && f != nil {
		f.attach(s.span, s.receive)
	}
}

// Flight lives until both the writer and the terminal response (or failure)
// have finished. The reader can win that race even on a real TCP socket.
type Flight struct {
	Started   time.Time
	call      *Span
	scope     *Scope
	identity  Identity
	offset    atomic.Int64
	transport atomic.Pointer[string]
	done      atomic.Int32
	items     int
}

// Context attaches the outgoing identity to an error on the receiving side.
func (c *Flight) Context(owner context.Context) context.Context {
	id := c.identity
	if t := c.transport.Load(); t != nil {
		id.Transport = *t
	}
	if c.call.span != nil {
		owner = c.call.span.Attach(owner)
	}
	if c.call.recording != nil {
		owner = AdoptSpan(owner, c.call.recording)
	}
	return Identify(owner, id)
}

func (c *Flight) Out() *Frame {
	return &Frame{Scope: c.scope, Span: c.call.span, recording: c.call.recording, Flow: Outgoing, First: c.Started, Flight: c}
}
func (f *Frame) BeginWrite() time.Time {
	if f == nil {
		return time.Time{}
	}
	if f.Flight != nil {
		t := f.Transport
		f.Flight.transport.Store(&t)
		if f.Span != nil {
			f.Span.Transport(t)
		}
	}
	now := time.Now()
	if f.Flight != nil {
		f.Flight.offset.Store(int64(now.Sub(f.First)) + 1)
	}
	return now
}
func (c *Flight) Received(f *Frame) {
	if c == nil || f == nil {
		return
	}
	f.attach(c.call, Incoming)
	if n := c.offset.Load(); n != 0 && !f.First.IsZero() {
		start := c.Started.Add(time.Duration(n - 1))
		f.Add("exchange", start, f.First.Sub(start), 0, 0, c.items)
	}
}
func (c *Flight) Written() {
	if c != nil {
		c.end()
	}
}
func (c *Flight) Finish(err error) {
	if c == nil {
		return
	}
	var transport string
	if t := c.transport.Load(); t != nil {
		transport = *t
	}
	if err != nil {
		c.call.Fail("call")
	}
	f := Frame{Scope: c.scope, Transport: transport, Flow: Outgoing, Span: c.call.span, recording: c.call.recording}
	f.Add("rpc", c.Started, time.Since(c.Started), 0, 0, c.items)
	c.end()
}
func (c *Flight) end() {
	if c.done.Add(1) == 2 {
		c.call.End()
	}
}
