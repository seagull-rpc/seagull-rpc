package dev

import (
	"container/list"
	"context"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdk "go.opentelemetry.io/otel/sdk/trace"
)

// These are projections, not retained SDK spans. Never store an arbitrary
// attribute, status description, payload, tracestate, principal or HTTP header.
type step struct {
	Stage, Flow, Transport                               string
	OffsetNS, DurationNS, InputBytes, OutputBytes, Items int64
}
type link struct{ Trace, Span string }
type span struct {
	ID, Parent, Method, Kind, Side, Transport string
	Execution, LocalReason, Node, Event       string
	SessionID, UserID, Role, ErrorID, Service string
	Attributes                                map[string]string `json:",omitempty"`
	StartUS, DurationNS, Items                int64
	Error                                     bool
	Steps                                     []step
	Links                                     []link
}
type summary struct {
	ID, Method, Transport                  string
	SessionID, UserID, Role, ErrorID, Node string
	StartUS, DurationNS                    int64
	Spans, Callbacks, Errors, Related      int
}
type detail struct {
	Summary summary
	Spans   []span
	Related []link
}
type entry struct {
	detail
	ids    map[string]bool
	steps  int
	root   bool
	origin bool
}

// History bounds full traces, individual spans and events independently.
// Evict whole traces in insertion order so a partial late export cannot pin
// the remaining data indefinitely.
type history struct {
	mu                            sync.Mutex
	byID                          map[string]*list.Element
	order                         list.List
	tracesMax, spansMax, stepsMax int
	spans, steps                  int
	evicted, dropped              uint64
}

func newHistory(traces, spans, steps int) *history {
	return &history{byID: make(map[string]*list.Element), tracesMax: traces, spansMax: spans, stepsMax: steps}
}
func (h *history) get(id string) *entry {
	if el := h.byID[id]; el != nil {
		return el.Value.(*entry)
	}
	e := &entry{ids: make(map[string]bool)}
	e.Summary.ID = id
	h.byID[id] = h.order.PushBack(e)
	return e
}
func (h *history) add(id string, s span) {
	h.mu.Lock()
	defer h.mu.Unlock()
	e := h.get(id)
	if e.ids[s.ID] {
		return
	}
	if len(e.Spans) >= h.spansMax || e.steps+len(s.Steps) > h.stepsMax {
		h.dropped++
		return
	}
	e.ids[s.ID] = true
	e.Spans = append(e.Spans, s)
	e.steps += len(s.Steps)
	h.steps += len(s.Steps)
	h.spans++
	st := &e.Summary
	if s.Parent == "" || !e.root && (st.Spans == 0 || s.StartUS < st.StartUS) {
		st.StartUS, st.DurationNS, st.Method, st.Transport = s.StartUS, s.DurationNS, s.Method, s.Transport
		e.root = s.Parent == ""
	}
	// The first application server owns the identity. Client and worker
	// spans can arrive in any order, including after a callback.
	if s.SessionID != "" && (st.SessionID == "" || !e.origin && s.Kind == "server" && s.Side == "server") {
		st.SessionID, st.UserID, st.Role = s.SessionID, s.UserID, s.Role
		e.origin = s.Kind == "server" && s.Side == "server"
	}
	if s.ErrorID != "" && (st.ErrorID == "" || s.Kind == "server" && s.Side == "server") {
		st.ErrorID = s.ErrorID
	}
	if s.Node != "" {
		st.Node = s.Node
	}
	st.Spans++
	if s.Error {
		st.Errors++
	}
	if s.Kind == "client" && (s.Side == "server" || s.Side == "node") {
		st.Callbacks++
	}
	for _, ref := range s.Links {
		if ref.Trace == id {
			continue
		}
		other := h.get(ref.Trace)
		back := link{id, s.ID}
		if len(other.Related) < 1024 && !slices.Contains(other.Related, back) {
			other.Related = append(other.Related, back)
			other.Summary.Related++
		}
	}
	for h.order.Len() > h.tracesMax || h.spans > h.spansMax || h.steps > h.stepsMax {
		removed := h.order.Remove(h.order.Front()).(*entry)
		delete(h.byID, removed.Summary.ID)
		h.spans -= len(removed.Spans)
		h.steps -= removed.steps
		h.evicted++
	}
}

type index struct {
	Traces              []summary
	Evicted, Dropped    uint64
	MaxTraces, MaxSpans int
	Sample              float64
}

func (h *history) index() index {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := index{Traces: []summary{}, Evicted: h.evicted, Dropped: h.dropped, MaxTraces: h.tracesMax, MaxSpans: h.spansMax}
	for el := h.order.Back(); el != nil; el = el.Prev() {
		v := el.Value.(*entry).Summary
		if v.Spans > 0 {
			out.Traces = append(out.Traces, v)
		}
	}
	return out
}
func (h *history) detail(id string) (detail, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if el := h.byID[id]; el != nil {
		e := el.Value.(*entry)
		return detail{e.Summary, slices.Clone(e.Spans), slices.Clone(e.Related)}, true
	}
	return detail{}, false
}

// Accept only code identifiers and the known Seagull event schema from both
// SDK and OTLP. Even a remote exporter cannot supply arbitrary HTML or logs.
var identifier = regexp.MustCompile(`^[\pL\pN_][\pL\pN_.-]{0,119}$`)

func label(s string) string {
	if len(s) <= 192 && identifier.MatchString(s) {
		return s
	}
	return ""
}
func (s *span) attr(k, v string, n int64) {
	switch k {
	case "seagull.session.id":
		if correlation.MatchString(v) {
			s.SessionID = v
		}
	case "seagull.user.id":
		s.UserID = label(v)
	case "seagull.role":
		s.Role = label(v)
	case "seagull.service":
		s.Service = label(v)
	case "seagull.error.id":
		if correlation.MatchString(v) {
			s.ErrorID = v
		}
	case "seagull.side":
		s.Side = label(v)
	case "network.transport":
		s.Transport = label(v)
	case "seagull.execution":
		s.Execution = label(v)
	case "seagull.local_reason":
		s.LocalReason = label(v)
	case "seagull.node":
		s.Node = label(v)
	case "seagull.event":
		s.Event = label(v)
	case "seagull.items":
		s.Items = n
	default:
		if k, ok := strings.CutPrefix(k, "app."); ok {
			storeField(&s.Attributes, k, v)
		}
	}
}
func (s *step) attr(k, v string, n int64) {
	switch k {
	case "seagull.flow":
		s.Flow = label(v)
	case "network.transport":
		s.Transport = label(v)
	case "seagull.duration_ns":
		s.DurationNS = n
	case "seagull.input_bytes":
		s.InputBytes = n
	case "seagull.output_bytes":
		s.OutputBytes = n
	case "seagull.items":
		s.Items = n
	}
}
func sdkAttr(attributes []attribute.KeyValue, put func(string, string, int64)) {
	for _, a := range attributes {
		switch a.Value.Type() {
		case attribute.STRING:
			put(string(a.Key), a.Value.AsString(), 0)
		case attribute.INT64:
			put(string(a.Key), "", a.Value.AsInt64())
		}
	}
}
func (*history) OnStart(context.Context, sdk.ReadWriteSpan) {}
func (*history) ForceFlush(context.Context) error           { return nil }
func (*history) Shutdown(context.Context) error             { return nil }
func (h *history) OnEnd(s sdk.ReadOnlySpan) {
	if s.InstrumentationScope().Name != "seagull-rpc" {
		return
	}
	sc := s.SpanContext()
	v := span{ID: sc.SpanID().String(), Method: label(s.Name()), Kind: s.SpanKind().String(), StartUS: s.StartTime().UnixMicro(),
		DurationNS: int64(s.EndTime().Sub(s.StartTime())), Error: s.Status().Code == codes.Error}
	if s.Parent().IsValid() {
		v.Parent = s.Parent().SpanID().String()
	}
	sdkAttr(s.Attributes(), v.attr)
	for _, event := range s.Events() {
		step, ok := newStep(event.Name, event.Time.Sub(s.StartTime()))
		if !ok {
			continue
		}
		sdkAttr(event.Attributes, step.attr)
		v.Steps = append(v.Steps, step)
	}
	for _, l := range s.Links() {
		if l.SpanContext.IsValid() && len(v.Links) < 8 {
			v.Links = append(v.Links, link{l.SpanContext.TraceID().String(), l.SpanContext.SpanID().String()})
		}
	}
	h.add(sc.TraceID().String(), v)
}
func newStep(name string, offset time.Duration) (step, bool) {
	stage, ok := strings.CutPrefix(name, "seagull.")
	if !ok || label(stage) == "" {
		return step{}, false
	}
	return step{Stage: stage, OffsetNS: int64(offset)}, true
}
