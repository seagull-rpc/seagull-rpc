package rpc

import (
	"context"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/observe"
)

func startClientSpan(ctx context.Context, method string) (context.Context, *observe.Span) {
	return observe.StartClient(ctx, method, isControlFunction(method))
}

func injectRPCTrace(ctx context.Context, msg *Message) {
	if parent, state, ok := observe.Inject(ctx); ok {
		msg.TraceParent, msg.TraceState = parent, state
	}
}

func startRPCSpan(ctx context.Context, msg *Message) (context.Context, *observe.Span) {
	return observe.StartServer(ctx, msg.Func, msg.TraceParent, msg.TraceState, msg.Timing)
}

func markRPCError(span *observe.Span, phase callPhase) { span.Fail(string(phase)) }

func admit[Q any](r Request, method string, q *Q, check func(Request, *Q) error) error {
	ctx, span := observe.StartAdmission(r.Context, method)
	if span == nil {
		return check(r, q)
	}
	defer span.End()
	r.Context = ctx
	err := check(r, q)
	if err != nil {
		markRPCError(span, phasePermission)
	}
	return err
}

func (e *Endpoint) outgoingContext(ctx context.Context, method string) context.Context {
	ctx = observe.Inherit(ctx, e.lifetime)
	subject := observe.IdentityOf(ctx)
	// A callback belongs to its recipient even when its parent was an RPC
	// initiated by another session. Keep delegated callers on worker hops.
	if subject.Session == "" || e.scope.Side == observe.Server {
		m, role, _ := e.admission()
		subject.Session, subject.User, subject.Role = m.ID, m.PrincipalID, string(role)
	}
	subject.Method = method
	return observe.Identify(ctx, subject)
}

func (e *Endpoint) outgoing(ctx context.Context, method string, args any) (context.Context, *observe.Flight) {
	start := time.Now()
	ctx = e.outgoingContext(ctx, method)
	items := 1
	if b, ok := args.(BatchRequest); ok {
		items = len(b.Calls)
	}
	return observe.StartOutgoing(ctx, e.scope, method, start, items)
}

func (e *Endpoint) receive(msg *Message) {
	if e.scope != nil && msg.Timing == nil {
		msg.Timing = &observe.Frame{Scope: e.scope, First: time.Now()}
	}
}

func (e *Endpoint) traceRejection(msg *Message, phase callPhase) func() {
	ctx := msg.Context
	if ctx == nil {
		ctx = e.lifetime
	}
	// Never retain an unrestricted method name supplied by an untrusted peer.
	if phase == phaseLookup {
		msg.Func = "rpc.unknown"
	} else {
		msg.Func = "rpc.denied"
	}
	a := e.capture(msg)
	ctx, span := startRPCSpan(e.requestContext(ctx, a.caller, msg, a.role), msg)
	msg.Context = ctx
	markRPCError(span, phase)
	return func() { finishServer(msg); span.End() }
}

func finishServer(msg *Message) {
	if f := msg.Timing; f != nil {
		f.Flow = observe.Request
		f.End("rpc", f.First, 0, 0)
	}
}
