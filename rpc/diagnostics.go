package rpc

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strconv"

	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

type callPhase string

const (
	phasePermission callPhase = "permission"
	phaseLookup     callPhase = "lookup"
	phaseUnmarshal  callPhase = "unmarshal"
	phaseInvoke     callPhase = "invoke"
	phasePanic      callPhase = "panic"
	phaseSend       callPhase = "send"
	phaseResponse   callPhase = "response"
	phaseTransport  callPhase = "transport"
	phaseResult     callPhase = "result"
)

// ErrorID returns the log reference for a local or remote RPC error. An error
// produced without a reporting provider has no reference.
func ErrorID(err error) string {
	var local *reportedError
	if errors.As(err, &local) {
		return local.id
	}
	var remote *Error
	if errors.As(err, &remote) && remote != nil && validErrorID(remote.ErrorID) {
		return remote.ErrorID
	}
	return ""
}

// Keep the original transport or codec error for errors.Is and errors.As.
// It is not a remote application error and its text must stay local.
type reportedError struct {
	cause error
	id    string
}

func (e *reportedError) Error() string { return e.cause.Error() }
func (e *reportedError) Unwrap() error { return e.cause }

// requestContext captures the verified principal at admission. Do not attach
// the remote address, application state or the request payload to telemetry.
func (e *Endpoint) requestContext(ctx context.Context, meta EndpointMeta, m *Message, role Role) context.Context {
	if e.scope == nil && !telemetry.Enabled(e.lifetime) {
		return ctx
	}
	ctx = observe.Inherit(ctx, e.lifetime)
	id := observe.IdentityOf(ctx)
	id.Session, id.User, id.Role, id.Method = meta.ID, meta.PrincipalID, string(role), m.Func
	if m.Timing != nil {
		id.Transport = m.Timing.Transport
	}
	return observe.Identify(ctx, id)
}

// reportFailure labels each failed hop. A forwarded failure already has a log
// at its origin and carries the same reference back to the caller.
func reportFailure(ctx context.Context, phase callPhase, err *Error) {
	if !telemetry.Enabled(ctx) || err == nil {
		return
	}
	fresh := !validErrorID(err.ErrorID)
	if fresh {
		var id [16]byte
		rand.Read(id[:])
		err.ErrorID = hex.EncodeToString(id[:])
	}
	identity := observe.IdentityOf(ctx)
	identity.ErrorID = err.ErrorID
	ctx = observe.Rebind(ctx, identity)
	if !fresh {
		return
	}
	// Arbitrary application errors, panic values and request arguments can
	// contain secrets. Developers can emit additional explicit safe fields.
	logger := telemetry.FromContext(ctx).Logger("rpc")
	logger.ErrorContext(ctx, "RPC error", "error_id", err.ErrorID, "method", identity.Method,
		"phase", string(phase), "code", strconv.Itoa(err.Code))
}

func validErrorID(id string) bool {
	if len(id) != 32 {
		return false
	}
	for _, b := range []byte(id) {
		if !(b >= '0' && b <= '9' || b >= 'a' && b <= 'f') {
			return false
		}
	}
	return true
}

func (e *Endpoint) localFailure(p pendingCall, phase callPhase, err error) error {
	if err == nil || !telemetry.Enabled(e.lifetime) || isControlFunction(p.call.ServiceMethod) {
		return err
	}
	failure := &Error{ErrorID: ErrorID(err)}
	e.outgoingFailure(p, phase, failure)
	return &reportedError{cause: err, id: failure.ErrorID}
}

// The first instrumented hop logs a failure. Other hops retain its reference.
func (e *Endpoint) outgoingFailure(p pendingCall, phase callPhase, failure *Error) {
	method := p.call.ServiceMethod
	if !telemetry.Enabled(e.lifetime) || isControlFunction(method) {
		return
	}
	ctx := e.lifetime
	if p.flight != nil {
		ctx = p.flight.Context(ctx)
	} else {
		caller, role, _ := e.admission()
		ctx = observe.Identify(ctx, observe.Identity{
			Session: caller.ID, User: caller.PrincipalID, Role: string(role), Method: method,
		})
	}
	reportFailure(ctx, phase, failure)
}
