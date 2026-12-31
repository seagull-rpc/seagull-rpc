package observe

import (
	"context"

	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// Identity is an immutable snapshot of a request's authenticated origin.
// It is never derived from client-supplied tracing headers or attributes.
type Identity struct {
	Session, User, Role, Method, Node, Transport, ErrorID string
}

type identityKey struct{}

func IdentityOf(ctx context.Context) Identity {
	if ctx == nil {
		return Identity{}
	}
	i, _ := ctx.Value(identityKey{}).(Identity)
	return i
}

func Identify(ctx context.Context, i Identity) context.Context {
	return context.WithValue(ctx, identityKey{}, i)
}

// Rebind is used after a worker resolves a delegated caller.
func Rebind(ctx context.Context, id Identity) context.Context {
	if span := current(ctx); span != nil {
		span.Identify(id)
	}
	return Identify(ctx, id)
}

// Inherit preserves application context values when an authorizer provides a
// new context for the accepted connection.
func Inherit(ctx, owner context.Context) context.Context {
	if !telemetry.Enabled(owner) {
		return ctx
	}
	if inventory := inspect.From(owner); inventory != nil {
		ctx = inspect.With(ctx, inventory)
	}
	if scope := From(owner); scope != nil {
		ctx = With(ctx, scope)
	}
	ctx = telemetry.WithProvider(ctx, telemetry.FromContext(owner))
	return ctx
}
