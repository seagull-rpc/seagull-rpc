package transport

import (
	"context"

	"github.com/v-grabko1999/seagull-rpc/channel"
)

type principalKey struct{}

// WithPrincipal carries an HTTP-upgrade identity into the transport
// acceptor. Seagull independently authorizes bootstrap credentials and
// compares the identities before accepting the logical session.
func WithPrincipal(ctx context.Context, account channel.Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, account)
}

// PrincipalFromContext returns the principal supplied by [WithPrincipal].
// It reports false if the context has no principal with a nonempty ID.
func PrincipalFromContext(ctx context.Context) (channel.Principal, bool) {
	value, ok := ctx.Value(principalKey{}).(channel.Principal)
	return value, ok && value.ID != ""
}
