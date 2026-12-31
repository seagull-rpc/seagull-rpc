package cluster

import (
	"context"
	"errors"
	"reflect"
	"slices"

	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type dependency[Q any] struct {
	Token string
	Args  Q
}

// BindDependency is used only on the node registry. Handlers see the original
// request; a node cannot choose the owner of the operation.
func BindDependency[Q, A any](g *Gateway, reg *rpc.Registry, service, method string, fn func(rpc.Request, *Q, *A) error) {
	BindDependencyFor(g, reg, []string{service}, method, fn)
}

// BindDependencyFor permits only these immediate callers. The gateway derives
// the current service and caller from the live reservation, never from Args.
func BindDependencyFor[Q, A any](g *Gateway, reg *rpc.Registry, services []string, method string, fn func(rpc.Request, *Q, *A) error) {
	services = slices.Clone(services)
	if len(services) == 0 || fn == nil || g == nil || reg == nil || reg == g.public {
		panic("cluster: invalid private binding " + method)
	}
	for _, service := range services {
		if g.catalog[service].hash == "" {
			panic("cluster: unregistered dependency consumer " + service)
		}
	}
	rpc.Bind(reg, method, func(r rpc.Request, in *dependency[Q], out *A) error {
		p, ok := g.lookup(r, in.Token)
		if !ok || !slices.Contains(services, p.service) {
			return errors.New("cluster: dependency denied")
		}
		original := p.request.UnaryChild()
		// Keep server-only values and ownership, but respect either cancellation
		// and the shorter budget of a nested call made by the worker.
		var cancel context.CancelFunc
		if deadline, ok := r.Deadline(); ok {
			original.Context, cancel = context.WithDeadline(original.Context, deadline)
		} else {
			original.Context, cancel = context.WithCancel(original.Context)
		}
		defer cancel()
		stop := context.AfterFunc(r.Context, cancel)
		defer stop()
		if err := r.Err(); err != nil {
			return err
		}
		original.Context = observe.AdoptSpan(original.Context, r.Context)
		if err := original.Err(); err != nil {
			return err
		}
		return fn(original, &in.Args, out)
	})
	desc := rpc.Method{Name: method, Mode: "dependency", Request: reflect.TypeFor[Q](), Response: reflect.TypeFor[A]()}
	for _, service := range services {
		g.bound[binding{reg, service, method}] = desc
	}
}

// CallDependency invokes a gateway dependency on behalf of the current
// worker request. The context must belong to an active invocation, and the
// gateway must bind the method for the calling service.
func CallDependency(ctx context.Context, method string, args, out any) error {
	s, ok := ctx.Value(scopeKey{}).(scope)
	if !ok {
		return errors.New("cluster: no active invocation")
	}
	return s.link.CallContext(ctx, method, dependency[any]{Token: s.token, Args: args}, out)
}
