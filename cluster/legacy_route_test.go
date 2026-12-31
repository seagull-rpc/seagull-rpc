package cluster

import (
	"context"
	"errors"
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// Legacy fixture for the nested-call, cycle, admission and cancellation
// regression tests. Production only routes root services. No generated
// application registers independently placed private services.
type Route struct {
	gateway *Gateway
	root    ancestor
	methods []string
	access  Access
	router  Router
}

// RegisterPrivate fingerprints exactly the same bindings as NewWorker.
// Nothing is mounted in the public registry.
func (g *Gateway) RegisterPrivate(s rpc.Service, access Access, route Router) *Route {
	reg := rpc.NewRegistry()
	name, contract := mount(reg, s, rpc.Placement{})
	g.addService(name, contract)
	return &Route{gateway: g, root: ancestor{service: name}, methods: reg.MethodNames(), access: cloneAccess(access), router: route}
}

const MaxDependencyDepth = 16

var (
	ErrDependencyCycle = errors.New("cluster: recursive dependency")
	ErrDependencyDepth = errors.New("cluster: dependency depth exceeded")
)

type ancestryKey struct{}
type ancestor struct {
	parent  *ancestor
	service string
}

// Simulate a previous-generation private dependency call. The path lives on the owner and comes back from
// the pending invocation when a worker calls a dependency. Workers cannot
// forge or clear it. A full worker pool never makes a nested call wait.
func (p *Route) Invoke(r rpc.Request, method string, args, out any, local func(rpc.Request) error) (err error) {
	if err := r.Err(); err != nil {
		return err
	}
	if !slices.Contains(p.methods, method) {
		return errors.New("cluster: unknown private method")
	}
	r = r.UnaryChild()
	// The immutable first path element can be shared by every request.
	child := &p.root
	path, _ := r.Value(ancestryKey{}).(*ancestor)
	depth := 1
	for a := path; a != nil; a = a.parent {
		if a.service == p.root.service {
			return ErrDependencyCycle
		}
		depth++
		if depth > MaxDependencyDepth {
			return ErrDependencyDepth
		}
	}
	if path != nil {
		child = &ancestor{path, p.root.service}
	}
	r.Context = context.WithValue(r.Context, ancestryKey{}, child)
	if parent := trace.SpanFromContext(r.Context); parent.IsRecording() {
		var span trace.Span
		r.Context, span = parent.TracerProvider().Tracer("seagull-rpc").Start(r.Context, method)
		span.SetAttributes(attribute.String("rpc.service", p.root.service), attribute.String("rpc.method", method))
		defer func() {
			if err != nil {
				span.SetStatus(codes.Error, "dependency")
			}
			span.End()
		}()
	}
	if handled, err := p.gateway.dispatch(&p.access, r, method, args, out, p.router); handled || err != nil {
		return err
	}
	return local(r)
}
