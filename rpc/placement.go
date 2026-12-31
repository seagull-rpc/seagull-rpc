package rpc

import (
	"context"
	"errors"
	"io"
	"reflect"

	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// Method describes the actual types accepted by a registration, including
// generated handlers. It contains no instance or module state.
type Method struct {
	Name              string
	Mode              string
	Request, Response reflect.Type
}

// Placement configures dispatch for a service mounted with [Registry.Mount].
type Placement struct {
	// Describe receives each method during registration.
	Describe func(Method)
	// Dispatch can handle an admitted request before its local handler runs.
	// A false result with a nil error lets the local handler run.
	Dispatch func(Request, string, any, any) (bool, error)
	// Restore validates a delegated request and restores its caller before
	// the worker runs the method.
	Restore func(Request, string, Origin) (Request, error)
}

// DescribeDependency includes a private adapter in the service fingerprint
// without making a client-facing method or exposing a dependency registry.
func DescribeDependency[Q, A any](reg *Registry, name string) {
	p := reg.placement
	if p != nil && p.Describe != nil {
		p.Describe(Method{Name: name, Mode: "dependency", Request: reflect.TypeFor[Q](), Response: reflect.TypeFor[A]()})
	}
}

// Origin carries caller state across a trusted delegation between servers.
// The receiving server must validate the origin before restoring a request.
type Origin struct {
	Node string `msgpack:",omitempty" json:",omitempty"`
	Role Role
	// Token identifies the invocation scope for reverse calls to the owner.
	Token  string
	Caller EndpointMeta
	// Values holds the shared session values supplied by the owner.
	// [Request.WithOrigin] takes ownership of this map.
	Values map[string]string
}

// Invocation carries a delegated call's original caller and typed arguments.
type Invocation[Q any] struct {
	Origin Origin
	Args   Q
}

// Mount registers a service with its placement and keeps its reverse-call
// registry separate. Call Mount before installing forwarding aliases.
// Mount panics if a method is already present or an admission check has no method.
func (r *Registry) Mount(s Service, placement Placement) {
	scoped := NewRegistry()
	scoped.placement = &placement
	scoped.RegisterService(s)
	if len(scoped.admission) > 0 {
		panic("rpc: admission without a matching method")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for name := range scoped.functions {
		if r.functions[name] != nil {
			panic("rpc: duplicate method " + name)
		}
	}
	// The gateway connection has its own role. Check the original caller's role on the
	// node in bind after Restore.
	if policy := scoped.roles.Load(); placement.Restore == nil && policy != nil {
		r.mergeRoles(*policy)
	}
	for name, fn := range scoped.functions {
		r.functions[name] = fn
		r.streams[name] = scoped.streams[name]
	}
}

// Caller returns the original caller across delegation. Endpoint continues to
// represent the immediate connection, so it cannot impersonate another peer.
func (r Request) Caller() EndpointMeta {
	if r.origin != nil {
		return *r.origin
	}
	if r.Endpoint != nil {
		return r.Endpoint.Meta()
	}
	return EndpointMeta{}
}

type requestKey struct{}

// Value preserves the original request when an adapter accepts context.Context
// and its caller derives a child with WithTimeout or WithCancel.
func (r Request) Value(key any) any {
	if key == (requestKey{}) {
		return r
	}
	return r.Context.Value(key)
}

// RequestFromContext preserves any *shorter* deadline on a derived context.
// A background job has no caller or session.
func RequestFromContext(ctx context.Context) Request {
	if r, ok := ctx.(Request); ok {
		return r
	}
	r, _ := ctx.Value(requestKey{}).(Request)
	r.Context = ctx
	return r
}

// UnaryChild keeps the caller and its session but never delegates the parent's
// stream to a dependency (including admission on a streaming method).
func (r Request) UnaryChild() Request {
	r.stream = nil
	return r
}

// WithOrigin isolates a worker invocation from the long-lived node session.
// Optional writes are committed by the owner before updating the local view.
func (r Request) WithOrigin(o Origin, commit func(context.Context, string, string, bool) error) Request {
	r.origin = &o.Caller
	if telemetry.Enabled(r.Context) || observe.From(r.Context) != nil {
		id := observe.IdentityOf(r.Context)
		id.Session, id.User, id.Role, id.Node = o.Caller.ID, o.Caller.PrincipalID, string(o.Role), o.Node
		r.Context = observe.Rebind(r.Context, id)
	}
	values := memoryStore(o.Values)
	if values == nil {
		values = make(memoryStore)
	}
	if o.Role != "" {
		values[roleKey] = string(o.Role)
	}
	r.Session = &Session{callerID: o.Caller.ID, values: values, commit: commit}
	return r
}

// Relay carries an accepted reverse stream over the caller's original lane.
// FIN ends one direction. The result belongs to the ordinary ServeStream path.
func (r Request) Relay(remote *Stream, out any) error {
	defer remote.Close()
	local := r.stream
	if local == nil {
		return ErrNoStream
	}
	if err := local.send(&Message{Func: streamReady}); err != nil {
		return err
	}
	local.stopUpload = make(chan struct{})
	sent := make(chan error, 1)
	go func() {
		_, err := io.Copy(remote, local)
		if err == nil {
			err = remote.CloseWrite()
		}
		if err != nil {
			remote.Close()
		}
		sent <- err
	}()
	_, err := io.Copy(local, remote)
	if err == nil && remote.result == nil {
		err = local.CloseWrite()
	}
	if err != nil {
		// Stop a blocked upload without closing the caller's lane. ServeStream
		// still needs it to report the worker error or an unknown outcome.
		close(local.stopUpload)
		remote.Close()
		<-sent
		return err
	}
	// Result closes the sending side. A remote FIN alone still allows the
	// original caller to upload more bytes.
	if err := <-sent; err != nil {
		return err
	}
	return remote.Result(out)
}

// Decode the typed envelope only on the dedicated executor registry. Public
// callers always decode directly into Q, never into a privileged envelope.
func decodeCall[Q any](req Request, msg *Message, p *Placement, method string) (Request, *Q, error) {
	if p != nil && p.Restore != nil {
		var in Invocation[Q]
		if err := req.Endpoint.codec.UnmarshalArgs(msg, &in); err != nil {
			return req, nil, err
		}
		restored, err := p.Restore(req, method, in.Origin)
		if err != nil {
			return req, nil, err
		}
		if restored.Session == req.Session {
			return req, nil, errors.New("missing delegated session")
		}
		return restored, &in.Args, nil
	}
	q := new(Q)
	return req, q, req.Endpoint.codec.UnmarshalArgs(msg, q)
}

// IsStream reports whether the request carries a stream.
func (r Request) IsStream() bool { return r.stream != nil }
