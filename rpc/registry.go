package rpc

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
)

type function func(Request, *Message) (any, callPhase, error)

// Service registers the methods it exposes on a [Registry].
type Service interface{ RegisterRPC(*Registry) }

// ServiceFunc lets a binding live outside the service implementation package.
type ServiceFunc func(*Registry)

// RegisterRPC calls f with r.
func (f ServiceFunc) RegisterRPC(r *Registry) { f(r) }

// RegisterService exposes only the operations explicitly bound to the service.
func (r *Registry) RegisterService(s Service) { s.RegisterRPC(r) }

// Bind registers a unary method with the given request and response types.
// On success, handler fills in the response. Bind panics for a nil handler,
// a reserved or empty name, or a name already registered on r.
func Bind[Q, A any](r *Registry, name string, handler func(Request, *Q, *A) error) {
	bind(r, name, "unary", handler)
}

// BeforeRoute installs a server-side admission check before binding the named
// method. It sees the decoded, untrusted request before Prepare and Validate.
// Treat q as read-only. A delegated worker runs only the executor contract.
// Register each check once, before binding the method with the same request type.
func BeforeRoute[Q any](reg *Registry, name string, check func(Request, *Q) error) {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if name == "" || check == nil || reg.functions[name] != nil || reg.admission[name] != nil {
		panic("rpc: invalid or duplicate admission for " + name)
	}
	if reg.admission == nil {
		reg.admission = make(map[string]any)
	}
	reg.admission[name] = check
}

func bind[Q, A any](r *Registry, name string, mode string, handler func(Request, *Q, *A) error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if name == "" || name == BatchFunction || isControlFunction(name) || handler == nil || r.functions[name] != nil {
		panic("rpc: invalid or duplicate registration " + name)
	}
	stream := mode != "unary"
	placement := r.placement
	var check func(Request, *Q) error
	if guard := r.admission[name]; guard != nil {
		var ok bool
		if check, ok = guard.(func(Request, *Q) error); !ok {
			panic("rpc: wrong admission request type for " + name)
		}
		delete(r.admission, name)
		if placement != nil && placement.Restore != nil {
			check = nil
		}
	}
	if placement != nil && placement.Describe != nil {
		placement.Describe(Method{Name: name, Mode: mode, Request: reflect.TypeFor[Q](), Response: reflect.TypeFor[A]()})
	}
	r.streams[name] = stream
	r.functions[name] = func(req Request, msg *Message) (any, callPhase, error) {
		req.method = name
		if (req.stream != nil) != stream {
			return nil, phaseInvoke, errors.New("incorrect RPC stream mode")
		}
		started := msg.Timing.Start()
		req, q, err := decodeCall[Q](req, msg, placement, name)
		if req.Context != nil {
			msg.Context = req.Context
		}
		msg.Timing.End("args", started, 0, 0)
		if err != nil {
			return nil, phaseUnmarshal, err
		}
		if err := req.Err(); err != nil {
			return nil, phaseInvoke, err
		}
		revision, unchanged := req.Session.admittedRevision(req.revision)
		if !unchanged {
			return nil, phasePermission, &Error{Code: 403, Msg: "session identity changed during admission"}
		}
		req.revision = revision
		// The role may have changed during decoding. On a node the original caller's
		// session becomes available here after Restore.
		if !r.roles.Load().allows(name, req.Session) {
			return nil, phasePermission, errors.New("forbidden: function is not permitted")
		}
		if check != nil {
			if err := admit(req, name, q, check); err != nil {
				return nil, phasePermission, req.Endpoint.server.registry.mapError(msg.Func, q, err)
			}
			if err := req.Err(); err != nil {
				return nil, phaseInvoke, err
			}
			if !req.Endpoint.Allows(name) {
				return nil, phasePermission, errors.New("forbidden: function is not permitted")
			}
		}
		if _, ok := req.Session.admittedRevision(req.revision); !ok {
			return nil, phasePermission, &Error{Code: 403, Msg: "session identity changed during admission"}
		}
		out := new(A)
		if placement != nil && placement.Dispatch != nil {
			handled, err := placement.Dispatch(req, name, q, out)
			if err != nil {
				return nil, phaseInvoke, req.Endpoint.server.registry.mapError(msg.Func, q, err)
			}
			if handled {
				return out, "", nil
			}
		}
		if msg.Timing != nil {
			defer msg.Timing.End("handler", msg.Timing.Start(), 0, 0)
		}
		if err := handler(req, q, out); err != nil {
			return nil, phaseInvoke, req.Endpoint.server.registry.mapError(msg.Func, q, err)
		}
		return out, "", nil
	}
}

// AfterSuccess registers a nonblocking local notification on one unary
// handler. Register it before its virtual aliases capture the target.
// A lost delegated reply cannot trigger the notification. Replay durable
// events from application storage independently.
func (r *Registry) AfterSuccess(method string, notify func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	next := r.functions[method]
	if next == nil || notify == nil || r.streams[method] || isControlFunction(method) {
		panic("rpc: invalid result observer for " + method)
	}
	r.functions[method] = func(req Request, msg *Message) (any, callPhase, error) {
		result, phase, err := next(req, msg)
		if err == nil {
			notify()
		}
		return result, phase, err
	}
}

// Registry holds remotely callable methods identified by Service.Method.
//
// Use [NewRegistry] to construct a registry. Multiple endpoints can share it.
type Registry struct {
	nodeControl bool
	roles       atomic.Pointer[rolePolicy]
	placement   *Placement
	admission   map[string]any
	// protects services
	mu          sync.RWMutex
	functions   map[string]function
	streams     map[string]bool
	errorMapper ErrorMapper
}

// ErrorMapper can replace method errors with errors suitable for the caller.
// Returning nil keeps the original error. args is the decoded request and
// must be treated as read-only. A mapper can be called concurrently.
type ErrorMapper func(function string, args any, err error) error

// NewRegistry creates an empty registry that can be shared by multiple endpoints.
func NewRegistry() *Registry {
	r := &Registry{streams: make(map[string]bool)}
	r.functions = make(map[string]function)
	return r
}

// NewNodeControlRegistry marks a gateway registry for node connections. This selects
// channel defaults without granting access.
func NewNodeControlRegistry() *Registry {
	r := NewRegistry()
	r.nodeControl = true
	return r
}

// IsNodeControl reports whether the registry accepts node connections.
func (r *Registry) IsNodeControl() bool { return r != nil && r.nodeControl }

// MethodNames returns the registered method names in lexicographic order.
// The caller may modify the returned slice without affecting r.
func (r *Registry) MethodNames() []string {
	r.mu.RLock()
	names := make([]string, 0, len(r.functions))
	for name := range r.functions {
		names = append(names, name)
	}
	r.mu.RUnlock()
	slices.Sort(names)
	return names
}

// SetErrorMapper sets the optional mapper for returned RPC errors. The mapper never
// sees errors handled inside the service.
func (r *Registry) SetErrorMapper(mapper ErrorMapper) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errorMapper = mapper
}

func (r *Registry) mapError(function string, args any, err error) error {
	if r == nil || err == nil {
		return err
	}
	r.mu.RLock()
	mapper := r.errorMapper
	r.mu.RUnlock()
	if mapper == nil {
		return err
	}
	mapped := mapper(function, args, err)
	if mapped == nil {
		return err
	}
	return mapped
}

// ValueDecoder decodes message bodies into typed destinations. The endpoint may
// call these methods after a subsequent read and concurrently for different calls.
type ValueDecoder interface {
	// UnmarshalArgs decodes m.Args into a destination pointer. For a BatchRequest,
	// preserve each operation's arguments so they can be decoded separately after
	// method lookup.
	UnmarshalArgs(*Message, any) error
	// UnmarshalResult decodes a successful response into a destination pointer.
	// For an individual result taken from a batch, m.Result implements
	// interface{ NestedRPCValue() any }. A plain []byte from that method is an
	// application value, while a serializer-specific raw value still needs decoding.
	UnmarshalResult(*Message, any) error
}

// Codec is the endpoint's transport and body decoder. It can keep message
// bodies encoded on reads until the runtime supplies their destination types.
type Codec interface {
	MessageTransport
	ValueDecoder
}

// Clone returns an independent registry that shares service receivers and the error
// mapper.
func (r *Registry) Clone() *Registry {
	copy := NewRegistry()
	if r == nil {
		return copy
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	for name, fn := range r.functions {
		copy.functions[name] = fn
		copy.streams[name] = r.streams[name]
	}
	copy.roles.Store(r.roles.Load())
	copy.errorMapper = r.errorMapper
	copy.nodeControl = r.nodeControl
	return copy
}

// MessageTransport carries complete RPC messages. One reader may run
// concurrently with multiple writers. Close may run concurrently with both.
type MessageTransport interface {
	// ReadMessage reads the next message into its destination. Any data needed
	// to decode that message must remain valid after subsequent reads.
	ReadMessage(*Message) error
	// WriteMessage writes one message. Finish reading or copy its payload before
	// returning. An ordered writer can call [Message.FinishEncoding] to release
	// the caller's arguments earlier, after encoding them.
	WriteMessage(*Message) error
	// Close releases the transport and interrupts blocked reads and writes.
	Close() error
}

var (
	// ErrEndpointClosed indicates that the endpoint has shut down.
	ErrEndpointClosed = errors.New("rpc: endpoint closed")
	// ErrEndpointAlreadyServing indicates a repeated call to Serve.
	ErrEndpointAlreadyServing = errors.New("rpc: endpoint is already serving")
)

const controlFunctionPrefix = drivercontrol.Root

// Endpoint dispatches inbound and outbound calls over a [Codec].
// Construct one with [NewEndpoint] or [NewEndpointWithContext], then call
// [Endpoint.Serve] once to process both requests and replies.
type Endpoint struct {
	scope    *observe.Scope
	peerID   string
	session  Session
	lifetime context.Context
	cancel   context.CancelFunc
	codec    Codec
	perm     *Permission

	metaMu sync.RWMutex
	meta   EndpointMeta

	lifecycleMu sync.Mutex
	serving     bool
	closed      bool
	closeReason error
	closeErr    error
	done        chan struct{}
	terminal    chan error
	inbound     chan *Message
	closeOnce   sync.Once
	readers     sync.WaitGroup

	controlMu       sync.RWMutex
	controlHandlers map[string]func(*Message)
	remoteCancel    bool // immutable after bootstrap
	onReset         func(context.Context) error

	client struct {
		// protects seq and pending
		mutex     sync.Mutex
		seq       uint64
		pending   map[uint64]pendingCall
		abandoned map[uint64]bool // whether a late reply can confirm a reset
	}

	server struct {
		registry *Registry
		running  sync.WaitGroup
		mu       sync.Mutex
		calls    map[inboundID]context.CancelFunc
	}
}

func isControlFunction(function string) bool {
	return strings.HasPrefix(function, controlFunctionPrefix)
}

// Empty registry with no registered methods.
var dummyRegistry = NewRegistry()

// EndpointMeta describes the authenticated peer and its current remote address.
type EndpointMeta struct {
	PrincipalID string // Opaque application identity, or empty before sign-in.
	ID          string // Stable logical session ID.
	RemoteAddr  string // Address on the active transport, if known.
}
