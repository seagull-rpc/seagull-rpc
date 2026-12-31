package cluster

import (
	"context"
	"crypto/rand"
	"errors"
	"maps"
	netrpc "net/rpc"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/server"
)

// Access is configured by the gateway per service. No session keys cross a
// node boundary unless explicitly allowed. Write includes read permission.
type Access struct{ Read, Write []string }

// Router returns a routing key for a service request. An empty key selects load
// balancing. The router receives the decoded *Q from rpc.Bind after BeforeRoute and
// before the executor runs the contract.
type Router func(rpc.Request, string, any) string

type member struct {
	id        string
	session   *server.Session
	manifest  Manifest
	busy      int
	last      uint64
	calls     uint64
	byService map[string]uint64
}

type pending struct {
	worker  *member
	service string
	request rpc.Request
	access  *Access // immutable, shared by reservations of this registration
}

// Gateway routes registered services to authenticated workers. Register
// services and their dependencies before accepting worker connections.
// Use [New] to construct a Gateway.
type Gateway struct {
	version  string
	public   *rpc.Registry
	catalog  map[string]serviceContract
	bound    map[binding]rpc.Method
	mu       sync.Mutex
	workers  map[string]*member
	online   atomic.Bool
	sequence uint64
	pending  map[string]pending
}

// New creates a gateway for version and the application registry public.
// It panics if version is empty or public is nil.
func New(version string, public *rpc.Registry) *Gateway {
	if version == "" || public == nil {
		panic("cluster: version and public registry required")
	}
	return &Gateway{
		version: version, public: public,
		catalog: make(map[string]serviceContract), bound: make(map[binding]rpc.Method),
		workers: make(map[string]*member), pending: make(map[string]pending),
	}
}

// Register adds a service and its session key access policy. It uses load
// balancing when more than one worker can serve the request.
func (g *Gateway) Register(s rpc.Service, access Access) {
	g.RegisterRouted(s, access, nil)
}

// RegisterRouted registers a service with optional key-based node selection.
func (g *Gateway) RegisterRouted(s rpc.Service, access Access, route Router) {
	access = cloneAccess(access)
	name, contract := mount(g.public, s, rpc.Placement{Dispatch: func(r rpc.Request, method string, args, out any) (bool, error) {
		return g.dispatch(&access, r, method, args, out, route)
	}})
	g.addService(name, contract)
}

func cloneAccess(a Access) Access {
	return Access{Read: slices.Clone(a.Read), Write: slices.Clone(a.Write)}
}

func (g *Gateway) addService(name string, contract serviceContract) {
	if _, ok := g.catalog[name]; ok {
		panic("cluster: duplicate service " + name)
	}
	g.catalog[name] = contract
}

// Control creates the registry for a separate authenticated node listener.
// Identity comes from server.Authorization, never from the announcement.
func (g *Gateway) Control(bus *server.Server, allow func(principal, service string) bool) *rpc.Registry {
	return g.control(bus, allow, nil)
}

// ControlExact additionally validates the complete service set for the authenticated principal.
func (g *Gateway) ControlExact(bus *server.Server, validate func(string, map[string]string) error) *rpc.Registry {
	return g.control(bus, func(string, string) bool { return validate != nil }, validate)
}

func (g *Gateway) control(bus *server.Server, allow func(principal, service string) bool, validate func(string, map[string]string) error) *rpc.Registry {
	reg := rpc.NewNodeControlRegistry()
	rpc.Bind(reg, joinMethod, func(r rpc.Request, m *Manifest, _ *struct{}) error {
		s := bus.SessionFor(r.Endpoint)
		id := r.Endpoint.Meta().PrincipalID
		if s == nil || id == "" || allow == nil || m.Version != g.version || len(m.Services) == 0 || m.Capacity < 1 || m.Capacity > 1024 {
			return errors.New("cluster: invalid node or version")
		}
		if validate != nil {
			if err := validate(id, m.Services); err != nil {
				return err
			}
		}
		for name, hash := range m.Services {
			if hash == "" || g.catalog[name].hash != hash || !allow(id, name) {
				return errors.New("cluster: incompatible or forbidden service " + name)
			}
			if err := g.checkService(reg, name); err != nil {
				return err
			}
		}
		return g.join(id, s, *m)
	})
	rpc.Bind(reg, commitMethod, func(r rpc.Request, c *change, _ *struct{}) error {
		p, ok := g.lookup(r, c.Token)
		if !ok || p.request.Session == nil || !slices.Contains(p.access.Write, c.Key) {
			return errors.New("cluster: session write denied")
		}
		if c.Once {
			return p.request.Session.SetOnce(p.request, c.Key, c.Value)
		}
		return p.request.Session.Set(p.request, c.Key, c.Value)
	})
	return reg
}

func (g *Gateway) join(id string, s *server.Session, m Manifest) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if old := g.workers[id]; old != nil && old.session.Context().Err() == nil {
		return errors.New("cluster: duplicate node")
	}
	if err := s.Context().Err(); err != nil {
		return err
	}
	w := &member{id: id, session: s, manifest: m, byService: make(map[string]uint64, len(m.Services))}
	g.workers[id] = w
	g.online.Store(true)
	context.AfterFunc(s.Context(), func() {
		g.mu.Lock()
		if g.workers[id] == w {
			delete(g.workers, id)
			g.online.Store(len(g.workers) != 0)
		}
		g.mu.Unlock()
	})
	return nil
}

// Status is a snapshot of a connected worker's services, route, and call counts.
type Status struct {
	Manifest
	// Transport and its epoch describe the actual session, not a worker claim.
	Transport      string
	TransportEpoch uint64
	Compression    rpc.CompressionStat
	SessionID      string
	Busy           int
	Calls          uint64
	// CallsByService counts reservations, including calls with an unknown result.
	CallsByService map[string]uint64
}

// Nodes returns a snapshot keyed by authenticated worker ID. The caller owns
// the returned map and its nested maps. Nodes may run concurrently with RPCs.
func (g *Gateway) Nodes() map[string]Status {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := map[string]Status{}
	for id, w := range g.workers {
		if w.session.Context().Err() != nil {
			continue
		}
		m := w.manifest
		m.Services = maps.Clone(m.Services)
		status := w.session.Stats()
		out[id] = Status{Manifest: m, Transport: status.Transport, TransportEpoch: status.Epoch, Compression: w.session.Endpoint().CompressionStats(), SessionID: w.session.ID(), Busy: w.busy, Calls: w.calls, CallsByService: maps.Clone(w.byService)}
	}
	return out
}

// Choose the least busy node and break ties by the oldest selection. A routing key
// selects by hash. Run locally when no node is available.
func (g *Gateway) reserve(service, key string, r rpc.Request, access *Access) (*member, string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	best, reason := g.chooseLocked(service, key)
	if best == nil {
		return nil, reason
	}
	g.sequence++
	best.last = g.sequence
	best.busy++
	best.calls++
	best.byService[service]++
	token := rand.Text()
	g.pending[token] = pending{best, service, r, access}
	return best, token
}

func (g *Gateway) release(w *member, token string) {
	g.mu.Lock()
	delete(g.pending, token)
	w.busy--
	g.mu.Unlock()
}

func (g *Gateway) chooseLocked(service, key string) (*member, string) {
	var best *member
	var bestScore uint64
	reason := "no_provider"
	for _, w := range g.workers {
		if w.session.Context().Err() != nil || w.manifest.Services[service] == "" {
			continue
		}
		if w.busy >= w.manifest.Capacity {
			reason = "capacity"
			continue
		}
		if key != "" {
			score := routeScore(service, key, w.id)
			if best == nil || score > bestScore || score == bestScore && w.id < best.id {
				best, bestScore = w, score
			}
			continue
		}
		if best == nil || w.busy < best.busy || w.busy == best.busy && w.last < best.last {
			best = w
		}
	}
	return best, reason
}

func (g *Gateway) lookup(r rpc.Request, token string) (pending, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	p, ok := g.pending[token]
	return p, ok && p.worker.session.Endpoint() == r.Endpoint && p.worker.session.Context().Err() == nil && p.request.Err() == nil
}

func localExecution(r rpc.Request, reason string) (bool, error) {
	observe.Execution(r.Context, "local", reason)
	return false, nil
}

func (g *Gateway) dispatch(a *Access, r rpc.Request, method string, q, out any, route Router) (bool, error) {
	if !g.online.Load() {
		return localExecution(r, "no_nodes")
	}
	key := ""
	if route != nil {
		key = route(r, method, q)
	}
	if err := r.Err(); err != nil {
		return true, err
	}
	service, _, _ := strings.Cut(method, ".")
	w, token := g.reserve(service, key, r, a)
	if w == nil {
		return localExecution(r, token)
	}
	observe.Execution(r.Context, "node", w.id)
	defer g.release(w, token)
	origin := invocationOrigin(r, token, *a)
	origin.Node = w.id
	if id := observe.IdentityOf(r.Context); id.Session != "" {
		id.Node = w.id
		r.Context = observe.Identify(r.Context, id)
	}
	// Never send a replacement login's values for a request that was
	// admitted under another session revision.
	if r.Session != nil && !r.SessionUnchanged() {
		return true, &rpc.Error{Code: 403, Msg: "cluster: session changed after admission"}
	}
	job := rpc.Invocation[any]{Origin: origin, Args: q}
	// Once sent, never replay an ambiguous operation on another executor.
	if !r.IsStream() {
		return true, executionError(r, w.session.Call(r, method, job, out))
	}
	remote, err := w.session.OpenStream(r, method, job)
	if err != nil {
		return true, executionError(r, err)
	}
	return true, executionError(r, r.Relay(remote, out))
}

// UnknownOutcome is a gateway error, not a request to retry. A state change
// may already have happened. Never forward node transport addresses to callers.
const UnknownOutcome = 502

func executionError(r rpc.Request, err error) error {
	if err == nil {
		return nil
	}
	var structured *rpc.Error
	var application netrpc.ServerError
	if errors.As(err, &structured) || errors.As(err, &application) {
		return err
	}
	if r.Err() != nil {
		return r.Err()
	}
	return &rpc.Error{Code: UnknownOutcome, Msg: "cluster: worker call did not complete, outcome unknown"}
}

func invocationOrigin(r rpc.Request, token string, a Access) rpc.Origin {
	origin := rpc.Origin{Token: token, Caller: r.Caller()}
	if r.Session != nil {
		origin.Role = r.Session.GetRole()
	}
	if n := len(a.Read) + len(a.Write); n != 0 && r.Session != nil {
		origin.Values = make(map[string]string, n)
		for _, keys := range [][]string{a.Read, a.Write} {
			for _, key := range keys {
				origin.Values[key] = r.Session.Get(key)
			}
		}
	}
	return origin
}
