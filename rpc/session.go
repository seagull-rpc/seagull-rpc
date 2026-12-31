package rpc

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
)

// Request is the context passed to an RPC handler. It carries the connection
// and logical session associated with the call. Use [Request.Caller] to
// identify the original caller when a gateway delegates the call.
type Request struct {
	stopEndpoint func() bool
	reply        *admission
	origin       *EndpointMeta
	revision     int
	method       string
	// PeerID is the authenticated source session of an incoming peer stream.
	PeerID string
	stream *Stream
	context.Context
	// Endpoint is the immediate RPC peer. [Request.Caller] identifies the
	// original caller across delegation.
	Endpoint *Endpoint
	// Session represents the logical caller. It may be nil in a request
	// obtained from a background context.
	Session *Session
}

// Method is the concrete binding selected by the receiving registry. A
// virtual alias resolves to its target. A reverse dependency receives the
// owner's original request, so arguments cannot impersonate another method.
func (r Request) Method() string { return r.method }

// SessionUnchanged reports whether the session is still at the revision
// recorded for the request. It reports false for a request without a session.
// A service must also verify its own grants when committing a mutation.
func (r Request) SessionUnchanged() bool {
	return r.Session != nil && r.revision == r.Session.currentRevision()
}

// Change is a replicated update to one session value at the given revision.
type Change struct {
	Key, Value string
	Revision   int
}

// Ack identifies the revision applied by the session replica.
type Ack struct{ Revision int }

// SessionStore holds the confirmed values of one logical session. The runtime
// may call Get concurrently and serializes Apply with other accesses.
// Implementations must avoid reentering their owning session.
type SessionStore interface {
	// Get returns the confirmed value or an empty string for an unset key.
	Get(key string) string
	// Apply stores change. The runtime checks revision ordering and advances
	// the session revision only after Apply succeeds.
	Apply(change Change) error
}

// StoreFactory is invoked once after authentication, never on cutover.
// Return an empty store and release its resources when ctx ends.
type StoreFactory func(ctx context.Context, sessionID string) (SessionStore, error)

type memoryStore map[string]string

// NewMemoryStore returns an empty, in-memory [SessionStore].
// The returned store relies on the session to synchronize its use.
func NewMemoryStore() SessionStore { return make(memoryStore) }

func (m memoryStore) Get(key string) string { return m[key] }
func (m memoryStore) Apply(c Change) error  { m[c.Key] = c.Value; return nil }

// InitStore prepares session state before dispatch. The authenticated BootstrapReady
// carries the first revision without requiring a callback.
func (e *Endpoint) InitStore(_ drivercontrol.Key, ctx context.Context, id string, create StoreFactory, initial Role, owner bool) error {
	if !initial.Valid() {
		return errors.New("invalid initial session role")
	}
	if create != nil {
		store, err := create(ctx, id)
		if err != nil {
			return err
		}
		if store == nil {
			return errors.New("empty session store")
		}
		e.session.values = store
	}
	if owner {
		e.session.defaultRole = initial
	}
	return e.session.apply(Change{Key: roleKey, Value: string(initial), Revision: 1})
}

// Session holds the confirmed values and role of a logical RPC peer.
// An endpoint owns its session. A transport change can preserve the session,
// but [Session.Reset] ends it. The zero value permits reads of empty state.
type Session struct {
	identity         identityUse
	defaultRole      Role
	callerID         string
	commit           func(context.Context, string, string, bool) error
	peer             *Endpoint
	source           *Session
	writes           sync.Mutex
	mu               sync.RWMutex
	values           SessionStore
	revision         int
	identityRevision int
}

// admission reads identity, role and revision while the replica is stable.
// applyState changes all three under this same lock.
func (e *Endpoint) admission() (EndpointMeta, Role, int) {
	s := &e.session
	// A direct peer gets a read-only view of the receiver's session. Both
	// snapshots must use the same backing replica while keeping the peer
	// endpoint's own caller metadata.
	for s.source != nil {
		s = s.source
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var role Role
	if s.values != nil {
		role = Role(s.values.Get(roleKey))
	}
	return e.Meta(), role, s.revision
}

// An ordinary value write during decoding is allowed. A login, logout or
// role change invalidates the call even if the previous user logged back in.
func (s *Session) admittedRevision(observed int) (int, bool) {
	if s.source != nil {
		return s.source.admittedRevision(observed)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.revision, s.identityRevision <= observed
}

func (s *Session) currentRevision() int {
	if s.source != nil {
		return s.source.currentRevision()
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.revision
}

// ReadOnly returns a live view of the confirmed values. It supports reads
// across updates to the underlying session and rejects writes.
func (s *Session) ReadOnly() *Session {
	return &Session{source: s}
}

// ID identifies the logical caller even in read-only views and on workers.
func (s *Session) ID() string {
	if s.source != nil {
		return s.source.ID()
	}
	if s.peer != nil {
		return s.peer.Meta().ID
	}
	return s.callerID
}

// Get returns the confirmed value of key or an empty string if it is unset.
func (s *Session) Get(key string) string {
	if s.source != nil {
		return s.source.Get(key)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.values == nil {
		return ""
	}
	return s.values.Get(key)
}

// Set updates an application value and waits for its replication. Only the
// session owner can write, directly or through a delegated write it authorizes.
// Set rejects reserved keys. If the result of replication is unknown, the
// session ends to keep subsequent calls from using divergent replicas.
func (s *Session) Set(ctx context.Context, key, value string) error {
	return s.store(ctx, key, value, false)
}

// SetOnce is like [Session.Set] but fails if the current value is nonempty.
func (s *Session) SetOnce(ctx context.Context, key, value string) error {
	return s.store(ctx, key, value, true)
}

func (s *Session) store(ctx context.Context, key, value string, once bool) error {
	if strings.HasPrefix(key, systemPrefix) {
		return errors.New("reserved session key")
	}
	s.writes.Lock()
	defer s.writes.Unlock()
	return s.commitLocked(ctx, key, value, once)
}

func (s *Session) commitLocked(ctx context.Context, key, value string, once bool) error {
	return s.commitStateLocked(ctx, key, value, once, nil)
}

func (s *Session) commitStateLocked(ctx context.Context, key, value string, once bool, principal *string) error {
	if s.identity.retired.Load() {
		return identityDenied()
	}
	if s.commit != nil {
		if err := s.commit(ctx, key, value, once); err != nil {
			return err
		}
		return s.apply(Change{Key: key, Value: value, Revision: s.revision + 1})
	}
	if s.peer == nil || s.defaultRole == "" {
		return errors.New("Only the server can write this entry")
	}
	if once && s.Get(key) != "" {
		return errors.New("Session value already set")
	}
	change := Change{key, value, s.revision + 1}
	var ack Ack
	if err := s.peer.CallContext(ctx, "Replica.Apply", &change, &ack); err != nil || ack.Revision != change.Revision {
		go s.peer.Close()
		if err != nil {
			return fmt.Errorf("session out of sync: %w", err)
		}
		return errors.New("session out of sync: revisions differ")
	}
	if err := s.applyState(change, principal); err != nil {
		go s.peer.Close()
		return err
	}
	return nil
}

func (s *Session) apply(c Change) error {
	return s.applyState(c, nil)
}

func (s *Session) applyState(c Change, principal *string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.identity.retired.Load() {
		return identityDenied()
	}
	if s.values == nil {
		s.values = NewMemoryStore()
	}
	if err := s.values.Apply(c); err != nil {
		return err
	}
	s.revision = c.Revision
	if c.Key == roleKey {
		s.identityRevision = c.Revision
	}
	if principal != nil {
		s.peer.setPrincipalID(*principal)
	}
	if c.Key == roleKey && s.defaultRole != "" && s.peer != nil && s.peer.lifetime != nil {
		if i := inspect.From(s.peer.lifetime); i != nil {
			meta := s.peer.Meta()
			i.Identity(meta.ID, meta.PrincipalID, c.Value)
		}
	} else if c.Key == roleKey && s.peer != nil && s.peer.lifetime != nil {
		inspect.OwnerFrom(s.peer.lifetime).Role(c.Value)
	}
	return nil
}

func applyReplica(r Request, c *Change, ack *Ack) error {
	s := r.Session
	s.writes.Lock()
	defer s.writes.Unlock()
	if s.defaultRole != "" || strings.HasPrefix(c.Key, systemPrefix) && (c.Key != roleKey || !Role(c.Value).Valid()) {
		return errors.New("invalid replica change")
	}
	if c.Revision != s.revision+1 {
		return errors.New("Missed a session update")
	}
	if err := s.apply(*c); err != nil {
		return err
	}
	ack.Revision = c.Revision
	return nil
}

// BeginRequestContext captures the caller and its current session revision
// for a local client operation. It limits the request to ten seconds or the
// parent's earlier deadline. Call the returned cancel function when done.
// An acknowledged reset can use the same deadline for the replacement session.
func (e *Endpoint) BeginRequestContext(parent context.Context) (Request, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	stop := context.AfterFunc(e.lifetime, cancel)
	if e.lifetime.Err() != nil {
		cancel()
	}
	caller, _, revision := e.admission()
	return Request{Context: ctx, stopEndpoint: stop, Session: &e.session, Endpoint: e, origin: &caller, revision: revision}, func() { stop(); cancel() }
}

// State returns the session owned by the endpoint.
func (e *Endpoint) State() *Session { return &e.session }
