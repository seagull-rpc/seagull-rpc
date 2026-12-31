// Package inspect holds bounded, local snapshots for an application's inspector.
package inspect

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

const (
	MaxSessions = 1024
	MaxHistory  = 32
	MaxNodes    = 1024
	MaxKeys     = 4097
	maxScopes   = 16
)

type contextKey struct{}

// With attaches an inventory to one application lifetime.
func With(ctx context.Context, inventory *Inventory) context.Context {
	return context.WithValue(ctx, contextKey{}, inventory)
}

// From exposes the local inventory only while instrumentation is enabled.
// A child context can explicitly opt out of the whole runtime.
func From(ctx context.Context) *Inventory {
	i, _ := ctx.Value(contextKey{}).(*Inventory)
	if i != nil && !telemetry.Enabled(ctx) {
		return nil
	}
	return i
}

type Path struct {
	Transport          string
	Epoch              uint64
	StartedAt, EndedAt time.Time
}
type Event struct {
	Kind, UserID, Role string
	At                 time.Time
}
type Session struct {
	ID, Side, UserID, Role, State, Transport string
	Epoch                                    uint64
	StartedAt, EndedAt                       time.Time
	Paths                                    []Path
	Events                                   []Event
}
type Node struct {
	ID, SessionID, Version, Transport string
	TransportEpoch                    uint64
	Capacity, Busy                    int
	Calls                             uint64
	Services                          []string
}
type Key struct {
	Scope       string
	Generation  uint32
	Fingerprint string
}

type Inventory struct {
	mu           sync.RWMutex
	sessions     map[string]*Session
	order        []string
	nodes        func() []Node
	nodesVersion uint64
	keys         map[string][]Key
	owners       map[string]uint64
	serverOwned  map[string]bool
	nextOwner    uint64
}

func New() *Inventory {
	return &Inventory{sessions: make(map[string]*Session), keys: make(map[string][]Key), owners: make(map[string]uint64), serverOwned: make(map[string]bool)}
}

// Owner fences late updates from a replaced session with the same ID.
type Owner struct {
	inventory *Inventory
	id        string
	token     uint64
}
type ownerKey struct{}

func WithOwner(ctx context.Context, owner *Owner) context.Context {
	return context.WithValue(ctx, ownerKey{}, owner)
}
func OwnerFrom(ctx context.Context) *Owner { owner, _ := ctx.Value(ownerKey{}).(*Owner); return owner }

// SessionStart records an opaque session ID. It never accepts connection
// addresses, credentials, or display names. An active ID is not overwritten.
func (i *Inventory) SessionStart(s Session) {
	i.StartOwned(s, true)
}

// StartOwned records one session. A server replaces a client for the same ID;
// a client never replaces an existing server or another active client.
func (i *Inventory) StartOwned(s Session, server bool) *Owner {
	if !validText(s.ID, 128) || !validText(s.Side, 32) {
		return nil
	}
	now := time.Now().UTC()
	i.mu.Lock()
	defer i.mu.Unlock()
	if existing := i.sessions[s.ID]; existing != nil {
		if !server || i.serverOwned[s.ID] {
			return nil
		}
		delete(i.sessions, s.ID)
		delete(i.owners, s.ID)
		for n, id := range i.order {
			if id == s.ID {
				i.order = append(i.order[:n], i.order[n+1:]...)
				break
			}
		}
	}
	if len(i.order) >= MaxSessions {
		oldest := -1
		for n, id := range i.order {
			if !i.sessions[id].EndedAt.IsZero() {
				oldest = n
				break
			}
		}
		if oldest < 0 {
			return nil
		}
		delete(i.sessions, i.order[oldest])
		delete(i.owners, i.order[oldest])
		delete(i.serverOwned, i.order[oldest])
		copy(i.order[oldest:], i.order[oldest+1:])
		i.order = i.order[:len(i.order)-1]
	}
	entry := &Session{ID: s.ID, Side: s.Side, State: "active", StartedAt: now, Paths: []Path{}, Events: []Event{{Kind: "connect", At: now}}}
	i.sessions[s.ID] = entry
	i.nextOwner++
	i.owners[s.ID] = i.nextOwner
	i.serverOwned[s.ID] = server
	i.order = append(i.order, s.ID)
	if validLabel(s.Transport, 64) {
		entry.Transport = s.Transport
		entry.Epoch = s.Epoch
		entry.Paths = append(entry.Paths, Path{Transport: s.Transport, Epoch: s.Epoch, StartedAt: now})
	}
	if validOptional(s.UserID, 128) && validOptional(s.Role, 64) {
		identity(entry, s.UserID, s.Role, now)
	}
	return &Owner{inventory: i, id: s.ID, token: i.nextOwner}
}

func (o *Owner) valid() bool { return o != nil && o.inventory.owners[o.id] == o.token }
func (o *Owner) Path(transport string, epoch uint64) {
	if o == nil || !validLabel(transport, 64) {
		return
	}
	i := o.inventory
	i.mu.Lock()
	defer i.mu.Unlock()
	if o.valid() {
		i.sessionPath(o.id, transport, epoch)
	}
}
func (o *Owner) Role(role string) {
	if o == nil || !validOptional(role, 64) {
		return
	}
	i := o.inventory
	i.mu.Lock()
	defer i.mu.Unlock()
	if !o.valid() || i.serverOwned[o.id] {
		return
	}
	if s := i.sessions[o.id]; s != nil && s.EndedAt.IsZero() {
		identity(s, "", role, time.Now().UTC())
	}
}
func (o *Owner) End() {
	if o == nil {
		return
	}
	i := o.inventory
	i.mu.Lock()
	defer i.mu.Unlock()
	if o.valid() {
		i.sessionEnd(o.id)
	}
}

// SessionPath records a route generation without changing the logical session.
func (i *Inventory) SessionPath(id, transport string, epoch uint64) {
	if !validLabel(transport, 64) {
		return
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	i.sessionPath(id, transport, epoch)
}
func (i *Inventory) sessionPath(id, transport string, epoch uint64) {
	now := time.Now().UTC()
	s := i.sessions[id]
	if s == nil || !s.EndedAt.IsZero() || s.Transport == transport && s.Epoch == epoch {
		return
	}
	if len(s.Paths) > 0 {
		s.Paths[len(s.Paths)-1].EndedAt = now
	}
	s.Transport, s.Epoch = transport, epoch
	s.Paths = appendBounded(s.Paths, Path{Transport: transport, Epoch: epoch, StartedAt: now})
}

// Identity records changes of opaque user ID or role, including login/logout.
func (i *Inventory) Identity(id, userID, role string) {
	if !validOptional(userID, 128) || !validOptional(role, 64) {
		return
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	s := i.sessions[id]
	if s == nil || !s.EndedAt.IsZero() {
		return
	}
	identity(s, userID, role, time.Now().UTC())
}
func identity(s *Session, userID, role string, now time.Time) {
	if s.UserID == userID && s.Role == role {
		return
	}
	if s.UserID != "" && s.UserID != userID {
		s.Events = appendBounded(s.Events, Event{Kind: "logout", UserID: s.UserID, Role: s.Role, At: now})
	}
	if userID != "" && s.UserID != userID {
		s.Events = appendBounded(s.Events, Event{Kind: "login", UserID: userID, Role: role, At: now})
	} else if s.UserID == userID && s.Role != role {
		s.Events = appendBounded(s.Events, Event{Kind: "role", UserID: userID, Role: role, At: now})
	}
	s.UserID, s.Role = userID, role
}
func (i *Inventory) SessionEnd(id string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.sessionEnd(id)
}
func (i *Inventory) sessionEnd(id string) {
	s := i.sessions[id]
	if s == nil || !s.EndedAt.IsZero() {
		return
	}
	now := time.Now().UTC()
	s.EndedAt = now
	s.State = "closed"
	if len(s.Paths) > 0 {
		s.Paths[len(s.Paths)-1].EndedAt = now
	}
	if s.UserID != "" {
		s.Events = appendBounded(s.Events, Event{Kind: "logout", UserID: s.UserID, Role: s.Role, At: now})
	}
	s.Events = appendBounded(s.Events, Event{Kind: "disconnect", UserID: s.UserID, Role: s.Role, At: now})
}
func (i *Inventory) Sessions() []Session {
	i.mu.RLock()
	defer i.mu.RUnlock()
	out := make([]Session, 0, len(i.order))
	for _, id := range i.order {
		s := *i.sessions[id]
		s.Paths = append([]Path{}, s.Paths...)
		s.Events = append([]Event{}, s.Events...)
		out = append(out, s)
	}
	return out
}

// NodeSource supplies a current cluster snapshot and is called without the
// inventory lock. The returned function removes only this registration.
func (i *Inventory) NodeSource(source func() []Node) func() {
	i.mu.Lock()
	i.nodesVersion++
	version := i.nodesVersion
	i.nodes = source
	i.mu.Unlock()
	return func() {
		i.mu.Lock()
		if i.nodesVersion == version {
			i.nodes = nil
			i.nodesVersion++
		}
		i.mu.Unlock()
	}
}
func (i *Inventory) Nodes() []Node {
	i.mu.RLock()
	source := i.nodes
	i.mu.RUnlock()
	out := []Node{}
	if source == nil {
		return out
	}
	for _, node := range source() {
		if len(out) == MaxNodes {
			break
		}
		if !validText(node.ID, 128) || !validOptional(node.SessionID, 128) || !validOptional(node.Version, 128) || !validLabelOptional(node.Transport, 64) {
			continue
		}
		services := make([]string, 0, min(len(node.Services), MaxHistory))
		for _, s := range node.Services {
			if len(services) == MaxHistory {
				break
			}
			if validLabel(s, 128) {
				services = append(services, s)
			}
		}
		node.Services = services
		out = append(out, node)
	}
	return out
}

// SetKeys replaces one identity's verified public fingerprints. It never
// accepts public key bytes or private material.
func (i *Inventory) SetKeys(scope string, keys []Key) {
	if !validLabel(scope, 32) || len(keys) > MaxKeys {
		return
	}
	copyKeys := make([]Key, 0, len(keys))
	for _, key := range keys {
		if !validFingerprint(key.Fingerprint) {
			return
		}
		copyKeys = append(copyKeys, Key{Scope: scope, Generation: key.Generation, Fingerprint: key.Fingerprint})
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if _, exists := i.keys[scope]; !exists && len(i.keys) >= maxScopes {
		return
	}
	i.keys[scope] = copyKeys
}
func (i *Inventory) Keys() []Key {
	i.mu.RLock()
	defer i.mu.RUnlock()
	scopes := make([]string, 0, len(i.keys))
	for scope := range i.keys {
		scopes = append(scopes, scope)
	}
	sort.Strings(scopes)
	out := []Key{}
	for _, scope := range scopes {
		out = append(out, i.keys[scope]...)
	}
	return out
}
func appendBounded[T any](items []T, item T) []T {
	if len(items) == MaxHistory {
		copy(items, items[1:])
		items = items[:len(items)-1]
	}
	return append(items, item)
}
func validText(s string, max int) bool { return s != "" && validOptional(s, max) }
func validOptional(s string, max int) bool {
	return len(s) <= max && !strings.ContainsAny(s, "\x00\r\n")
}
func validLabelOptional(s string, max int) bool { return s == "" || validLabel(s, max) }
func validLabel(s string, max int) bool {
	if len(s) == 0 || len(s) > max {
		return false
	}
	for _, r := range s {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._-", r) {
			continue
		}
		return false
	}
	return true
}
func validFingerprint(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, r := range s {
		if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f') {
			return false
		}
	}
	return true
}
