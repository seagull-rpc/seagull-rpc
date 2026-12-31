package rpc

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

// identityUse is protected by Session.mu. An identity change prevents new
// operations from joining, but never holds a lock while waiting for storage.
type identityUse struct {
	active   map[*EndpointMeta]int
	changing bool
	drained  chan struct{}
	retired  atomic.Bool
}

func identityDenied() error {
	return &Error{Code: PermissionDenied, Msg: "session changed or sign-in expired"}
}

// WithIdentity runs a local operation under the verified identity. Logout and identity
// or role changes wait for fn to return. Once a change is pending, new operations are
// rejected. Complete the transaction before returning from fn. Do not change identity
// or wait for logout inside fn.
//
// The session owner provides this operation. Nodes have a replica, so a shared store
// must enforce its own write permissions.
func (r Request) WithIdentity(fn func(userID string, role Role) error) error {
	s := r.Session
	if s == nil || s.defaultRole == "" || r.origin == nil || r.origin.PrincipalID == "" || r.Endpoint != s.peer {
		return identityDenied()
	}
	if err := r.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	use := &s.identity
	if use.changing || use.retired.Load() || r.revision < s.identityRevision ||
		s.peer.Meta().PrincipalID != r.origin.PrincipalID {
		s.mu.Unlock()
		return identityDenied()
	}
	role := Role(s.values.Get(roleKey))
	if use.active == nil {
		use.active = make(map[*EndpointMeta]int)
	}
	// For a direct RPC let the writer enqueue its response before a
	// waiting logout can close the channel. A second hold covers fn itself
	// if application code invoked it from another goroutine.
	if r.reply != nil {
		if r.reply.state.CompareAndSwap(0, replyWriting) {
			use.active[r.origin]++
		} else if r.reply.state.Load() != replyWriting {
			s.mu.Unlock()
			return identityDenied()
		}
	}
	use.active[r.origin]++
	s.mu.Unlock()
	defer s.releaseIdentity(r.origin)
	if err := r.Err(); err != nil {
		return err
	}
	return fn(r.origin.PrincipalID, role)
}

func (s *Session) releaseIdentity(owner *EndpointMeta) {
	s.mu.Lock()
	defer s.mu.Unlock()
	use := &s.identity
	if use.active[owner]--; use.active[owner] == 0 {
		delete(use.active, owner)
	}
	if len(use.active) == 0 && use.drained != nil {
		close(use.drained)
		use.drained = nil
	}
}

// beginIdentityChange must precede taking writes. A storage operation is
// allowed to update ordinary session values before finishing.
func (s *Session) beginIdentityChange(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r := RequestFromContext(ctx)
	s.mu.Lock()
	use := &s.identity
	if use.changing || use.retired.Load() || r.Session == s && r.origin != nil &&
		(r.revision < s.identityRevision || use.active[r.origin] != 0) {
		s.mu.Unlock()
		return identityDenied()
	}
	use.changing = true
	if len(use.active) == 0 {
		s.mu.Unlock()
		return nil
	}
	drained := make(chan struct{})
	use.drained = drained
	s.mu.Unlock()
	select {
	case <-drained:
		return nil
	case <-ctx.Done():
		s.endIdentityChange()
		return ctx.Err()
	}
}

func (s *Session) endIdentityChange() {
	s.mu.Lock()
	s.identity.changing = false
	s.identity.drained = nil
	s.mu.Unlock()
}

// Reset ends the logical session after the reply to this call. Use return
// r.Session.Reset(r) in a standalone unary server RPC. All WithIdentity operations
// complete before the state changes. After acknowledgment the client opens a fresh
// session without replaying the call.
func (s *Session) Reset(ctx context.Context) error {
	return s.ResetAfter(ctx, nil)
}

// ResetAfter waits for WithIdentity operations and calls revoke before resetting the
// session. Use it to revoke a database ticket. Invalid reset requests skip revoke. A
// revoke error keeps the session active. Call ResetAfter synchronously from the handler
// and never change identity or role inside revoke.
func (s *Session) ResetAfter(ctx context.Context, revoke func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r := RequestFromContext(ctx)
	if s.defaultRole == "" || r.Session != s || s.peer == nil || r.Endpoint != s.peer ||
		r.reply == nil || r.reply.batch || r.reply.stream || r.reply.state.Load() != 0 {
		return errors.New("session reset requires a standalone server RPC with a response")
	}
	if err := s.beginIdentityChange(ctx); err != nil {
		return err
	}
	defer s.endIdentityChange()
	if err := ctx.Err(); err != nil {
		return err
	}
	if revoke != nil {
		if err := revoke(); err != nil {
			return err
		}
	}
	// Once revocation succeeds cancellation cannot restore the old grant.
	s.writes.Lock()
	defer s.writes.Unlock()
	if err := ctx.Err(); revoke == nil && err != nil {
		return err
	}
	s.retire()
	if !r.reply.state.CompareAndSwap(0, replyReset) {
		go s.peer.Close()
		return errors.New("response already completed")
	}
	return nil
}

func (s *Session) retire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.identity.retired.Store(true)
	s.revision++
	s.identityRevision = s.revision
	s.values = nil
	s.peer.setPrincipalID("")
}

// The reader captures one caller before handing the message to a goroutine.
// Batch children inherit it, even those still waiting for a worker.
type admission struct {
	caller   EndpointMeta
	role     Role
	revision int
	batch    bool
	stream   bool
	state    atomic.Uint32
}

const (
	replyWriting = iota + 1
	replyReset
	replyComplete
)

func (e *Endpoint) capture(msg *Message) *admission {
	if msg.admitted == nil {
		caller, role, revision := e.admission()
		msg.admitted = &admission{caller: caller, role: role, revision: revision, batch: msg.Func == BatchFunction}
	}
	return msg.admitted
}

var errUnexpectedReset = errors.New("rpc: unexpected session reset")

func permitsReset(method string) bool {
	return method != BatchFunction && !isControlFunction(method)
}

// OnReset is installed by the client before the first message is read.
func (c controls) OnReset(reconnect func(context.Context) error) {
	c.endpoint.onReset = reconnect
}

// A successful write can still be in the QUIC or WebRTC send queue. Closing
// it here could discard the last reply. The client closes its side on receipt.
// The old session is already retired and cannot admit more requests.
func (e *Endpoint) closeAfterReset() {
	timer := time.AfterFunc(3*time.Second, func() { _ = e.Close() })
	context.AfterFunc(e.lifetime, func() { timer.Stop() })
}

func (e *Endpoint) restart(ctx context.Context) error {
	// Closing the old endpoint cancels BeginRequestContext. Keep the
	// caller's cancellation and the call deadline for the new handshake.
	if r := RequestFromContext(ctx); r.stopEndpoint != nil && r.Endpoint == e {
		r.stopEndpoint()
	}
	e.session.writes.Lock()
	e.session.retire()
	e.session.writes.Unlock()
	return e.onReset(ctx)
}
