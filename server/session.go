package server

import (
	"context"
	"sync"

	"golang.org/x/sync/singleflight"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

// Session represents a logical client session.
type Session struct {
	conn          channel.Conn
	id            string
	endpoint      *rpc.Endpoint
	ctx           context.Context
	cancel        context.CancelFunc
	closeOnce     sync.Once
	server        *Server
	uploads       *uploadManager
	speedTest     speedTestLimiter
	speedTests    singleflight.Group
	speedOutbound speedTestLimiter
	inventory     *inspect.Owner
}

// Stats returns a consistent view of the channel without exposing physical connections.
func (s *Session) Stats() channel.Stats { return s.conn.Stats() }

// ID identifies the logical session and stays the same during migration.
func (s *Session) ID() string { return s.id }

// Context carries authorization data and is canceled when the session ends.
func (s *Session) Context() context.Context { return s.ctx }

// Endpoint returns the shared dispatcher for callbacks and diagnostics.
func (s *Session) Endpoint() *rpc.Endpoint { return s.endpoint }

// Done closes when the entire logical session ends.
func (s *Session) Done() <-chan struct{} { return s.ctx.Done() }

// Call waits for an RPC result or cancellation. It never retries automatically.
func (s *Session) Call(ctx context.Context, method string, args, reply any) error {
	return s.endpoint.CallContext(ctx, method, args, reply)
}

// CallBatch sends a batch and returns ordered results with individual errors.
func (s *Session) CallBatch(ctx context.Context, calls []rpc.BatchCall) ([]error, error) {
	return s.endpoint.CallBatchContext(ctx, calls)
}

// Close removes the session from its server, cancels active calls,
// and closes pending uploads. Subsequent calls to Close return nil.
func (s *Session) Close() error {
	var err error
	s.closeOnce.Do(func() {
		s.cancel()
		err = s.endpoint.Close()
		if s.uploads != nil {
			s.uploads.close()
		}
		s.server.mu.Lock()
		if s.server.sessions[s.id] == s {
			delete(s.server.sessions, s.id)
			s.inventory.End()
		}
		s.server.mu.Unlock()
	})
	return err
}

// GetRole returns the confirmed role of the logical session.
func (s *Session) GetRole() rpc.Role { return s.endpoint.State().GetRole() }

// SetRole changes the role used for access checks on this session.
// It leaves the authenticated user and the default role unchanged.
func (s *Session) SetRole(ctx context.Context, role rpc.Role) error {
	return s.endpoint.State().SetRole(ctx, role)
}

// ResetRole restores the role assigned when the session opened.
// It does not sign the user out or clear the session store.
func (s *Session) ResetRole(ctx context.Context) error { return s.endpoint.State().ResetRole(ctx) }
