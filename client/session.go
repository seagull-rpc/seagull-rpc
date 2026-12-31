package client

import (
	"context"
	"sync"

	"golang.org/x/sync/singleflight"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	"github.com/v-grabko1999/seagull-rpc/internal/speedtest"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

// Session represents a logical client session.
type Session struct {
	conn           channel.Conn
	id             string
	endpoint       *rpc.Endpoint
	ctx            context.Context
	cancel         context.CancelFunc
	closeOnce      sync.Once
	peerRegistry   *rpc.Registry
	peerPermission *rpc.Permission
	speedTests     singleflight.Group
	speedLimiter   speedtest.Limiter
	inventory      *inspect.Owner
}

func (s *Session) active() bool {
	select {
	case <-s.endpoint.Done():
		return false
	default:
		return s.ctx.Err() == nil
	}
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

// Close ends this session and cancels its outstanding calls.
// Subsequent calls to Close return nil. To release the dialer as well,
// use [Client.Close].
func (s *Session) Close() error {
	var err error
	s.closeOnce.Do(func() {
		err = s.endpoint.Close()
		s.cancel()
		s.inventory.End()
	})
	return err
}

// GetRole returns the confirmed role of the logical session.
func (s *Session) GetRole() rpc.Role { return s.endpoint.State().GetRole() }
