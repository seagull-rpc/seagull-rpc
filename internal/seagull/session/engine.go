package session

import (
	"context"
	"net"
	"sync"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// Engine keeps one endpoint across all physical channels.
type Engine struct {
	id        string
	incoming  chan channel.Stream
	profile   string
	endpoint  *rpc.Endpoint
	codec     *sessionCodec
	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once
	hooks     Hooks
	reportMu  sync.Mutex
}

// ActiveTransport returns the selected driver without allocating a full snapshot.
func (s *Engine) ActiveTransport() string {
	s.codec.mu.Lock()
	defer s.codec.mu.Unlock()
	if ch := s.codec.channels[s.codec.active]; ch != nil && !ch.closed {
		return ch.profile
	}
	return ""
}

func (s *Engine) start() {
	if s.hooks.OnLoss != nil {
		s.codec.mu.Lock()
		s.codec.onLoss = s.hooks.OnLoss
		s.codec.mu.Unlock()
	}
	s.reportSelection()
	s.endpoint.Controls(drivercontrol.Key{}).OnShutdown(s.ctx, func() { s.Close() })
}

// ID identifies the logical session and stays the same during migration.
func (s *Engine) ID() string { return s.id }

// Context carries authorization data and is canceled when the session ends.
func (s *Engine) Context() context.Context { return s.ctx }

// Endpoint returns the shared dispatcher for callbacks and diagnostics.
func (s *Engine) Endpoint() *rpc.Endpoint { return s.endpoint }

// Done closes when the entire logical session ends.
func (s *Engine) Done() <-chan struct{} { return s.ctx.Done() }

// Call waits for an RPC result or cancellation. It never retries automatically.
func (s *Engine) Call(ctx context.Context, method string, args, reply any) error {
	return s.endpoint.CallContext(ctx, method, args, reply)
}

// Close ends the endpoint and session. Repeated calls are safe.
func (s *Engine) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		if s.endpoint != nil {
			_ = s.endpoint.Close()
		} else {
			_ = s.codec.Close()
		}
		if s.hooks.OnClose != nil {
			s.hooks.OnClose()
		}
	})
	return nil
}

func frameRemoteAddr(frame transport.FrameConn) string {
	if conn, ok := frame.(interface{ RemoteAddr() net.Addr }); ok && conn.RemoteAddr() != nil {
		return conn.RemoteAddr().String()
	}
	return ""
}

// reportSelection updates the live session when its active path changes.
func (s *Engine) reportSelection() {
	s.reportMu.Lock()
	defer s.reportMu.Unlock()
	s.codec.mu.Lock()
	channel := s.codec.channels[s.codec.active]
	if channel == nil || channel.closed {
		s.codec.mu.Unlock()
		return
	}
	frame, ok := channel.codec.(framed)
	s.codec.mu.Unlock()
	if !ok {
		return
	}
	s.endpoint.SetRemoteAddr(drivercontrol.Key{}, frameRemoteAddr(frame.Frame()))
}
