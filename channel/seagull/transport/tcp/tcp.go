// Package tcp provides a bootstrap-only framed TCP transport.
package tcp

import (
	"context"
	"errors"
	"net"
	"sync"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
)

// Config contains the addresses for the role started on this provider.
type Config struct {
	ID         string
	ListenAddr string
	ServerAddr string
}

// Provider starts one server or client runtime. New does not open sockets.
type Provider struct {
	config  Config
	mu      sync.Mutex
	started bool
	addr    net.Addr
}

// New creates a provider without opening sockets. The default ID is "tcp".
func New(config Config) *Provider {
	if config.ID == "" {
		config.ID = "tcp"
	}
	return &Provider{config: config}
}

// ID returns the transport profile identifier.
func (p *Provider) ID() string { return p.config.ID }

// Addr reports the bound address after [Provider.StartServer], including its
// chosen port. It returns nil before a listener has started.
func (p *Provider) Addr() net.Addr { p.mu.Lock(); defer p.mu.Unlock(); return p.addr }

// StartServer binds the configured listen address and passes incoming framed
// connections to options.Accept. The runtime closes when ctx is canceled.
func (p *Provider) StartServer(ctx context.Context, options transport.ServerOptions) (transport.ServerRuntime, error) {
	if options.Accept == nil || p.config.ListenAddr == "" {
		return nil, errors.New("TCP server requires ListenAddr and Accept")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		return nil, errors.New("TCP provider already started")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", p.config.ListenAddr)
	if err != nil {
		return nil, err
	}
	r := newRuntime(ctx)
	r.listener = listener
	p.started = true
	p.addr = listener.Addr()
	r.watch()
	go r.serve(options.Accept)
	return r, nil
}

// StartClient prepares a runtime that dials the configured server address on demand.
func (p *Provider) StartClient(ctx context.Context, _ transport.ClientOptions) (transport.ClientRuntime, error) {
	if p.config.ServerAddr == "" {
		return nil, errors.New("TCP client requires ServerAddr")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		return nil, errors.New("TCP provider already started")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r := newRuntime(ctx)
	r.serverAddr = p.config.ServerAddr
	p.started = true
	r.watch()
	return r, nil
}

type runtime struct {
	ctx        context.Context
	cancel     context.CancelFunc
	stop       func() bool
	listener   net.Listener
	serverAddr string
	mu         sync.Mutex
	closeOnce  sync.Once
	closeErr   error
	closed     bool
	conns      map[net.Conn]struct{}
}

func newRuntime(parent context.Context) *runtime {
	ctx, cancel := context.WithCancel(parent)
	return &runtime{ctx: ctx, cancel: cancel, conns: make(map[net.Conn]struct{})}
}
func (r *runtime) watch() {
	r.mu.Lock()
	r.stop = context.AfterFunc(r.ctx, func() { _ = r.Close() })
	r.mu.Unlock()
}
func (r *runtime) serve(accept func(context.Context, transport.FrameConn) error) {
	for {
		conn, err := r.listener.Accept()
		if err != nil {
			_ = r.Close()
			return
		}
		frame, err := r.track(conn)
		if err != nil {
			_ = conn.Close()
			continue
		}
		go func() { defer frame.Close(); _ = accept(r.ctx, frame) }()
	}
}
func (r *runtime) Bootstrap(ctx context.Context) (transport.FrameConn, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(r.ctx, cancel)
	defer stop()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", r.serverAddr)
	if err != nil {
		return nil, err
	}
	frame, err := r.track(conn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return frame, nil
}
func (r *runtime) track(conn net.Conn) (transport.FrameConn, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, net.ErrClosed
	}
	r.conns[conn] = struct{}{}
	frame := transport.NewStream(conn, func() error { r.mu.Lock(); delete(r.conns, conn); r.mu.Unlock(); return nil })
	return &connection{FrameConn: frame, remote: conn.RemoteAddr()}, nil
}

type connection struct {
	transport.FrameConn
	remote net.Addr
}

func (c *connection) RemoteAddr() net.Addr { return c.remote }
func (r *runtime) Close() error {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		listener, stop, conns := r.listener, r.stop, r.conns
		r.conns = make(map[net.Conn]struct{})
		r.mu.Unlock()
		r.cancel()
		if stop != nil {
			stop()
		}
		if listener != nil {
			if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				r.closeErr = errors.Join(r.closeErr, err)
			}
		}
		for conn := range conns {
			if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				r.closeErr = errors.Join(r.closeErr, err)
			}
		}
	})
	return r.closeErr
}
