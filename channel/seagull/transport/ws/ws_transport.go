package ws

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// Config configures the WebSocket provider. The application owns routing and the HTTP
// listener.
type Config struct {
	// MaxStreamConnections bounds secondary connections per logical session.
	// Zero allows eight connections. Negative values are invalid.
	MaxStreamConnections int
	// StreamIdleTimeout bounds how long a reusable secondary connection stays
	// in the idle pool. Nonpositive values use 30 seconds.
	StreamIdleTimeout time.Duration
	ID                string
	// URL is the address for client bootstrap. Remote endpoints require wss.
	URL     string
	Headers http.Header
	// Dialer configures outbound connections. Nil uses [websocket.DefaultDialer].
	Dialer *websocket.Dialer
	// IdleTimeout bounds how long a connection waits for read activity. Zero
	// uses one minute.
	IdleTimeout time.Duration
	// PingPeriod sets the heartbeat interval. Zero uses one third of IdleTimeout.
	// The effective interval must be positive and shorter than IdleTimeout.
	PingPeriod time.Duration
	// InboundURL is the client's public endpoint for server-initiated WebSocket
	// connections.
	InboundURL string
	// AllowPeerURL approves server-side dial targets. A nil function disables dialing.
	AllowPeerURL func(*url.URL) bool
	// CheckOrigin controls HTTP upgrades. Nil accepts all origins for server
	// bootstrap and requires no Origin header for a reverse client attachment.
	CheckOrigin func(*http.Request) bool
}

// WSTransport provides a WebSocket transport with a mountable HTTP handler.
type WSTransport struct {
	config  Config
	mu      sync.Mutex
	runtime *wsRuntime
}

// New creates an inactive WebSocket provider.
func New(config Config) *WSTransport {
	if config.ID == "" {
		config.ID = "ws"
	}
	if config.IdleTimeout == 0 {
		config.IdleTimeout = time.Minute
	}
	if config.PingPeriod == 0 {
		config.PingPeriod = config.IdleTimeout / 3
	}
	config.Headers = config.Headers.Clone()
	if config.Dialer != nil {
		clone := *config.Dialer
		config.Dialer = &clone
	}
	return &WSTransport{config: config}
}

// ID returns the stable profile ID.
func (p *WSTransport) ID() string { return p.config.ID }

// Handle returns the HTTP handler. It rejects upgrades before startup and after Close.
func (p *WSTransport) Handle() http.HandlerFunc {
	return func(w http.ResponseWriter, request *http.Request) {
		p.mu.Lock()
		runtime := p.runtime
		p.mu.Unlock()
		if runtime == nil {

			http.Error(w, "WebSocket transport has not started", http.StatusServiceUnavailable)
			return
		}
		runtime.mu.Lock()
		pending := runtime.pending
		if runtime.closed || (runtime.options.Accept == nil && (pending == nil || runtime.pendingClaimed)) {
			runtime.mu.Unlock()

			runtime.options.Logger.WarnContext(runtime.ctx, "Failed to open WebSocket", "stage", "provider_state", "transport", runtime.config.ID)
			http.Error(w, "WebSocket transport closed", http.StatusServiceUnavailable)
			return
		}
		if runtime.options.Accept == nil {
			runtime.pendingClaimed = true
		}
		checkOrigin := runtime.config.CheckOrigin
		if checkOrigin == nil {
			if runtime.options.Accept != nil {
				checkOrigin = func(*http.Request) bool { return true }
			} else {
				checkOrigin = func(request *http.Request) bool { return len(request.Header.Values("Origin")) == 0 }
			}
		}
		runtime.mu.Unlock()
		// Browsers reject an Upgrade that omits Sec-WebSocket-Protocol after
		// they offered protocols. Negotiate only the public protocol name,
		// never echo the rstsss.<bearer> credential back in response headers.
		// Legacy Go clients offering no subprotocol remain unchanged.
		upgrader := websocket.Upgrader{
			CheckOrigin:  checkOrigin,
			Subprotocols: []string{"seagull"},
		}
		conn, err := upgrader.Upgrade(w, request, nil)
		if err != nil {

			runtime.options.Logger.WarnContext(runtime.ctx, "Failed to open WebSocket", "stage", "http_upgrade", "transport", runtime.config.ID)
			runtime.mu.Lock()
			if runtime.pending == pending {
				runtime.pendingClaimed = false
			}
			runtime.mu.Unlock()
			return
		}
		runtime.mu.Lock()
		if runtime.closed || (runtime.options.Accept == nil && runtime.pending != pending) {
			runtime.mu.Unlock()

			runtime.options.Logger.WarnContext(runtime.ctx, "Failed to open WebSocket", "stage", "post_upgrade", "transport", runtime.config.ID)
			conn.Close()
			return
		}
		runtime.connections[conn] = struct{}{}
		runtime.mu.Unlock()
		frame := runtime.wrap(conn)
		defer frame.Close()
		if runtime.options.Accept != nil {
			acceptCtx := runtime.ctx
			if account, ok := transport.PrincipalFromContext(request.Context()); ok {
				acceptCtx = transport.WithPrincipal(acceptCtx, account)
			}
			// The session listener owns the handshake outcome and its diagnostic.
			_ = runtime.options.Accept(acceptCtx, frame)
			return
		}
		runtime.mu.Lock()
		if runtime.pending != pending || runtime.closed {
			runtime.mu.Unlock()
			return
		}
		select {
		case pending <- frame:
			runtime.mu.Unlock()
		default:
			runtime.mu.Unlock()
			return
		}
		select {
		case <-frame.done:
		case <-runtime.ctx.Done():
		}
	}
}

// StartServer enables the handler on the application's listener.
func (p *WSTransport) StartServer(ctx context.Context, options transport.ServerOptions) (transport.ServerRuntime, error) {
	if options.Accept == nil {
		return nil, errors.New("WebSocket server requires Accept")
	}
	return p.start(ctx, options)
}

// StartClient enables outbound dialing and optional reverse attachments on
// [WSTransport.Handle]. It does not accept server-side bootstrap requests.
func (p *WSTransport) StartClient(ctx context.Context, opts transport.ClientOptions) (transport.ClientRuntime, error) {
	if p.config.URL == "" && p.config.InboundURL == "" {
		return nil, errors.New("WebSocket client requires a bootstrap or inbound URL")
	}
	for _, raw := range []string{p.config.URL, p.config.InboundURL} {
		if raw != "" {
			if _, err := validateWSURL(raw); err != nil {
				return nil, err
			}
		}
	}
	return p.start(ctx, transport.ServerOptions{Telemetry: opts.Telemetry, Logger: opts.Logger})
}

func validateWSURL(raw string) (*url.URL, error) {
	target, err := url.Parse(raw)
	if err != nil || target.Host == "" || target.User != nil || target.Fragment != "" {
		return nil, errors.New("invalid WebSocket URL")
	}
	if target.Scheme != "wss" && !(target.Scheme == "ws" && (target.Hostname() == "localhost" || target.Hostname() == "127.0.0.1" || target.Hostname() == "::1")) {
		return nil, errors.New("remote WebSocket transport requires WSS")
	}
	return target, nil
}

func (p *WSTransport) start(ctx context.Context, options transport.ServerOptions) (*wsRuntime, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.runtime != nil {
		return nil, errors.New("WebSocket provider already started")
	}
	if p.config.MaxStreamConnections < 0 {
		return nil, errors.New("WS MaxStreamConnections must not be negative")
	}
	if p.config.IdleTimeout <= 0 || p.config.PingPeriod <= 0 || p.config.PingPeriod >= p.config.IdleTimeout {
		return nil, errors.New("invalid WebSocket heartbeat timeouts")
	}
	if p.config.ID == "" {
		return nil, errors.New("missing WebSocket profile ID")
	}
	if options.Logger == nil {
		options.Logger = telemetry.FromContext(ctx).Logger("channel.ws")
	}
	ctx, cancel := context.WithCancel(ctx)
	runtime := &wsRuntime{ctx: ctx, cancel: cancel, config: p.config, options: options, connections: make(map[*websocket.Conn]struct{})}
	p.runtime = runtime
	go func() { <-ctx.Done(); runtime.Close() }()
	return runtime, nil
}

type wsRuntime struct {
	ctx            context.Context
	cancel         context.CancelFunc
	config         Config
	options        transport.ServerOptions
	mu             sync.Mutex
	closed         bool
	connections    map[*websocket.Conn]struct{}
	pending        chan transport.FrameConn
	pendingClaimed bool
}

func (r *wsRuntime) Bootstrap(ctx context.Context) (transport.FrameConn, error) {
	if r.config.URL == "" {
		return nil, errors.New("WebSocket profile does not support bootstrap")
	}
	return r.dial(ctx, r.config.URL)
}

func (r *wsRuntime) dial(ctx context.Context, target string) (transport.FrameConn, error) {
	dialer := r.config.Dialer
	if dialer == nil {
		dialer = websocket.DefaultDialer
	}
	conn, response, err := dialer.DialContext(ctx, target, r.config.Headers)
	if response != nil && response.Body != nil {
		response.Body.Close()
	}
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		conn.Close()
		return nil, errors.New("WebSocket transport closed")
	}
	r.connections[conn] = struct{}{}
	return r.wrap(conn), nil
}

func (r *wsRuntime) Initiate(ctx context.Context, signal transport.Signaler) (transport.FrameConn, error) {
	if r.config.AllowPeerURL == nil {
		return nil, errors.New("server-side WebSocket Dial disabled by configuration")
	}
	remote, err := signal.Exchange(ctx, nil)
	if err != nil {
		return nil, err
	}
	if len(remote) > 4096 {
		return nil, errors.New("WebSocket peer URL exceeds the limit")
	}
	target, err := validateWSURL(string(remote))
	if err != nil {
		return nil, err
	}
	if !r.config.AllowPeerURL(target) {
		return nil, errors.New("WebSocket peer URL not allowed")
	}
	return r.dial(ctx, target.String())
}

func (r *wsRuntime) AcceptAdditional(ctx context.Context, signal transport.Signaler) (transport.FrameConn, error) {
	if r.config.InboundURL == "" {
		return nil, errors.New("inbound WebSocket endpoint not configured")
	}
	queue := make(chan transport.FrameConn, 1)
	r.mu.Lock()
	if r.pending != nil || r.closed {
		r.mu.Unlock()
		return nil, errors.New("inbound WebSocket negotiation unavailable")
	}
	r.pending = queue
	r.pendingClaimed = false
	r.mu.Unlock()
	returned := false
	defer func() {
		r.mu.Lock()
		r.pending = nil
		r.pendingClaimed = false
		if !returned {
			select {
			case conn := <-queue:
				r.mu.Unlock()
				conn.Close()
				return
			default:
			}
		}
		r.mu.Unlock()
	}()
	if _, err := signal.Exchange(ctx, []byte(r.config.InboundURL)); err != nil {
		return nil, err
	}
	select {
	case conn := <-queue:
		returned = true
		return conn, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.ctx.Done():
		return nil, r.ctx.Err()
	}
}

type wsFrame struct {
	*websocket.Conn
	runtime      *wsRuntime
	once         sync.Once
	done         chan struct{}
	deadlineMu   sync.Mutex
	readDeadline time.Time
	// WebSocket allows one reader. Keep room for a small RPC frame and
	// the spare capacity ReadFrom requests before checking for EOF.
	readBuf [1024 + bytes.MinRead]byte
}

func (r *wsRuntime) wrap(conn *websocket.Conn) *wsFrame {
	frame := &wsFrame{Conn: conn, runtime: r, done: make(chan struct{})}
	conn.SetReadLimit(16 << 10)
	conn.SetPongHandler(func(string) error { return frame.applyReadDeadline() })
	go func() {
		ticker := time.NewTicker(r.config.PingPeriod)
		defer ticker.Stop()
		for {
			select {
			case <-frame.done:
				return
			case <-r.ctx.Done():
				frame.Close()
				return
			case <-ticker.C:
				if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(r.config.PingPeriod)); err != nil {
					frame.Close()
					return
				}
			}
		}
	}()
	return frame
}
func (c *wsFrame) SetReadDeadline(deadline time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	c.readDeadline = deadline
	return c.setDeadlineLocked()
}
func (c *wsFrame) setDeadlineLocked() error {
	deadline := time.Now().Add(c.runtime.config.IdleTimeout)
	if !c.readDeadline.IsZero() && c.readDeadline.Before(deadline) {
		deadline = c.readDeadline
	}
	return c.Conn.SetReadDeadline(deadline)
}
func (c *wsFrame) applyReadDeadline() error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	return c.setDeadlineLocked()
}
func (c *wsFrame) ReadMessage() (int, []byte, error) {
	if err := c.applyReadDeadline(); err != nil {
		return 0, nil, err
	}
	kind, r, err := c.Conn.NextReader()
	if err != nil {
		return kind, nil, err
	}
	buf := bytes.NewBuffer(c.readBuf[:0])
	if _, err := buf.ReadFrom(r); err != nil {
		return kind, nil, err
	}
	// Callers own the message beyond the next read. A larger buffer
	// already has independent storage and can be returned directly.
	if buf.Cap() == len(c.readBuf) {
		return kind, bytes.Clone(buf.Bytes()), nil
	}
	return kind, buf.Bytes(), nil
}

func (c *wsFrame) Close() error {
	var err error
	c.once.Do(func() {
		err = c.Conn.Close()
		c.runtime.mu.Lock()
		delete(c.runtime.connections, c.Conn)
		c.runtime.mu.Unlock()
		close(c.done)
	})
	return err
}

func (r *wsRuntime) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	connections := r.connections
	r.connections = make(map[*websocket.Conn]struct{})
	r.mu.Unlock()
	r.cancel()
	for conn := range connections {
		conn.Close()
	}
	return nil
}
