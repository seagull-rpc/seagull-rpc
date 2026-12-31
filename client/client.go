package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/compression"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercheck"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/endpoint"
	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// Config configures application RPCs. The Dialer owns the underlying connection.
type Config struct {
	// Registry handles callbacks from the server. Start takes a snapshot.
	// A nil registry accepts no application callbacks.
	Registry *rpc.Registry

	// Credentials are passed to the server's authorization function when
	// the channel establishes a session. Start copies the slice.
	Credentials []byte

	// StoreFactory creates a store for each new session. If nil, the
	// client keeps the session's replicated values in memory.
	StoreFactory rpc.StoreFactory

	// PeerRegistry handles incoming streams from other clients.
	// PeerPermission restricts the registered methods a peer may call.
	// A nil PeerRegistry disables peer calls. A nil PeerPermission
	// permits all registered peer methods.
	PeerRegistry   *rpc.Registry
	PeerPermission *rpc.Permission

	// Serializer selects the message format. The Seagull channel uses
	// MessagePack when Serializer is nil.
	Serializer serialization.Serializer

	// Compression limits the mode the server may select. The zero value
	// accepts the server's choice. To use a custom Compressor, leave
	// Compression unset.
	Compressor  compression.Driver
	Compression rpc.CompressionMode

	// DictionaryStore caches verified dictionaries across connections.
	DictionaryStore channel.DictionaryStore

	// OnSession runs after the new session is usable. It may call the client.
	// A cancelled reset can return while OnSession is still running.
	OnSession func(*Session)
}

// Client makes RPCs on one logical session at a time.
// Create a Client with [New], call [Client.Start] once, and release it
// with [Client.Close]. Calls may run concurrently. A Client must not be
// copied after first use.
type Client struct {
	dialer          channel.Dialer
	mu              sync.Mutex
	session         *Session
	resetting       *Session
	reconnecting    *reconnectAttempt
	disconnected    chan struct{}
	started, closed bool
}

type reconnectAttempt struct {
	ready chan struct{}
	done  chan struct{}
	err   error
}

func newReconnectAttempt() *reconnectAttempt {
	return &reconnectAttempt{ready: make(chan struct{}), done: make(chan struct{})}
}

// New binds an RPC client to exactly one logical channel.
func New(dialer channel.Dialer) (*Client, error) {
	if drivercheck.Nil(dialer) {
		return nil, errors.New("missing client channel")
	}
	return &Client{dialer: dialer, disconnected: make(chan struct{})}, nil
}

// Start opens the first session using config. The client copies the
// credentials before passing them to the channel. Keep ctx alive while
// using the client. A dialer failure closes the client.
func (b *Client) Start(ctx context.Context, config Config) error {
	reg, err := config.Registry.ClientRegistry(drivercontrol.Key{})
	if err != nil {
		return err
	}
	config.Registry = reg
	b.mu.Lock()
	if b.started || b.closed {
		b.mu.Unlock()
		return errors.New("client already started or closed")
	}
	b.started = true
	b.mu.Unlock()
	if scope := observe.From(ctx); scope == nil || scope.Side != observe.Worker {
		ctx = observe.Side(ctx, observe.Client)
	}
	owner := ctx
	provider := telemetry.FromContext(ctx)
	opts := channel.ClientOptions{
		Telemetry:       provider.Telemetry("channel"),
		Logger:          provider.Logger("channel"),
		Formats:         channel.Formats{Serializer: config.Serializer, Compressor: config.Compressor, Compression: config.Compression},
		Credentials:     append([]byte(nil), config.Credentials...),
		DictionaryStore: config.DictionaryStore,
		AllowPeer: func(method string) bool {
			return config.PeerRegistry.IsStream(method) && config.PeerPermission.Allows(method)
		},
		Open: func(ctx context.Context, conn channel.Conn, role rpc.Role) (channel.Session, error) {
			return b.open(observe.Inherit(ctx, owner), owner, conn, role, config)
		},
	}
	if err := b.dialer.Start(ctx, opts); err != nil {
		b.Close()
		return err
	}
	return nil
}

func (b *Client) open(ctx, ownerCtx context.Context, conn channel.Conn, role rpc.Role, config Config) (channel.Session, error) {
	b.mu.Lock()
	attempt := b.reconnecting
	b.mu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	stats := conn.Stats()
	var owner *inspect.Owner
	if i := inspect.From(ctx); i != nil {
		side := observe.Client
		if scope := observe.From(ctx); scope != nil {
			side = scope.Side
		}
		owner = i.StartOwned(inspect.Session{ID: stats.ID, Side: side, Transport: stats.Transport, Epoch: stats.Epoch, Role: string(role)}, false)
		ctx = inspect.WithOwner(ctx, owner)
	}
	ep, err := endpoint.New(ctx, conn, config.Registry, nil, config.StoreFactory, role, "", false)
	if err != nil {
		owner.End()
		cancel()
		return channel.Session{}, err
	}
	s := &Session{ctx: ctx, cancel: cancel, id: stats.ID, conn: conn, endpoint: ep, peerRegistry: config.PeerRegistry, peerPermission: config.PeerPermission, inventory: owner}
	s.registerSpeedControls()
	ep.Controls(drivercontrol.Key{}).OnReset(func(ctx context.Context) error {
		return b.reset(ctx, ownerCtx, s)
	})
	closeSession := func() {
		_ = s.Close()
		b.mu.Lock()
		if b.session == s && b.resetting != s {
			b.signalLoss()
		}
		b.mu.Unlock()
	}
	return channel.Session{
		Endpoint: ep,
		Controls: channel.NewControls(drivercontrol.Key{}, ep),
		Close:    closeSession,
		Ready: func() {
			b.mu.Lock()
			if b.closed || !s.active() {
				b.mu.Unlock()
				s.Close()
				return
			}
			// A manual reconnect follows a loss. Automatic replacement
			// preserves the signal observed by the application.
			if b.session != nil && b.session != b.resetting {
				b.signalLoss()
				b.disconnected = make(chan struct{})
			}
			b.session = s
			b.resetting = nil
			if attempt != nil && b.reconnecting == attempt {
				b.reconnecting = nil
				close(attempt.ready)
			}
			b.mu.Unlock()
			endpoint.WatchPaths(ctx, conn, owner)
			endpoint.Run(ctx, conn, ep, s.serveStream, closeSession)
			if config.OnSession != nil {
				config.OnSession(s)
			}
		},
	}, nil
}

// Disconnected returns a signal for the current connection. Successful
// server-initiated resets keep it open. Close, connection loss or failure to
// establish a replacement closes it. After manual Reconnect get a new signal.
// Use Session.Done to watch one logical session instead.
func (b *Client) Disconnected() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.disconnected
}

// signalLoss is called with b.mu held.
func (b *Client) signalLoss() {
	select {
	case <-b.disconnected:
	default:
		close(b.disconnected)
	}
}

func (b *Client) reset(ctx, owner context.Context, old *Session) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrReconnect
	}
	if b.session != old {
		ready := b.session != nil && b.session.active()
		b.mu.Unlock()
		if ready {
			return nil
		}
		return ErrReconnect
	}
	b.resetting = old
	attempt := b.reconnecting
	start := attempt == nil
	if start {
		attempt = newReconnectAttempt()
		b.reconnecting = attempt
	}
	b.mu.Unlock()
	_ = old.Close()

	// A late reply to a cancelled call uses the client lifetime. For a live
	// caller also respect its deadline during the replacement handshake.
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	stop := context.AfterFunc(owner, cancel)
	defer func() { stop(); cancel() }()
	if start {
		go b.reconnect(ctx, attempt)
	}
	var err error
	select {
	case <-attempt.done:
		err = attempt.err
	case <-ctx.Done():
		err = ctx.Err()
		if start {
			// A cancelled handshake must release the dialer before the
			// caller can retry. A published session can already be in OnSession.
			select {
			case <-attempt.ready:
			case <-attempt.done:
			}
		}
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if err == nil && !b.closed && b.session != old && b.session.active() {
		return nil
	}
	if b.resetting == old {
		b.resetting = nil
		b.signalLoss()
	}
	if err != nil {
		return fmt.Errorf("%w: %w", ErrReconnect, err)
	}
	return ErrReconnect
}

// ErrReconnect means the server confirmed a reset but the call could not
// confirm replacement. The old session is closed. If no new session is active,
// retry connection setup with Reconnect.
var ErrReconnect = errors.New("session ended without a confirmed reconnection")

// Reconnect starts a fresh session after the previous one closes.
// Outstanding calls are never replayed.
func (b *Client) Reconnect(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	if !b.started || b.closed || b.reconnecting != nil || b.resetting != nil {
		b.mu.Unlock()
		return errors.New("client inactive or already replacing a session")
	}
	if b.session != nil && b.session.active() {
		b.mu.Unlock()
		return errors.New("current session is still active")
	}
	attempt := newReconnectAttempt()
	b.reconnecting = attempt
	b.mu.Unlock()
	return b.reconnect(ctx, attempt)
}

func (b *Client) reconnect(ctx context.Context, attempt *reconnectAttempt) error {
	err := b.dialer.Reconnect(ctx)
	b.mu.Lock()
	if b.reconnecting == attempt {
		b.reconnecting = nil
	}
	attempt.err = err
	close(attempt.done)
	b.mu.Unlock()
	return err
}

// GetRole returns an empty string outside an active session.
func (b *Client) GetRole() rpc.Role {
	if s := b.Session(); s != nil && s.active() {
		return s.GetRole()
	}
	return ""
}

// Session returns the current session, or nil before connection.
func (b *Client) Session() *Session { b.mu.Lock(); defer b.mu.Unlock(); return b.session }

// Call sends an RPC through the session's active channel.
func (b *Client) Call(ctx context.Context, method string, args, reply any) error {
	session := b.Session()
	if session == nil {
		return errors.New("missing RPC session")
	}
	return session.Call(ctx, method, args, reply)
}

// CallBatch sends a batch of RPCs through an authorized session.
func (b *Client) CallBatch(ctx context.Context, calls []rpc.BatchCall) ([]error, error) {
	session := b.Session()
	if session == nil {
		return nil, errors.New("missing RPC session")
	}
	return session.CallBatch(ctx, calls)
}

// Close releases the session and the dialer. It is safe to call repeatedly.
func (b *Client) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	b.signalLoss()
	session := b.session
	b.mu.Unlock()
	if session != nil {
		session.Close()
	}
	return b.dialer.Close()
}
