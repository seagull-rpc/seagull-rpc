package server

import (
	"context"
	"errors"
	"sync"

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

// Authorization describes the session granted by the application.
type Authorization = channel.Authorization

// Config owns application policy. All network settings belong to the listener.
type Config struct {
	// Serializer selects the message format. The Seagull channel uses
	// MessagePack when Serializer is nil.
	Serializer serialization.Serializer

	// Compressor replaces the channel's compression driver. When setting
	// Compressor, omit the compression settings in [New].
	Compressor compression.Driver

	// DefaultRole is the initial role of each session. An empty role
	// selects [rpc.Guest].
	DefaultRole rpc.Role

	// StoreFactory creates a store for each new session. If nil, the
	// server keeps session values in memory.
	StoreFactory rpc.StoreFactory

	// AllowPeer authorizes a call between two live sessions. The caller's
	// permissions must also allow the method. A nil function denies all
	// peer calls.
	AllowPeer func(from, to *Session, method string) bool

	// Registry holds the application methods. Start takes a snapshot.
	// A nil registry exposes no application methods.
	Registry *rpc.Registry

	// Authorize receives the credentials supplied by the client. It must
	// return an error to reject the session. Start requires a non-nil
	// Authorize function.
	Authorize func(context.Context, []byte) (Authorization, error)

	// OnSession, if set, runs when a new session is ready for RPCs.
	OnSession func(*Session)

	// Upload limits file transfers when [New] was given file storage.
	Upload UploadConfig
}

// Server dispatches incoming calls and maintains the active sessions
// for a listener. Create a Server with [New], start it with [Server.Start],
// and call [Server.Close] when the application shuts down. A Server must
// not be copied after first use.
type Server struct {
	listener        channel.Listener
	settings        rpc.Compression
	storage         FileStorage
	mu              sync.Mutex
	config          Config
	started, closed bool
	sessions        map[string]*Session
	cancel          context.CancelFunc
}

// New prepares the RPC server. The listener owns format negotiation and
// can validate its compression settings before any resources are started.
func New(storage FileStorage, listener channel.Listener, compression ...rpc.Compression) (*Server, error) {
	if drivercheck.Nil(listener) {
		return nil, errors.New("missing server channel")
	}
	if drivercheck.Nil(storage) {
		storage = nil
	}
	if len(compression) > 1 {
		return nil, errors.New("only one compression configuration is allowed")
	}
	var settings rpc.Compression
	if len(compression) > 0 {
		settings = compression[0]
	}
	if validator, ok := listener.(channel.CompressionValidator); ok {
		if err := validator.ValidateCompression(settings); err != nil {
			return nil, err
		}
	}
	settings.Dictionary = append([]byte(nil), settings.Dictionary...)
	return &Server{storage: storage, listener: listener, settings: settings, sessions: make(map[string]*Session)}, nil
}

// Start prepares the registry and authorizes incoming logical connections.
func (b *Server) Start(ctx context.Context, config Config) error {
	if config.Authorize == nil {
		return errors.New("missing RPC authorization")
	}
	if config.DefaultRole == "" {
		config.DefaultRole = rpc.Guest
	}
	if !config.DefaultRole.Valid() {
		return errors.New("invalid initial session role")
	}
	if err := config.Upload.validate(); err != nil {
		return err
	}
	config.Registry = config.Registry.Clone()
	mode := b.settings.Mode
	if config.Compressor != nil {
		if mode != "" || len(b.settings.Dictionary) != 0 {
			return errors.New("custom compressor cannot be combined with another compression mode")
		}
		if drivercheck.Nil(config.Compressor) {
			return errors.New("missing compression driver")
		}
	}
	if scope := observe.From(ctx); scope == nil || scope.Side != observe.Gateway {
		ctx = observe.Side(ctx, observe.Server)
	}
	b.mu.Lock()
	if b.started || b.closed {
		b.mu.Unlock()
		return errors.New("server already started or closed")
	}
	b.started = true
	b.config = config
	ctx, b.cancel = context.WithCancel(ctx)
	b.mu.Unlock()
	provider := telemetry.FromContext(ctx)
	opts := channel.ServerOptions{
		Telemetry:   provider.Telemetry("channel"),
		Logger:      provider.Logger("channel"),
		Formats:     channel.Formats{Serializer: config.Serializer, Compressor: config.Compressor, Compression: mode},
		Dictionary:  b.settings.Dictionary,
		NodeControl: config.Registry.IsNodeControl(),
		DefaultRole: config.DefaultRole,
		Authorize:   config.Authorize,
		AllowPeer:   b.allowPeer,
		Open: func(accepted context.Context, c channel.Conn, a channel.Authorization) (channel.Session, error) {
			return b.open(observe.Inherit(accepted, ctx), c, a)
		},
	}
	if err := b.listener.Listen(ctx, opts); err != nil {
		b.Close()
		return err
	}
	go func() { <-ctx.Done(); b.Close() }()
	return nil
}

func (b *Server) allowPeer(from, to, method string) bool {
	b.mu.Lock()
	caller, target := b.sessions[from], b.sessions[to]
	b.mu.Unlock()
	return caller != nil && target != nil && caller.ctx.Err() == nil && target.ctx.Err() == nil &&
		b.config.AllowPeer != nil && caller.endpoint.Allows(method) && b.config.AllowPeer(caller, target, method)
}

func (b *Server) open(ctx context.Context, conn channel.Conn, a Authorization) (channel.Session, error) {
	ctx, cancel := context.WithCancel(ctx)
	ep, err := endpoint.New(ctx, conn, b.config.Registry, a.Permission, b.config.StoreFactory, b.config.DefaultRole, a.Principal.ID, true)
	if err != nil {
		cancel()
		return channel.Session{}, err
	}
	stats := conn.Stats()
	s := &Session{id: stats.ID, server: b, conn: conn, endpoint: ep, ctx: ctx, cancel: cancel}
	s.setupUploads(b.storage, b.config.Upload)
	if err := s.registerInternalControls(); err != nil {
		s.Close()
		return channel.Session{}, err
	}
	b.mu.Lock()
	if s.id == "" || b.closed || b.sessions[s.id] != nil {
		b.mu.Unlock()
		s.Close()
		return channel.Session{}, errors.New("could not register RPC session")
	}
	b.sessions[s.id] = s
	if i := inspect.From(ctx); i != nil {
		side := observe.Server
		if scope := observe.From(ctx); scope != nil {
			side = scope.Side
		}
		s.inventory = i.StartOwned(inspect.Session{
			ID: s.id, Side: side, Transport: stats.Transport, Epoch: stats.Epoch,
			UserID: a.Principal.ID, Role: string(b.config.DefaultRole),
		}, true)
	}
	b.mu.Unlock()
	closeSession := func() { s.Close() }
	return channel.Session{
		Endpoint: ep,
		Controls: channel.NewControls(drivercontrol.Key{}, ep),
		Close:    closeSession,
		Ready: func() {
			endpoint.WatchPaths(ctx, conn, s.inventory)
			endpoint.Run(ctx, conn, ep, s.serveStream, closeSession)
			if b.config.OnSession != nil {
				b.config.OnSession(s)
			}
		},
	}, nil
}

// Close releases the RPC sessions and stops the listener. The HTTP server
// belongs to the caller.
func (b *Server) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	sessions := make([]*Session, 0, len(b.sessions))
	for _, s := range b.sessions {
		sessions = append(sessions, s)
	}
	cancel := b.cancel
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	for _, s := range sessions {
		s.Close()
	}
	return b.listener.Close()
}

// SessionFor resolves an authenticated endpoint, including calls received
// between session.start and OnSession. Never accept a caller-supplied ID.
func (b *Server) SessionFor(ep *rpc.Endpoint) *Session {
	id := ep.Meta().ID
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.sessions[id]
	if s == nil || s.endpoint != ep || s.ctx.Err() != nil {
		return nil
	}
	return s
}
