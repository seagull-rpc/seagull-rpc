package listen

import (
	"context"
	"crypto/ed25519"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"
	"github.com/google/uuid"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/driver"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/protection"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/session"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// Config holds the settings shared by all accepted Seagull connections.
type Config struct {
	Protection         protection.Driver
	MLDSAPrivateKey    []byte
	SignPriv           ed25519.PrivateKey
	KeyHistory         *rotation.History
	KeyID              string
	ResumptionIdentity func(context.Context) (string, error)
	ResumptionTTL      time.Duration
	Priorities         map[string]int
	DrainTimeout       time.Duration
	NegotiationTimeout time.Duration
}

type options struct {
	Config
	channel.ServerOptions
}

// Server manages providers and accepted Seagull sessions.
type Server struct {
	formats     wire.Formats
	compression rpc.CompressionMode
	dictionary  *serverDictionary

	providers  []transport.Provider
	mu         sync.Mutex
	config     options
	started    bool
	closed     bool
	ctx        context.Context
	cancel     context.CancelFunc
	runtimes   map[string]transport.ServerRuntime
	sessions   map[string]*Session
	resumption *resumptionStore
}

func New(config Config, providers []transport.Provider) (*Server, error) {
	if err := session.ValidateProviders(providers); err != nil {
		return nil, err
	}
	return &Server{config: options{Config: config}, providers: append([]transport.Provider(nil), providers...), runtimes: make(map[string]transport.ServerRuntime), sessions: make(map[string]*Session)}, nil
}

func (b *Server) Listen(ctx context.Context, opts channel.ServerOptions) error {
	if opts.Compression == "" && opts.Compressor == nil {
		opts.Compression = wire.DefaultCompression(opts.NodeControl)
	}
	if err := wire.ValidateCompression(rpc.Compression{Mode: opts.Compression, Dictionary: opts.Dictionary}); err != nil {
		return err
	}
	b.mu.Lock()
	config := options{Config: b.config.Config, ServerOptions: opts}
	b.mu.Unlock()
	prepared := newCompressionDictionary(opts.Dictionary)
	formats, err := wire.NewFormats(config.Serializer, config.Compressor, opts.Compression, config.Protection)
	if err != nil {
		return err
	}
	if config.Protection == nil {
		if len(config.SignPriv) != ed25519.PrivateKeySize || config.KeyID == "" {
			return errors.New("invalid server key pair")
		}
		if !config.KeyHistory.Current(config.SignPriv.Public().(ed25519.PublicKey)) {
			return errors.New("server key does not match the rotation history")
		}
	} else if config.SignPriv != nil || config.KeyID != "" || config.MLDSAPrivateKey != nil || config.KeyHistory != nil || config.ResumptionIdentity != nil {
		return errors.New("custom channel protection cannot use Seagull key and ticket settings")
	}
	if config.Authorize == nil || config.DrainTimeout < 0 || config.NegotiationTimeout < 0 {
		return errors.New("invalid Seagull server configuration")
	}
	if config.MLDSAPrivateKey != nil {
		if len(config.MLDSAPrivateKey) != mldsa65.PrivateKeySize {
			return errors.New("invalid ML-DSA-65 PrivateKey")
		}
		config.MLDSAPrivateKey = append([]byte(nil), config.MLDSAPrivateKey...)
	}
	config.SignPriv = append(ed25519.PrivateKey(nil), config.SignPriv...)
	priorities := make(map[string]int, len(config.Priorities))
	for id, priority := range config.Priorities {
		priorities[id] = priority
	}
	config.Priorities = priorities
	b.mu.Lock()
	if b.started || b.closed {
		b.mu.Unlock()
		return errors.New("Seagull server already started or closed")
	}
	b.started = true
	if s := observe.From(ctx); s != nil && s.Side != observe.Gateway {
		ctx = observe.Side(ctx, observe.Server)
	}
	b.ctx, b.cancel = context.WithCancel(ctx)
	b.config = config
	b.formats = formats
	if config.ResumptionIdentity != nil {
		b.resumption = newResumptionStore(config.ResumptionTTL)
	}
	b.dictionary = prepared
	b.compression = opts.Compression
	if config.Compressor != nil {
		b.compression = rpc.CompressionMode(config.Compressor.ID())
	}
	b.mu.Unlock()
	for _, provider := range b.providers {
		profile := provider.ID()
		runtime, err := provider.StartServer(b.ctx, transport.ServerOptions{
			Telemetry: opts.Telemetry, Logger: opts.Logger,
			Accept: func(ctx context.Context, conn transport.FrameConn) error { return b.accept(ctx, profile, conn) },
		})
		if err != nil {
			b.Close()
			return err
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			runtime.Close()
			return errors.New("server closed during Start")
		}
		b.runtimes[profile] = runtime
		b.mu.Unlock()
	}
	if i := inspect.From(ctx); i != nil && config.Protection == nil {
		history, err := config.KeyHistory.PublicKeys(config.SignPriv.Public().(ed25519.PublicKey))
		if err != nil {
			b.Close()
			return err
		}
		scope := "clients"
		if s := observe.From(ctx); s != nil && s.Side == observe.Gateway {
			scope = "nodes"
		}
		keys := make([]inspect.Key, len(history))
		for n, key := range history {
			keys[n] = inspect.Key{Scope: scope, Generation: key.Generation, Fingerprint: key.Fingerprint}
		}
		i.SetKeys(scope, keys)
	}
	go func() { <-b.ctx.Done(); b.Close() }()
	return nil
}

func (b *Server) accept(ctx context.Context, profile string, conn transport.FrameConn) (acceptErr error) {
	stage := "crypto_handshake"
	started := time.Now()
	defer func() {
		if acceptErr != nil {
			b.config.Logger.WarnContext(ctx, "Connection rejected", "transport", profile, "stage", stage)
		}
	}()
	defer conn.Close()
	handshake, err := b.handshake(ctx, conn, b.resumption)
	if err != nil {
		return err
	}

	b.config.Telemetry.Record(ctx, telemetry.Measurement{Name: "handshake", Transport: profile, Duration: time.Since(started)})
	stage = "secure_channel"
	codec, err := wire.Bootstrap(conn, handshake.Frames)
	if err != nil {
		return err
	}
	defer codec.Close()
	stage = "bootstrap_read"
	_ = conn.SetReadDeadline(time.Now().Add(session.NegotiationTimeout(b.config.NegotiationTimeout)))
	codec.SetReadLimit(16 << 10)
	var message rpc.Message
	if err := codec.ReadMessage(&message); err != nil {
		return err
	}
	if message.Func == driver.Attach {
		if handshake.ResumeUsed {
			return errors.New("resumption not valid for driver attach")
		}
		return b.attachBuffer(ctx, profile, codec, &message, handshake.Dictionary)
	}
	if message.Func != protocol.ControlBootstrap {
		return errors.New("expected Seagull bootstrap")
	}
	stage = "bootstrap_decode"
	var hello protocol.BootstrapHello
	if err := codec.UnmarshalArgs(&message, &hello); err != nil {
		return err
	}
	stage = "bootstrap_validation"
	// A client without mode negotiation cannot read the shared event format.
	if hello.Compression == "" {
		return errors.New("client does not support RPC compression negotiation")
	}
	if !b.formats.Match(hello.Serializer, hello.Protection) {
		return errors.New("incompatible RPC format or protection")
	}
	selected, err := b.formats.Select(b.compression, rpc.CompressionMode(hello.Compression))
	if err != nil {
		return err
	}
	if err := codec.Configure(b.formats, selected, handshake.Dictionary); err != nil {
		return err
	}
	if len(hello.Credentials) > 8<<10 || len(hello.Profiles) == 0 || len(hello.Profiles) > 32 {
		return errors.New("bootstrap metadata exceeds the limit")
	}
	seen := make(map[string]bool)
	for _, id := range hello.Profiles {
		if id == "" || len(id) > 128 || seen[id] {
			return errors.New("invalid bootstrap profiles")
		}
		seen[id] = true
	}
	if !seen[profile] {
		return errors.New("client did not advertise the bootstrap profile")
	}
	codec.SetReadLimit(limits.Message)
	stage = "credentials_authorize"
	authorization, err := b.config.Authorize(ctx, hello.Credentials)
	clear(hello.Credentials)
	if err != nil {
		return err
	}
	// An HTTP Upgrade may have been authorized with a different bearer
	// than the encrypted bootstrap. Never attribute a session across users.
	if upgradeAccount, ok := transport.PrincipalFromContext(ctx); ok {
		if authorization.Principal != upgradeAccount {
			if authorization.Cleanup != nil {
				authorization.Cleanup()
			}
			return errors.New("WS upgrade account differs from Seagull bootstrap credentials")
		}
	}

	if authorization.Cleanup != nil {
		defer authorization.Cleanup()
	}
	if authorization.Context != nil {
		ctx = authorization.Context
	}
	// No trusted state survives handshake without a fresh Authorize call.
	// A resumed ticket is useless with revoked/expired credentials.
	stage = "resumption_identity"
	identity := ""
	if b.resumption != nil && (hello.ResumeRequested || handshake.ResumeUsed) {
		if profile != "ws" {
			return errors.New("resumption supported only on WS bootstrap")
		}
		identity, err = b.config.ResumptionIdentity(ctx)
		if err != nil || identity == "" {
			return errors.New("unauthorized resumption identity")
		}
		if handshake.ResumeUsed && handshake.ResumeIdentity != identity {
			return errors.New("resumption ticket does not match authenticated identity")
		}
	}
	stage = "resumption_ticket"
	resumeID := ""
	var resumeSecret []byte
	var resumeExpires int64
	if b.resumption != nil && hello.ResumeRequested {
		resumeID, resumeSecret, resumeExpires, err = b.resumption.issue(identity)
		if err != nil {
			return err
		}
		defer clear(resumeSecret)
	}
	wsLocalIP := ""
	if profile == "ws" {
		if tcp, ok := conn.(interface{ UnderlyingConn() net.Conn }); ok {
			if addr := tcp.UnderlyingConn().LocalAddr(); addr != nil {
				if host, _, splitErr := net.SplitHostPort(addr.String()); splitErr == nil {
					wsLocalIP = host
				}
			}
		}
	}
	stage = "session_initialize"
	id, channelID := uuid.NewString(), uuid.NewString()
	ctx = observe.Inherit(ctx, b.ctx)
	session := newConnection(ctx, id, profile, channelID, codec, b.config.DrainTimeout)
	defer session.Close()
	link := session.engine.Connection(handshake.ResumeUsed, session.openStream)
	app, err := b.config.Open(session.ctx, link, authorization)
	if err != nil {
		return err
	}
	defer app.Close()
	if err := session.bind(app); err != nil {
		return err
	}
	session.endpoint.SetRemoteCancellation(drivercontrol.Key{}, hello.CancelRPC)
	session.server = b
	session.compression = selected
	session.peerProfiles = hello.Profiles
	session.setupPeers()
	session.serveStreams(channelID, codec)
	session.principal = authorization.Principal
	bufferProfile := session.setupBuffers(profile)
	stage = "internal_controls"
	if err := session.registerDictionaryControls(); err != nil {
		session.Close()
		return err
	}
	// The client can give its ID to a peer before WriteBootstrap returns.
	// Reserve it now, but keep other connections from using it until Ready
	// is on the wire. No network operation holds the server lock.
	stage = "session_register"
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return errors.New("server closed")
	}
	b.sessions[id] = session
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		delete(b.sessions, id)
		b.mu.Unlock()
	}()

	stage = "bootstrap_ready_write"
	if err := codec.WriteBootstrap(&rpc.Message{Func: protocol.ControlReady, Args: protocol.BootstrapReady{Serializer: b.formats.Serializer.ID(), Protection: b.formats.Protection, Compression: string(selected), Role: string(b.config.DefaultRole), CancelRPC: true, BufferProfile: bufferProfile, SessionID: id, ChannelID: channelID, WSServerIP: wsLocalIP, ResumeID: resumeID, ResumeSecret: resumeSecret, ResumeExpiresAt: resumeExpires, Dictionary: b.dictionaryInfo(selected)}}); err != nil {
		if resumeID != "" {
			b.resumption.revoke(resumeID)
		}
		session.Close()
		return err
	}
	_ = conn.SetReadDeadline(time.Time{})
	if err := session.ctx.Err(); err != nil {
		return err
	}
	b.config.Telemetry.Record(ctx, telemetry.Measurement{Name: "bootstrap", Transport: profile, Duration: time.Since(started)})
	session.start()
	close(session.ready)
	go session.upgradeLoop()
	app.Ready()
	<-session.ctx.Done()
	return nil
}

// readySession waits only for the requested connection. A failed bootstrap
// cancels the session instead of publishing it to peers and buffer lanes.
func (b *Server) readySession(ctx context.Context, id string) *Session {
	b.mu.Lock()
	s := b.sessions[id]
	b.mu.Unlock()
	if s == nil {
		return nil
	}
	select {
	case <-s.ready:
		if ctx.Err() == nil && s.ctx.Err() == nil {
			return s
		}
	case <-s.ctx.Done():
	case <-ctx.Done():
	}
	return nil
}

// Close ends all server sessions and shuts down providers. The caller owns the external
// HTTP server.
func (b *Server) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	cancel := b.cancel
	sessions := make([]*Session, 0, len(b.sessions))
	for _, session := range b.sessions {
		sessions = append(sessions, session)
	}
	runtimes := make([]transport.ServerRuntime, 0, len(b.runtimes))
	for _, runtime := range b.runtimes {
		runtimes = append(runtimes, runtime)
	}
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if b.resumption != nil {
		b.resumption.close()
	}
	for _, session := range sessions {
		session.Close()
	}
	for _, runtime := range runtimes {
		runtime.Close()
	}
	return nil
}
