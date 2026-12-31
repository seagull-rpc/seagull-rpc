package dial

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/driver"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/protection"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercheck"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/session"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// Config contains the settings of one outgoing Seagull channel.
type Config struct {
	Protection         protection.Driver
	PeerDrivers        []transport.PeerDriver
	PeerTimeout        time.Duration
	MLDSAPublicKey     []byte
	DisableResumption  bool
	KeyStore           rotation.Store
	SignPub            ed25519.PublicKey
	KeyID              string
	NegotiationTimeout time.Duration
}

type options struct {
	Config
	channel.ClientOptions
}

// Client manages the client side of a Seagull connection.
type Client struct {
	formats    wire.Formats
	providers  []transport.Provider
	mu         sync.Mutex
	config     options
	started    bool
	closed     bool
	connecting bool
	ctx        context.Context
	cancel     context.CancelFunc
	runtimes   map[string]transport.ClientRuntime
	session    *Session
	ticket     *resumptionTicket
	trust      *rotation.Trust
}

// New constructs a client. Provider order determines the bootstrap order.
func New(config Config, providers []transport.Provider) (*Client, error) {
	if err := session.ValidateProviders(providers); err != nil {
		return nil, err
	}
	return &Client{config: options{Config: config}, providers: append([]transport.Provider(nil), providers...), runtimes: make(map[string]transport.ClientRuntime)}, nil
}

// Start tries bootstrap providers in order and returns after authentication.
func (b *Client) Start(ctx context.Context, opts channel.ClientOptions) error {
	b.mu.Lock()
	config := options{Config: b.config.Config, ClientOptions: opts}
	b.mu.Unlock()
	formats, err := wire.NewFormats(config.Serializer, config.Compressor, config.Compression, config.Protection)
	if err != nil {
		return err
	}
	if config.NegotiationTimeout < 0 {
		return errors.New("negative channel negotiation timeout")
	}
	if config.Protection == nil {
		if len(config.SignPub) != ed25519.PublicKeySize || config.KeyID == "" {
			return errors.New("invalid pinned Seagull client identity")
		}
	} else {
		if config.SignPub != nil || config.KeyID != "" || config.MLDSAPublicKey != nil || config.KeyStore != nil {
			return errors.New("custom channel protection cannot use Seagull key settings")
		}
		config.DisableResumption = true
		if _, ok := config.Protection.(protection.PeerDriver); !ok {
			if len(config.PeerDrivers) != 0 {
				return errors.New("a direct channel requires protection.PeerDriver")
			}
			config.PeerDrivers = []transport.PeerDriver{}
		}
	}
	if config.Compressor != nil {
		config.Compression = rpc.CompressionMode(config.Compressor.ID())
	} else if config.Compression == "" {
		config.Compression = rpc.CompressionDictionary
	}
	if drivercheck.Nil(config.DictionaryStore) {
		config.DictionaryStore = nil
	}
	if config.MLDSAPublicKey != nil {
		if len(config.MLDSAPublicKey) != mldsa65.PublicKeySize {
			return errors.New("invalid ML-DSA-65 PublicKey")
		}
		config.MLDSAPublicKey = append([]byte(nil), config.MLDSAPublicKey...)
	}
	if config.PeerTimeout < 0 || len(config.PeerDrivers) > 16 {
		return errors.New("invalid peer settings")
	}
	if config.PeerDrivers == nil {
		for _, provider := range b.providers {
			if peer, ok := provider.(transport.PeerDriver); ok {
				config.PeerDrivers = append(config.PeerDrivers, peer)
			}
		}
	}
	seenPeer := map[string]bool{}
	for _, d := range config.PeerDrivers {
		if drivercheck.Nil(d) || !driver.DirectDriver(d.ID()) || seenPeer[d.ID()] {
			return errors.New("invalid peer driver")
		}
		seenPeer[d.ID()] = true
	}
	config.PeerDrivers = append([]transport.PeerDriver(nil), config.PeerDrivers...)
	config.SignPub = append(ed25519.PublicKey(nil), config.SignPub...)
	config.Credentials = append([]byte(nil), config.Credentials...)
	b.mu.Lock()
	if b.started || b.closed {
		b.mu.Unlock()
		return errors.New("Seagull client already started or closed")
	}
	if drivercheck.Nil(config.KeyStore) {
		config.KeyStore = nil
	}
	if config.Protection == nil {
		b.trust = rotation.NewTrust(config.SignPub, config.KeyStore)
	}
	b.started = true
	b.connecting = true
	if s := observe.From(ctx); s != nil && s.Side != observe.Worker {
		ctx = observe.Side(ctx, observe.Client)
	}
	b.ctx, b.cancel = context.WithCancel(ctx)
	b.config = config
	b.formats = formats
	b.mu.Unlock()
	var startup []error
	for _, provider := range b.providers {
		runtime, err := provider.StartClient(b.ctx, transport.ClientOptions{Telemetry: opts.Telemetry, Logger: opts.Logger})
		if err != nil {
			startup = append(startup, fmt.Errorf("%s: %w", provider.ID(), err))
			continue
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			runtime.Close()
			return errors.New("client closed during Start")
		}
		b.runtimes[provider.ID()] = runtime
		b.mu.Unlock()
	}
	go func() { <-b.ctx.Done(); b.Close() }()
	if err := b.connect(ctx); err != nil {
		b.Close()
		if len(startup) > 0 {
			return errors.Join(append(startup, err)...)
		}
		return err
	}
	return nil
}

// Reconnect opens a fresh session after all channels fail. Pending calls and uploads
// end with the old session.
func (b *Client) Reconnect(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.Lock()
	if !b.started || b.closed {
		b.mu.Unlock()
		return errors.New("client has not started or is closed")
	}
	if b.connecting {
		b.mu.Unlock()
		return errors.New("session setup already in progress")
	}
	if b.session != nil {
		select {
		case <-b.session.Done():
		case <-b.session.endpoint.Done():
		default:
			b.mu.Unlock()
			return errors.New("previous session is still active")
		}
	}
	b.connecting = true
	b.mu.Unlock()
	return b.connect(ctx)
}

// The caller reserves the connection attempt. Bootstrap releases it before Ready.
func (b *Client) connect(ctx context.Context) (err error) {
	defer func() {
		if err != nil {
			b.mu.Lock()
			b.connecting = false
			b.mu.Unlock()
		}
	}()
	ctx, cancelAll := context.WithCancel(ctx)
	stop := context.AfterFunc(b.ctx, cancelAll)
	defer func() { stop(); cancelAll() }()
	var failures []error
	for _, provider := range b.providers {
		b.mu.Lock()
		runtime := b.runtimes[provider.ID()]
		b.mu.Unlock()
		if runtime == nil {
			continue
		}
		budget := b.config.NegotiationTimeout
		if budget <= 0 {
			budget = 20 * time.Second
		}
		attempt, cancel := context.WithTimeout(ctx, budget)
		ticket := b.readResumptionTicket(provider.ID())
		if ticket != nil {
			defer clear(ticket.secret[:])
		}
		var err error
		for {
			var conn transport.FrameConn
			conn, err = runtime.Bootstrap(attempt)
			if err == nil {
				err = b.bootstrap(attempt, provider.ID(), conn, ticket)
			}
			if err == nil {
				break
			}
			if conn != nil {
				conn.Close()
			}
			if ticket == nil || attempt.Err() != nil || errors.Is(err, ErrServerKey) || errors.Is(err, context.Canceled) {
				break
			}
			b.discardResumptionTicket(ticket.id)
			clear(ticket.secret[:])
			ticket = nil
		}
		cancel()
		if err == nil {
			return nil
		}
		failures = append(failures, err)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
	}
	if len(failures) == 0 {
		return errors.New("Seagull bootstrap: no transport started")
	}
	return fmt.Errorf("Seagull bootstrap failed: %w", errors.Join(failures...))
}

func (b *Client) bootstrap(ctx context.Context, profile string, conn transport.FrameConn, ticket *resumptionTicket) (err error) {
	started := time.Now()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	handshake, err := b.handshake(ctx, conn, nil, ticket)
	if err != nil {
		return err
	}
	b.config.Telemetry.Record(ctx, telemetry.Measurement{Name: "handshake", Transport: profile, Duration: time.Since(started)})
	codec, err := wire.Bootstrap(conn, handshake.Frames)
	if err != nil {
		return err
	}
	// Release the dictionary codec on error until the session owns the channel.
	defer func() {
		if err != nil {
			_ = codec.Close()
		}
	}()
	profiles := make([]string, 0, len(b.runtimes))
	for _, provider := range b.providers {
		id := provider.ID()
		if _, ok := b.runtimes[id].(transport.ClientAcceptor); ok || id == profile {
			profiles = append(profiles, id)
		}
	}
	if err := codec.WriteBootstrap(&rpc.Message{Func: protocol.ControlBootstrap, Args: protocol.BootstrapHello{Serializer: b.formats.Serializer.ID(), Protection: b.formats.Protection, Compression: string(b.config.Compression), CancelRPC: true, Credentials: b.config.Credentials, Profiles: profiles, ResumeRequested: !b.config.DisableResumption && profile == "ws"}}); err != nil {
		return err
	}
	_ = conn.SetReadDeadline(time.Now().Add(session.NegotiationTimeout(b.config.NegotiationTimeout)))
	codec.SetReadLimit(16 << 10)
	var message rpc.Message
	if err := codec.ReadMessage(&message); err != nil {
		return err
	}
	if message.Func != protocol.ControlReady {
		return errors.New("Seagull authentication not confirmed")
	}
	var ready protocol.BootstrapReady
	if err := codec.UnmarshalArgs(&message, &ready); err != nil {
		return err
	}
	defer clear(ready.ResumeSecret)
	if !b.formats.Match(ready.Serializer, ready.Protection) {
		return errors.New("server did not confirm the RPC format or protection")
	}
	selected, err := b.formats.Select(rpc.CompressionMode(ready.Compression), b.config.Compression)
	if err != nil || string(selected) != ready.Compression || (selected == rpc.CompressionDictionary) != (ready.Dictionary != nil) {
		return errors.New("server did not confirm the compression mode")
	}
	if err := codec.Configure(b.formats, selected, handshake.Dictionary); err != nil {
		return err
	}
	if ready.SessionID == "" || ready.ChannelID == "" || len(ready.SessionID) > 128 || len(ready.ChannelID) > 128 {
		return errors.New("missing session or channel ID")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	previousID := ""
	if ticket != nil {
		previousID = ticket.id
	}
	if err := b.rememberResumptionTicket(profile, ready, previousID); err != nil {
		return err
	}
	codec.SetReadLimit(limits.Message)
	_ = conn.SetReadDeadline(time.Time{})
	session := newConnection(b.ctx, ready.SessionID, profile, ready.ChannelID, codec, 0)
	session.client = b
	session.compression = selected
	link := session.engine.Connection(handshake.ResumeUsed, session.openStream)
	app, err := b.config.Open(session.ctx, link, rpc.Role(ready.Role))
	if err != nil {
		session.Close()
		return err
	}
	if err := session.bind(app); err != nil {
		app.Close()
		session.Close()
		return err
	}
	session.endpoint.SetRemoteCancellation(drivercontrol.Key{}, ready.CancelRPC)
	session.setupPeers()
	session.setupBuffers(ready.BufferProfile)
	session.engine.AcceptStreams(ready.ChannelID, codec, session.secureStream, nil, session.serveBuffer)

	// An established connection belongs to the client lifetime. Negotiation
	// cancellation must no longer close it while application code runs in Ready.
	if !stop() {
		session.Close()
		return ctx.Err()
	}
	b.mu.Lock()
	if b.closed || ctx.Err() != nil {
		b.mu.Unlock()
		session.Close()
		if err := ctx.Err(); err != nil {
			return err
		}
		return errors.New("client closed during bootstrap")
	}
	b.session = session
	b.connecting = false
	b.mu.Unlock()
	b.config.Telemetry.Record(session.ctx, telemetry.Measurement{Name: "bootstrap", Transport: profile, Duration: time.Since(started)})
	session.start()
	app.Ready()
	if selected == rpc.CompressionDictionary {
		go session.syncDictionary(ready.ChannelID, codec, ready.Dictionary)
	}
	return nil
}

// Close ends the client session and releases network resources.
func (b *Client) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	if b.ticket != nil {
		clear(b.ticket.secret[:])
		b.ticket = nil
	}
	cancel, session := b.cancel, b.session
	runtimes := make([]transport.ClientRuntime, 0, len(b.runtimes))
	for _, runtime := range b.runtimes {
		runtimes = append(runtimes, runtime)
	}
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if session != nil {
		session.Close()
	}
	for _, runtime := range runtimes {
		runtime.Close()
	}
	return nil
}
