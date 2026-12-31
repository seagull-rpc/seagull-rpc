// Package quic provides QUIC transport profiles for Seagull.
// [Direct] can establish the initial connection. [ICE] uses the selected
// candidate pair to add a channel to an existing session.
package quic

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/protocol"
)

// Mode selects direct UDP bootstrap or server-initiated ICE.
type Mode string

// These modes select how the provider establishes its UDP path.
const (
	// Direct opens a QUIC connection without ICE negotiation.
	Direct Mode = "direct"
	// ICE negotiates a QUIC path through an existing session.
	ICE Mode = "ice"
)

// Config defines a QUIC profile. ICE reuses the selected UDP socket.
type Config struct {
	ID   string
	Mode Mode
	// ListenAddr and ServerAddr are host:port addresses for direct bootstrap.
	// The server uses ListenAddr and the client uses ServerAddr.
	ListenAddr string
	ServerAddr string
	// TLS configures direct bootstrap. The provider requires TLS 1.3 or later
	// and sets the Seagull application protocol. A server with nil TLS creates
	// a temporary certificate.
	TLS *tls.Config
	// BindIP and Interface restrict local ICE candidates to the given IP address
	// and interface name. Empty values leave that filter unset.
	BindIP    string
	Interface string
	// STUNServers supplies STUN or STUNS URLs for ICE. An empty list selects
	// the default Cloudflare and Google servers unless HostOnly is set.
	STUNServers     []string
	IncludeLoopback bool
	// HostOnly disables STUN discovery and offers only host ICE candidates.
	HostOnly bool
	// NegotiationTimeout bounds ICE setup. Nonpositive values use 20 seconds.
	NegotiationTimeout time.Duration
	// MaxIdleTimeout bounds QUIC connection inactivity. Nonpositive values use 45 seconds.
	MaxIdleTimeout time.Duration
	// KeepAlivePeriod is the QUIC keepalive interval. Nonpositive values use 10 seconds.
	KeepAlivePeriod time.Duration
}

// Provider starts only the requested role. Construction opens no sockets.
type Provider struct {
	config  Config
	mu      sync.Mutex
	runtime *quicRuntime
}

// New constructs a QUIC provider.
func New(config Config) *Provider { return &Provider{config: config} }

// NegotiationTimeout reports the ICE time budget to the session policy.
func (p *Provider) NegotiationTimeout() time.Duration {
	return directConfig{NegotiationTimeout: p.config.NegotiationTimeout}.normalized().NegotiationTimeout
}

// ID returns the configured transport profile identifier.
func (p *Provider) ID() string { return p.config.ID }

// Addr returns the bound address of the direct bootstrap listener after
// [Provider.StartServer]. It returns the empty string when there is no listener.
func (p *Provider) Addr() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.runtime == nil || p.runtime.listener == nil {
		return ""
	}
	return p.runtime.listener.Addr().String()
}

// Fingerprint returns the fingerprint of the certificate generated for a
// direct listener. It returns the empty string when no certificate was generated.
func (p *Provider) Fingerprint() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.runtime == nil {
		return ""
	}
	return p.runtime.fingerprint
}

// StartServer starts the configured profile. In [Direct] mode it binds the
// listen address and delivers accepted connections to options.Accept.
func (p *Provider) StartServer(ctx context.Context, options transport.ServerOptions) (transport.ServerRuntime, error) {
	if options.Accept == nil {
		return nil, errors.New("QUIC server requires Accept")
	}
	return p.start(ctx, &options)
}

// StartClient prepares the configured client profile. The returned
// [transport.ClientRuntime] opens a direct connection when Bootstrap is called.
func (p *Provider) StartClient(ctx context.Context, _ transport.ClientOptions) (transport.ClientRuntime, error) {
	return p.start(ctx, nil)
}

func (p *Provider) start(ctx context.Context, server *transport.ServerOptions) (*quicRuntime, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.runtime != nil || p.config.ID == "" || (p.config.Mode != Direct && p.config.Mode != ICE) {
		return nil, errors.New("invalid or already running QUIC provider")
	}
	ctx, cancel := context.WithCancel(ctx)
	r := &quicRuntime{ctx: ctx, cancel: cancel, config: p.config, connections: make(map[*quicgo.Conn]func() error)}
	if server != nil && p.config.Mode == Direct {
		tlsConfig := p.config.TLS
		if tlsConfig == nil {
			certificate, fingerprint, err := generateDirectTLSCertificate(time.Now(), time.Hour)
			if err != nil {
				cancel()
				return nil, err
			}
			r.fingerprint = fingerprint
			tlsConfig = &tls.Config{Certificates: []tls.Certificate{certificate}}
		}
		tlsConfig = providerTLS(tlsConfig)
		listener, err := quicgo.ListenAddr(p.config.ListenAddr, tlsConfig, providerQUICConfig(r.config))
		if err != nil {
			cancel()
			return nil, err
		}
		r.listener = listener
		go r.serveBootstrap(*server)
	}
	p.runtime = r
	go func() { <-ctx.Done(); r.Close() }()
	return r, nil
}

type quicRuntime struct {
	ctx         context.Context
	cancel      context.CancelFunc
	config      Config
	listener    *quicgo.Listener
	fingerprint string
	mu          sync.Mutex
	closed      bool
	connections map[*quicgo.Conn]func() error
}

func providerTLS(config *tls.Config) *tls.Config {
	if config == nil {
		config = &tls.Config{}
	}
	out := config.Clone()
	out.MinVersion = tls.VersionTLS13
	out.NextProtos = []string{fmt.Sprintf("seagull-v%d", protocol.Version)}
	return out
}

func providerQUICConfig(config Config) *quicgo.Config {
	idle, keepAlive := config.MaxIdleTimeout, config.KeepAlivePeriod
	if idle <= 0 {
		idle = 45 * time.Second
	}
	if keepAlive <= 0 {
		keepAlive = 10 * time.Second
	}
	return &quicgo.Config{HandshakeIdleTimeout: 8 * time.Second, MaxIdleTimeout: idle, KeepAlivePeriod: keepAlive, MaxIncomingStreams: 16, MaxIncomingUniStreams: -1, DisablePathMTUDiscovery: true}
}

func (r *quicRuntime) serveBootstrap(options transport.ServerOptions) {
	for {
		conn, err := r.listener.Accept(r.ctx)
		if err != nil {
			return
		}
		go func() {
			owner := &directTransportOwner{connection: conn}
			if err := r.track(conn, owner.Close); err != nil {
				return
			}
			defer r.release(conn, owner.Close)
			ctx, cancel := context.WithTimeout(r.ctx, negotiationTimeout(r.config.NegotiationTimeout))
			stream, err := conn.AcceptStream(ctx)
			if err == nil {
				err = readRPCStreamMarker(stream)
			}
			cancel()
			if err != nil {
				return
			}
			link := newQUICLink(conn, stream, func() error { return r.release(conn, owner.Close) })
			_ = options.Accept(r.ctx, link)
		}()
	}
}

func (r *quicRuntime) Bootstrap(ctx context.Context) (transport.FrameConn, error) {
	if r.config.Mode != Direct || r.config.ServerAddr == "" {
		return nil, errors.New("QUIC profile does not support direct bootstrap")
	}
	conn, err := quicgo.DialAddr(ctx, r.config.ServerAddr, providerTLS(r.config.TLS), providerQUICConfig(r.config))
	if err != nil {
		return nil, err
	}
	owner := &directTransportOwner{connection: conn}
	stream, err := conn.OpenStreamSync(ctx)
	if err == nil {
		_, err = stream.Write([]byte{0})
	}
	if err != nil {
		owner.Close()
		return nil, err
	}
	if err := r.track(conn, owner.Close); err != nil {
		return nil, err
	}
	return newQUICLink(conn, stream, func() error { return r.release(conn, owner.Close) }), nil
}

func readRPCStreamMarker(stream *quicgo.Stream) error {
	_ = stream.SetReadDeadline(time.Now().Add(8 * time.Second))
	var marker [1]byte
	if _, err := io.ReadFull(stream, marker[:]); err != nil {
		return err
	}
	if marker[0] != 0 {
		return errors.New("unknown QUIC RPC stream")
	}
	return nil
}

type quicICEOffer struct {
	ICE         localICEInfo
	Fingerprint string
}

func (r *quicRuntime) Initiate(ctx context.Context, signal transport.Signaler) (transport.FrameConn, error) {
	return r.establishICE(ctx, signal, true)
}
func (r *quicRuntime) AcceptAdditional(ctx context.Context, signal transport.Signaler) (transport.FrameConn, error) {
	return r.establishICE(ctx, signal, false)
}

func (r *quicRuntime) establishICE(ctx context.Context, signal transport.Signaler, server bool) (transport.FrameConn, error) {
	if r.config.Mode != ICE {
		return nil, errors.New("additional QUIC channel requires an ICE profile")
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.ctx, cancel)
	defer cancel()
	defer stop()
	config := directConfig{HostOnly: r.config.HostOnly, BindIP: r.config.BindIP, Interface: r.config.Interface, STUNServers: r.config.STUNServers, IncludeLoopback: r.config.IncludeLoopback, NegotiationTimeout: r.config.NegotiationTimeout}.normalized()
	agent, err := newDirectICEAgent(config)
	if err != nil {
		return nil, err
	}
	owner := &directTransportOwner{agent: agent}
	handedOff := false
	defer func() {
		if !handedOff {
			owner.Close()
		}
	}()
	local, err := gatherLocalICE(ctx, agent)
	if err != nil {
		return nil, err
	}
	certificate, fingerprint, err := generateDirectTLSCertificate(time.Now(), time.Hour)
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(quicICEOffer{local, fingerprint})
	if err != nil {
		return nil, err
	}
	answer, err := signal.Exchange(ctx, encoded)
	if err != nil {
		return nil, err
	}
	if len(answer) > 16<<10 {
		return nil, errors.New("ICE offer exceeds the limit")
	}
	var peer quicICEOffer
	if err := json.Unmarshal(answer, &peer); err != nil {
		return nil, err
	}
	if err := addRemoteICECandidates(agent, peer.ICE.Candidates); err != nil {
		return nil, err
	}
	var selected selectedICEConn
	if server {
		selected, err = agent.Dial(ctx, peer.ICE.Ufrag, peer.ICE.Password)
	} else {
		selected, err = agent.Accept(ctx, peer.ICE.Ufrag, peer.ICE.Password)
	}
	if err != nil {
		return nil, err
	}
	owner.packetConn = newSelectedICEPacketConn(selected)
	owner.transport = &quicgo.Transport{Conn: owner.packetConn}
	var conn *quicgo.Conn
	var stream *quicgo.Stream
	if server {
		conn, err = owner.transport.Dial(ctx, selected.RemoteAddr(), providerTLS(directDialTLSConfig(certificate, peer.Fingerprint)), providerQUICConfig(r.config))
		if err != nil {
			return nil, err
		}
		owner.connection = conn
		stream, err = conn.OpenStreamSync(ctx)
		if err == nil {
			_, err = stream.Write([]byte{0})
		}
	} else {
		owner.listener, err = owner.transport.Listen(providerTLS(directListenTLSConfig(certificate, peer.Fingerprint)), providerQUICConfig(r.config))
		if err != nil {
			return nil, err
		}
		conn, err = owner.listener.Accept(ctx)
		if err != nil {
			return nil, err
		}
		owner.connection = conn
		stream, err = conn.AcceptStream(ctx)
		if err == nil {
			err = readRPCStreamMarker(stream)
		}
	}
	if err != nil {
		return nil, err
	}
	if err := r.track(conn, owner.Close); err != nil {
		return nil, err
	}
	handedOff = true
	return newQUICLink(conn, stream, func() error { return r.release(conn, owner.Close) }), nil
}

func (r *quicRuntime) track(conn *quicgo.Conn, closeOwner func() error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		closeOwner()
		return errors.New("QUIC runtime closed")
	}
	r.connections[conn] = closeOwner
	return nil
}

func (r *quicRuntime) release(conn *quicgo.Conn, closeOwner func() error) error {
	r.mu.Lock()
	delete(r.connections, conn)
	r.mu.Unlock()
	return closeOwner()
}

func (r *quicRuntime) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	owners := r.connections
	r.connections = make(map[*quicgo.Conn]func() error)
	r.mu.Unlock()
	r.cancel()
	if r.listener != nil {
		r.listener.Close()
	}
	for _, closeOwner := range owners {
		closeOwner()
	}
	return nil
}

type quicLink struct {
	transport.FrameConn
	connection *quicgo.Conn
}

func newQUICLink(conn *quicgo.Conn, stream *quicgo.Stream, owner func() error) *quicLink {
	return &quicLink{transport.NewStream(stream, owner), conn}
}
func (c *quicLink) RemoteAddr() net.Addr { return c.connection.RemoteAddr() }

const streamMarker = "seagull.stream/1"
const maxStreamPreface = 16 << 10
const streamPrefaceTimeout = 8 * time.Second

func (c *quicLink) OpenStream(ctx context.Context) (transport.FrameConn, error) {
	return c.openStream(ctx, []byte(streamMarker))
}
func (c *quicLink) OpenBoundStream(ctx context.Context, preface []byte) (transport.FrameConn, error) {
	if len(preface) == 0 || len(preface) > maxStreamPreface || string(preface) == streamMarker {
		return nil, errors.New("invalid stream preface")
	}
	return c.openStream(ctx, preface)
}
func (c *quicLink) openStream(ctx context.Context, preface []byte) (transport.FrameConn, error) {
	stream, err := c.connection.OpenStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	frame := transport.NewStream(&quicFileStream{Stream: stream}, nil)
	stop := context.AfterFunc(ctx, func() { frame.Close() })
	defer stop()
	deadline := time.Now().Add(streamPrefaceTimeout)
	if limit, ok := ctx.Deadline(); ok && limit.Before(deadline) {
		deadline = limit
	}
	if err = frame.SetWriteDeadline(deadline); err == nil {
		err = frame.WriteMessage(transport.TextMessage, preface)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = frame.SetWriteDeadline(time.Time{})
	}
	if err != nil {
		frame.Close()
		return nil, err
	}
	return frame, nil
}
func (c *quicLink) ServeStreams(ctx context.Context, handle func(transport.FrameConn, []byte)) {
	for {
		stream, err := c.connection.AcceptStream(ctx)
		if err != nil {
			return
		}
		go func() {
			frame := transport.NewStream(&quicFileStream{Stream: stream}, nil)
			defer frame.Close()
			stop := context.AfterFunc(ctx, func() { frame.Close() })
			defer stop()
			frame.SetReadLimit(maxStreamPreface)
			if frame.SetReadDeadline(time.Now().Add(streamPrefaceTimeout)) != nil {
				return
			}
			kind, header, err := frame.ReadMessage()
			if err != nil || kind != transport.TextMessage || len(header) == 0 {
				return
			}
			if frame.SetReadDeadline(time.Time{}) != nil {
				return
			}
			if string(header) == streamMarker {
				header = nil
			}
			handle(frame, header)
		}()
	}
}

// Close interrupts both directions of this upload stream.
type quicFileStream struct{ *quicgo.Stream }

func (s *quicFileStream) Close() error {
	s.CancelRead(0)
	_ = s.SetWriteDeadline(time.Now())
	return s.Stream.Close()
}
