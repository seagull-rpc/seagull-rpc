// Package seagull implements the standard full-duplex [channel.Conn].
// The default configuration starts over WebSocket and can switch to a route
// selected by the server while the logical session stays open.
// Use [NewClient] to create a dialer and [NewServer] to create a listener.
package seagull

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/internal/dial"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/internal/listen"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/protection"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/quic"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/webrtc"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport/ws"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercheck"
)

// WS, WebRTC, and QUIC are the standard transport profile names.
const (
	// WS names the WebSocket transport profile.
	WS = "ws"
	// WebRTC names the WebRTC data channel transport profile.
	WebRTC = "webrtc"
	// QUIC names the QUIC transport profile.
	QUIC = "quic"
)

// ClientConfig selects the bootstrap endpoint and the upgrade advertised to
// the server. WS keeps the bootstrap path. The default Go upgrade is QUIC.
type ClientConfig struct {
	// URL is the WebSocket bootstrap address. It overrides WS.URL when set.
	URL string
	// Upgrade selects the secondary transport advertised to the server.
	// An empty value selects [QUIC]. Use [WS] to keep the bootstrap path.
	Upgrade string
	// SignPub and KeyID identify the pinned server for the standard handshake.
	// Both are required when Protection is nil. [Client.Start] copies key bytes.
	SignPub ed25519.PublicKey
	KeyID   string
	// KeyStore persists verified public-key transitions across client restarts.
	// A nil store keeps those transitions in memory for this client.
	KeyStore rotation.Store
	// MLDSAPublicKey selects the hybrid handshake when set. It contains the
	// encoded ML-DSA-65 public key paired with SignPub.
	MLDSAPublicKey []byte
	// Protection replaces the standard handshake and frame protection.
	// Leave the standard key fields unset when supplying a driver.
	Protection protection.Driver
	// DisableResumption prevents requesting and using WebSocket reconnect tickets.
	// A custom Protection driver always disables these tickets.
	DisableResumption bool
	// NegotiationTimeout bounds each bootstrap provider attempt and each
	// additional channel negotiation. Zero uses 20 seconds for bootstrap and
	// 8 seconds for an additional channel. Negative values are invalid.
	NegotiationTimeout time.Duration
	// PeerDrivers lists the drivers available for direct peer calls. Nil uses
	// the configured transport providers that implement [transport.PeerDriver].
	// An empty, non-nil list disables direct peer calls.
	PeerDrivers []transport.PeerDriver
	// PeerTimeout bounds the attempt to open a direct peer path before relay.
	// Zero uses 8 seconds. Negative values are invalid.
	PeerTimeout time.Duration
	WS          ws.Config
	// WebRTC uses host candidates, including loopback, when ICEServers is nil
	// and HostOnly is unset. A non-nil empty list selects the provider's default
	// STUN servers when HostOnly is unset.
	WebRTC webrtc.Config
	// QUIC defaults to ICE mode. A nil STUNServers list with HostOnly unset
	// selects host candidates, including loopback.
	QUIC quic.Config

	// Providers replaces the standard transport configuration when non-nil.
	// Providers are tried in order during bootstrap.
	Providers []transport.Provider
}

// ServerConfig configures a single listener, including all its upgrade routes.
type ServerConfig struct {
	// SignPriv and KeyID identify the server for the standard handshake.
	// Both are required when Protection is nil. [Server.Listen] copies key bytes.
	SignPriv ed25519.PrivateKey
	KeyID    string
	// KeyHistory supplies public transitions from previously pinned keys.
	// If non-nil, its latest key must match SignPriv.
	KeyHistory *rotation.History
	// MLDSAPrivateKey is the encoded ML-DSA-65 private key for the hybrid handshake.
	MLDSAPrivateKey []byte
	// Protection replaces the standard handshake and frame protection.
	// Leave the standard key fields and ResumptionIdentity unset when using it.
	Protection protection.Driver
	// ResumptionIdentity enables WebSocket reconnect tickets. It returns a stable,
	// nonempty identifier from the authorized session context. Nil disables tickets.
	ResumptionIdentity func(context.Context) (string, error)
	// ResumptionTTL is the lifetime of a ticket. Nonpositive values use 30 minutes.
	ResumptionTTL time.Duration
	// NegotiationTimeout bounds additional channel negotiation and the bootstrap
	// control read. Zero uses 8 seconds. Negative values are invalid.
	NegotiationTimeout time.Duration
	// DrainTimeout is how long a previous transport may finish in-flight calls
	// after a switch. Zero uses one minute. Negative values are invalid.
	DrainTimeout time.Duration
	// Nodes sets the default QUIC idle timeout to 4 seconds and the default
	// keepalive period to one second for the built-in provider.
	Nodes bool
	// Priorities maps provider IDs to migration preferences. Higher values win.
	// Unlisted IDs have priority zero. With the standard providers, a nil map
	// assigns WebSocket, WebRTC, and QUIC priorities 1, 2, and 3, respectively.
	Priorities map[string]int
	WS         ws.Config
	// WebRTC and QUIC use the same ICE defaults as in [ClientConfig].
	WebRTC webrtc.Config
	QUIC   quic.Config
	// Providers replaces the standard transport configuration when non-nil.
	Providers []transport.Provider
}

// Client is a dialer for one application client. Reconnect retains its trust
// state, including transitions learned during a previous handshake.
type Client struct {
	dialer *dial.Client
	err    error
}

// Server is a listener bound to one RPC server and HTTP upgrade handler.
type Server struct {
	listener *listen.Server
	handle   http.HandlerFunc
	err      error
}

var _ channel.Dialer = (*Client)(nil)
var _ channel.Listener = (*Server)(nil)

// NewClient prepares a dialer. Start validates its settings before dialing.
func NewClient(config ClientConfig) *Client {
	providers, err := config.providers()
	if err != nil {
		return &Client{err: err}
	}
	client, err := dial.New(dial.Config{
		SignPub: config.SignPub, KeyID: config.KeyID, KeyStore: config.KeyStore,
		MLDSAPublicKey: config.MLDSAPublicKey, Protection: config.Protection,
		DisableResumption: config.DisableResumption, PeerDrivers: config.PeerDrivers,
		PeerTimeout: config.PeerTimeout, NegotiationTimeout: config.NegotiationTimeout,
	}, providers)
	return &Client{dialer: client, err: err}
}

// Start starts the transport providers and connects the first authorized session.
func (c *Client) Start(ctx context.Context, o channel.ClientOptions) error {
	if c.err != nil {
		return c.err
	}
	return c.dialer.Start(ctx, o)
}

// Reconnect opens a fresh authorized session after the previous one closes.
func (c *Client) Reconnect(ctx context.Context) error {
	if c.err != nil {
		return c.err
	}
	return c.dialer.Reconnect(ctx)
}

// Close stops the dialer and releases its sessions and transport providers.
func (c *Client) Close() error {
	if c.dialer == nil {
		return nil
	}
	return c.dialer.Close()
}

// NewServer prepares a listener. Listen validates keys and starts the carriers.
func NewServer(config ServerConfig) *Server {
	providers, priorities := config.providers()
	listener, err := listen.New(listen.Config{
		SignPriv: config.SignPriv, KeyID: config.KeyID, KeyHistory: config.KeyHistory,
		MLDSAPrivateKey: config.MLDSAPrivateKey, Protection: config.Protection,
		ResumptionIdentity: config.ResumptionIdentity, ResumptionTTL: config.ResumptionTTL,
		NegotiationTimeout: config.NegotiationTimeout, DrainTimeout: config.DrainTimeout,
		Priorities: priorities,
	}, providers)
	s := &Server{listener: listener, err: err, handle: http.NotFound}
	for _, p := range providers {
		if provider, ok := p.(interface{ Handle() http.HandlerFunc }); ok && !drivercheck.Nil(provider) {
			if h := provider.Handle(); h != nil {
				s.handle = h
				break
			}
		}
	}
	return s
}

// Handle serves the first HTTP bootstrap handler exposed by the configured
// providers, or a 404 when none accepts HTTP. The application owns the mux.
func (s *Server) Handle() http.HandlerFunc { return s.handle }

// Listen starts the configured providers using the supplied bootstrap callbacks.
func (s *Server) Listen(ctx context.Context, o channel.ServerOptions) error {
	if s.err != nil {
		return s.err
	}
	return s.listener.Listen(ctx, o)
}

// Close stops the listener and closes pending handshakes and active sessions.
func (s *Server) Close() error {
	if s.listener == nil {
		return nil
	}
	return s.listener.Close()
}

func webRTCConfig(c webrtc.Config) webrtc.Config {
	if c.ICEServers == nil && !c.HostOnly {
		c.HostOnly = true
		c.IncludeLoopback = true
	}
	return c
}

func quicConfig(c quic.Config, endpoint string, nodes bool) quic.Config {
	if c.ID == "" {
		c.ID = QUIC
	}
	if c.Mode == "" {
		c.Mode = quic.ICE
	}
	if c.STUNServers == nil && !c.HostOnly {
		c.HostOnly = true
		c.IncludeLoopback = true
	}
	if nodes {
		if c.MaxIdleTimeout == 0 {
			c.MaxIdleTimeout = 4 * time.Second
		}
		if c.KeepAlivePeriod == 0 {
			c.KeepAlivePeriod = time.Second
		}
	}
	if u, err := url.Parse(endpoint); err == nil && c.BindIP == "" && c.Interface == "" {
		switch host := u.Hostname(); host {
		case "127.0.0.1", "::1":
			c.BindIP = host
		}
	}
	return c
}

func (c ClientConfig) providers() ([]transport.Provider, error) {
	if c.Providers != nil {
		return c.Providers, nil
	}
	if c.URL != "" {
		c.WS.URL = c.URL
	}
	if c.WS.URL == "" {
		return nil, errors.New("missing Seagull address")
	}
	base := ws.New(c.WS)
	switch c.Upgrade {
	case WS:
		return []transport.Provider{base}, nil
	case WebRTC:
		return []transport.Provider{base, webrtc.New(webRTCConfig(c.WebRTC))}, nil
	case "", QUIC:
		return []transport.Provider{base, quic.New(quicConfig(c.QUIC, c.WS.URL, false))}, nil
	default:
		return nil, fmt.Errorf("unknown Seagull profile %q", c.Upgrade)
	}
}

func (c ServerConfig) providers() ([]transport.Provider, map[string]int) {
	if c.Providers != nil {
		return c.Providers, c.Priorities
	}
	providers := []transport.Provider{ws.New(c.WS), webrtc.New(webRTCConfig(c.WebRTC)), quic.New(quicConfig(c.QUIC, "", c.Nodes))}
	if c.Priorities == nil {
		c.Priorities = map[string]int{providers[0].ID(): 1, providers[1].ID(): 2, providers[2].ID(): 3}
	}
	return providers, c.Priorities
}

// RevokeResumptionIdentity invalidates all reconnect tickets of this identity.
func (s *Server) RevokeResumptionIdentity(identity string) {
	if s.listener != nil {
		s.listener.RevokeResumptionIdentity(identity)
	}
}
