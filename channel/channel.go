// Package channel defines the connection between two RPC peers. A driver owns
// connection establishment, protection, routing, parallel streams and shutdown.
// A [Conn] lasts for the lifetime of a session, even if its network path changes.
package channel

import (
	"context"
	"errors"

	"github.com/v-grabko1999/seagull-rpc/compression"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// ErrServerKey means the server identity could not be verified.
var ErrServerKey = errors.New("could not verify the RPC server key. Check the address and application version")

// Conn carries full-duplex messages and independent, ordered, full-duplex
// streams. There is one message reader. Writes, opens, accepts, Stats, CancelCall
// and Close can run concurrently. Closing unblocks every reader and writer.
type Conn interface {
	rpc.Codec
	// CancelCall targets the original request even if the connection has migrated.
	// For a unary call, the receiving [rpc.CancelFunction] message must carry
	// the original call ID and ChannelID. Stream IDs are session-wide.
	CancelCall(rpc.Cancellation)
	// OpenStream opens a lane for the supplied options. The caller releases it.
	OpenStream(context.Context, StreamOptions) (Stream, error)
	// AcceptStream waits for an incoming lane. Canceling the wait does not
	// close the logical connection.
	AcceptStream(context.Context) (Stream, error)
	// Stats returns a snapshot of the session and its routes.
	Stats() Stats
}

// Stats is a consistent snapshot. ID is stable. PathID identifies the current
// route. Changed closes on a route change or shutdown. A driver with a single
// path can use its session ID for PathID and its Done channel for Changed.
type Stats struct {
	ID, PathID, Transport, RemoteAddr string
	Epoch                             uint64
	Resumed                           bool
	Changed                           <-chan struct{}
	// A draining route may finish work it already accepted.
	Draining []string
	// BoundStreams allows a writer to reserve an exclusive transfer generation.
	BoundStreams bool
}

// HasPath reports whether a route still accepts traffic for an existing call.
func (s Stats) HasPath(id string) bool {
	if id == "" {
		return false
	}
	if id == s.PathID {
		return true
	}
	for _, path := range s.Draining {
		if path == id {
			return true
		}
	}
	return false
}

// StreamOptions selects an RPC stream. The zero value opens an ordinary stream.
// PeerID addresses a peer through the gateway. A binding applies only to
// negotiated bound streams.
type StreamOptions struct {
	PeerID, Method string
	Binding        Binding
}

// Binding identifies the writer of a resumable transfer. The driver assigns
// a unique StreamID on each open. The receiver validates it before reading.
type Binding struct {
	// PathID selects the existing route. ID and Generation identify the transfer.
	// StreamID identifies a single attempt to open its writer.
	PathID, ID, StreamID string
	Generation           uint64
}

// Stream owns one [rpc.Lane]. Its consumer must call Release exactly once.
// On an accepted peer stream, PeerID and Method are authenticated by the driver.
type Stream struct {
	rpc.Lane
	StreamOptions
	Route string
}

// Principal is assigned by trusted application code during authentication.
type Principal struct {
	ID, Label string
}

// Authorization is the result of authorizing credentials for one session.
// The listener calls Cleanup once, including when establishment fails.
type Authorization struct {
	Context    context.Context
	Permission *rpc.Permission
	Principal  Principal
	Cleanup    func()
}

// DictionaryStore optionally caches verified compression dictionaries.
type DictionaryStore interface {
	Load(context.Context, string) ([]byte, error)
	Save(context.Context, string, []byte) error
}

// Formats contains the application codecs negotiated before accepting traffic.
type Formats struct {
	Serializer  serialization.Serializer
	Compressor  compression.Driver
	Compression rpc.CompressionMode
}

// Session is prepared by the application before either peer receives traffic.
// Call Ready once after a successful handshake, and Close on every exit path.
// The endpoint is available for private channel controls before Ready. Drivers
// do not dispatch application methods.
type Session struct {
	Endpoint *rpc.Endpoint
	Controls *Controls
	// Ready starts application dispatch after the handshake succeeds.
	Ready func()
	// Close releases the application state, including after failed startup.
	Close func()
}

// ClientOptions belongs to the RPC client. A Dialer retains it for reconnects.
type ClientOptions struct {
	Telemetry telemetry.Telemetry
	Logger    telemetry.Logger
	Formats
	// Credentials holds application bootstrap bytes. A driver that retains
	// them for reconnects takes its own copy.
	Credentials []byte
	// DictionaryStore is an optional cache for verified dictionaries.
	DictionaryStore DictionaryStore
	// AllowPeer authorizes incoming peer methods. Nil disables them.
	AllowPeer func(method string) bool
	// Open attaches application state and receives the role selected by the server.
	Open func(context.Context, Conn, rpc.Role) (Session, error)
}

// ServerOptions belongs to the RPC server. Authorize every connection before
// calling Open, including a connection made with a resumption ticket.
type ServerOptions struct {
	Telemetry telemetry.Telemetry
	Logger    telemetry.Logger
	Formats
	// Dictionary provides the bytes for dictionary compression when configured.
	Dictionary []byte
	// NodeControl identifies a worker-only registry so the driver can choose
	// the appropriate defaults.
	NodeControl bool
	DefaultRole rpc.Role
	// Authorize checks one set of bootstrap credentials. The callback must
	// copy any credential bytes it needs to retain after returning.
	Authorize func(context.Context, []byte) (Authorization, error)
	// AllowPeer authorizes a method between two session IDs. Nil disables peer routing.
	AllowPeer func(from, to string, method string) bool
	// Open attaches application state to an authorized connection.
	Open func(context.Context, Conn, Authorization) (Session, error)
}

// Dialer establishes one logical session at a time. Start returns after Ready.
// Reconnect creates a fresh session after the previous one has closed.
type Dialer interface {
	Start(context.Context, ClientOptions) error
	Reconnect(context.Context) error
	Close() error
}

// Listener starts accepting connections and returns once ready. Close is
// idempotent and stops both pending handshakes and active connections.
type Listener interface {
	Listen(context.Context, ServerOptions) error
	Close() error
}

// CompressionValidator lets a listener reject invalid compression settings
// during server construction. Listen must also validate options passed directly.
type CompressionValidator interface {
	ValidateCompression(rpc.Compression) error
}
