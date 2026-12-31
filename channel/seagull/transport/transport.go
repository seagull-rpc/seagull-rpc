// Package transport defines the network provider interfaces for Seagull.
package transport

import (
	"context"
	"time"

	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

// TextMessage and BinaryMessage identify the two Seagull frame types.
const (
	// TextMessage identifies a UTF-8 text frame.
	TextMessage = 1
	// BinaryMessage identifies a frame containing arbitrary bytes.
	BinaryMessage = 2
)

// FrameConn delivers ordered, size-limited frames. Seagull handles encryption.
// One goroutine reads and one writes. Close may run concurrently with both and
// must unblock pending operations.
type FrameConn interface {
	// ReadMessage returns the frame type and payload. A later read must not
	// modify the returned bytes.
	ReadMessage() (int, []byte, error)
	// WriteMessage sends one frame. It must not retain the payload after returning.
	WriteMessage(int, []byte) error
	// SetReadLimit bounds the payload of one complete frame in bytes.
	SetReadLimit(int64)
	// SetReadDeadline sets the deadline for reads. A zero time clears that deadline.
	SetReadDeadline(time.Time) error
	// SetWriteDeadline sets the deadline for writes. A zero time clears that deadline.
	SetWriteDeadline(time.Time) error
	Close() error
}

// Signaler exchanges negotiation metadata over an authorized RPC session.
type Signaler interface {
	// Exchange sends negotiation data and returns the remote response, if any.
	Exchange(context.Context, []byte) ([]byte, error)
}

// ICECandidateSignaler extends the authenticated in-session SDP exchange for
// WebRTC Trickle ICE. Providers without ICE (WS/QUIC) keep using Signaler.
// Candidate data must be size-bounded by both sender and receiver.
type ICECandidateSignaler interface {
	Signaler
	// SendICECandidate publishes one encoded local candidate for this negotiation.
	SendICECandidate(context.Context, []byte) error
	// ICECandidates returns the remote candidates for this negotiation.
	ICECandidates() <-chan []byte
}

// Provider starts a runtime for the requested role. The provider ID identifies
// a transport profile during negotiation.
type Provider interface {
	ID() string
	StartServer(context.Context, ServerOptions) (ServerRuntime, error)
	StartClient(context.Context, ClientOptions) (ClientRuntime, error)
}

// ServerOptions supplies a transport-independent bootstrap handler.
type ServerOptions struct {
	Telemetry telemetry.Telemetry
	Logger    telemetry.Logger
	Accept    func(context.Context, FrameConn) error
}

// ClientOptions supplies client runtime dependencies.
type ClientOptions struct {
	Telemetry telemetry.Telemetry
	Logger    telemetry.Logger
}

// ServerRuntime owns the server-side transport lifecycle.
type ServerRuntime interface{ Close() error }

// ServerInitiator is implemented when a server can initiate an additional channel.
type ServerInitiator interface {
	// Initiate negotiates a new path over the current session. The caller owns
	// the resulting connection.
	Initiate(context.Context, Signaler) (FrameConn, error)
}

// ClientRuntime opens a bootstrap connection and owns its lifecycle.
type ClientRuntime interface {
	// Bootstrap opens the initial physical connection. It leaves Seagull
	// authentication and authorization to the caller.
	Bootstrap(context.Context) (FrameConn, error)
	Close() error
}

// ClientAcceptor is implemented when a client can accept an additional channel.
type ClientAcceptor interface {
	// AcceptAdditional answers the server's offer over an existing session.
	// The caller owns the resulting connection.
	AcceptAdditional(context.Context, Signaler) (FrameConn, error)
}

// StreamMux opens framed, independent streams on a transport connection.
// ServeStreams blocks until ctx is canceled or the connection closes. It calls
// handle concurrently and closes each incoming frame after the callback returns.
// The header is nil for an ordinary stream.
type StreamMux interface {
	// OpenStream opens an independent framed stream. The caller closes it.
	OpenStream(context.Context) (FrameConn, error)
	ServeStreams(context.Context, func(FrameConn, []byte))
}

// BoundStreamMux carries an opaque, nonempty bounded preface before the
// stream's framed messages. The receiving transport passes it to the
// ServeStreams callback defined by [StreamMux].
type BoundStreamMux interface {
	StreamMux
	OpenBoundStream(context.Context, []byte) (FrameConn, error)
}
