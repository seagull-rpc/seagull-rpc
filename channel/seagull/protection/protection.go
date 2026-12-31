// Package protection defines the channel protection boundary used by Seagull.
package protection

import (
	"context"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
)

// MaxOverhead is the largest permitted increase in frame size after sealing.
const MaxOverhead = limits.ProtectionOverhead

// Driver establishes protection on one physical connection. The implementation
// determines its client or server role. Handshake must authenticate the peer
// before it returns successfully and must respond to context cancellation.
// A failed handshake is returned to the caller without a protection fallback.
// The framework owns conn and closes it when the channel ends, including on
// handshake failure. If Handshake returns a channel and an error, the framework
// closes the channel if it implements io.Closer.
type Driver interface {
	// ID names the protection format negotiated with the peer.
	ID() string
	Handshake(context.Context, transport.FrameConn) (Channel, error)
}

// Channel protects and authenticates payloads for one physical channel.
// Seal and Open must support concurrent calls, including concurrent Close if
// the channel implements io.Closer. Methods must not modify their input
// buffers or retain them after returning. Returned buffers must remain valid and be
// independent of the input buffers after the call returns. The caller owns the
// returned buffers and may modify them. Seal must not increase the payload
// length by more than MaxOverhead bytes.
//
// A channel may implement io.Closer to release its own resources. Close must
// not close the physical connection, which is owned by the framework. The
// framework also closes a partially constructed channel returned with an error.
type Channel interface {
	// Seal protects a plaintext frame for transmission.
	Seal([]byte) ([]byte, error)
	// Open verifies a received frame and returns its plaintext.
	Open([]byte) ([]byte, error)
}

// PartsSealer avoids concatenating a prefix and body before sealing. It follows
// the same concurrency, buffer ownership and size rules as Channel.Seal.
type PartsSealer interface {
	SealParts(prefix, body []byte) ([]byte, error)
}

// UploadOpener creates a channel for one upload stream.
type UploadOpener interface {
	// Upload binds protection to one transfer generation and stream. The
	// server argument distinguishes the two ends of the stream.
	Upload(id string, generation uint64, streamID string, server bool) (Channel, error)
}

// PeerDriver creates protection for an authenticated direct peer connection.
type PeerDriver interface {
	// Peer binds protection to the peer key and the local role in the connection.
	Peer(key []byte, server bool) (Channel, error)
}
