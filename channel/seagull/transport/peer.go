package transport

import "context"

// PeerDriver opens one reliable, ordered framed connection per peer call.
// The server selects a common driver. Only negotiation metadata uses Signaler.
// Setup context expiry after successful return must not close the connection.
type PeerDriver interface {
	// ID identifies the driver profile matched by the gateway.
	ID() string
	// DialPeer initiates a connection and gives ownership to the caller.
	DialPeer(context.Context, Signaler) (FrameConn, error)
	// AcceptPeer sends the response through answer. The returned connection
	// belongs to the caller. An error from answer fails the negotiation.
	AcceptPeer(ctx context.Context, offer []byte, answer func([]byte) error) (FrameConn, error)
}
