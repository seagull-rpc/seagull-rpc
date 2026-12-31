package driver

import (
	"strings"
	"time"
)

// These profile and control names coordinate peer RPCs through the gateway.
const (
	// PeerProfile names the gateway's peer-control service.
	PeerProfile = "peer"
	// PeerRelay requests a peer stream through the gateway.
	PeerRelay = Prefix + "peer.relay"
	// PeerIncoming announces an incoming peer stream to its target.
	PeerIncoming = Prefix + "peer.incoming"
	// PeerDone acknowledges receipt of the final peer RPC result.
	PeerDone = Prefix + "peer.done"
	// PeerConnected confirms that the target accepted the peer stream.
	PeerConnected = Prefix + "peer.connected"
	// PeerTimeout bounds peer setup.
	PeerTimeout = 12 * time.Second
	// MaxSignal is the maximum encoded offer or answer size in bytes.
	MaxSignal = 16 << 10
)

// Peer names the participant and method of a peer RPC. ID names the destination
// in requests and the authenticated sender in invitations from the gateway.
type Peer struct{ ID, Method string }

// PeerQuery asks which direct drivers are available for a peer RPC.
type PeerQuery struct {
	Peer
	Drivers []string
}

// PeerPlan lists the direct drivers the gateway can try for the requested peer.
type PeerPlan struct{ Drivers []string }

// PeerOffer carries a driver's connection offer and compression preference.
type PeerOffer struct {
	Peer
	Driver        string
	Offer         []byte
	NoCompression bool
}

// PeerAnswer carries the driver's answer and the setup parameters for the peer connection.
type PeerAnswer struct {
	Answer, Key   []byte
	NoCompression bool
}

// Valid reports whether the peer ID and application method have valid syntax.
func (p Peer) Valid() bool {
	service, method, ok := strings.Cut(p.Method, ".")
	return p.ID != "" && len(p.ID) <= 128 && len(p.Method) <= 256 && ok && service != "" && method != "" && !strings.Contains(method, ".") && !strings.HasPrefix(service, "_") && service != "Replica"
}

// DirectDriver excludes transports whose endpoints are always client/server.
// Only the currently active session driver is eligible for direct calls.
func DirectDriver(name string) bool {
	if len(name) > 64 || strings.TrimSpace(name) != name {
		return false
	}
	switch strings.ToLower(name) {
	case "", "ws", "wss", "websocket", "websockets", "relay":
		return false
	}
	return true
}
