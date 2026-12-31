// Package webrtc provides a server-initiated browser DataChannel carrier for Seagull.
// Signaling is exchanged only through the existing authenticated session.
package webrtc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/pion/webrtc/v4"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
)

const profileID = "webrtc"

// Config controls WebRTC negotiation on either peer.
type Config struct {
	ID string
	// ICEServers supplies STUN or TURN servers. An empty list selects the
	// default Cloudflare and Google STUN servers unless HostOnly is set.
	ICEServers      []webrtc.ICEServer
	IncludeLoopback bool
	// HostOnly disables the configured and default ICE servers.
	HostOnly bool
}

// Provider initiates upgrades on the server and answers on Go clients.
type Provider struct {
	config  Config
	mu      sync.Mutex
	started bool
}

// New creates a provider. The default profile ID is "webrtc". Unless HostOnly
// is set, an empty ICE server list selects the default STUN servers.
func New(config Config) *Provider {
	if config.ID == "" {
		config.ID = profileID
	}
	if config.HostOnly {
		config.ICEServers = nil
	} else if len(config.ICEServers) == 0 {
		config.ICEServers = []webrtc.ICEServer{{URLs: []string{
			"stun:stun.cloudflare.com:3478",
			"stun:stun.l.google.com:19302",
		}}}
	}
	return &Provider{config: config}
}

// ID returns the transport profile identifier used during negotiation.
func (p *Provider) ID() string { return p.config.ID }

// StartClient prepares a runtime that answers server offers on an existing session.
func (p *Provider) StartClient(context.Context, transport.ClientOptions) (transport.ClientRuntime, error) {
	return &answerRuntime{p}, nil
}

// StartServer enables server-initiated upgrades and closes their connections
// when ctx ends. The provider can start the server role only once.
func (p *Provider) StartServer(ctx context.Context, opts transport.ServerOptions) (transport.ServerRuntime, error) {
	if opts.Accept == nil {
		return nil, errors.New("WebRTC provider needs server Accept callback")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		return nil, errors.New("WebRTC provider already started")
	}
	p.started = true
	run := &runtime{ctx: ctx, peers: make(map[*webrtc.PeerConnection]struct{}), config: p.config}
	go func() { <-ctx.Done(); _ = run.Close() }()
	return run, nil
}

type runtime struct {
	ctx    context.Context
	config Config
	mu     sync.Mutex
	closed bool
	peers  map[*webrtc.PeerConnection]struct{}
}

func (r *runtime) Initiate(ctx context.Context, signal transport.Signaler) (_ transport.FrameConn, resultErr error) {
	stage := "peer_setup"
	defer func() {
		if resultErr != nil {
			resultErr = fmt.Errorf("WebRTC %s: %w", stage, resultErr)
		}
	}()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, errors.New("WebRTC provider closed")
	}
	r.mu.Unlock()
	settings := webrtc.SettingEngine{}
	settings.DetachDataChannels()
	settings.SetIncludeLoopbackCandidate(r.config.IncludeLoopback)
	api := webrtc.NewAPI(webrtc.WithSettingEngine(settings))
	peer, err := api.NewPeerConnection(webrtc.Configuration{ICEServers: r.config.ICEServers})
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		_ = peer.Close()
		return nil, errors.New("WebRTC provider closed")
	}
	r.peers[peer] = struct{}{}
	r.mu.Unlock()
	owned := true
	release := func() error {
		r.mu.Lock()
		delete(r.peers, peer)
		r.mu.Unlock()
		return peer.Close()
	}
	defer func() {
		if owned {
			_ = release()
		}
	}()
	opened := make(chan transport.FrameConn, 1)
	failures := make(chan error, 1)
	var activeMu sync.Mutex
	var active transport.FrameConn
	peer.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		if state != webrtc.PeerConnectionStateFailed && state != webrtc.PeerConnectionStateClosed {
			return
		}
		activeMu.Lock()
		link := active
		activeMu.Unlock()
		if link != nil {
			go func() { _ = link.Close() }()
		}
	})
	// A negotiated WebRTC channel can connect through a local host candidate
	// while remote STUN lookups are still running. All candidates travel over
	// the authenticated Seagull Signaler, never an HTTP/WS side endpoint.
	trickle, supportsTrickle := signal.(transport.ICECandidateSignaler)
	candidates := make(chan []byte, 128)
	if supportsTrickle {
		peer.OnICECandidate(func(candidate *webrtc.ICECandidate) {
			if candidate == nil {
				return
			}
			data, err := json.Marshal(candidate.ToJSON())
			if err != nil || len(data) == 0 || len(data) > 4096 {
				select {
				case failures <- errors.New("invalid local ICE candidate"):
				default:
				}
				return
			}
			select {
			case candidates <- data:
			default:
				select {
				case failures <- errors.New("Trickle ICE candidate queue full"):
				default:
				}
			}
		})
		go func() {
			for {
				select {
				case data := <-candidates:
					if err := trickle.SendICECandidate(ctx, data); err != nil {
						if ctx.Err() == nil {
							select {
							case failures <- fmt.Errorf("send ICE candidate: %w", err):
							default:
							}
						}
						return
					}
				case <-ctx.Done():
					return
				case <-r.ctx.Done():
					return
				}
			}
		}()
	}
	buffers := newBuffers(peer)
	dc, err := peer.CreateDataChannel("seagull", &webrtc.DataChannelInit{Ordered: ptr(true)})
	if err != nil {
		return nil, err
	}
	dc.OnOpen(func() {
		raw, err := dc.DetachWithDeadline()
		if err != nil {
			select {
			case failures <- err:
			default:
			}
			return
		}
		// SCTP preserves message boundaries. Convert bounded binary chunks
		// into a byte stream for the existing length-prefixed FrameConn.
		buffers.FrameConn = transport.NewStream(&chunkStream{raw: raw}, release)
		frame := buffers
		activeMu.Lock()
		active = frame
		activeMu.Unlock()
		select {
		case opened <- frame:
		default:
			_ = frame.Close()
		}
	})
	dc.OnError(func(err error) {
		select {
		case failures <- err:
		default:
		}
	})
	stage = "sdp_offer"
	offer, err := peer.CreateOffer(nil)
	if err != nil {
		return nil, err
	}
	// Backward-compatible fallback for external non-Trickle signalers only.
	// Our Seagull sessionSignaler always implements ICECandidateSignaler.
	var gathered <-chan struct{}
	if !supportsTrickle {
		gathered = webrtc.GatheringCompletePromise(peer)
	}
	if err = peer.SetLocalDescription(offer); err != nil {
		return nil, err
	}
	if !supportsTrickle {
		stage = "ice_gathering"
		select {
		case <-gathered:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-r.ctx.Done():
			return nil, errors.New("WebRTC provider closed")
		}
	}
	stage = "sdp_exchange"
	payload, err := json.Marshal(peer.LocalDescription())
	if err != nil {
		return nil, err
	}
	if len(payload) > 16<<10 {
		return nil, errors.New("WebRTC SDP offer exceeds control limit")
	}
	stage = "sdp_exchange"
	response, err := signal.Exchange(ctx, payload)
	if err != nil {
		return nil, err
	}
	if len(response) == 0 || len(response) > 16<<10 {
		return nil, errors.New("invalid WebRTC SDP answer size")
	}
	var answer webrtc.SessionDescription
	if err := json.Unmarshal(response, &answer); err != nil {
		return nil, fmt.Errorf("decode WebRTC answer: %w", err)
	}
	if answer.Type != webrtc.SDPTypeAnswer {
		return nil, errors.New("WebRTC expected SDP answer")
	}
	stage = "remote_description"
	if err := peer.SetRemoteDescription(answer); err != nil {
		return nil, err
	}
	if supportsTrickle {
		// Candidate messages may have arrived before the SDP answer. The
		// session's bounded channel buffers them until remoteDescription is set.
		go func() {
			for {
				select {
				case data := <-trickle.ICECandidates():
					if len(data) == 0 || len(data) > 4096 {
						select {
						case failures <- errors.New("invalid remote ICE candidate size"):
						default:
						}
						return
					}
					var candidate webrtc.ICECandidateInit
					if err := json.Unmarshal(data, &candidate); err != nil || candidate.Candidate == "" {
						select {
						case failures <- errors.New("invalid remote ICE candidate"):
						default:
						}
						return
					}
					if err := peer.AddICECandidate(candidate); err != nil {
						select {
						case failures <- fmt.Errorf("add remote ICE candidate: %w", err):
						default:
						}
						return
					}
				case <-ctx.Done():
					return
				case <-r.ctx.Done():
					return
				}
			}
		}()
	}
	stage = "datachannel_open"
	select {
	case frame := <-opened:
		owned = false
		return frame, nil
	case err := <-failures:
		return nil, err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.ctx.Done():
		return nil, errors.New("WebRTC provider closed")
	}
}

func ptr[T any](v T) *T { return &v }

func (r *runtime) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	peers := r.peers
	r.peers = make(map[*webrtc.PeerConnection]struct{})
	r.mu.Unlock()
	for peer := range peers {
		_ = peer.Close()
	}
	return nil
}
