package webrtc

import (
	"context"
	"encoding/json"
	"errors"
	"sync"

	"github.com/pion/webrtc/v4"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
)

type answerRuntime struct{ p *Provider }

func (*answerRuntime) Bootstrap(context.Context) (transport.FrameConn, error) {
	return nil, errors.New("WebRTC requires an authenticated server offer")
}
func (*answerRuntime) Close() error { return nil }
func (r *answerRuntime) AcceptAdditional(ctx context.Context, signal transport.Signaler) (transport.FrameConn, error) {
	source, ok := signal.(interface {
		ReceiveOffer(context.Context) ([]byte, error)
		SendAnswer([]byte) error
		ICECandidates() <-chan []byte
	})
	if !ok {
		return nil, errors.New("missing WebRTC signaler")
	}
	data, err := source.ReceiveOffer(ctx)
	if err != nil {
		return nil, err
	}
	return r.p.answer(ctx, data, source.SendAnswer, source.ICECandidates())
}

// DialPeer makes a direct peer offer through signal and returns an owned frame
// connection. The caller closes the connection when it is no longer needed.
func (p *Provider) DialPeer(ctx context.Context, signal transport.Signaler) (transport.FrameConn, error) {
	r := &runtime{ctx: ctx, config: p.config, peers: make(map[*webrtc.PeerConnection]struct{})}
	return r.Initiate(ctx, signal)
}

// AcceptPeer answers an offer from [Provider.DialPeer]. The caller closes the
// returned connection. If sending the answer fails, AcceptPeer closes it.
func (p *Provider) AcceptPeer(ctx context.Context, data []byte, answer func([]byte) error) (transport.FrameConn, error) {
	return p.answer(ctx, data, answer, nil)
}

func (p *Provider) answer(ctx context.Context, data []byte, answer func([]byte) error, candidates <-chan []byte) (transport.FrameConn, error) {
	var offer webrtc.SessionDescription
	if json.Unmarshal(data, &offer) != nil || offer.Type != webrtc.SDPTypeOffer {
		return nil, errors.New("invalid peer offer")
	}
	settings := webrtc.SettingEngine{}
	settings.DetachDataChannels()
	settings.SetIncludeLoopbackCandidate(p.config.IncludeLoopback)
	pc, err := webrtc.NewAPI(webrtc.WithSettingEngine(settings)).NewPeerConnection(webrtc.Configuration{ICEServers: p.config.ICEServers})
	if err != nil {
		return nil, err
	}
	owned := true
	defer func() {
		if owned {
			pc.Close()
		}
	}()
	opened := make(chan transport.FrameConn, 1)
	failed := make(chan error, 1)
	fail := func(err error) {
		select {
		case failed <- err:
		default:
		}
	}
	var once sync.Once
	pc.OnConnectionStateChange(func(s webrtc.PeerConnectionState) {
		if s == webrtc.PeerConnectionStateFailed || s == webrtc.PeerConnectionStateClosed {
			fail(errors.New("peer connection closed"))
		}
	})
	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		accepted := false
		once.Do(func() { accepted = true })
		if !accepted || dc.Label() != "seagull" || !dc.Ordered() || dc.MaxPacketLifeTime() != nil || dc.MaxRetransmits() != nil {
			dc.Close()
			fail(errors.New("invalid peer channel"))
			return
		}
		dc.OnError(fail)
		dc.OnOpen(func() {
			raw, err := dc.DetachWithDeadline()
			if err != nil {
				fail(err)
				return
			}
			frame := transport.NewStream(&chunkStream{raw: raw}, pc.Close)
			if candidates != nil {
				multiplexed := newBuffers(pc)
				multiplexed.FrameConn = frame
				frame = multiplexed
			}
			opened <- frame
		})
	})
	if err = pc.SetRemoteDescription(offer); err != nil {
		return nil, err
	}
	if candidates != nil {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case data, ok := <-candidates:
					if !ok {
						return
					}
					var candidate webrtc.ICECandidateInit
					if json.Unmarshal(data, &candidate) != nil || candidate.Candidate == "" || pc.AddICECandidate(candidate) != nil {
						fail(errors.New("invalid ICE candidate"))
						return
					}
				}
			}
		}()
	}
	local, err := pc.CreateAnswer(nil)
	if err != nil {
		return nil, err
	}
	gathered := webrtc.GatheringCompletePromise(pc)
	if err = pc.SetLocalDescription(local); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-gathered:
	}
	encoded, err := json.Marshal(pc.LocalDescription())
	if err != nil {
		return nil, err
	}
	if err = answer(encoded); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case err := <-failed:
		return nil, err
	case conn := <-opened:
		owned = false
		return conn, nil
	}
}
