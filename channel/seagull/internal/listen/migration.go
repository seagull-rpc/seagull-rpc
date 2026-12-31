package listen

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"sort"
	"time"

	"github.com/google/uuid"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/session"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

type channelOffer struct {
	control       protocol.Control
	signals       chan []byte
	iceCandidates chan []byte
	attached      chan struct{}
	committed     chan struct{}
	failed        chan struct{}
	ctx           context.Context
	cancel        context.CancelFunc
	stable        chan struct{}
}

func newOffer(parent context.Context, control protocol.Control, timeout time.Duration) *channelOffer {
	ctx, cancel := context.WithTimeout(parent, session.NegotiationTimeout(timeout))
	return &channelOffer{control: control, signals: make(chan []byte, 4), iceCandidates: make(chan []byte, 128), attached: make(chan struct{}, 1), committed: make(chan struct{}, 1), failed: make(chan struct{}, 1), ctx: ctx, cancel: cancel, stable: make(chan struct{})}
}

type sessionSignaler struct {
	session *Session
	offer   *channelOffer
}

func (p sessionSignaler) Exchange(ctx context.Context, data []byte) ([]byte, error) {
	if len(data) > 16<<10 {
		return nil, errors.New("negotiation metadata exceeds the limit")
	}
	if err := p.session.sendControl(protocol.Control{Kind: "signal", ChannelID: p.offer.control.ChannelID, Epoch: p.offer.control.Epoch, Data: data}); err != nil {
		return nil, err
	}
	select {
	case data := <-p.offer.signals:
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.offer.ctx.Done():
		return nil, p.offer.ctx.Err()
	}
}

const maxTrickleCandidateBytes = 4096

// Candidate exchange reuses the existing authenticated, encrypted Seagull
// control channel. ChannelID and Epoch bind every candidate to this ICE offer;
// late candidates from cancelled negotiations are discarded by handleControl.
func (p sessionSignaler) SendICECandidate(ctx context.Context, candidate []byte) error {
	if len(candidate) == 0 || len(candidate) > maxTrickleCandidateBytes {
		return errors.New("invalid Trickle ICE candidate size")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.offer.ctx.Err(); err != nil {
		return err
	}
	return p.session.sendControl(protocol.Control{
		Kind: "ice-candidate", ChannelID: p.offer.control.ChannelID,
		Epoch: p.offer.control.Epoch, Data: candidate,
	})
}

func (p sessionSignaler) ICECandidates() <-chan []byte {
	return p.offer.iceCandidates
}

func (s *Session) upgradeLoop() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		s.tryUpgrade()
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Session) tryUpgrade() {
	s.migrationMu.Lock()
	defer s.migrationMu.Unlock()
	current := s.ActiveTransport()
	priorities := s.server.config.Priorities
	candidates := make([]string, 0)
	for _, provider := range s.server.providers {
		id := provider.ID()
		s.server.mu.Lock()
		_, canInitiate := s.server.runtimes[id].(transport.ServerInitiator)
		s.server.mu.Unlock()
		if !canInitiate || priorities[id] <= priorities[current] {
			continue
		}
		for _, supported := range s.peerProfiles {
			if supported == id {
				candidates = append(candidates, id)
				break
			}
		}
	}
	sort.SliceStable(candidates, func(i, j int) bool { return priorities[candidates[i]] > priorities[candidates[j]] })
	for _, id := range candidates {
		started := time.Now()
		cfg := s.server.config
		ctx := observe.Identify(s.ctx, observe.Identity{Session: s.id, Transport: current})
		err := s.negotiate(id)
		if err == nil {
			cfg.Telemetry.Record(ctx, telemetry.Measurement{Name: "migration", Transport: id, Duration: time.Since(started)})
			cfg.Logger.InfoContext(ctx, "Route changed", "from", current, "to", id)
			return
		}
		if s.ctx.Err() == nil {
			cfg.Telemetry.Record(ctx, telemetry.Measurement{Name: "migration.failed", Transport: id, Duration: time.Since(started)})
			cfg.Logger.WarnContext(ctx, "Transport migration failed", "from", current, "to", id)
		}
		if s.ctx.Err() != nil {
			return
		}
	}
}

func (s *Session) negotiate(profile string) error {
	s.controlMu.Lock()
	s.epoch++
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		s.controlMu.Unlock()
		return err
	}
	offer := newOffer(s.ctx, protocol.Control{Kind: "prepare", ChannelID: uuid.NewString(), Profile: profile, Epoch: s.epoch, Secret: secret}, s.server.config.NegotiationTimeout)
	s.offer = offer
	s.controlMu.Unlock()
	defer func() {
		offer.cancel()
		clear(secret)
		s.controlMu.Lock()
		if s.offer == offer {
			s.offer = nil
		}
		s.controlMu.Unlock()
	}()
	if err := s.sendControl(offer.control); err != nil {
		return err
	}
	s.server.mu.Lock()
	runtime := s.server.runtimes[profile]
	s.server.mu.Unlock()
	initiator, ok := runtime.(transport.ServerInitiator)
	if !ok {
		return errors.New("server transport does not support additional channels")
	}
	conn, err := initiator.Initiate(offer.ctx, sessionSignaler{s, offer})
	if err == nil {
		err = s.attachServer(conn, offer)
	}
	if err != nil {
		if conn != nil {
			conn.Close()
		}
		_ = s.sendControl(protocol.Control{Kind: "failed", ChannelID: offer.control.ChannelID, Epoch: offer.control.Epoch})
		return err
	}
	committed := false
	defer func() {
		if !committed {
			conn.Close()
		}
	}()
	select {
	case <-offer.attached:
	case <-offer.ctx.Done():
		return offer.ctx.Err()
	}
	if err := s.sendControl(protocol.Control{Kind: "commit", ChannelID: offer.control.ChannelID, Epoch: offer.control.Epoch}); err != nil {
		return err
	}
	select {
	case <-offer.committed:
	case <-offer.ctx.Done():
		return offer.ctx.Err()
	}
	if err := s.engine.Switch(offer.control.ChannelID, offer.control.Epoch); err != nil {
		return err
	}
	if err := s.sendControl(protocol.Control{Kind: "active", ChannelID: offer.control.ChannelID, Epoch: offer.control.Epoch}); err != nil {
		return err
	}
	committed = true
	return nil
}

func (s *Session) attachServer(conn transport.FrameConn, offer *channelOffer) (err error) {
	stop := context.AfterFunc(offer.ctx, func() { conn.Close() })
	defer stop()
	handshake, err := s.server.handshake(offer.ctx, conn, nil)
	if err != nil {
		return err
	}
	codec, err := s.server.formats.NewChannel(conn, handshake.Frames, handshake.Dictionary, s.compression)
	if err != nil {
		return err
	}
	// Release the dictionary codec on error until the session owns the channel.
	defer func() {
		if err != nil {
			_ = codec.Close()
		}
	}()
	_ = conn.SetReadDeadline(time.Now().Add(session.NegotiationTimeout(s.server.config.NegotiationTimeout)))
	var msg rpc.Message
	if err := codec.ReadMessage(&msg); err != nil {
		return err
	}
	var proof struct {
		SessionID string
		Secret    []byte
	}
	if msg.Func != protocol.ControlAttach {
		return errors.New("expected channel attachment")
	}
	if err := codec.UnmarshalArgs(&msg, &proof); err != nil {
		return err
	}
	defer clear(proof.Secret)
	if proof.SessionID != s.id || subtle.ConstantTimeCompare(proof.Secret, offer.control.Secret) != 1 {
		return errors.New("invalid channel attachment proof")
	}
	_ = conn.SetReadDeadline(time.Time{})
	if err := s.engine.Add(offer.control.ChannelID, codec, offer.control.Profile); err != nil {
		return err
	}
	if err := codec.WriteMessage(&rpc.Message{Func: protocol.ControlAttached, Args: protocol.BootstrapReady{Serializer: s.server.formats.Serializer.ID(), Protection: s.server.formats.Protection, Compression: string(s.compression), Dictionary: s.server.dictionaryInfo(s.compression)}}); err != nil {
		s.engine.Drop(offer.control.ChannelID, err)
		return err
	}
	s.serveStreams(offer.control.ChannelID, codec)
	return nil
}

func (s *Session) handleControl(control protocol.Control) {
	if control.Kind == "drained" {
		s.engine.PeerDrain(control.ChannelID, control.Epoch)
		return
	}
	s.controlMu.Lock()
	offer := s.offer
	if offer == nil || offer.control.ChannelID != control.ChannelID || offer.control.Epoch != control.Epoch {
		s.controlMu.Unlock()
		return
	}
	s.controlMu.Unlock()
	switch control.Kind {
	case "ice-candidate":
		if offer.control.Profile != "webrtc" || len(control.Data) == 0 ||
			len(control.Data) > maxTrickleCandidateBytes {
			offer.cancel()
			return
		}
		select {
		case offer.iceCandidates <- append([]byte(nil), control.Data...):
		default:
			offer.cancel() // bounded signaling: never silently lose candidates
		}
	case "signal":
		select {
		case offer.signals <- control.Data:
		default:
			offer.cancel()
		}
	case "attached":
		select {
		case offer.attached <- struct{}{}:
		default:
		}
	case "committed", "fallback-ready":
		select {
		case offer.committed <- struct{}{}:
		default:
		}

	case "failed":
		select {
		case offer.failed <- struct{}{}:
		default:
		}
		offer.cancel()

	}
}

func (s *Session) recoverChannel(lost string) {
	s.migrationMu.Lock()
	defer s.migrationMu.Unlock()
	active, _ := s.engine.Active()
	if active.ID != lost {
		return
	}
	target := ""
	for _, c := range s.engine.Channels() {
		if c.Healthy {
			target = c.ID
			break
		}
	}
	if target == "" {
		return
	}
	s.controlMu.Lock()
	s.epoch++
	epoch := s.epoch
	s.controlMu.Unlock()
	if s.sendOn(target, protocol.Control{Kind: "fallback", ChannelID: target, Epoch: epoch}) == nil {
		_ = s.engine.Switch(target, epoch)
	}
}
