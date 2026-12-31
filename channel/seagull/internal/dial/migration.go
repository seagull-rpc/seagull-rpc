package dial

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/session"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

type channelOffer struct {
	control    protocol.Control
	signals    chan []byte
	candidates chan []byte
	attached   chan struct{}
	committed  chan struct{}
	failed     chan struct{}
	ctx        context.Context
	cancel     context.CancelFunc
	stable     chan struct{}
	stableOnce sync.Once
}

func newOffer(parent context.Context, control protocol.Control, timeout time.Duration) *channelOffer {
	ctx, cancel := context.WithTimeout(parent, session.NegotiationTimeout(timeout))
	return &channelOffer{control: control, signals: make(chan []byte, 4), candidates: make(chan []byte, 128), attached: make(chan struct{}, 1), committed: make(chan struct{}, 1), failed: make(chan struct{}, 1), ctx: ctx, cancel: cancel, stable: make(chan struct{})}
}

type sessionSignaler struct {
	session *Session
	offer   *channelOffer
}

func (p sessionSignaler) ReceiveOffer(ctx context.Context) ([]byte, error) {
	select {
	case data := <-p.offer.signals:
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (p sessionSignaler) SendAnswer(data []byte) error {
	if len(data) > 16<<10 {
		return errors.New("oversized signal")
	}
	return p.session.sendControl(protocol.Control{Kind: "signal", ChannelID: p.offer.control.ChannelID, Epoch: p.offer.control.Epoch, Data: data})
}
func (p sessionSignaler) ICECandidates() <-chan []byte { return p.offer.candidates }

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

func (s *Session) acceptOffer(runtime transport.ClientRuntime, offer *channelOffer) {
	defer func() {
		offer.cancel()
		clear(offer.control.Secret)
		s.controlMu.Lock()
		if s.offer == offer {
			s.offer = nil
		}
		s.controlMu.Unlock()
	}()
	acceptor, ok := runtime.(transport.ClientAcceptor)
	if !ok {
		_ = s.sendControl(protocol.Control{Kind: "failed", ChannelID: offer.control.ChannelID, Epoch: offer.control.Epoch})
		return
	}
	conn, err := acceptor.AcceptAdditional(offer.ctx, sessionSignaler{s, offer})
	if err == nil {
		err = s.attachClient(conn, offer)
	}
	if err != nil {
		if conn != nil {
			conn.Close()
		}
		_ = s.sendControl(protocol.Control{Kind: "failed", ChannelID: offer.control.ChannelID, Epoch: offer.control.Epoch})
		return
	}
	if err := s.sendControl(protocol.Control{Kind: "attached", ChannelID: offer.control.ChannelID, Epoch: offer.control.Epoch}); err != nil {
		conn.Close()
		return
	}
	select {
	case <-offer.committed:
	case <-offer.ctx.Done():
		conn.Close()
	}
}

func (s *Session) attachClient(conn transport.FrameConn, offer *channelOffer) (err error) {
	stop := context.AfterFunc(offer.ctx, func() { conn.Close() })
	defer stop()
	handshake, err := s.client.handshake(offer.ctx, conn, s.activeDictionary(), nil)
	if err != nil {
		return err
	}
	codec, err := s.client.formats.NewChannel(conn, handshake.Frames, handshake.Dictionary, s.compression)
	if err != nil {
		return err
	}
	// Release the dictionary codec on error until the session owns the channel.
	defer func() {
		if err != nil {
			_ = codec.Close()
		}
	}()
	_ = conn.SetReadDeadline(time.Now().Add(session.NegotiationTimeout(s.client.config.NegotiationTimeout)))
	if err := codec.WriteMessage(&rpc.Message{Func: protocol.ControlAttach, Args: struct {
		SessionID string
		Secret    []byte
	}{s.id, offer.control.Secret}}); err != nil {
		return err
	}
	var msg rpc.Message
	if err := codec.ReadMessage(&msg); err != nil {
		return err
	}
	if msg.Func != protocol.ControlAttached {
		return errors.New("channel attachment not confirmed")
	}
	var ready protocol.BootstrapReady
	if err := codec.UnmarshalArgs(&msg, &ready); err != nil {
		return err
	}
	if !s.client.formats.Match(ready.Serializer, ready.Protection) || ready.Compression != string(s.compression) || (s.compression == rpc.CompressionDictionary) != (ready.Dictionary != nil) {
		return errors.New("compression mode changed during migration")
	}
	_ = conn.SetReadDeadline(time.Time{})
	if err := s.engine.Add(offer.control.ChannelID, codec, offer.control.Profile); err != nil {
		return err
	}
	s.engine.AcceptStreams(offer.control.ChannelID, codec, s.secureStream, nil, s.serveBuffer)
	if s.compression == rpc.CompressionDictionary {
		go s.syncDictionary(offer.control.ChannelID, codec, ready.Dictionary)
	}
	return nil
}

func (s *Session) handleControl(control protocol.Control) {
	if control.Kind == "drained" {
		s.engine.PeerDrain(control.ChannelID, control.Epoch)
		return
	}
	s.controlMu.Lock()
	offer := s.offer
	if control.Kind == "prepare" {
		if control.Epoch <= s.epoch || offer != nil || len(control.Secret) != 32 || control.ChannelID == "" {
			s.controlMu.Unlock()
			return
		}
		runtime := s.client.runtimes[control.Profile]
		if runtime == nil {
			s.controlMu.Unlock()
			return
		}
		offer = newOffer(s.ctx, control, s.client.config.NegotiationTimeout)
		s.offer, s.epoch = offer, control.Epoch
		s.controlMu.Unlock()
		go s.acceptOffer(runtime, offer)
		return
	}
	if control.Kind == "fallback" {
		if control.Epoch > s.epoch {
			s.epoch = control.Epoch
			s.controlMu.Unlock()
			if s.engine.Switch(control.ChannelID, control.Epoch) == nil {
				_ = s.sendOn(control.ChannelID, protocol.Control{Kind: "fallback-ready", Epoch: control.Epoch, ChannelID: control.ChannelID})
			}
			return
		}
	}
	if offer == nil || offer.control.ChannelID != control.ChannelID || offer.control.Epoch != control.Epoch {
		s.controlMu.Unlock()
		return
	}
	s.controlMu.Unlock()
	switch control.Kind {
	case "ice-candidate":
		if len(control.Data) == 0 || len(control.Data) > 4096 {
			offer.cancel()
			return
		}
		select {
		case offer.candidates <- control.Data:
		default:
			offer.cancel()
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
	case "active":
		if err := s.engine.Switch(control.ChannelID, control.Epoch); err != nil {
			offer.cancel()
			return
		}
		offer.stableOnce.Do(func() { close(offer.stable) })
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
	case "commit":
		old, _ := s.engine.Active()
		_ = s.sendOn(old.ID, protocol.Control{Kind: "committed", ChannelID: control.ChannelID, Epoch: control.Epoch})
	}
}
