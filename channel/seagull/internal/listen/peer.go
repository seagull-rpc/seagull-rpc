package listen

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/driver"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

var errPeer = errors.New("peer unavailable or forbidden")

func (s *Session) peerHost() driver.Host {
	return driver.New(drivercontrol.Key{}, s.ctx, driver.PeerProfile, s.endpoint)
}

func (s *Session) target(ctx context.Context, p driver.Peer) (*Session, error) {
	b := s.server
	if b == nil || b.config.AllowPeer == nil || !p.Valid() || p.ID == s.id || !s.endpoint.Allows(p.Method) {
		return nil, errPeer
	}
	to := b.readySession(ctx, p.ID)
	if to == nil || s.ctx.Err() != nil || !b.config.AllowPeer(s.id, to.id, p.Method) {
		return nil, errPeer
	}
	return to, nil
}

func (s *Session) setupPeers() {
	h := s.peerHost()
	driver.Bind(h, "plan", func(ctx context.Context, p *driver.PeerQuery) (driver.PeerPlan, error) {
		if len(p.Drivers) > 16 {
			return driver.PeerPlan{}, errPeer
		}
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		to, err := s.target(ctx, p.Peer)
		if err != nil {
			return driver.PeerPlan{}, err
		}
		var plan driver.PeerPlan
		if err := to.peerHost().Call(ctx, "check", driver.Peer{ID: s.id, Method: p.Method}, &plan); err != nil || len(plan.Drivers) > 16 {
			return driver.PeerPlan{}, errPeer
		}
		common := []string{}
		active := s.ActiveTransport()
		if driver.DirectDriver(active) && active == to.ActiveTransport() && slices.Contains(p.Drivers, active) && slices.Contains(plan.Drivers, active) {
			common = append(common, active)
		}
		return driver.PeerPlan{Drivers: common}, nil
	})
	driver.Bind(h, "offer", func(ctx context.Context, o *driver.PeerOffer) (driver.PeerAnswer, error) {
		var a driver.PeerAnswer
		ctx, cancel := context.WithTimeout(ctx, driver.PeerTimeout)
		defer cancel()
		to, err := s.target(ctx, o.Peer)
		if err != nil || len(o.Offer) == 0 || len(o.Offer) > driver.MaxSignal || !driver.DirectDriver(o.Driver) || o.Driver != s.ActiveTransport() || o.Driver != to.ActiveTransport() {
			return a, errPeer
		}
		invitation := *o
		invitation.ID = s.id
		// A direct channel has no server dictionary. Honor both authenticated policies.
		invitation.NoCompression = s.compression == rpc.CompressionOff || to.compression == rpc.CompressionOff
		if err = to.peerHost().Call(ctx, "accept", invitation, &a); err != nil || len(a.Key) != 32 || len(a.Answer) > driver.MaxSignal {
			return driver.PeerAnswer{}, errPeer
		}
		a.NoCompression = invitation.NoCompression
		return a, nil
	})
}

// Each side has its own authenticated lane. Forward only this exact method and
// its stream frames. Neither dispatcher accepts arbitrary nested control calls.
func (s *Session) relay(src rpc.Codec, first *rpc.Message) {
	deny := func() { _ = src.WriteMessage(&rpc.Message{ID: 1, Error: &rpc.Error{Msg: errPeer.Error()}}) }
	var p driver.Peer
	if first.ID != 1 || src.UnmarshalArgs(first, &p) != nil {
		deny()
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel()
	to, err := s.target(ctx, p)
	if err != nil {
		deny()
		return
	}
	dst, err := to.engine.OpenLane(ctx, to.secureStream, to.buffers)
	if err != nil {
		deny()
		return
	}
	defer dst.Release(false)
	stop := context.AfterFunc(ctx, func() { src.Close(); dst.Close() })
	defer stop()
	invite := driver.Peer{ID: s.id, Method: p.Method}
	if dst.WriteMessage(&rpc.Message{ID: 1, Func: driver.PeerIncoming, Args: invite, Context: ctx}) != nil {
		deny()
		return
	}
	var ready rpc.Message
	if dst.ReadMessage(&ready) != nil || ready.Func != driver.PeerConnected || ready.Error != nil {
		deny()
		return
	}
	if src.WriteMessage(&ready) != nil {
		return
	}
	var request rpc.Message
	if src.ReadMessage(&request) != nil || request.Func != p.Method || request.ID != 1 || !stop() {
		return
	}
	allowed := func() bool { return s.endpoint.Allows(p.Method) && s.ctx.Err() == nil && to.ctx.Err() == nil }
	if !allowed() || dst.WriteMessage(&request) != nil {
		return
	}
	rpc.RelayStream(drivercontrol.Key{}, src, dst, allowed)
}
