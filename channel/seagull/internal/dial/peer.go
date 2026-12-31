package dial

import (
	"context"
	"crypto/rand"
	"errors"
	"slices"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/driver"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/protection"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/standard"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

var errPeer = errors.New("peer stream unavailable")

func (s *Session) peerHost() driver.Host {
	return driver.New(drivercontrol.Key{}, s.ctx, driver.PeerProfile, s.endpoint)
}
func (s *Session) claimPeer() bool {
	select {
	case s.peerSlots <- struct{}{}:
		return true
	default:
		return false
	}
}
func (s *Session) freePeer() { <-s.peerSlots }
func (s *Session) canReceive(p driver.Peer) bool {
	cfg := s.client.config
	return p.Valid() && p.ID != s.id && cfg.AllowPeer != nil && cfg.AllowPeer(p.Method)
}
func (s *Session) setupPeers() {
	s.peerSlots = make(chan struct{}, 8)
	h := s.peerHost()
	driver.Bind(h, "check", func(ctx context.Context, p *driver.Peer) (driver.PeerPlan, error) {
		var plan driver.PeerPlan
		if !s.canReceive(*p) {
			return plan, errPeer
		}
		plan.Drivers = []string{}
		for _, d := range s.client.config.PeerDrivers {
			if d.ID() == s.ActiveTransport() {
				plan.Drivers = append(plan.Drivers, d.ID())
			}
		}
		return plan, nil
	})
	driver.Bind(h, "accept", s.acceptPeer)
}

func (s *Session) acceptPeer(parent context.Context, o *driver.PeerOffer) (driver.PeerAnswer, error) {
	var empty driver.PeerAnswer
	if !s.canReceive(o.Peer) || len(o.Offer) == 0 || len(o.Offer) > driver.MaxSignal {
		return empty, errPeer
	}
	var selected transport.PeerDriver
	for _, d := range s.client.config.PeerDrivers {
		if d.ID() == o.Driver && o.Driver == s.ActiveTransport() {
			selected = d
			break
		}
	}
	if selected == nil || !s.claimPeer() {
		return empty, errPeer
	}
	answers := make(chan driver.PeerAnswer, 1)
	ctx, cancel := context.WithTimeout(s.ctx, driver.PeerTimeout)
	go func() {
		defer s.freePeer()
		defer cancel()
		key := make([]byte, 32)
		rand.Read(key)
		defer clear(key)
		conn, err := selected.AcceptPeer(ctx, o.Offer, func(b []byte) error {
			if len(b) == 0 || len(b) > driver.MaxSignal {
				return errPeer
			}
			select {
			case answers <- driver.PeerAnswer{Answer: slices.Clone(b), Key: slices.Clone(key)}:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		if err != nil {
			return
		}
		if selected.ID() != s.ActiveTransport() {
			conn.Close()
			return
		}
		c, err := s.peerChannel(conn, key, true, o.NoCompression, selected.ID())
		if err != nil {
			conn.Close()
			return
		}
		defer c.Close()
		c.SetReadLimit(limits.Stream)
		s.servePeer(c, o.Peer)
	}()
	select {
	case a := <-answers:
		if parent.Err() != nil {
			cancel()
			return empty, errPeer
		}
		return a, nil
	case <-parent.Done():
		cancel()
		return empty, errPeer
	case <-ctx.Done():
		return empty, errPeer
	}
}

func (s *Session) servePeer(c rpc.Codec, p driver.Peer) {
	if !s.canReceive(p) {
		return
	}
	stop := context.AfterFunc(s.ctx, func() { c.Close() })
	defer stop()
	deadline := time.AfterFunc(driver.PeerTimeout, func() { c.Close() })
	defer deadline.Stop()
	if c.WriteMessage(&rpc.Message{Func: driver.PeerConnected}) != nil {
		return
	}
	var first rpc.Message
	if c.ReadMessage(&first) != nil || first.ID != 1 || first.Func != p.Method || !deadline.Stop() {
		return
	}
	if s.engine.Deliver(c, &first, channel.StreamOptions{PeerID: p.ID, Method: p.Method}) {
		// Keep a direct DataChannel alive until the final response is consumed.
		timer := time.AfterFunc(3*time.Second, func() { c.Close() })
		defer timer.Stop()
		var end rpc.Message
		_ = c.ReadMessage(&end)
	}
}

func (s *Session) peerChannel(conn transport.FrameConn, key []byte, server, disabled bool, profile string) (*wire.Channel, error) {
	newFrames := standard.New
	if driver := s.client.config.Protection; driver != nil {
		peer, ok := driver.(protection.PeerDriver)
		if !ok {
			return nil, errPeer
		}
		newFrames = peer.Peer
	}
	frames, err := newFrames(key, server)
	if err != nil {
		return nil, errors.Join(err, wire.CloseProtection(frames))
	}
	codec, err := s.client.formats.NewChannel(conn, frames, nil, s.peerCompression(disabled))
	if err != nil {
		return nil, err
	}
	codec.Observe(observe.From(s.ctx), profile)
	return codec, nil
}

func (s *Session) peerCompression(disabled bool) rpc.CompressionMode {
	if disabled || s.compression == rpc.CompressionOff {
		return rpc.CompressionOff
	}
	if s.compression == rpc.CompressionDictionary || s.compression == "" {
		return rpc.CompressionZstd
	}
	return s.compression
}

type peerSignal struct {
	noCompression bool
	host          driver.Host
	peer          driver.Peer
	name          string
	key           []byte
}

func (p *peerSignal) Exchange(ctx context.Context, offer []byte) ([]byte, error) {
	if len(offer) == 0 || len(offer) > driver.MaxSignal || p.key != nil {
		return nil, errPeer
	}
	var a driver.PeerAnswer
	if err := p.host.Call(ctx, "offer", driver.PeerOffer{Peer: p.peer, Driver: p.name, Offer: offer}, &a); err != nil {
		return nil, err
	}
	if len(a.Key) != 32 || len(a.Answer) == 0 || len(a.Answer) > driver.MaxSignal {
		return nil, errPeer
	}
	p.key = a.Key
	p.noCompression = a.NoCompression
	return a.Answer, nil
}

func peerReady(ctx context.Context, c rpc.Codec) error {
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	var m rpc.Message
	if err := c.ReadMessage(&m); err != nil {
		return err
	}
	if m.Error != nil {
		return m.Error
	}
	if m.Func != driver.PeerConnected {
		return errPeer
	}
	return ctx.Err()
}

func (s *Session) directPeer(ctx context.Context, p driver.Peer, d transport.PeerDriver) (rpc.Lane, error) {
	signal := &peerSignal{host: s.peerHost(), peer: p, name: d.ID()}
	conn, err := d.DialPeer(ctx, signal)
	defer clear(signal.key)
	if err != nil {
		return rpc.Lane{}, err
	}
	if len(signal.key) != 32 {
		conn.Close()
		return rpc.Lane{}, errPeer
	}
	c, err := s.peerChannel(conn, signal.key, false, signal.noCompression, d.ID())
	if err != nil {
		conn.Close()
		return rpc.Lane{}, err
	}
	c.SetReadLimit(limits.Stream)
	if err = peerReady(ctx, c); err != nil {
		c.Close()
		return rpc.Lane{}, err
	}
	if d.ID() != s.ActiveTransport() {
		c.Close()
		return rpc.Lane{}, errPeer
	}
	return rpc.Lane{Codec: c, Release: func(ok bool) {
		if ok {
			_ = c.WriteMessage(&rpc.Message{Func: driver.PeerDone})
		}
		c.Close()
	}}, nil
}

func (s *Session) relayPeer(parent context.Context, p driver.Peer) (rpc.Lane, error) {
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	lane, err := s.engine.OpenLane(ctx, s.secureStream, s.buffers)
	if err != nil {
		return rpc.Lane{}, err
	}
	err = lane.WriteMessage(&rpc.Message{ID: 1, Func: driver.PeerRelay, Args: p, Context: ctx})
	if err == nil {
		err = peerReady(ctx, lane)
	}
	if err != nil {
		lane.Release(false)
		return rpc.Lane{}, err
	}
	return rpc.Lane{Codec: lane.Codec, Release: func(bool) { lane.Release(false) }}, nil
}

func (s *Session) openPeer(ctx context.Context, opts channel.StreamOptions) (channel.Stream, error) {
	target, method := opts.PeerID, opts.Method
	p := driver.Peer{ID: target, Method: method}
	if !p.Valid() || p.ID == s.id || !s.claimPeer() {
		return channel.Stream{}, errPeer
	}
	var plan driver.PeerPlan
	query := driver.PeerQuery{Peer: p, Drivers: []string{}}
	for _, d := range s.client.config.PeerDrivers {
		if d.ID() == s.ActiveTransport() {
			query.Drivers = append(query.Drivers, d.ID())
		}
	}
	if err := s.peerHost().Call(ctx, "plan", query, &plan); err != nil {
		s.freePeer()
		return channel.Stream{}, err
	}
	var lane rpc.Lane
	route := "relay"
	timeout := s.client.config.PeerTimeout
	if timeout == 0 {
		timeout = 8 * time.Second
	}
	direct, cancel := context.WithTimeout(ctx, timeout)
	stop := context.AfterFunc(s.ctx, cancel)
	for _, name := range plan.Drivers {
		if direct.Err() != nil {
			break
		}
		var d transport.PeerDriver
		for _, candidate := range s.client.config.PeerDrivers {
			if candidate.ID() == name && name == s.ActiveTransport() {
				d = candidate
				break
			}
		}
		if d == nil {
			continue
		}
		opened, err := s.directPeer(direct, p, d)
		if err == nil {
			lane = opened
			route = d.ID()
			break
		}
	}
	stop()
	cancel()
	if lane.Codec == nil {
		if err := ctx.Err(); err != nil {
			s.freePeer()
			return channel.Stream{}, err
		}
		var err error
		lane, err = s.relayPeer(ctx, p)
		if err != nil {
			s.freePeer()
			return channel.Stream{}, err
		}
	}
	finish := lane.Release
	closeSession := context.AfterFunc(s.ctx, func() { lane.Close() })
	lane.Release = func(ok bool) { closeSession(); defer s.freePeer(); finish(ok) }
	return channel.Stream{Lane: lane, StreamOptions: opts, Route: route}, nil
}
