package listen

import (
	"context"
	"errors"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/driver"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/session"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func (s *Session) setupBuffers(profile string) string {
	if ch, ok := s.engine.Active(); ok {
		if framed, ok := ch.Codec.(interface{ Frame() transport.FrameConn }); ok {
			if _, ok := framed.Frame().(transport.StreamMux); ok {
				return ""
			}
		}
	}
	s.server.mu.Lock()
	runtime := s.server.runtimes[profile]
	s.server.mu.Unlock()
	if runtime == nil {
		return ""
	}
	h := driver.New(drivercontrol.Key{}, s.ctx, profile, s.endpoint)
	h.Server = true
	h.Serve = s.serveBuffers
	if factory, ok := runtime.(driver.Runtime); ok {
		s.buffers = factory.Buffers(h)
	} else {
		s.buffers = driver.NewPool(h, nil, 0, 0)
	}
	if s.buffers != nil {
		return profile
	}
	return ""
}

func (b *Server) attachBuffer(ctx context.Context, profile string, c *wire.Channel, m *rpc.Message, dictionary []byte) error {
	var proof driver.Proof
	if err := c.UnmarshalArgs(m, &proof); err != nil {
		return err
	}
	s := b.readySession(ctx, proof.SessionID)
	if s == nil || s.buffers == nil || s.profile != profile {
		return errors.New("driver session unavailable")
	}
	if a, ok := transport.PrincipalFromContext(ctx); ok && s.principal != a {
		return errors.New("driver account mismatch")
	}
	if err := c.Configure(b.formats, s.compression, dictionary); err != nil {
		return err
	}
	c.Observe(observe.From(s.ctx), s.profile)
	c.SetReadLimit(limits.Stream)
	_ = c.Frame().SetReadDeadline(time.Time{})
	return s.buffers.Accept(proof, c)
}

func (s *Session) openStream(ctx context.Context, opts channel.StreamOptions) (channel.Stream, error) {
	if opts != (channel.StreamOptions{}) {
		return channel.Stream{}, errors.New("reverse stream requires an ordinary lane")
	}
	lane, err := s.engine.OpenLane(ctx, s.secureStream, s.buffers)
	return channel.Stream{Lane: lane}, err
}

func (s *Session) serveBuffers(codec rpc.Codec) {
	var m rpc.Message
	if codec.ReadMessage(&m) != nil {
		return
	}
	if m.Func == driver.PeerRelay {
		s.relay(codec, &m)
		return
	}
	s.engine.Deliver(codec, &m, channel.StreamOptions{})
}

func (s *Session) secureStream(ctx context.Context, conn transport.FrameConn) (session.StreamCodec, error) {
	if s.server == nil {
		return nil, errors.New("session has no server")
	}
	hs, err := s.server.handshake(ctx, conn, nil)
	if err != nil {
		return nil, err
	}
	return s.server.formats.NewChannel(conn, hs.Frames, hs.Dictionary, s.compression)
}
