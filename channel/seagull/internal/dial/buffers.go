package dial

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
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func (s *Session) setupBuffers(profile string) {
	if profile == "" || profile != s.profile {
		return
	}
	runtime := s.client.runtimes[profile]
	if runtime == nil {
		return
	}
	h := driver.New(drivercontrol.Key{}, s.ctx, profile, s.endpoint)
	h.Dial = s.attachBuffer
	h.Serve = s.serveBuffer
	if factory, ok := runtime.(driver.Runtime); ok {
		s.buffers = factory.Buffers(h)
	} else {
		s.buffers = driver.NewPool(h, runtime.Bootstrap, 0, 0)
	}
}

func (s *Session) attachBuffer(ctx context.Context, conn transport.FrameConn, proof driver.Proof) (rpc.Codec, error) {
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	c, err := s.openChannel(ctx, conn)
	if err != nil {
		return nil, err
	}
	c.SetReadLimit(16 << 10)
	if err := c.WriteBootstrap(&rpc.Message{Func: driver.Attach, Args: proof, Context: ctx}); err != nil {
		c.Close()
		return nil, err
	}
	var ack rpc.Message
	if err := c.ReadMessage(&ack); err != nil {
		c.Close()
		return nil, err
	}
	if ack.Func != driver.Attached || ack.Error != nil {
		c.Close()
		return nil, errors.New("driver attach rejected")
	}
	c.Observe(observe.From(s.ctx), s.profile)
	c.SetReadLimit(limits.Stream)
	_ = conn.SetReadDeadline(time.Time{})
	return c, nil
}

func (s *Session) secureStream(ctx context.Context, conn transport.FrameConn) (session.StreamCodec, error) {
	return s.openChannel(ctx, conn)
}

func (s *Session) openChannel(ctx context.Context, conn transport.FrameConn) (*wire.Channel, error) {
	hs, err := s.client.handshake(ctx, conn, s.activeDictionary(), nil)
	if err != nil {
		return nil, err
	}
	return s.client.formats.NewChannel(conn, hs.Frames, hs.Dictionary, s.compression)
}

func (s *Session) openStream(ctx context.Context, opts channel.StreamOptions) (channel.Stream, error) {
	if opts.PeerID != "" {
		return s.openPeer(ctx, opts)
	}
	if opts.Binding.ID != "" {
		b := opts.Binding
		lane, err := s.uploadLane(ctx, protocol.UploadState{ID: b.ID, Generation: b.Generation, ChannelID: b.PathID, Stream: true})
		return channel.Stream{Lane: lane, StreamOptions: opts}, err
	}
	lane, err := s.engine.OpenLane(ctx, s.secureStream, s.buffers)
	return channel.Stream{Lane: lane}, err
}

func (s *Session) serveBuffer(c rpc.Codec) {
	var m rpc.Message
	if c.ReadMessage(&m) == nil {
		if m.Func == driver.PeerIncoming {
			var peer driver.Peer
			if m.ID == 1 && c.UnmarshalArgs(&m, &peer) == nil && s.claimPeer() {
				defer s.freePeer()
				s.servePeer(c, peer)
			}
			return
		}
		s.engine.Deliver(c, &m, channel.StreamOptions{})
	}
}
