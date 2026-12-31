package session

import (
	"context"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/driver"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// StreamCodec is the message interface required after authenticating a lane.
type StreamCodec interface {
	rpc.Codec
	SetReadLimit(int)
}

type Handshake func(context.Context, transport.FrameConn) (StreamCodec, error)
type UploadAcceptor func(transport.FrameConn, []byte)

func (e *Engine) AcceptStreams(id string, ch framed, secure Handshake, upload UploadAcceptor, serve func(rpc.Codec)) {
	source, ok := ch.Frame().(transport.StreamMux)
	if !ok {
		return
	}
	go source.ServeStreams(e.ctx, func(f transport.FrameConn, header []byte) {
		release, err := e.Hold(id)
		if err != nil {
			return
		}
		defer release()
		if header != nil {
			if upload != nil {
				upload(f, header)
			}
			return
		}
		c, err := e.acceptLane(f, secure)
		if err != nil {
			return
		}
		defer c.Close()
		path, ok := e.Channel(id)
		if !ok {
			return
		}
		observeCodec(e.ctx, c, path.Profile)
		c.SetReadLimit(limits.Stream)
		serve(c)
	})
}

// Bound the handshake even if a peer opens a stream without sending data.
func (e *Engine) acceptLane(f transport.FrameConn, secure Handshake) (StreamCodec, error) {
	ctx, cancel := context.WithTimeout(e.ctx, 15*time.Second)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { f.Close() })
	defer stop()
	return secure(ctx, f)
}

type openFrame func(context.Context) (transport.FrameConn, error)

func nativeOpener(codec rpc.Codec) openFrame {
	channel, ok := codec.(framed)
	if !ok {
		return nil
	}
	source, ok := channel.Frame().(transport.StreamMux)
	if !ok {
		return nil
	}
	return source.OpenStream
}

// OpenLane chooses the driver before sending any application data. A failed
// method (including an ambiguous result) must never be replayed on fallback.
func (e *Engine) OpenLane(ctx context.Context, secure Handshake, pool driver.Pool) (rpc.Lane, error) {
	ch, ok := e.Active()
	if !ok || e.ctx.Err() != nil {
		return rpc.Lane{}, ErrChannelClosed
	}
	open := nativeOpener(ch.Codec)
	if open == nil {
		if pool == nil || ch.Profile != e.profile {
			return rpc.Lane{}, rpc.ErrNoStream
		}
		return pool.Open(ctx)
	}
	release, err := e.Hold(ch.ID)
	if err != nil {
		return rpc.Lane{}, err
	}
	setup, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	stopSession := context.AfterFunc(e.ctx, cancel)
	defer stopSession()
	f, err := open(setup)
	if err != nil {
		release()
		return rpc.Lane{}, err
	}
	stop := context.AfterFunc(setup, func() { f.Close() })
	defer stop()

	lane, err := secure(setup, f)
	if err != nil {
		f.Close()
		release()
		return rpc.Lane{}, err
	}
	observeCodec(e.ctx, lane, ch.Profile)
	lane.SetReadLimit(limits.Stream)
	return rpc.Lane{Codec: lane, Release: func(bool) { lane.Close(); release() }}, nil
}
