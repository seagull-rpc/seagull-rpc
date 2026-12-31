package webrtc

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
)

const bufferLabel = "seagull.stream/1"

type buffers struct {
	transport.FrameConn
	pc      *webrtc.PeerConnection
	stop    chan struct{}
	once    sync.Once
	pending chan transport.FrameConn
	slots   chan struct{}
}

func newBuffers(pc *webrtc.PeerConnection) *buffers {
	b := &buffers{pc: pc, stop: make(chan struct{}), pending: make(chan transport.FrameConn, 16), slots: make(chan struct{}, 16)}
	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		if dc.Label() != bufferLabel || !dc.Ordered() || dc.MaxRetransmits() != nil || dc.MaxPacketLifeTime() != nil {
			dc.Close()
			return
		}
		dc.OnOpen(func() {
			select {
			case b.slots <- struct{}{}:
			default:
				dc.Close()
				return
			}
			f, err := b.detach(dc)
			if err != nil {
				dc.Close()
				return
			}
			select {
			case b.pending <- f:
			case <-b.stop:
				f.Close()
			}
		})
	})
	return b
}
func (b *buffers) detach(dc *webrtc.DataChannel) (transport.FrameConn, error) {
	raw, err := dc.DetachWithDeadline()
	if err != nil {
		<-b.slots
		return nil, err
	}
	return transport.NewStream(&chunkStream{raw: raw}, func() error { <-b.slots; return nil }), nil
}
func (b *buffers) Close() error { b.once.Do(func() { close(b.stop) }); return b.FrameConn.Close() }
func (b *buffers) acceptBuffer(ctx context.Context) (transport.FrameConn, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.stop:
		return nil, io.EOF
	case f := <-b.pending:
		return f, nil
	}
}
func (b *buffers) OpenStream(parent context.Context) (transport.FrameConn, error) {
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	select {
	case b.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.stop:
		return nil, io.EOF
	}
	dc, err := b.pc.CreateDataChannel(bufferLabel, nil)
	if err != nil {
		<-b.slots
		return nil, err
	}
	ready := make(chan error, 1)
	done := func(err error) {
		select {
		case ready <- err:
		default:
		}
	}
	dc.OnOpen(func() { done(nil) })
	dc.OnError(done)
	dc.OnClose(func() { done(errors.New("data channel closed")) })
	select {
	case err = <-ready:
	case <-ctx.Done():
		err = ctx.Err()
	case <-b.stop:
		err = io.EOF
	}
	if err != nil {
		dc.Close()
		<-b.slots
		return nil, err
	}
	return b.detach(dc)
}

// ServeStreams delivers independent DataChannels until the session ends.
func (b *buffers) ServeStreams(ctx context.Context, handle func(transport.FrameConn, []byte)) {
	for {
		frame, err := b.acceptBuffer(ctx)
		if err != nil {
			return
		}
		go func() { defer frame.Close(); handle(frame, nil) }()
	}
}
