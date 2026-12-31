package session

import (
	"context"
	"sync"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// Conn exposes one logical link. sessionCodec owns response affinity and
// cancels outstanding calls on the same physical path that carried them.
type Conn struct {
	*sessionCodec
	engine  *Engine
	resumed bool
	open    func(context.Context, channel.StreamOptions) (channel.Stream, error)
}

var _ channel.Conn = (*Conn)(nil)

func (e *Engine) Connection(resumed bool, open func(context.Context, channel.StreamOptions) (channel.Stream, error)) *Conn {
	return &Conn{sessionCodec: e.codec, engine: e, resumed: resumed, open: open}
}

func (c *Conn) Stats() channel.Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	snapshot := channel.Stats{ID: c.engine.id, Epoch: c.switchEpoch, Changed: c.changed, Resumed: c.resumed}
	if active := c.channels[c.active]; active != nil && !active.closed {
		snapshot.PathID, snapshot.Transport = active.id, active.profile
		if f, ok := active.codec.(framed); ok {
			snapshot.RemoteAddr = frameRemoteAddr(f.Frame())
		}
		if wc, ok := active.codec.(*wire.Channel); ok {
			snapshot.BoundStreams = wc.NativeUpload()
		}
	}
	for id, path := range c.channels {
		if !path.closed && path.draining && id != snapshot.PathID {
			snapshot.Draining = append(snapshot.Draining, id)
		}
	}
	return snapshot
}

func (c *Conn) OpenStream(ctx context.Context, opts channel.StreamOptions) (channel.Stream, error) {
	if err := ctx.Err(); err != nil {
		return channel.Stream{}, err
	}
	if err := c.engine.ctx.Err(); err != nil {
		return channel.Stream{}, err
	}
	return c.open(ctx, opts)
}

func (c *Conn) AcceptStream(ctx context.Context) (channel.Stream, error) {
	select {
	case <-ctx.Done():
		return channel.Stream{}, ctx.Err()
	case <-c.done:
		return channel.Stream{}, ErrChannelClosed
	case lane := <-c.engine.incoming:
		return lane, nil
	}
}

// Deliver retains ownership of a physical lane until the consumer releases it.
// This also protects draining streams and avoids recycling an in-use pool slot.
func (e *Engine) Deliver(codec rpc.Codec, first *rpc.Message, opts channel.StreamOptions) bool {
	if first != nil {
		codec = &prefetched{Codec: codec, first: first}
	}
	released := make(chan bool, 1)
	var once sync.Once
	lane := rpc.Lane{Codec: codec, Release: func(ok bool) { once.Do(func() { released <- ok }) }}
	select {
	case e.incoming <- channel.Stream{Lane: lane, StreamOptions: opts}:
	case <-e.codec.done:
		return false
	}
	select {
	case ok := <-released:
		return ok
	case <-e.codec.done:
		return false
	}
}

type prefetched struct {
	rpc.Codec
	first *rpc.Message
}

func (c *prefetched) ReadMessage(m *rpc.Message) error {
	if c.first == nil {
		return c.Codec.ReadMessage(m)
	}
	*m = *c.first
	c.first = nil
	return nil
}
