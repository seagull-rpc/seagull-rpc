package session

import (
	"context"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

// framed is the optional transport capability of a physical RPC channel.
type framed interface {
	Frame() transport.FrameConn
}

type Hooks struct {
	OnControl func(protocol.Control)
	OnLoss    func(string)
	OnClose   func()
}
type Config struct {
	ID, Profile, ChannelID string
	Codec                  rpc.Codec
	DrainTimeout           time.Duration
	Hooks                  Hooks
}
type Channel struct {
	ID, Profile       string
	Healthy, Draining bool
	DrainEpoch        uint64
	Holds             int
	Codec             rpc.Codec
}

type contextKey struct{}

// FromContext returns the logical session engine carried by ctx.
func FromContext(ctx context.Context) *Engine { e, _ := ctx.Value(contextKey{}).(*Engine); return e }
func New(ctx context.Context, c Config) *Engine {
	ctx, cancel := context.WithCancel(ctx)
	e := &Engine{id: c.ID, profile: c.Profile, cancel: cancel, hooks: c.Hooks}
	e.ctx = context.WithValue(ctx, contextKey{}, e)
	// Engine.start closes the endpoint and all channels on cancellation.
	// Preserve authorization values, but don't turn the transport owner's
	// deadline into a per-request deadline (especially for open streams).
	values := context.WithoutCancel(e.ctx)
	codec := sessionCodecFor(values, c.ChannelID, c.Codec, c.DrainTimeout, c.Profile)
	e.codec = codec
	e.incoming = make(chan channel.Stream)
	return e
}

// Bind installs private Seagull controls before the RPC reader starts.
func (e *Engine) Bind(endpoint *rpc.Endpoint) error {
	e.endpoint = endpoint
	codec := e.codec
	codec.mu.Lock()
	codec.failPending = endpoint.FailCalls
	codec.onSelection = e.reportSelection
	codec.onDrain = func(id string, epoch uint64) {
		_ = e.SendOn(id, protocol.Control{Kind: "drained", ChannelID: id, Epoch: epoch})
	}

	codec.mu.Unlock()
	return endpoint.Controls(drivercontrol.Key{}).SetHandler(protocol.ControlRoute, func(msg *rpc.Message) {
		var control protocol.Control
		if err := codec.UnmarshalArgs(msg, &control); err != nil || len(control.Data) > 16<<10 || len(control.Secret) > 32 || len(control.ChannelID) > 128 || len(control.Profile) > 128 {
			e.Close()
			return
		}
		if control.Kind == "drained" {
			e.PeerDrain(control.ChannelID, control.Epoch)
			return
		}
		if e.hooks.OnControl != nil {
			e.hooks.OnControl(control)
		}
	})
}
func (e *Engine) Start() { e.start() }

func (e *Engine) Add(id string, c rpc.Codec, profile string) error {
	return e.codec.add(id, c, profile)
}
func (e *Engine) Switch(id string, epoch ...uint64) error { return e.codec.switchTo(id, epoch...) }
func (e *Engine) Drop(id string, err error) {
	e.codec.mu.Lock()
	c := e.codec.channels[id]
	e.codec.mu.Unlock()
	if c != nil {
		e.codec.drop(c, err)
	}
}
func (e *Engine) Hold(id string) (func(), error)    { return e.codec.hold(id) }
func (e *Engine) PeerDrain(id string, epoch uint64) { e.codec.peerDrain(id, epoch) }
func (e *Engine) SendControl(c protocol.Control) error {
	return e.endpoint.Controls(drivercontrol.Key{}).Send(protocol.ControlRoute, c)
}
func (e *Engine) SendOn(id string, c protocol.Control) error {
	return e.codec.writeControl(id, &rpc.Message{Func: protocol.ControlRoute, Args: c})
}
func (e *Engine) Changed() <-chan struct{} {
	e.codec.mu.Lock()
	defer e.codec.mu.Unlock()
	return e.codec.changed
}

func snapshot(c *sessionChannel) Channel {
	return Channel{ID: c.id, Profile: c.profile, Healthy: !c.closed, Draining: c.draining, DrainEpoch: c.drainEpoch, Holds: c.holds, Codec: c.codec}
}
func (e *Engine) Channel(id string) (Channel, bool) {
	e.codec.mu.Lock()
	defer e.codec.mu.Unlock()
	c := e.codec.channels[id]
	if c == nil {
		return Channel{}, false
	}
	return snapshot(c), true
}
func (e *Engine) Active() (Channel, bool) {
	e.codec.mu.Lock()
	defer e.codec.mu.Unlock()
	c := e.codec.channels[e.codec.active]
	if c == nil {
		return Channel{ID: e.codec.active}, false
	}
	return snapshot(c), true
}
func (e *Engine) Channels() []Channel {
	e.codec.mu.Lock()
	defer e.codec.mu.Unlock()
	out := make([]Channel, 0, len(e.codec.channels))
	for _, c := range e.codec.channels {
		out = append(out, snapshot(c))
	}
	return out
}
