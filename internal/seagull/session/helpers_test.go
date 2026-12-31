package session

import (
	"context"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
	rpc "github.com/v-grabko1999/seagull-rpc/rpc"
)

type ChannelEchoService struct{}

type ChannelEchoArgs struct{ Value string }

type ChannelEchoReply struct{ Value string }

func (*ChannelEchoService) Echo(_ rpc.Request, in *ChannelEchoArgs, out *ChannelEchoReply) error {
	out.Value = in.Value
	return nil
}

func newTestSession(ctx context.Context, id, profile, channelID string, c *wire.Channel, registry *rpc.Registry, permission *rpc.Permission, timeout time.Duration) *Engine {
	e, err := newTestEngine(ctx, testConfig{ID: id, Profile: profile, ChannelID: channelID, Codec: c, Registry: registry, Permission: permission, DrainTimeout: timeout})
	if err != nil {
		panic(err)
	}
	return e
}

type testConfig struct {
	ID, Profile, ChannelID string
	Codec                  rpc.Codec
	Registry               *rpc.Registry
	Permission             *rpc.Permission
	DrainTimeout           time.Duration
}

func newTestEngine(ctx context.Context, c testConfig) (*Engine, error) {
	e := New(ctx, Config{ID: c.ID, Profile: c.Profile, ChannelID: c.ChannelID, Codec: c.Codec, DrainTimeout: c.DrainTimeout})
	ep := rpc.NewEndpointWithContext(context.WithoutCancel(e.ctx), e.codec, c.Registry, c.Permission)
	ep.InitMeta(drivercontrol.Key{}, rpc.EndpointMeta{ID: c.ID})
	err := e.Bind(ep)
	if err == nil {
		go ep.Serve()
	}
	return e, err
}
