package service

import (
	"context"

	"fixture/local"
	"fixture/room"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// Owner marks the RPC boundary. The underlying application component is local.
type Owner struct {
	rpc.ServerOnly
	*room.Room
}

type Factory struct {
	auth   *Auth
	middle *Middle
	state  *local.State
}

func NewFactory(string) *Factory { return &Factory{} }

func (*Factory) Room(context.Context) (*Owner, error) {
	return &Owner{Room: room.NewRoom()}, nil
}

func (f *Factory) Auth(context.Context) (*Auth, error) {
	if f.auth == nil {
		f.auth = NewAuth()
	}
	return f.auth, nil
}

func (f *Factory) prepare(ctx context.Context, r Room) {
	if f.middle == nil {
		auth, _ := f.Auth(ctx)
		f.middle = NewMiddle(r, auth)
		f.state = local.NewState()
	}
}

func (f *Factory) Audit(ctx context.Context, r Room) (*Audit, error) {
	f.prepare(ctx, r)
	return NewAudit(f.middle, f.state), nil
}

func (f *Factory) Chat(ctx context.Context, r Room) (*Chat, error) {
	f.prepare(ctx, r)
	return NewChat(f.middle, f.state), nil
}
