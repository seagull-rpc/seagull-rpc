// Package endpoint binds application RPCs to an established channel.
package endpoint

import (
	"context"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// New attaches session state before the endpoint can receive its first call.
func New(ctx context.Context, conn channel.Conn, reg *rpc.Registry, allow *rpc.Permission, store rpc.StoreFactory, role rpc.Role, principal string, owner bool) (*rpc.Endpoint, error) {
	stats := conn.Stats()
	ep := rpc.NewEndpointWithContext(context.WithoutCancel(ctx), conn, reg, allow)
	ep.InitMeta(drivercontrol.Key{}, rpc.EndpointMeta{ID: stats.ID, RemoteAddr: stats.RemoteAddr, PrincipalID: principal})
	ep.SetRemoteCancellation(drivercontrol.Key{}, true)
	if err := ep.InitStore(drivercontrol.Key{}, ctx, stats.ID, store, role, owner); err != nil {
		ep.Close()
		return nil, err
	}
	return ep, nil
}

// WatchPaths observes the channel's change notification without polling.
// A nil owner means that another side owns this ID or inventory is disabled.
func WatchPaths(ctx context.Context, conn channel.Conn, owner *inspect.Owner) {
	if owner == nil {
		return
	}
	go func() {
		for {
			stats := conn.Stats()
			owner.Path(stats.Transport, stats.Epoch)
			select {
			case <-ctx.Done():
				return
			case <-stats.Changed:
			}
		}
	}()
}

// Run starts one reader per message connection and one per incoming stream.
// Any terminal error on the main connection closes the entire RPC session.
func Run(ctx context.Context, conn channel.Conn, ep *rpc.Endpoint, handle func(channel.Stream) bool, closeSession func()) {
	ep.Controls(drivercontrol.Key{}).OnShutdown(ctx, closeSession)
	go ep.Serve()
	go func() {
		for {
			stream, err := conn.AcceptStream(ctx)
			if err != nil {
				// Closing the endpoint releases its reader and notifies
				// the owner even if a handler is still draining.
				ep.Close()
				return
			}
			go func() {
				stream.Release(handle(stream))
			}()
		}
	}()
}
