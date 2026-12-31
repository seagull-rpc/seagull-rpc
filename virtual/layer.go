// Package virtual runs client-side RPC steps for clients without a Go runtime.
package virtual

import (
	"context"
	"errors"
	"sync"

	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// Layer creates a client environment for each logical session. All routes in the layer
// share that environment until the endpoint closes.
type Layer[C any] struct {
	registry *rpc.Registry
	create   func(*rpc.Session) *C
	clients  sync.Map
}
type instance[C any] struct {
	session *rpc.Session
	client  *C
}

// New returns a layer that dispatches virtual client methods through reg.
// It calls create lazily with a read-only view of each session. Calls on
// the same session share the returned client and may run concurrently.
func New[C any](reg *rpc.Registry, create func(*rpc.Session) *C) *Layer[C] {
	return &Layer[C]{registry: reg, create: create}
}

func (l *Layer[C]) forPeer(ep *rpc.Endpoint) *instance[C] {
	if value, ok := l.clients.Load(ep); ok {
		return value.(func() *instance[C])()
	}
	init := sync.OnceValue(func() *instance[C] {
		session := ep.State().ReadOnly()
		return &instance[C]{session: session, client: l.create(session)}
	})
	value, loaded := l.clients.LoadOrStore(ep, init)
	if !loaded {
		go func() { <-ep.Done(); l.clients.Delete(ep) }()
	}
	return value.(func() *instance[C])()
}

// Bind runs client preparation before standard server dispatch. The service remains
// independent of virtual and the client receives no server endpoint.
func Bind[C, Q any](l *Layer[C], alias, target string, prepare func(*C, rpc.Request, *Q) error) {
	rpc.BindForward(l.registry, alias, target, func(r rpc.Request, q *Q) error {
		peer := l.forPeer(r.Endpoint)
		ctx, cancel := context.WithCancel(r.Context)
		defer cancel()
		return prepare(peer.client, rpc.Request{Context: ctx, Session: peer.session}, q)
	})
}

// BindPrepare runs a client contract without dispatching the target on the
// server. Only exported request fields return to the calling client.
func BindPrepare[C, Q any](l *Layer[C], alias, target string, prepare func(*C, rpc.Request, *Q) error) {
	rpc.Bind(l.registry, alias, func(r rpc.Request, q, out *Q) error {
		if !r.Endpoint.Allows(target) {
			return errors.New("forbidden: function is not permitted")
		}
		peer := l.forPeer(r.Endpoint)
		if err := prepare(peer.client, rpc.Request{Context: r.Context, Session: peer.session}, q); err != nil {
			return err
		}
		*out = *q
		return nil
	})
}
