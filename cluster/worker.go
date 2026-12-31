package cluster

import (
	"context"
	"errors"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// Worker serves the mounted RPC services over an outbound gateway connection.
type Worker struct {
	registry *rpc.Registry
	manifest Manifest
}

// NewWorker prepares the services and their advertised capacity without opening
// a connection. The gateway checks the version and capacity when the worker
// joins. NewWorker panics if more than one service has the same name.
func NewWorker(version string, capacity int, services ...rpc.Service) *Worker {
	w := &Worker{registry: rpc.NewRegistry(), manifest: Manifest{Version: version, Capacity: capacity, Services: map[string]string{}}}
	for _, svc := range services {
		name, contract := mount(w.registry, svc, rpc.Placement{Restore: restore})
		if w.manifest.Services[name] != "" {
			panic("cluster: duplicate service " + name)
		}
		w.manifest.Services[name] = contract.hash
	}
	return w
}

type change struct {
	Token, Key, Value string
	Once              bool
}
type scopeKey struct{}
type scope struct {
	link  *rpc.Endpoint
	token string
}

func restore(r rpc.Request, _ string, o rpc.Origin) (rpc.Request, error) {
	if o.Token == "" {
		return r, errors.New("cluster: missing invocation scope")
	}
	link := r.Endpoint
	r.Context = context.WithValue(r.Context, scopeKey{}, scope{link, o.Token})
	return r.WithOrigin(o, func(ctx context.Context, key, value string, once bool) error {
		return link.CallContext(ctx, commitMethod, change{o.Token, key, value, once}, &struct{}{})
	}), nil
}

// Connect opens an outbound connection and joins the gateway with its complete
// catalog. It uses the worker's own registry for incoming calls. The caller
// closes the returned client when it is no longer needed.
func (w *Worker) Connect(ctx context.Context, cfg client.Config, dialer channel.Dialer) (*client.Client, error) {
	c, err := client.New(dialer)
	if err != nil {
		return nil, err
	}
	cfg.Registry = w.registry
	if err := c.Start(observe.Side(ctx, observe.Worker), cfg); err != nil {
		c.Close()
		return nil, err
	}
	join, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := c.Call(join, joinMethod, w.manifest, &struct{}{}); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// Run reconnects after a disconnect and re-announces capabilities. The dialer
// is recreated for every attempt. Cancel ctx to stop, including during backoff.
// If status is non-nil, Run calls it after each attempt, with nil on a successful
// join. A server identity error ends the loop.
func (w *Worker) Run(ctx context.Context, cfg client.Config, dialer func() channel.Dialer, status func(error)) error {
	delay := time.Second
	for ctx.Err() == nil {
		c, err := w.Connect(ctx, cfg, dialer())
		if status != nil {
			status(err)
		}
		// An unrelated server identity requires an operator to update the
		// deployment. Retrying the same build cannot restore trust.
		if errors.Is(err, channel.ErrServerKey) {
			return err
		}
		if err == nil {
			delay = time.Second
			select {
			case <-ctx.Done():
			case <-c.Session().Done():
			}
			c.Close()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		delay = min(2*delay, time.Minute)
	}
	return ctx.Err()
}
