package channel

import (
	"context"
	"errors"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// Controls is the private RPC capability of one logical channel session.
// A driver registers handlers after Open and before Ready. Calls run after both
// peers are ready. It is safe to use concurrently and expires with the session.
type Controls struct{ endpoint *rpc.Endpoint }

// NewControls is reserved for the framework's session implementation.
func NewControls(_ drivercontrol.Key, endpoint *rpc.Endpoint) *Controls {
	return &Controls{endpoint: endpoint}
}

func controlName(name string) (string, error) {
	if len(name) == 0 || len(name) > 64 || name == "attach" || name == "attached" {
		return "", errors.New("channel: invalid control name")
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		letter := c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z'
		if !letter && (i == 0 || !(c >= '0' && c <= '9' || c == '_' || c == '-')) {
			return "", errors.New("channel: invalid control name")
		}
	}
	return drivercontrol.Prefix + name, nil
}

// Call invokes a private method on the other driver in this session.
func (c *Controls) Call(ctx context.Context, name string, request, response any) error {
	method, err := controlName(name)
	if err != nil {
		return err
	}
	if c == nil || c.endpoint == nil {
		return errors.New("channel: controls unavailable")
	}
	if ctx == nil {
		return errors.New("channel: nil control context")
	}
	return c.endpoint.Controls(drivercontrol.Key{}).Call(ctx, method, request, response)
}

// BindControl registers one private driver method. Names are ASCII letters
// followed by up to 63 ASCII letters, digits, underscores or hyphens. The names
// attach and attached are reserved. A duplicate never replaces the handler.
// Handler failures and panics are returned as a generic error to the peer.
func BindControl[Q, A any](c *Controls, name string, handler func(context.Context, *Q) (A, error)) error {
	method, err := controlName(name)
	if err != nil {
		return err
	}
	if c == nil || c.endpoint == nil {
		return errors.New("channel: controls unavailable")
	}
	if handler == nil {
		return errors.New("channel: nil control handler")
	}
	select {
	case <-c.endpoint.Done():
		return rpc.ErrEndpointClosed
	default:
	}
	return c.endpoint.Controls(drivercontrol.Key{}).RegisterDriverHandler(method, func(msg *rpc.Message) {
		request := *msg
		var result any
		var callErr error
		defer func() {
			if recover() != nil {
				result, callErr = nil, errors.New("channel: control failed")
			}
			_ = c.endpoint.Controls(drivercontrol.Key{}).Reply(&request, result, callErr)
		}()
		var q Q
		if c.endpoint.UnmarshalArgs(msg, &q) != nil {
			callErr = errors.New("channel: invalid control request")
			return
		}
		value, err := handler(msg.Context, &q)
		if err != nil {
			switch {
			case errors.Is(err, context.Canceled):
				callErr = context.Canceled
			case errors.Is(err, context.DeadlineExceeded):
				callErr = context.DeadlineExceeded
			default:
				callErr = errors.New("channel: control failed")
			}
			return
		}
		result = value
	})
}
