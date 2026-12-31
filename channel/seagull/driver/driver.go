// Package driver provides session-local, private RPC services for transport drivers.
package driver

import (
	"context"
	"errors"
	"strings"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

// Prefix is the namespace for private driver RPCs.
const Prefix = drivercontrol.Prefix

// Attach presents a [Proof] for a secondary connection.
const Attach = Prefix + "attach"

// Attached acknowledges a secondary connection.
const Attached = Prefix + "attached"

// Proof identifies the session and attachment ticket for a secondary connection.
type Proof struct {
	SessionID string
	Ticket    string
}

// Runtime is implemented by a transport that supplies a secondary connection pool.
// Buffers creates the pool and its quotas for one logical session.
type Runtime interface{ Buffers(Host) Pool }

// Pool leases secondary connections to one logical session.
type Pool interface {
	// Open acquires a lane. The caller releases the returned lane after use.
	Open(context.Context) (rpc.Lane, error)
	// Accept owns a freshly authenticated secondary connection until it closes.
	Accept(Proof, rpc.Codec) error
}

// Host supplies the session context and secondary connection callbacks to a driver.
type Host struct {
	// Context ends with the logical session.
	Context context.Context
	Profile string
	Server  bool
	// Dial completes attachment on an already opened outgoing connection.
	// It is available on the client side.
	Dial func(context.Context, transport.FrameConn, Proof) (rpc.Codec, error)
	// Serve handles a secondary connection after attachment.
	Serve    func(rpc.Codec)
	endpoint *rpc.Endpoint
}

// New creates the session host used by the framework to start a driver.
func New(_ drivercontrol.Key, ctx context.Context, profile string, ep *rpc.Endpoint) Host {
	return Host{Context: ctx, Profile: profile, endpoint: ep}
}

// SessionID returns the authenticated session's identifier.
func (h Host) SessionID() string { return h.endpoint.Meta().ID }
func (h Host) method(name string) string {
	if name == "" || strings.Contains(name, ".") {
		panic("invalid driver method")
	}
	return Prefix + h.Profile + "." + name
}

// Call invokes a private RPC on the remote driver for this host's profile.
// A name must be nonempty and contain no dots.
func (h Host) Call(ctx context.Context, name string, req, res any) error {
	return h.endpoint.Controls(drivercontrol.Key{}).Call(ctx, h.method(name), req, res)
}

// Bind installs a private handler for this host's profile.
// A name must be nonempty and contain no dots.
func Bind[Q, A any](h Host, name string, fn func(context.Context, *Q) (A, error)) {
	err := h.endpoint.Controls(drivercontrol.Key{}).SetDriverHandler(h.method(name), func(m *rpc.Message) {
		if m.ID == 0 {
			return
		}
		req := *m
		var q Q
		if err := h.endpoint.UnmarshalArgs(m, &q); err != nil {
			_ = h.endpoint.Controls(drivercontrol.Key{}).Reply(&req, nil, errors.New("invalid driver request"))
			return
		}
		res, err := fn(m.Context, &q)
		_ = h.endpoint.Controls(drivercontrol.Key{}).Reply(&req, res, err)
	})
	if err != nil {
		panic(err)
	}
}
