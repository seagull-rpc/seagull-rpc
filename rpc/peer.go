package rpc

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
)

// IsStream reports whether the method is explicitly registered as a stream.
func (r *Registry) IsStream(method string) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.streams[method]
}

// RelayStream forwards a single call after both peers have accepted it.
// The final result goes back before closing. FIN ends one direction only.
func RelayStream(_ drivercontrol.Key, src, dst Codec, allowed func() bool) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			var m Message
			if src.ReadMessage(&m) != nil || !allowed() || m.ID != 0 || (m.Func != streamData && m.Func != streamFin) || dst.WriteMessage(&m) != nil {
				dst.Close()
				return
			}
			if m.Func == streamFin {
				// FIN leaves the return path open. Wait for the caller to consume
				// the result and close its exclusive lane, or abort while waiting.
				var end Message
				_ = src.ReadMessage(&end)
				dst.Close()
				return
			}
		}
	}()
	defer func() { src.Close(); dst.Close(); <-done }()
	for {
		var m Message
		if dst.ReadMessage(&m) != nil || !allowed() {
			return
		}
		final := m.ID == 1 && m.Func == ""
		if !final && (m.ID != 0 || (m.Func != streamReady && m.Func != streamData && m.Func != streamFin)) {
			return
		}
		if src.WriteMessage(&m) != nil {
			return
		}
		if final {
			select {
			case <-done:
			case <-time.After(3 * time.Second):
			}
			return
		}
	}
}

// ServePeerStream isolates peer methods from the server callback registry and
// gives middleware a read-only view of the receiver's existing local session.
// A true result lets the driver wait for the caller to consume the final
// response, including a remote application error, before closing the lane.
func (e *Endpoint) ServePeerStream(_ drivercontrol.Key, ctx context.Context, from string, reg *Registry, perm *Permission, c Codec, m *Message) bool {
	ep := NewEndpointWithContext(observe.Inherit(ctx, e.lifetime), c, reg, perm)
	ep.meta = e.Meta()
	ep.session.source = e.State()
	ep.session.peer = nil
	ep.peerID = from
	stop := context.AfterFunc(ctx, func() { ep.Close() })
	defer stop()
	defer ep.cancel()
	return ep.ServeStream(c, m)
}

// BindPeer accepts a unary call on a peer lane. Reject unexpected byte
// payloads before running the application handler.
func BindPeer[Q, A any](reg *Registry, method string, fn func(Request, *Q, *A) error) {
	BindStream(reg, method, func(r Request, q *Q, in io.Reader, a *A) error {
		var b [1]byte
		if n, err := in.Read(b[:]); n != 0 || err != io.EOF {
			return errors.New("unexpected peer payload")
		}
		return fn(r, q, a)
	})
}
