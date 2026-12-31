package rpc

import (
	"context"
	"errors"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"
)

// CancelFunction is a one-way control on the original ordered carrier. It has
// no response and is sent only to peers that advertised support at bootstrap.
const CancelFunction = controlFunctionPrefix + "cancel"

// Cancellation identifies the in-flight call to cancel on the original carrier.
// Stream distinguishes a stream call from a unary call with the same ID.
type Cancellation struct {
	ID     uint64
	Stream bool
}

type inboundID struct {
	channel string
	id      uint64
	stream  bool
}

// SetRemoteCancellation is called once by the session driver before Start.
func (e *Endpoint) SetRemoteCancellation(_ drivercontrol.Key, enabled bool) {
	e.remoteCancel = enabled
}

func budgetUS(ctx context.Context) int64 {
	if until, ok := ctx.Deadline(); ok {
		return max(1, time.Until(until).Microseconds())
	}
	if ctx.Done() != nil {
		return -1
	}
	return 0
}

func incomingContext(parent context.Context, us int64, stream bool) (context.Context, context.CancelFunc) {
	if us < -1 {
		us = 1
	}
	if !stream && (us <= 0 || us > 10_000_000) {
		us = 10_000_000
	}
	if us <= 0 {
		return context.WithCancel(parent)
	}
	// Clamp untrusted wire values before converting to nanoseconds.
	limit := time.Duration(min(us, int64(1<<63-1)/int64(time.Microsecond))) * time.Microsecond
	return context.WithTimeout(parent, limit)
}

// Track the parent once, before Serve can read the next frame. A batch's
// children inherit this context. They deliberately share their parent's ID.
func (e *Endpoint) track(id inboundID, cancel context.CancelFunc) error {
	e.server.mu.Lock()
	defer e.server.mu.Unlock()
	if e.server.calls == nil {
		e.server.calls = make(map[inboundID]context.CancelFunc)
	}
	if e.server.calls[id] != nil {
		return errors.New("rpc: duplicate in-flight request")
	}
	e.server.calls[id] = cancel
	return nil
}
func (e *Endpoint) untrack(id inboundID) {
	e.server.mu.Lock()
	delete(e.server.calls, id)
	e.server.mu.Unlock()
}

func (e *Endpoint) cancelInbound(msg *Message) {
	var target Cancellation
	if msg.ID != 0 || e.codec.UnmarshalArgs(msg, &target) != nil || target.ID == 0 {
		return
	}
	key := inboundID{channel: msg.ChannelID, id: target.ID, stream: target.Stream}
	if target.Stream {
		key.channel = ""
	}
	e.server.mu.Lock()
	cancel := e.server.calls[key]
	e.server.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (e *Endpoint) launch(msg *Message, fn function) error {
	// A nested call already runs in the batch's worker. Finish it there,
	// including cleanup, before the worker advances to its next operation.
	if msg.replySink != nil {
		e.call(fn, msg)
		return nil
	}
	var id inboundID
	var cancel context.CancelFunc
	parent := e.lifetime
	// Both fields are local-only. The session driver sets them together
	// after decoding. A lost carrier cancels its work, including work
	// queued for dispatch before a switch to another carrier.
	if msg.ChannelID != "" && msg.Context != nil {
		parent = msg.Context
	}
	msg.Context, cancel = incomingContext(parent, msg.BudgetUS, false)
	if msg.BudgetUS != 0 && msg.ID != 0 {
		id = inboundID{channel: msg.ChannelID, id: msg.ID}
		if err := e.track(id, cancel); err != nil {
			cancel()
			return err
		}
	}
	e.server.running.Add(1)
	go func() {
		defer e.server.running.Done()
		defer cancel()
		if id.id != 0 {
			defer e.untrack(id)
		}
		if fn == nil {
			e.serveBatch(msg)
		} else {
			e.call(fn, msg)
		}
	}()
	return nil
}

type cancelSender interface{ CancelCall(Cancellation) }

func (e *Endpoint) requestCancel(id uint64, stream bool) {
	if sender, ok := e.codec.(cancelSender); ok && e.remoteCancel && e.lifetime.Err() == nil {
		// The lane's writer has completed. Never hold the pending lock or
		// delay the cancelled caller on a blocked control write.
		go sender.CancelCall(Cancellation{ID: id, Stream: stream})
	}
}
