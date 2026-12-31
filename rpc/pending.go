package rpc

import (
	"context"
	"errors"
	"net/rpc"

	"github.com/v-grabko1999/seagull-rpc/internal/observe"
)

// A reply and its instrumentation always change owners under the same lock.
// Complete the call outside that lock. A provider can invoke application code.
type pendingCall struct {
	ctx    context.Context
	call   *rpc.Call
	flight *observe.Flight
}

// The Seagull driver also limits unanswered cancellations on each path.
// This ceiling covers independent channels and ambiguous writes. A full
// session must be retired rather than forgetting which replies are late.
const maxAbandonedCalls = 4096

var errTooManyAbandoned = errors.New("rpc: too many unanswered calls")

// abandon removes an outstanding call only while the caller still owns it.
// A response can already have won the race and be decoding into call.Reply.
func (e *Endpoint) abandon(id uint64, call *rpc.Call, sent bool) (pendingCall, bool) {
	e.client.mutex.Lock()
	p := e.client.pending[id]
	if p.call != call {
		if !sent {
			delete(e.client.abandoned, id)
		}
		e.client.mutex.Unlock()
		return pendingCall{}, false
	}
	delete(e.client.pending, id)
	full := false
	if sent {
		full = len(e.client.abandoned) >= maxAbandonedCalls
		if !full {
			e.client.abandoned[id] = permitsReset(call.ServiceMethod)
		}
	}
	e.client.mutex.Unlock()
	if full {
		e.shutdown(errTooManyAbandoned)
	}
	return p, true
}

func (e *Endpoint) failPendingSend(id uint64, call *rpc.Call, err error) {
	var unsent interface{ NotSent() bool }
	noReply := errors.As(err, &unsent) && unsent.NotSent()
	if p, ok := e.abandon(id, call, !noReply); ok {
		e.finishFailure(p, phaseSend, err)
	}
}

// FailCalls completes only the pending calls owned by a detached path.
func (e *Endpoint) FailCalls(ids []uint64, err error) {
	pending := make([]pendingCall, 0, len(ids))
	e.client.mutex.Lock()
	for _, id := range ids {
		delete(e.client.abandoned, id)
		if p, ok := e.client.pending[id]; ok {
			delete(e.client.pending, id)
			pending = append(pending, p)
		}
	}
	e.client.mutex.Unlock()
	for _, p := range pending {
		e.finishFailure(p, phaseTransport, err)
	}
}

func (e *Endpoint) failAllPending(err error) {
	e.client.mutex.Lock()
	pending := e.client.pending
	e.client.pending = nil
	e.client.abandoned = nil
	e.client.mutex.Unlock()
	for _, p := range pending {
		e.finishFailure(p, phaseTransport, err)
	}
}

func (e *Endpoint) finishFailure(p pendingCall, phase callPhase, err error) {
	if !errors.Is(err, ErrEndpointClosed) && !errors.Is(err, context.Canceled) {
		err = e.localFailure(p, phase, err)
	}
	p.flight.Finish(err)
	completeCall(p.call, err)
}

func completeCall(call *rpc.Call, err error) {
	call.Error = err
	select {
	case call.Done <- call:
	default:
	}
}
