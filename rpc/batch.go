package rpc

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

const (
	// BatchFunction identifies an RPC batch in the wire codec and dispatcher.
	BatchFunction    = "Seagull.Batch"
	maxBatchCalls    = 128
	batchConcurrency = 8
	maxEventBatch    = 8
)

// BatchCall describes one client operation.
type BatchCall struct {
	Method string
	Args   any
	// Reply is a pointer to the destination for a successful response.
	// A nil Reply discards the response body.
	Reply any
}

// BatchOperation is the wire representation of one request in a batch.
type BatchOperation struct {
	Method string
	Args   any
}

// BatchRequest carries multiple calls in a single RPC.
type BatchRequest struct {
	Calls []BatchOperation
	// OrderedEvents is reserved for FIFO broadcasts. Ordinary
	// batch calls keep their parallel execution and per-operation results.
	OrderedEvents bool `msgpack:"OrderedEvents,omitempty"`
}

type eventBatchAck struct {
	Delivered int
}

// BatchResult contains one operation's response or error.
type BatchResult struct {
	Result any
	Error  *Error
}

// BatchResponse preserves input order.
type BatchResponse struct {
	Results []BatchResult
}

// nestedValue distinguishes a nested MessagePack value from encoded wire bytes. The
// distinction matters for []byte arguments and replies.
type nestedValue struct{ value any }

func (v nestedValue) NestedRPCValue() any { return v.value }

// CallBatchContext sends up to 128 unary operations in one RPC and returns
// per-operation errors in input order. Operations may execute in parallel
// and commit independently. The outer error reports a failure of the batch
// RPC itself and may leave individual outcomes unknown.
func (e *Endpoint) CallBatchContext(ctx context.Context, calls []BatchCall) ([]error, error) {
	if len(calls) == 0 {
		return []error{}, nil
	}
	if len(calls) > maxBatchCalls {
		return nil, fmt.Errorf("rpc: batch exceeds %d operations", maxBatchCalls)
	}

	request := BatchRequest{Calls: make([]BatchOperation, len(calls))}
	for i, call := range calls {
		if call.Method == "" || call.Method == BatchFunction || isControlFunction(call.Method) {
			return nil, fmt.Errorf("rpc: invalid batch method at index %d", i)
		}
		request.Calls[i] = BatchOperation{Method: call.Method, Args: call.Args}
	}

	var response BatchResponse
	if err := e.CallContext(ctx, BatchFunction, request, &response); err != nil {
		return nil, err
	}
	if len(response.Results) != len(calls) {
		return nil, fmt.Errorf("rpc: batch response contains %d results, want %d", len(response.Results), len(calls))
	}

	failures := make([]error, len(calls))
	for i, result := range response.Results {
		if result.Error != nil {
			failures[i] = result.Error.remote()
			continue
		}
		if calls[i].Reply != nil {
			if err := e.codec.UnmarshalResult(&Message{Result: nestedValue{value: result.Result}}, calls[i].Reply); err != nil {
				failures[i] = fmt.Errorf("rpc: decoding batch result %d: %w", i, err)
			}
		}
	}
	return failures, nil
}

// CallBatch sends a batch without a local deadline.
func (e *Endpoint) CallBatch(calls []BatchCall) ([]error, error) {
	return e.CallBatchContext(context.Background(), calls)
}

// serveBatch dispatches each operation through serveRequest to preserve permissions,
// method lookup, error mapping, and telemetry. Operations may run concurrently. A batch
// provides no atomicity guarantee.
func (e *Endpoint) serveBatch(msg *Message) {
	a := e.capture(msg)
	// Children share one reply. A logout must not close the session between
	// a committed child's return and the final write of the whole batch.
	defer func() {
		if a.state.Swap(replyComplete) == replyWriting {
			e.session.releaseIdentity(&a.caller)
		}
	}()
	caller, role, revision := a.caller, a.role, a.revision
	msg.Context = e.requestContext(msg.Context, caller, msg, role)
	if msg.Timing != nil {
		ctx, span := startRPCSpan(msg.Context, msg)
		// Each nested operation should inherit this batch, not its remote parent.
		msg.Context, msg.TraceParent, msg.TraceState = ctx, "", ""
		defer func() {
			if msg.Error != nil {
				markRPCError(span, phaseInvoke)
			}
			finishServer(msg)
			span.End()
		}()
	}
	defer func() {
		if failure := recover(); failure != nil {
			e.sendBatchError(msg, errors.New("internal RPC error"), phasePanic)
		}
	}()

	var request BatchRequest
	started := msg.Timing.Start()
	err := e.codec.UnmarshalArgs(msg, &request)
	msg.Timing.End("args", started, 0, 0)
	if err != nil {
		e.sendBatchError(msg, fmt.Errorf("rpc: decoding batch: %w", err), phaseUnmarshal)
		return
	}
	if _, unchanged := e.session.admittedRevision(revision); !unchanged {
		e.sendBatchError(msg, &Error{Code: 403, Msg: "session identity changed during admission"}, phasePermission)
		return
	}
	limit := maxBatchCalls
	if request.OrderedEvents {
		limit = maxEventBatch
	}
	if len(request.Calls) == 0 || len(request.Calls) > limit {
		e.sendBatchError(msg, fmt.Errorf("rpc: batch must contain between 1 and %d operations", limit), phaseInvoke)
		return
	}

	if request.OrderedEvents {
		for _, op := range request.Calls {
			if err := msg.Context.Err(); err != nil {
				e.sendBatchError(msg, err, phaseInvoke)
				return
			}
			if result := e.runBatchOperation(msg, op); result.Error != nil {
				e.sendBatchError(msg, result.Error, phaseInvoke)
				return
			}
		}
		msg.Func = ""
		msg.Args = nil
		msg.Error = nil
		msg.Result = eventBatchAck{Delivered: len(request.Calls)}
		_ = e.send(msg)
		return
	}

	results := make([]BatchResult, len(request.Calls))
	sem := make(chan struct{}, batchConcurrency)
	var pending sync.WaitGroup
	for i, op := range request.Calls {
		sem <- struct{}{}
		if err := msg.Context.Err(); err != nil {
			<-sem
			for j := i; j < len(results); j++ {
				results[j].Error = wireError(err)
			}
			break
		}
		pending.Add(1)
		go func(i int, op BatchOperation) {
			defer pending.Done()
			defer func() { <-sem }()
			results[i] = e.runBatchOperation(msg, op)
		}(i, op)
	}
	pending.Wait()

	msg.Func = ""
	msg.Args = nil
	msg.Error = nil
	msg.Result = BatchResponse{Results: results}
	_ = e.send(msg)
}

// Both batch modes go through the normal permission checks and dispatcher.
func (e *Endpoint) runBatchOperation(msg *Message, op BatchOperation) BatchResult {
	if op.Method == "" || op.Method == BatchFunction || isControlFunction(op.Method) {
		return BatchResult{Error: &Error{Msg: "rpc: invalid nested batch method"}}
	}
	var completed BatchResult
	nested := &Message{
		admitted:    msg.admitted,
		ID:          msg.ID,
		Context:     msg.Context,
		TraceParent: msg.TraceParent,
		TraceState:  msg.TraceState,
		Func:        op.Method,
		Args:        nestedValue{value: op.Args},
		replySink: func(result *Message) error {
			completed = BatchResult{Result: result.Result, Error: result.Error}
			return nil
		},
	}
	if err := e.serveRequest(nested); err != nil {
		return BatchResult{Error: wireError(err)}
	}
	return completed
}

func (e *Endpoint) sendBatchError(msg *Message, err error, phase callPhase) {
	if err == nil {
		err = errors.New("rpc: batch failure")
	}
	msg.Func = ""
	msg.Args = nil
	msg.Result = nil
	msg.Error = wireError(err)
	reportFailure(msg.Context, phase, msg.Error)
	_ = e.send(msg)
}
